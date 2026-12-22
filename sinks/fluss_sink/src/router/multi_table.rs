// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Schema},
    json::ReaderBuilder,
};
use fluss::metadata::TablePath;
use iggy_connector_sdk::{ConsumedMessage, Payload};
use simd_json::{OwnedValue, prelude::*};
use tracing::warn;

use super::{BinaryProblem, Error};
use crate::{
    ResolvedFlussSinkConfig,
    config::TableConfig,
    router::RouteOutcome,
    schema_catalog::{SchemaCatalog, SchemaEntry},
    writer::{RowOp, RowOperations, Stat, TableWriter, WriterError},
};

#[derive(Debug)]
pub struct MultiTableRouter {
    connector_id: u32,
    schema_catalog: SchemaCatalog,
    auto_create_table: bool,
    route_key: String,
    operation_column: Arc<str>,
    allowed_databases: Option<HashSet<String>>,
    max_tables: usize,
}

impl MultiTableRouter {
    pub fn new(connector_id: u32, config: &ResolvedFlussSinkConfig) -> Self {
        let schema_catalog = SchemaCatalog::new(connector_id, config.tables.clone());

        Self {
            connector_id,
            schema_catalog,
            auto_create_table: config.auto_create_table,
            route_key: config.dynamic_route_field.clone(),
            operation_column: Arc::from(config.operation_column.as_str()),
            allowed_databases: config.allowed_databases.clone(),
            max_tables: config.max_tables,
        }
    }

    /// The route field holds `database.table`, so if it were also the operation column every
    /// row of a primary-key table would carry the table path as its operation and be skipped.
    /// With `max_tables = 0` the sink would start and then refuse every table while the runtime
    /// still commits the offsets, so it is refused before the sink connects.
    pub fn validate(&self) -> Result<(), Error> {
        if self.max_tables == 0 {
            return Err(Error::ZeroMaxTables);
        }
        if self.operation_column.is_empty() {
            return Err(Error::EmptyOperationColumn);
        }
        if self.route_key == *self.operation_column {
            return Err(Error::RouteFieldIsOperationColumn {
                field: self.route_key.clone(),
            });
        }
        // The smallest name keeps the reported table stable across HashMap orders.
        if let Some(table) = self
            .schema_catalog
            .table_configs()
            .iter()
            .filter(|(_, table_config)| table_config.primary_key_contains(&self.operation_column))
            .map(|(table, _)| table)
            .min()
        {
            return Err(Error::OperationColumnInConfiguredPrimaryKey {
                table: table.clone(),
                operation_column: self.operation_column.to_string(),
            });
        }
        Ok(())
    }

    fn row_operations(&self) -> RowOperations {
        RowOperations::FromColumn(Arc::clone(&self.operation_column))
    }

    async fn resolve_schema_entry(
        &self,
        table: &TablePath,
        writer: &impl TableWriter,
        messages: &[ConsumedMessage],
    ) -> Result<Arc<SchemaEntry>, Error> {
        if let Some(allowed_databases) = &self.allowed_databases
            && !allowed_databases.contains(table.database())
        {
            return Err(Error::DatabaseNotAllowed {
                table_path: table.to_owned(),
            });
        }

        if let Some(schema) = self.schema_catalog.get_schema_entry(table) {
            return Ok(schema);
        }

        // The table name comes from the payload, and every routed table keeps a schema and a
        // writer in memory. Concurrent consumes can pass this check together, so the count can
        // exceed the limit by the number of topics that resolve a new table at the same time.
        if self.schema_catalog.len() >= self.max_tables {
            return Err(Error::TableLimitReached {
                table_path: table.to_owned(),
                max_tables: self.max_tables,
            });
        }

        Ok(
            match self
                .schema_catalog
                .load_from_table(table, writer, &self.row_operations())
                .await?
            {
                Some(schema) => schema,
                None if self.auto_create_table => {
                    let samples = self.inference_samples(table, messages);
                    if samples.is_empty() {
                        return Err(Error::NoUpsertToCreateTable {
                            table_path: table.to_owned(),
                        });
                    }
                    self.schema_catalog
                        .infer_and_create_table(table, samples, writer, &self.row_operations())
                        .await?
                }
                None => {
                    return Err(Error::FailedToResolveSchema {
                        table_path: table.to_owned(),
                        reason: "table was not found in the Fluss cluster and auto_create_table is disabled".to_owned(),
                    });
                }
            },
        )
    }

    pub async fn route(
        &self,
        writer: &impl TableWriter,
        messages: Vec<ConsumedMessage>,
    ) -> RouteOutcome {
        let (partitioned_messages, mut outcome) =
            partition_messages_by_route_key(self.connector_id, messages, &self.route_key);

        for (table, table_messages) in partitioned_messages {
            let maybe_entry = self
                .resolve_schema_entry(&table, writer, table_messages.as_slice())
                .await;
            let message_count = table_messages.len();

            let entry = match maybe_entry {
                Ok(entry) => entry,
                Err(error @ Error::NoUpsertToCreateTable { .. }) => {
                    self.skip_until_created(&table, &table_messages, error, &mut outcome);
                    continue;
                }
                Err(error) => {
                    warn!(
                        "Fluss sink ID {}: Skipping {message_count} messages for table '{table}', schema could not be resolved: {error}",
                        self.connector_id
                    );
                    outcome.stat.errors += message_count as u64;
                    outcome.last_error = Some(error);
                    continue;
                }
            };

            let table_messages = self.clean_messages(&table, &entry, table_messages, &mut outcome);
            let decoded_count = table_messages.len();

            let batch = match to_record_batch(&table_messages, Arc::clone(&entry.arrow_schema)) {
                Ok(batch) => batch,
                Err(error) => {
                    outcome.stat.errors += decoded_count as u64;
                    warn!(
                        "Fluss sink ID {}: Skipping {decoded_count} messages for table '{table}', record batch conversion failed: {error}",
                        self.connector_id
                    );
                    outcome.last_error = Some(error);
                    continue;
                }
            };

            if let Some(batch) = batch {
                let batch_len = batch.num_rows();
                match writer
                    .write_to_table(
                        &table,
                        &entry.table_descriptor,
                        batch,
                        self.row_operations(),
                    )
                    .await
                {
                    Ok(write_stat) => outcome.stat += write_stat,
                    Err(error) => {
                        if matches!(error, WriterError::TableNotFound { .. }) {
                            self.schema_catalog.evict(&table);
                            writer.evict_writer(&table);
                            warn!(
                                "Fluss sink ID {}:  Table cache evicted '{table}' because of TableNotFound. The table could have been dropped after the creation.",
                                self.connector_id
                            );
                        }

                        outcome.stat.errors += batch_len as u64;
                        warn!(
                            "Fluss sink ID {}: Skipping {batch_len} rows for table '{table}', write failed: {error}",
                            self.connector_id
                        );
                        outcome.last_error = Some(error.into());
                    }
                }
            }
        }

        outcome
    }

    /// A primary-key table takes its columns from upserts only. A delete carries only what the
    /// key needs and a row with another operation is never written, so a table inferred from
    /// them would leave out fields of the upserts that follow. A log table appends every row.
    fn inference_samples<'a>(
        &self,
        table: &TablePath,
        messages: &'a [ConsumedMessage],
    ) -> Vec<&'a ConsumedMessage> {
        let has_primary_key = self
            .schema_catalog
            .table_configs()
            .get(&table.to_string())
            .is_some_and(TableConfig::has_primary_key);
        messages
            .iter()
            .filter(|message| {
                !has_primary_key
                    || message_operation(message, &self.operation_column) == Some(RowOp::Upsert)
            })
            .collect()
    }

    /// Until an upsert creates the table it holds no row, so a delete has nothing to remove and
    /// is done. A message with another operation would be skipped by the writer as an error.
    fn skip_until_created(
        &self,
        table: &TablePath,
        messages: &[ConsumedMessage],
        error: Error,
        outcome: &mut RouteOutcome,
    ) {
        let deletes = messages
            .iter()
            .filter(|message| {
                message_operation(message, &self.operation_column) == Some(RowOp::Delete)
            })
            .count();
        let failed = messages.len() - deletes;
        warn!(
            "Fluss sink ID {}: Table '{table}' is created only when a message upserts a row into it. Skipped {deletes} deletes, which have no row to remove, and {failed} messages whose operation is not \"u\" or \"d\"",
            self.connector_id
        );
        if failed > 0 {
            outcome.stat.errors += failed as u64;
            outcome.last_error = Some(error);
        }
    }

    /// Messages that cannot be written as they are get skipped and counted as errors
    /// here, so that one bad message does not fail the record batch of its whole table.
    fn clean_messages(
        &self,
        table: &TablePath,
        entry: &SchemaEntry,
        messages: Vec<ConsumedMessage>,
        outcome: &mut RouteOutcome,
    ) -> Vec<ConsumedMessage> {
        let columns = CleanupColumns::new(entry);
        let mut skipped = 0_u64;
        let mut repaired = 0_u64;
        let mut last_error = None;
        let kept = messages
            .into_iter()
            .filter_map(|mut message| match clean_message(&mut message, &columns) {
                Ok(Cleanup::Unchanged) => Some(message),
                Ok(Cleanup::Repaired) => {
                    repaired += 1;
                    Some(message)
                }
                Err(error) => {
                    skipped += 1;
                    last_error = Some(error);
                    None
                }
            })
            .collect::<Vec<_>>();

        if repaired > 0 {
            warn!(
                "Fluss sink ID {}: Writing {repaired} messages for table '{table}' with malformed binary values set to null",
                self.connector_id
            );
        }
        if let Some(error) = last_error {
            warn!(
                "Fluss sink ID {}: Skipping {skipped} messages for table '{table}' that cannot be written as they are, last: {error}",
                self.connector_id
            );
            outcome.stat.errors += skipped;
            outcome.last_error = Some(error);
        }
        kept
    }
}

enum Cleanup {
    Unchanged,
    Repaired,
}

/// Columns of one table whose JSON values are checked before decoding.
struct CleanupColumns<'a> {
    integer_keys: Vec<(&'a str, &'a DataType, u8)>,
    binaries: Vec<&'a Field>,
}

impl<'a> CleanupColumns<'a> {
    fn new(entry: &'a SchemaEntry) -> Self {
        Self {
            integer_keys: integer_key_columns(entry),
            binaries: binary_columns(entry),
        }
    }
}

fn clean_message(
    message: &mut ConsumedMessage,
    columns: &CleanupColumns<'_>,
) -> Result<Cleanup, Error> {
    check_integer_keys(message, &columns.integer_keys)?;
    null_malformed_binaries(message, &columns.binaries)
}

/// Primary key columns of an integer type, with the bit width of that type.
fn integer_key_columns(entry: &SchemaEntry) -> Vec<(&str, &DataType, u8)> {
    let Some(primary_key) = entry.table_descriptor.schema().primary_key() else {
        return Vec::new();
    };
    primary_key
        .column_names()
        .iter()
        .filter_map(|name| {
            let field = entry.arrow_schema.field_with_name(name).ok()?;
            let bits = integer_bits(field.data_type())?;
            Some((name.as_str(), field.data_type(), bits))
        })
        .collect()
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Only the signed integer types that Fluss maps to need a check"
)]
const fn integer_bits(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    }
}

/// The JSON decoder truncates a fractional number for an integer column and turns an
/// out-of-range one into null. In a key column the first would upsert or delete another
/// row. A number with a fraction or exponent is parsed as a double, which already rounded
/// it from 2^53 up, so such a key is refused even when it looks whole. An integer token is
/// parsed exactly. Strings, nulls and other JSON types are left to the decoder.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Only JSON numbers can lose precision in an integer column"
)]
fn check_integer_keys(
    message: &ConsumedMessage,
    key_columns: &[(&str, &DataType, u8)],
) -> Result<(), Error> {
    let Payload::Json(payload) = &message.payload else {
        return Ok(());
    };
    for &(column, data_type, bits) in key_columns {
        let Some(value) = payload.get(column) else {
            continue;
        };
        let exact = match value.value_type() {
            ValueType::F64 => value
                .as_f64()
                .is_some_and(|number| fits_integer(number, bits)),
            ValueType::I64 => value
                .as_i64()
                .is_some_and(|number| fits(i128::from(number), bits)),
            ValueType::U64 => value
                .as_u64()
                .is_some_and(|number| fits(i128::from(number), bits)),
            _ => true,
        };
        if !exact {
            return Err(Error::LossyPrimaryKey {
                id: message.id,
                column: column.to_owned(),
                data_type: data_type.clone(),
                value: value.to_string(),
            });
        }
    }
    Ok(())
}

/// Doubles hold every integer below 2^53 exactly, so from there on a whole double can be
/// the rounded form of another key.
const MAX_EXACT_DOUBLE_INTEGER: f64 = 9_007_199_254_740_992.0;

#[expect(
    clippy::cast_possible_truncation,
    reason = "A whole double below 2^53 in magnitude converts to i128 exactly"
)]
fn fits_integer(number: f64, bits: u8) -> bool {
    number.fract() == 0.0 && number.abs() < MAX_EXACT_DOUBLE_INTEGER && fits(number as i128, bits)
}

fn fits(number: i128, bits: u8) -> bool {
    match bits {
        8 => i8::try_from(number).is_ok(),
        16 => i16::try_from(number).is_ok(),
        32 => i32::try_from(number).is_ok(),
        64 => i64::try_from(number).is_ok(),
        _ => false,
    }
}

/// The operation that the writer applies to the row of `message`, or `None` when the row
/// would be skipped.
fn message_operation(message: &ConsumedMessage, operation_column: &str) -> Option<RowOp> {
    let Payload::Json(payload) = &message.payload else {
        return None;
    };
    payload.get_str(operation_column)?.parse().ok()
}

fn binary_columns(entry: &SchemaEntry) -> Vec<&Field> {
    entry
        .arrow_schema
        .fields()
        .iter()
        .filter(|field| {
            matches!(
                field.data_type(),
                DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            )
        })
        .map(AsRef::as_ref)
        .collect()
}

/// The JSON decoder reads binary values as hex strings and, unlike for other types, fails
/// the whole record batch on one it cannot read. Such a value is set to null so the rest of
/// the row is still written, and a message whose column does not allow nulls is rejected.
fn null_malformed_binaries(
    message: &mut ConsumedMessage,
    columns: &[&Field],
) -> Result<Cleanup, Error> {
    let id = message.id;
    let Payload::Json(payload) = &mut message.payload else {
        return Ok(Cleanup::Unchanged);
    };
    let mut cleanup = Cleanup::Unchanged;
    for field in columns {
        let Some(value) = payload.get_mut(field.name().as_str()) else {
            continue;
        };
        let Err(problem) = check_binary(value, field.data_type()) else {
            continue;
        };
        if !field.is_nullable() {
            return Err(Error::MalformedBinary {
                id,
                column: field.name().clone(),
                data_type: field.data_type().clone(),
                problem,
            });
        }
        *value = OwnedValue::null();
        cleanup = Cleanup::Repaired;
    }
    Ok(cleanup)
}

fn check_binary(value: &OwnedValue, data_type: &DataType) -> Result<(), BinaryProblem> {
    if value.is_null() {
        return Ok(());
    }
    let Some(hex) = value.as_str() else {
        return Err(BinaryProblem::NotAString);
    };
    if !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(BinaryProblem::InvalidHex);
    }
    let bytes = hex.len().div_ceil(2);
    if let DataType::FixedSizeBinary(length) = data_type
        && usize::try_from(*length) != Ok(bytes)
    {
        return Err(BinaryProblem::WrongLength { bytes });
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "The multi-table router supports only JSON payloads"
)]
fn to_record_batch(
    messages: &[ConsumedMessage],
    schema: Arc<Schema>,
) -> Result<Option<RecordBatch>, Error> {
    let mut decoder = ReaderBuilder::new(schema)
        .with_strict_mode(false)
        .with_coerce_primitive(true)
        .with_ignore_type_conflicts(true)
        .build_decoder()
        .map_err(|err| Error::FailedToCreateRecordBatch {
            reason: err.to_string(),
        })?;

    let payloads = messages
        .iter()
        .map(|message| match &message.payload {
            Payload::Json(payload) => Ok(payload),
            _ => Err(Error::FailedToAddToRecordBatch {
                reason: format!(
                    "message {} has a non-JSON payload, only JSON payloads are supported",
                    message.id
                ),
            }),
        })
        .collect::<Result<Vec<_>, _>>()?;

    decoder
        .serialize(payloads.as_slice())
        .map_err(|err| Error::FailedToCreateRecordBatch {
            reason: err.to_string(),
        })?;

    decoder
        .flush()
        .map_err(|err| Error::FailedToCreateRecordBatch {
            reason: err.to_string(),
        })
}

fn to_table_path(route: &str) -> Result<TablePath, Error> {
    let (database, table_name) =
        route
            .split_once('.')
            .ok_or_else(|| Error::FailedToExtractTablePath {
                reason: format!("Invalid table format, expected 'database.table', got {route}"),
            })?;

    for name in [database, table_name] {
        if let Some(reason) =
            TablePath::detect_invalid_name(name).or_else(|| TablePath::validate_prefix(name))
        {
            return Err(Error::FailedToExtractTablePath {
                reason: format!("Invalid name detected, for {name} : {reason}"),
            });
        }
    }

    Ok(TablePath::new(database, table_name))
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "The route key can only be read from a JSON payload"
)]
fn extract_string_field<'a>(
    message: &'a ConsumedMessage,
    route_key: &str,
) -> Result<&'a str, Error> {
    let id = message.id;
    match &message.payload {
        Payload::Json(payload) => payload
            .as_object()
            .and_then(|obj| obj.get(route_key))
            .and_then(|value| value.as_str())
            .ok_or_else(|| Error::ExtractStringField {
                id,
                key: route_key.to_owned(),
                reason: "Value not found".to_owned(),
            }),
        _ => Err(Error::ExtractStringField {
            id,
            key: route_key.to_owned(),
            reason: "Payload type is not supported, only Json type is supported.".to_owned(),
        }),
    }
}

fn partition_messages_by_route_key(
    connector_id: u32,
    messages: Vec<ConsumedMessage>,
    route_key: &str,
) -> (HashMap<TablePath, Vec<ConsumedMessage>>, RouteOutcome) {
    let mut outcome = RouteOutcome {
        stat: Stat::default(),
        last_error: None,
    };
    let mut by_route = HashMap::<String, Vec<ConsumedMessage>>::new();

    for message in messages {
        let route = match extract_string_field(&message, route_key) {
            Ok(route) => route,
            Err(error) => {
                outcome.stat.errors += 1;
                warn!(
                    "Fluss sink ID {}: Skipping message [{}] because route key extraction failed: {error}",
                    connector_id, message.id
                );
                outcome.last_error = Some(error);
                continue;
            }
        };

        if let Some(group) = by_route.get_mut(route) {
            group.push(message);
        } else {
            let route = route.to_owned();
            let _: Option<_> = by_route.insert(route, vec![message]);
        }
    }

    let mut by_table = HashMap::<TablePath, Vec<ConsumedMessage>>::with_capacity(by_route.len());
    for (route, route_messages) in by_route {
        match to_table_path(&route) {
            Ok(table_path) => by_table
                .entry(table_path)
                .or_default()
                .extend(route_messages),
            Err(error) => {
                outcome.stat.errors += route_messages.len() as u64;
                warn!(
                    "Fluss sink ID {}: Skipping {} messages because route '{route}' is not a valid table path: {error}",
                    connector_id,
                    route_messages.len()
                );
                outcome.last_error = Some(error);
            }
        }
    }

    (by_table, outcome)
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::unused_async_trait_impl,
    clippy::similar_names,
    clippy::shadow_unrelated,
    reason = "Mock writers answer without awaiting, and cases reuse setup names and ignore routing results they do not check"
)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        future::Future,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use arrow::{
        array::{Array, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use fluss::metadata::{Column, DataTypes, TableDescriptor, TablePath};
    use iggy_connector_sdk::{ConsumedMessage, Payload, Schema as IggySchema};
    use simd_json::prelude::*;

    use super::{
        BinaryProblem, Cleanup, Error, MultiTableRouter, check_integer_keys, extract_string_field,
        null_malformed_binaries, partition_messages_by_route_key, to_record_batch, to_table_path,
    };
    use crate::{
        ResolvedFlussSinkConfig,
        config::TableConfig,
        router::RouteOutcome,
        schema_catalog,
        writer::{RowOperations, Stat, TableWriter, WriterError},
    };

    struct TableWrite {
        table_path: TablePath,
        has_primary_key: bool,
        row_operations: RowOperations,
        rows: usize,
        batch: RecordBatch,
    }

    #[derive(Default)]
    struct RecordingWriter {
        get_calls: AtomicUsize,
        created: Mutex<Vec<TablePath>>,
        existing: Mutex<HashMap<TablePath, TableDescriptor>>,
        writes: Mutex<Vec<TableWrite>>,
        fail_create: bool,
        failing_writes: Vec<TablePath>,
        skipped_rows_per_write: u64,
    }

    impl TableWriter for RecordingWriter {
        async fn write_to_table(
            &self,
            table_path: &TablePath,
            table_descriptor: &TableDescriptor,
            batch: RecordBatch,
            row_operations: RowOperations,
        ) -> Result<Stat, WriterError> {
            if self.failing_writes.contains(table_path) {
                return Err(WriterError::ConnectionNotInitialized);
            }

            if !self
                .existing
                .lock()
                .expect("existing tables lock should not be poisoned")
                .contains_key(table_path)
            {
                return Err(WriterError::TableNotFound {
                    table_path: table_path.clone(),
                });
            }

            let rows = batch.num_rows();
            self.writes
                .lock()
                .expect("table writes lock should not be poisoned")
                .push(TableWrite {
                    table_path: table_path.clone(),
                    has_primary_key: table_descriptor.has_primary_key(),
                    row_operations,
                    rows,
                    batch,
                });
            Ok(Stat {
                errors: self.skipped_rows_per_write,
                written: rows as u64 - self.skipped_rows_per_write,
            })
        }

        async fn create_table_if_not_exists(
            &self,
            table_path: &TablePath,
            table_descriptor: &TableDescriptor,
        ) -> Result<(), WriterError> {
            if self.fail_create {
                return Err(WriterError::ConnectionNotInitialized);
            }
            self.created
                .lock()
                .expect("created tables lock should not be poisoned")
                .push(table_path.clone());
            self.existing
                .lock()
                .expect("existing tables lock should not be poisoned")
                .entry(table_path.clone())
                .or_insert_with(|| table_descriptor.clone());
            Ok(())
        }

        async fn get_table_descriptor(
            &self,
            table_path: &TablePath,
        ) -> Result<TableDescriptor, WriterError> {
            self.get_calls.fetch_add(1, Ordering::Relaxed);
            self.existing
                .lock()
                .expect("existing tables lock should not be poisoned")
                .get(table_path)
                .cloned()
                .ok_or_else(|| WriterError::TableNotFound {
                    table_path: table_path.clone(),
                })
        }

        fn evict_writer(&self, _table_path: &TablePath) {}
    }

    fn auto_create_config() -> ResolvedFlussSinkConfig {
        ResolvedFlussSinkConfig {
            auto_create_table: true,
            ..ResolvedFlussSinkConfig::default()
        }
    }

    fn run_async<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Runtime::new()
            .expect("Tokio runtime should build")
            .block_on(future)
    }

    fn json_message(id: u128, value: &str) -> ConsumedMessage {
        ConsumedMessage {
            id,
            offset: 0,
            checksum: 0,
            timestamp: 0,
            origin_timestamp: 0,
            headers: None,
            payload: IggySchema::Json
                .try_into_payload(value.as_bytes().to_vec())
                .expect("Test JSON should decode"),
        }
    }

    #[test]
    fn given_valid_and_invalid_table_paths_when_parsing_should_validate_both_segments() {
        assert_eq!(
            to_table_path("fluss.orders").expect("Qualified table should parse"),
            TablePath::new("fluss", "orders")
        );
        for table in [
            "orders",
            "fluss.orders.extra",
            ".orders",
            "fluss.",
            "bad!.orders",
            "fluss.bad!",
            "__internal.orders",
            "fluss.__internal",
        ] {
            assert!(
                matches!(
                    to_table_path(table),
                    Err(Error::FailedToExtractTablePath { .. })
                ),
                "Expected invalid path: {table}"
            );
        }
    }

    #[test]
    fn given_missing_or_non_string_route_when_extracting_should_return_message_context() {
        let valid = json_message(1, r#"{"table":"fluss.orders"}"#);
        assert_eq!(
            extract_string_field(&valid, "table").expect("Route should extract"),
            "fluss.orders"
        );

        for message in [
            json_message(2, r#"{"other":"fluss.orders"}"#),
            json_message(3, r#"{"table":42}"#),
            json_message(4, r#"["fluss.orders"]"#),
        ] {
            let id = message.id;
            assert!(matches!(
                extract_string_field(&message, "table"),
                Err(Error::ExtractStringField { id: error_id, key, .. })
                    if error_id == id && key == "table"
            ));
        }
    }

    #[test]
    fn given_text_payload_when_extracting_route_should_return_message_context() {
        let message = ConsumedMessage {
            payload: Payload::Text("fluss.orders".to_owned()),
            ..json_message(5, r#"{"table":"fluss.orders"}"#)
        };

        assert!(matches!(
            extract_string_field(&message, "table"),
            Err(Error::ExtractStringField { id, key, .. })
                if id == message.id && key == "table"
        ));
    }

    #[test]
    fn given_mixed_routes_when_partitioning_should_group_valid_and_count_rejections() {
        let messages = vec![
            json_message(1, r#"{"table":"fluss.orders","id":1}"#),
            json_message(2, r#"{"table":"fluss.events","id":2}"#),
            json_message(3, r#"{"table":"fluss.orders","id":3}"#),
            json_message(4, r#"{"table":"invalid","id":4}"#),
            json_message(5, r#"{"id":5}"#),
        ];

        let (groups, outcome) = partition_messages_by_route_key(1, messages, "table");

        assert_eq!(groups.len(), 2);
        assert_eq!(groups[&TablePath::new("fluss", "orders")].len(), 2);
        assert_eq!(groups[&TablePath::new("fluss", "events")].len(), 1);
        assert_eq!(outcome.stat.errors, 2);
        assert!(matches!(
            outcome.last_error,
            Some(Error::FailedToExtractTablePath { .. })
        ));
    }

    #[test]
    fn given_missing_route_key_when_partitioning_should_return_extract_error() {
        let (groups, outcome) =
            partition_messages_by_route_key(1, vec![json_message(5, r#"{"id":5}"#)], "table");

        assert!(groups.is_empty());
        assert_eq!(outcome.stat.errors, 1);
        assert!(matches!(
            outcome.last_error,
            Some(Error::ExtractStringField { id: 5, .. })
        ));
    }

    #[test]
    fn given_valid_routes_when_partitioning_should_return_no_error() {
        let (groups, outcome) = partition_messages_by_route_key(
            1,
            vec![json_message(1, r#"{"table":"fluss.orders","id":1}"#)],
            "table",
        );

        assert_eq!(groups.len(), 1);
        assert_eq!(outcome.stat.errors, 0);
        assert!(outcome.last_error.is_none());
    }

    #[test]
    fn given_non_json_payload_when_decoding_should_return_record_error() {
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let mut non_json = json_message(2, r#"{"id":2}"#);
        non_json.payload = Payload::Text("not JSON".to_owned());

        let error = to_record_batch(&[json_message(1, r#"{"id":1}"#), non_json], schema)
            .expect_err("A non-JSON payload should fail the batch");

        assert!(matches!(error, Error::FailedToAddToRecordBatch { .. }));
    }

    #[test]
    fn given_invalid_json_field_type_when_decoding_should_set_null_to_that_field() {
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));

        let record = to_record_batch(
            &[
                json_message(1, r#"{"id":"not an integer"}"#),
                json_message(2, r#"{"id":100}"#),
            ],
            schema,
        )
        .expect("should not fail")
        .expect("should be some");

        let ids = record
            .column_by_name("id")
            .expect("id column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id should be Int64");

        assert!(ids.is_null(0));
        assert_eq!(ids.value(1), 100);
    }

    #[test]
    fn given_invalid_json_type_in_non_nullable_field_when_decoding_should_return_batch_error() {
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        let error = to_record_batch(
            &[
                json_message(1, r#"{"id":"not an integer","name":"first"}"#),
                json_message(2, r#"{"id":100,"name":"second"}"#),
            ],
            schema,
        )
        .expect_err("Null from a type conflict in a non-nullable field should fail");

        assert!(matches!(error, Error::FailedToCreateRecordBatch { .. }));
    }

    #[test]
    fn given_json_number_and_bool_for_string_field_when_decoding_should_coerce_to_string() {
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("code", DataType::Utf8, true)]));

        let record = to_record_batch(
            &[
                json_message(1, r#"{"code":42}"#),
                json_message(2, r#"{"code":true}"#),
            ],
            schema,
        )
        .expect("should not fail")
        .expect("should be some");

        let codes = record
            .column_by_name("code")
            .expect("code column should exist")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("code should be Utf8");

        assert_eq!(codes.value(0), "42");
        assert_eq!(codes.value(1), "true");
    }

    #[test]
    fn given_integer_key_columns_when_checking_should_reject_values_that_do_not_fit_exactly() {
        let int8 = DataType::Int8;
        let int32 = DataType::Int32;
        let int64 = DataType::Int64;
        let key_columns = [("small", &int8, 8), ("mid", &int32, 32), ("id", &int64, 64)];
        let check = |payload: &str| check_integer_keys(&json_message(7, payload), &key_columns);

        for exact in [
            r#"{"id":42}"#,
            r#"{"id":42.0}"#,
            r#"{"id":-9223372036854775808,"mid":-2147483648,"small":-128}"#,
            r#"{"id":9223372036854775807,"mid":2147483647,"small":127}"#,
            r#"{"id":"42.5"}"#,
            r#"{"id":1.0,"mid":-2147483648.0,"small":-128.0}"#,
            r#"{"id":9007199254740991.0}"#,
            r#"{"id":-9007199254740991.0}"#,
            r#"{"id":null}"#,
            r#"{"other":1.5}"#,
        ] {
            assert!(check(exact).is_ok(), "{exact} should pass");
        }

        for (lossy, expected_column) in [
            (r#"{"id":42.5}"#, "id"),
            (r#"{"id":1e19}"#, "id"),
            (r#"{"id":9007199254740992.0}"#, "id"),
            (r#"{"id":9007199254740993.0}"#, "id"),
            (r#"{"id":-9007199254740992.0}"#, "id"),
            (r#"{"id":1e16}"#, "id"),
            (r#"{"id":18446744073709551615}"#, "id"),
            (r#"{"id":1,"mid":2147483648}"#, "mid"),
            (r#"{"id":1,"small":-129}"#, "small"),
            (r#"{"id":1,"small":128.0}"#, "small"),
        ] {
            let error = check(lossy).expect_err("A lossy key should be rejected");
            assert!(
                matches!(&error, Error::LossyPrimaryKey { id: 7, column, .. } if column == expected_column),
                "{lossy}: {error:?}"
            );
        }
    }

    #[test]
    fn given_bigint_key_above_two_to_the_53_when_routing_should_write_the_integer_token_exactly_and_skip_the_double()
     {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let schema = fluss::metadata::Schema::builder()
            .with_columns(vec![
                Column::new("id", DataTypes::bigint().as_non_nullable()),
                Column::new("op", DataTypes::string()),
            ])
            .primary_key(vec!["id".to_owned()])
            .expect("Primary key should be valid")
            .build()
            .expect("Fluss schema should build");
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(
                TablePath::new("fluss", "orders"),
                TableDescriptor::builder()
                    .schema(schema)
                    .build()
                    .expect("Table descriptor should build"),
            );

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(
                    1,
                    r#"{"table":"fluss.orders","id":9007199254740993,"op":"u"}"#,
                ),
                json_message(
                    2,
                    r#"{"table":"fluss.orders","id":9007199254740993.0,"op":"d"}"#,
                ),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (1, 1));
        assert!(matches!(
            last_error,
            Some(Error::LossyPrimaryKey { id: 2, column, .. }) if column == "id"
        ));
        let batch = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned")[0]
            .batch
            .clone();
        let ids = batch
            .column_by_name("id")
            .expect("id column should exist")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id should be Int64")
            .values()
            .to_vec();
        assert_eq!(ids, [9_007_199_254_740_993]);
    }

    #[test]
    fn given_fractional_key_when_routing_should_skip_that_message_and_write_the_rest() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let schema = fluss::metadata::Schema::builder()
            .with_columns(vec![
                Column::new("id", DataTypes::bigint().as_non_nullable()),
                Column::new("op", DataTypes::string()),
                Column::new("qty", DataTypes::bigint()),
            ])
            .primary_key(vec!["id".to_owned()])
            .expect("Primary key should be valid")
            .build()
            .expect("Fluss schema should build");
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(
                TablePath::new("fluss", "orders"),
                TableDescriptor::builder()
                    .schema(schema)
                    .build()
                    .expect("Table descriptor should build"),
            );

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(1, r#"{"table":"fluss.orders","id":42,"op":"u","qty":1.5}"#),
                json_message(2, r#"{"table":"fluss.orders","id":42.5,"op":"d"}"#),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (1, 1));
        assert!(matches!(
            last_error,
            Some(Error::LossyPrimaryKey { id: 2, column, .. }) if column == "id"
        ));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].rows, 1);
    }

    #[test]
    fn given_binary_columns_when_cleaning_should_null_malformed_values_and_reject_required_ones() {
        let key = Field::new("key", DataType::Binary, false);
        let data = Field::new("data", DataType::Binary, true);
        let code = Field::new("code", DataType::FixedSizeBinary(2), true);
        let columns = [&key, &data, &code];
        let clean = |payload: &str| {
            let mut message = json_message(7, payload);
            null_malformed_binaries(&mut message, &columns).map(|cleanup| (cleanup, message))
        };
        let is_null = |message: &ConsumedMessage, column: &str| {
            let Payload::Json(payload) = &message.payload else {
                return false;
            };
            payload
                .get(column)
                .is_some_and(simd_json::OwnedValue::is_null)
        };

        for valid in [
            r#"{"key":"00ff","data":"0aF","code":"abcd"}"#,
            r#"{"key":"","data":null,"code":"abc"}"#,
            r#"{"other":"zz"}"#,
        ] {
            let result = clean(valid);
            assert!(
                matches!(result, Ok((Cleanup::Unchanged, _))),
                "{valid} should be unchanged"
            );
        }

        for (malformed, nulled) in [
            (r#"{"key":"00","data":"zz","code":"abcd"}"#, &["data"][..]),
            (
                r#"{"key":"00","data":5,"code":"abcdef"}"#,
                &["data", "code"][..],
            ),
            (
                r#"{"key":"00","data":{"a":1},"code":true}"#,
                &["data", "code"][..],
            ),
        ] {
            let Ok((Cleanup::Repaired, message)) = clean(malformed) else {
                panic!("{malformed} should be repaired");
            };
            for column in nulled {
                assert!(
                    is_null(&message, column),
                    "{malformed}: {column} should be null"
                );
            }
            assert!(!is_null(&message, "key"), "{malformed}: key should be kept");
        }

        for (required, expected) in [
            (r#"{"key":"xyz","data":"00"}"#, "is not a hex string"),
            (r#"{"key":7}"#, "is not a string"),
        ] {
            let Err(error) = clean(required) else {
                panic!("{required} should be rejected");
            };
            assert!(
                matches!(&error, Error::MalformedBinary { id: 7, column, .. } if column == "key"),
                "{required}: {error:?}"
            );
            assert!(error.to_string().contains(expected), "{required}: {error}");
        }
        assert!(matches!(
            clean(r#"{"key":"00","code":"abcdef"}"#),
            Ok((Cleanup::Repaired, _))
        ));
        assert_eq!(
            BinaryProblem::WrongLength { bytes: 3 }.to_string(),
            "decodes to 3 bytes"
        );
    }

    #[test]
    fn given_malformed_binary_values_when_routing_should_null_optional_ones_and_skip_required_ones()
    {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let schema = fluss::metadata::Schema::builder()
            .with_columns(vec![
                Column::new("id", DataTypes::bigint().as_non_nullable()),
                Column::new("op", DataTypes::string()),
                Column::new("data", DataTypes::bytes()),
                Column::new("signature", DataTypes::bytes().as_non_nullable()),
            ])
            .primary_key(vec!["id".to_owned()])
            .expect("Primary key should be valid")
            .build()
            .expect("Fluss schema should build");
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(
                TablePath::new("fluss", "orders"),
                TableDescriptor::builder()
                    .schema(schema)
                    .build()
                    .expect("Table descriptor should build"),
            );

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(
                    1,
                    r#"{"table":"fluss.orders","id":1,"op":"u","data":"00ff","signature":"01"}"#,
                ),
                json_message(
                    2,
                    r#"{"table":"fluss.orders","id":2,"op":"u","data":"not hex","signature":"02"}"#,
                ),
                json_message(
                    3,
                    r#"{"table":"fluss.orders","id":3,"op":"u","data":"00","signature":"not hex"}"#,
                ),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (2, 1));
        assert!(matches!(
            last_error,
            Some(Error::MalformedBinary { id: 3, column, .. }) if column == "signature"
        ));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].rows, 2);
    }

    #[test]
    fn given_new_primary_key_table_without_upsert_when_routing_should_skip_deletes_and_create_it_on_first_upsert()
     {
        let router = MultiTableRouter::new(
            1,
            &ResolvedFlussSinkConfig {
                tables: HashMap::from([(
                    "fluss.orders".to_owned(),
                    TableConfig {
                        primary_keys: Some(vec!["id".to_owned()]),
                        ..TableConfig::default()
                    },
                )]),
                ..auto_create_config()
            },
        );
        let writer = RecordingWriter::default();
        let table = TablePath::new("fluss", "orders");

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(1, r#"{"table":"fluss.orders","id":1,"op":"d"}"#),
                json_message(2, r#"{"table":"fluss.orders","id":2,"op":"d"}"#),
                json_message(3, r#"{"table":"fluss.orders","id":3,"op":"x"}"#),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (0, 1));
        assert!(matches!(
            last_error,
            Some(Error::NoUpsertToCreateTable { table_path }) if table_path == table
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(4, r#"{"table":"fluss.orders","id":4,"op":"d"}"#),
                json_message(5, r#"{"table":"fluss.orders","id":5,"op":"d"}"#),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (0, 0));
        assert!(last_error.is_none());

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(
                    6,
                    r#"{"table":"fluss.orders","id":6,"op":"d","deleted_by":"Bob"}"#,
                ),
                json_message(
                    7,
                    r#"{"table":"fluss.orders","id":7,"op":"u","name":"Ada"}"#,
                ),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (2, 0));
        assert!(last_error.is_none());
        let descriptor = writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .get(&table)
            .cloned()
            .expect("The upsert should create the table");
        let columns = descriptor
            .schema()
            .columns()
            .iter()
            .map(|column| column.name().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(columns, ["id", "name", "op", "table"]);
    }

    #[test]
    fn given_new_log_table_and_only_deletes_when_routing_should_create_it_from_every_message() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let table = TablePath::new("fluss", "events");

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(
                1,
                r#"{"table":"fluss.events","id":1,"op":"d","reason":"gone"}"#,
            )],
        ));

        assert_eq!((stat.written, stat.errors), (1, 0));
        assert!(last_error.is_none());
        let descriptor = writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .get(&table)
            .cloned()
            .expect("A log table appends every row, so a delete should create it");
        let columns = descriptor
            .schema()
            .columns()
            .iter()
            .map(|column| column.name().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(columns, ["id", "op", "reason", "table"]);
    }

    #[test]
    fn given_valid_and_invalid_messages_when_routing_should_cache_schema_and_count_results() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let mut non_json = json_message(5, r#"{"table":"fluss.orders","id":5}"#);
        non_json.payload = Payload::Text("not JSON".to_owned());
        let messages = vec![
            json_message(1, r#"{"table":"fluss.orders","id":1}"#),
            json_message(2, r#"{"table":"fluss.orders","id":2}"#),
            json_message(3, r#"{"table":"invalid","id":3}"#),
            json_message(4, r#"{"id":4}"#),
            non_json,
        ];

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, messages));
        let RouteOutcome {
            stat: second_stat,
            last_error: second_last_error,
        } = run_async(router.route(
            &writer,
            vec![json_message(6, r#"{"table":"fluss.orders","id":6}"#)],
        ));
        let created = writer
            .created
            .lock()
            .expect("created tables lock should not be poisoned");
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");

        assert_eq!((stat.written, stat.errors), (2, 3));
        assert!(matches!(
            last_error,
            Some(Error::FailedToExtractTablePath { .. })
        ));
        assert_eq!((second_stat.written, second_stat.errors), (1, 0));
        assert!(second_last_error.is_none());
        // One lookup before the create and one reload after it; the second batch hits the cache.
        assert_eq!(writer.get_calls.load(Ordering::Relaxed), 2);
        assert_eq!(created.as_slice(), &[TablePath::new("fluss", "orders")]);
        assert_eq!(writes.len(), 2);
        assert_eq!(writes[0].table_path, TablePath::new("fluss", "orders"));
        assert!(!writes[0].has_primary_key);
        assert_eq!(writes[0].rows, 2);
        assert_eq!(writes[1].rows, 1);
    }

    #[test]
    fn given_multiple_tables_when_routing_should_accumulate_written_and_skipped_counts() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let messages = vec![
            json_message(1, r#"{"table":"fluss.orders","id":1}"#),
            json_message(2, r#"{"table":"fluss.events","id":2}"#),
            json_message(3, r#"{"table":"fluss.events","id":3}"#),
            json_message(4, r#"{"table":"bad path","id":4}"#),
        ];

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, messages));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");

        assert_eq!((stat.written, stat.errors), (3, 1));
        assert!(matches!(
            last_error,
            Some(Error::FailedToExtractTablePath { .. })
        ));
        assert_eq!(writes.len(), 2);
        assert_eq!(writes.iter().map(|write| write.rows).sum::<usize>(), 3);
    }

    #[test]
    fn given_database_outside_allowlist_when_routing_should_refuse_it_without_creating_table() {
        let config = ResolvedFlussSinkConfig {
            allowed_databases: Some(HashSet::from(["analytics".to_owned()])),
            ..auto_create_config()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();
        let messages = vec![
            json_message(1, r#"{"table":"analytics.events","id":1}"#),
            json_message(2, r#"{"table":"fluss.orders","id":2}"#),
        ];

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, messages));

        assert_eq!((stat.written, stat.errors), (1, 1));
        assert!(matches!(
            last_error,
            Some(Error::DatabaseNotAllowed { table_path })
                if table_path == TablePath::new("fluss", "orders")
        ));
        assert_eq!(
            *writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned"),
            vec![TablePath::new("analytics", "events")]
        );
    }

    #[test]
    fn given_table_limit_reached_when_routing_should_refuse_new_table_and_keep_known_one() {
        let config = ResolvedFlussSinkConfig {
            max_tables: 1,
            ..auto_create_config()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();
        run_async(router.route(
            &writer,
            vec![json_message(1, r#"{"table":"fluss.orders","id":1}"#)],
        ));

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(2, r#"{"table":"fluss.orders","id":2}"#),
                json_message(3, r#"{"table":"fluss.events","id":3}"#),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (1, 1));
        assert!(matches!(
            last_error,
            Some(Error::TableLimitReached { table_path, max_tables: 1 })
                if table_path == TablePath::new("fluss", "events")
        ));
        assert_eq!(
            *writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned"),
            vec![TablePath::new("fluss", "orders")]
        );
    }

    #[test]
    fn given_auto_create_disabled_when_routing_should_skip_missing_table() {
        let config = ResolvedFlussSinkConfig {
            auto_create_table: false,
            ..ResolvedFlussSinkConfig::default()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(1, r#"{"table":"fluss.orders","id":1}"#)],
        ));

        assert_eq!((stat.written, stat.errors), (0, 1));
        assert!(matches!(
            last_error,
            Some(Error::FailedToResolveSchema { .. })
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(
            writer
                .writes
                .lock()
                .expect("table writes lock should not be poisoned")
                .is_empty()
        );
    }

    #[test]
    fn given_create_failure_when_routing_should_return_catalog_error() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter {
            fail_create: true,
            ..RecordingWriter::default()
        };

        let error = run_async(router.route(
            &writer,
            vec![json_message(1, r#"{"table":"fluss.orders","id":1}"#)],
        ))
        .last_error
        .expect("Create failure should propagate");

        assert!(matches!(error, Error::SchemaCatalog(_)));
        assert!(
            writer
                .writes
                .lock()
                .expect("table writes lock should not be poisoned")
                .is_empty()
        );
    }

    #[test]
    fn given_write_failure_when_routing_should_return_writer_error() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter {
            failing_writes: vec![TablePath::new("fluss", "orders")],
            ..RecordingWriter::default()
        };

        let error = run_async(router.route(
            &writer,
            vec![json_message(1, r#"{"table":"fluss.orders","id":1}"#)],
        ))
        .last_error
        .expect("Write failure should propagate");

        assert!(matches!(
            error,
            Error::WriterError(WriterError::ConnectionNotInitialized)
        ));
    }

    #[test]
    fn given_one_failing_table_when_routing_should_still_write_other_tables() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter {
            failing_writes: vec![TablePath::new("fluss", "orders")],
            ..RecordingWriter::default()
        };
        let messages = vec![
            json_message(1, r#"{"table":"fluss.orders","id":1}"#),
            json_message(2, r#"{"table":"fluss.events","id":2}"#),
            json_message(3, r#"{"table":"fluss.events","id":3}"#),
        ];

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, messages));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");

        assert_eq!((stat.written, stat.errors), (2, 1));
        assert!(matches!(
            last_error,
            Some(Error::WriterError(WriterError::ConnectionNotInitialized))
        ));
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].table_path, TablePath::new("fluss", "events"));
        assert_eq!(writes[0].rows, 2);
    }

    #[test]
    fn given_rows_skipped_by_writer_when_routing_should_count_them_as_errors() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter {
            skipped_rows_per_write: 1,
            ..RecordingWriter::default()
        };

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![
                json_message(1, r#"{"table":"fluss.orders","id":1}"#),
                json_message(2, r#"{"table":"fluss.orders","id":2}"#),
            ],
        ));

        assert_eq!((stat.written, stat.errors), (1, 1));
        assert!(last_error.is_none());
    }

    #[test]
    fn given_primary_key_table_when_routing_should_choose_upsert_operation() {
        let config = ResolvedFlussSinkConfig {
            tables: HashMap::from([(
                "fluss.orders".to_owned(),
                TableConfig {
                    primary_keys: Some(vec!["id".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
            ..auto_create_config()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(
                1,
                r#"{"table":"fluss.orders","id":1,"op":"u"}"#,
            )],
        ));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");

        assert_eq!(stat.written, 1);
        assert!(last_error.is_none());
        assert_eq!(writes.len(), 1);
        assert!(writes[0].has_primary_key);
        assert_eq!(
            writes[0].row_operations,
            RowOperations::FromColumn("op".into())
        );
    }

    #[test]
    fn given_custom_operation_column_when_routing_should_read_operations_from_it() {
        let config = ResolvedFlussSinkConfig {
            operation_column: "change".to_owned(),
            tables: HashMap::from([(
                "fluss.orders".to_owned(),
                TableConfig {
                    primary_keys: Some(vec!["id".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
            ..auto_create_config()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(
                1,
                r#"{"table":"fluss.orders","id":1,"change":"u"}"#,
            )],
        ));
        let writes = writer
            .writes
            .lock()
            .expect("table writes lock should not be poisoned");

        assert_eq!(stat.written, 1);
        assert!(last_error.is_none());
        assert_eq!(writes.len(), 1);
        assert_eq!(
            writes[0].row_operations,
            RowOperations::FromColumn("change".into())
        );
    }

    #[test]
    fn given_struct_with_null_child_when_routing_should_create_table_without_it_and_keep_writing() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        run_async(router.route(
            &writer,
            vec![json_message(
                1,
                r#"{"table":"fluss.orders","id":1,"customer":{"name":"Ada","middle":null}}"#,
            )],
        ));

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(
                2,
                r#"{"table":"fluss.orders","id":2,"customer":{"name":"Bo","middle":"K"}}"#,
            )],
        ));

        assert_eq!((stat.written, stat.errors), (1, 0));
        assert!(last_error.is_none());
        let table_descriptor = writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .get(&TablePath::new("fluss", "orders"))
            .cloned()
            .expect("Table should be created");
        let customer = table_descriptor
            .schema()
            .columns()
            .iter()
            .find(|column| column.name() == "customer")
            .expect("Customer column should be created")
            .data_type()
            .to_string();
        assert!(customer.contains("name"), "{customer}");
        assert!(!customer.contains("middle"), "{customer}");
    }

    fn keyed_table(with_operation_column: bool) -> TableDescriptor {
        let mut columns = vec![Column::new("id", DataTypes::string().as_non_nullable())];
        if with_operation_column {
            columns.push(Column::new("op", DataTypes::string()));
        }
        let schema = fluss::metadata::Schema::builder()
            .with_columns(columns)
            .primary_key(vec!["id".to_owned()])
            .expect("Primary key should be valid")
            .build()
            .expect("Fluss schema should build");
        TableDescriptor::builder()
            .schema(schema)
            .build()
            .expect("Table descriptor should build")
    }

    #[test]
    fn given_existing_table_without_operation_column_when_routing_should_not_hold_a_table_slot() {
        let config = ResolvedFlussSinkConfig {
            max_tables: 1,
            ..auto_create_config()
        };
        let router = MultiTableRouter::new(1, &config);
        let writer = RecordingWriter::default();
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(TablePath::new("fluss", "broken"), keyed_table(false));

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(
                1,
                r#"{"table":"fluss.broken","id":"1","op":"u"}"#,
            )],
        ));
        assert_eq!((stat.written, stat.errors), (0, 1));
        assert!(matches!(
            last_error,
            Some(Error::SchemaCatalog(schema_catalog::Error::Writer(
                WriterError::MissingOperationColumn { .. }
            )))
        ));

        let RouteOutcome { stat, last_error } = run_async(router.route(
            &writer,
            vec![json_message(2, r#"{"table":"fluss.orders","id":2}"#)],
        ));
        assert_eq!((stat.written, stat.errors), (1, 0));
        assert!(last_error.is_none());
    }

    #[test]
    fn given_repaired_table_when_routing_again_should_write_to_it() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let table = TablePath::new("fluss", "orders");
        let message = |id| json_message(id, r#"{"table":"fluss.orders","id":"1","op":"u"}"#);
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(table.clone(), keyed_table(false));

        let RouteOutcome { stat, .. } = run_async(router.route(&writer, vec![message(1)]));
        assert_eq!((stat.written, stat.errors), (0, 1));

        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(table, keyed_table(true));

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, vec![message(2)]));
        assert_eq!((stat.written, stat.errors), (1, 0));
        assert!(last_error.is_none());
    }

    #[test]
    fn given_dropped_table_when_routing_should_recreate_it_on_next_batch() {
        let router = MultiTableRouter::new(1, &auto_create_config());
        let writer = RecordingWriter::default();
        let table = TablePath::new("fluss", "orders");
        let message = |id| json_message(id, r#"{"table":"fluss.orders","id":1}"#);

        run_async(router.route(&writer, vec![message(1)]));

        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .remove(&table);

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, vec![message(2)]));
        assert_eq!(stat.errors, 1);

        assert!(matches!(
            last_error,
            Some(Error::WriterError(WriterError::TableNotFound { .. }))
        ));

        let RouteOutcome { stat, last_error } = run_async(router.route(&writer, vec![message(3)]));
        assert_eq!(stat.written, 1);
        assert!(last_error.is_none());

        assert_eq!(
            writer
                .created
                .lock()
                .expect("created tables should not be poisoned")
                .len(),
            2
        );
    }
}
