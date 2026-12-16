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
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
};

use arrow::{
    datatypes::{DataType, FieldRef, Fields, Schema},
    json::reader::infer_json_schema_from_iterator,
};
use fluss::{
    metadata::{DataField, RowType, SchemaBuilder, TableDescriptor, TablePath},
    record::from_arrow_field,
};
use iggy_connector_sdk::{ConsumedMessage, Payload};
use thiserror::Error;
use tracing::warn;

use crate::{
    config::TableConfig,
    writer::{self, RowOperations, TableWriter},
};

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Writer(#[from] writer::WriterError),
    #[error("Sampling has failed for messages. Can not create arrow schema because of [{reason}]")]
    SampleFailed { reason: String },
    #[error("Failed to build Fluss table descriptor for table {table_path}: {reason}")]
    BuildTableDescriptor {
        table_path: TablePath,
        reason: String,
    },
    #[error("Failed to infer schema for table: {table_path}: {reason}")]
    InferSchemaFailed {
        table_path: TablePath,
        reason: String,
    },
    #[error(
        "Failed to convert arrow Schema to fluss RowType for table {table_path} because of: {reason}"
    )]
    ArrowSchemaToFlussRowType {
        table_path: TablePath,
        reason: String,
    },
    #[error("Failed to convert Fluss schema to Arrow schema because: {reason}")]
    FlussToArrowSchemaFailed { reason: String },
    #[error("Fluss table {table_path} was not found right after it was created")]
    TableMissingAfterCreate { table_path: TablePath },
    #[error(
        "No column type could be inferred for table {table_path}, every sampled field was null or empty"
    )]
    NoInferableColumns { table_path: TablePath },
    #[error(
        "Field {field} holds an integer above the BIGINT range, which a DOUBLE column would round. Create the table with a DECIMAL(20, 0) or STRING column for it"
    )]
    IntegerAboveBigint { field: String },
}

#[derive(Debug)]
pub struct SchemaEntry {
    pub arrow_schema: Arc<Schema>,
    pub table_descriptor: TableDescriptor,
}

#[derive(Debug, Default)]
pub struct SchemaCatalog {
    connector_id: u32,
    table_to_entry: Mutex<HashMap<TablePath, Arc<SchemaEntry>>>,
    table_config: HashMap<String, TableConfig>,
}

impl SchemaCatalog {
    pub fn new(connector_id: u32, table_config: HashMap<String, TableConfig>) -> Self {
        Self {
            connector_id,
            table_to_entry: Mutex::default(),
            table_config,
        }
    }

    pub const fn table_configs(&self) -> &HashMap<String, TableConfig> {
        &self.table_config
    }

    pub fn get_schema_entry(&self, table: &TablePath) -> Option<Arc<SchemaEntry>> {
        self.table_to_entry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(table)
            .cloned()
    }

    fn load_from_table_descriptor(
        &self,
        table: &TablePath,
        table_descriptor: TableDescriptor,
        row_operations: &RowOperations,
    ) -> Result<Arc<SchemaEntry>, Error> {
        let row_type = table_descriptor.schema().row_type();

        let schema = fluss::record::to_arrow_schema(row_type).map_err(|error| {
            Error::FlussToArrowSchemaFailed {
                reason: error.to_string(),
            }
        })?;
        // A cached table is never loaded again, so one the writer would refuse must stay out of
        // the cache. Otherwise it keeps failing after the table is repaired and holds a
        // max_tables slot.
        row_operations.ensure_supported(table, &table_descriptor, &schema)?;

        let entry = Arc::new(SchemaEntry {
            arrow_schema: schema,
            table_descriptor,
        });
        self.store(table, Arc::clone(&entry));
        Ok(entry)
    }

    pub async fn load_from_table(
        &self,
        table: &TablePath,
        writer: &impl TableWriter,
        row_operations: &RowOperations,
    ) -> Result<Option<Arc<SchemaEntry>>, Error> {
        let descriptor = match writer.get_table_descriptor(table).await {
            Ok(descriptor) => descriptor,
            Err(writer::WriterError::TableNotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };

        let entry = self.load_from_table_descriptor(table, descriptor, row_operations)?;
        Ok(Some(entry))
    }

    fn store(&self, table: &TablePath, entry: Arc<SchemaEntry>) {
        let _: Option<_> = self
            .table_to_entry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(table.to_owned(), entry);
    }

    pub fn len(&self) -> usize {
        self.table_to_entry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn evict(&self, table: &TablePath) {
        let _: Option<_> = self
            .table_to_entry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(table);
    }

    pub async fn infer_and_create_table<'a>(
        &self,
        table: &TablePath,
        messages: impl IntoIterator<Item = &'a ConsumedMessage>,
        writer: &impl TableWriter,
        row_operations: &RowOperations,
    ) -> Result<Arc<SchemaEntry>, Error> {
        let infer_failed = |err: Error| Error::InferSchemaFailed {
            table_path: table.to_owned(),
            reason: err.to_string(),
        };
        let schema = sample_and_infer_schema(messages)
            .and_then(|schema| drop_null_fields(self.connector_id, &schema, table))
            .map_err(infer_failed)?;
        let table_descriptor =
            table_descriptor_from_schema(&schema, table, self.table_config.get(&table.to_string()))
                .map_err(infer_failed)?;
        // A table that the writer would refuse must not be created.
        row_operations.ensure_supported(table, &table_descriptor, &schema)?;
        writer
            .create_table_if_not_exists(table, &table_descriptor)
            .await?;

        self.load_from_table(table, writer, row_operations)
            .await?
            .ok_or_else(|| Error::TableMissingAfterCreate {
                table_path: table.to_owned(),
            })
    }
}

fn table_descriptor_from_schema(
    schema: &Schema,
    table: &TablePath,
    table_config: Option<&TableConfig>,
) -> Result<TableDescriptor, Error> {
    let row_type = schema_to_row_type(schema, table)?;

    let mut schema_builder =
        SchemaBuilder::new().with_row_type(&fluss::metadata::DataType::Row(row_type));

    if let Some(table_config) = table_config {
        schema_builder = table_config
            .enrich_schema_builder(schema_builder)
            .map_err(|error| Error::BuildTableDescriptor {
                table_path: table.clone(),
                reason: error.to_string(),
            })?;
    }

    let fluss_schema = schema_builder
        .build()
        .map_err(|error| Error::BuildTableDescriptor {
            table_path: table.clone(),
            reason: error.to_string(),
        })?;

    let mut builder = TableDescriptor::builder()
        .comment("Automatically created table")
        .schema(fluss_schema);

    if let Some(table_config) = table_config {
        builder = table_config.enrich_descriptor_builder(builder);
    }

    builder
        .build()
        .map_err(|error| Error::BuildTableDescriptor {
            table_path: table.clone(),
            reason: error.to_string(),
        })
}

fn schema_to_row_type(schema: &Schema, table: &TablePath) -> Result<RowType, Error> {
    schema
        .fields()
        .iter()
        .map(|field| {
            from_arrow_field(field)
                .map(|data_type| DataField::new(field.name().clone(), data_type, None))
        })
        .collect::<Result<Vec<_>, _>>()
        .map(RowType::new)
        .map_err(|error| Error::ArrowSchemaToFlussRowType {
            table_path: table.clone(),
            reason: error.to_string(),
        })
}

fn drop_null_fields(
    connector_id: u32,
    schema: &Schema,
    table: &TablePath,
) -> Result<Schema, Error> {
    let mut dropped = Vec::new();
    let fields = schema
        .fields()
        .iter()
        .filter_map(|field| without_null_children(field, field.name(), &mut dropped))
        .collect::<Vec<_>>();

    if !dropped.is_empty() {
        warn!(
            "Fluss sink ID {}: Leaving out columns [{}] of table '{table}', every sampled value was null or empty",
            connector_id,
            dropped.join(", ")
        );
    }

    if fields.is_empty() {
        return Err(Error::NoInferableColumns {
            table_path: table.clone(),
        });
    }

    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Returns `field` without the parts whose type could not be inferred, or `None` when nothing
/// typed is left. A struct keeps its typed children, so one null child does not cost the
/// populated ones. `dropped` collects the dotted path of each part left out.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Only Null and the nested types that can contain it need a check"
)]
fn without_null_children(
    field: &FieldRef,
    path: &str,
    dropped: &mut Vec<String>,
) -> Option<FieldRef> {
    let data_type = match field.data_type() {
        DataType::Null => {
            dropped.push(path.to_owned());
            return None;
        }
        DataType::Struct(children) => {
            let children = children
                .iter()
                .filter_map(|child| {
                    without_null_children(child, &format!("{path}.{}", child.name()), dropped)
                })
                .collect::<Fields>();
            // Each removed child is reported by its own path, so an emptied struct is not.
            if children.is_empty() {
                return None;
            }
            Some(DataType::Struct(children))
        }
        DataType::List(item) => {
            without_null_element(item, path, dropped, false).map(DataType::List)
        }
        DataType::LargeList(item) => {
            without_null_element(item, path, dropped, false).map(DataType::LargeList)
        }
        DataType::FixedSizeList(item, size) => without_null_element(item, path, dropped, false)
            .map(|item| DataType::FixedSizeList(item, *size)),
        // A map needs both its key and its value, so it is kept whole or not at all.
        DataType::Map(entries, sorted) => without_null_element(entries, path, dropped, true)
            .map(|entries| DataType::Map(entries, *sorted)),
        _ => return Some(Arc::clone(field)),
    };

    data_type.map(|data_type| Arc::new(field.as_ref().clone().with_data_type(data_type)))
}

/// Prunes the element of a list or map. Without a typed element the whole collection is left
/// out and reported under `path`. With `whole`, any removed part drops the collection too.
fn without_null_element(
    element: &FieldRef,
    path: &str,
    dropped: &mut Vec<String>,
    whole: bool,
) -> Option<FieldRef> {
    let mut element_dropped = Vec::new();
    let element = without_null_children(element, &format!("{path}[]"), &mut element_dropped);
    match element {
        Some(element) if !whole || element_dropped.is_empty() => {
            dropped.append(&mut element_dropped);
            Some(element)
        }
        _ => {
            dropped.push(path.to_owned());
            None
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "Schema inference supports only JSON payloads"
)]
fn sample_and_infer_schema<'a>(
    messages: impl IntoIterator<Item = &'a ConsumedMessage>,
) -> Result<Schema, Error> {
    let values = messages
        .into_iter()
        .map(|message| match &message.payload {
            Payload::Json(value) => {
                simd_json::serde::from_refowned_value::<serde_json::Value>(value).map_err(|error| {
                    Error::SampleFailed {
                        reason: format!("[{}] {error}", message.id),
                    }
                })
            }
            _ => Err(Error::SampleFailed {
                reason: format!(
                    "Only JSON Payload is supported for sampling and infer [{}]",
                    message.id
                ),
            }),
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Arrow infers DOUBLE for an integer above i64::MAX and would round it on write.
    if let Some(field) = values.iter().find_map(integer_above_i64) {
        return Err(Error::IntegerAboveBigint { field });
    }

    infer_json_schema_from_iterator(values.into_iter().map(Ok)).map_err(|error| {
        Error::SampleFailed {
            reason: error.to_string(),
        }
    })
}

/// The path of the first integer above `i64::MAX` in `value`, in the dotted form of
/// [`without_null_children`]. JSON parsing already rejects integers above `u64::MAX`.
fn integer_above_i64(value: &serde_json::Value) -> Option<String> {
    let serde_json::Value::Object(fields) = value else {
        return None;
    };
    fields
        .iter()
        .find_map(|(name, field)| integer_above_i64_at(field, name))
}

fn integer_above_i64_at(value: &serde_json::Value, path: &str) -> Option<String> {
    match value {
        serde_json::Value::Number(number) => {
            (number.is_u64() && !number.is_i64()).then(|| path.to_owned())
        }
        serde_json::Value::Object(fields) => fields
            .iter()
            .find_map(|(name, field)| integer_above_i64_at(field, &format!("{path}.{name}"))),
        serde_json::Value::Array(items) => {
            let path = format!("{path}[]");
            items
                .iter()
                .find_map(|item| integer_above_i64_at(item, &path))
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::String(_) => None,
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::unused_async_trait_impl,
    reason = "Mock writers answer without awaiting and tests ignore the descriptors they replace"
)]
mod tests {
    use std::{
        collections::HashMap,
        future::Future,
        sync::{Arc, Mutex},
    };

    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use fluss::metadata::{TableDescriptor, TablePath};
    use iggy_connector_sdk::{ConsumedMessage, Schema as IggySchema};

    use super::{
        Error, SchemaCatalog, sample_and_infer_schema, table_descriptor_from_schema,
        without_null_children,
    };
    use crate::{
        config::TableConfig,
        writer::{RowOperations, Stat, TableWriter, WriterError},
    };

    #[derive(Default)]
    struct RecordingWriter {
        created: Mutex<Vec<(TablePath, TableDescriptor)>>,
        existing: Mutex<HashMap<TablePath, TableDescriptor>>,
        fail_create: bool,
        fail_get: bool,
    }

    impl TableWriter for RecordingWriter {
        async fn write_to_table(
            &self,
            _table_path: &TablePath,
            _table_descriptor: &TableDescriptor,
            _batch: arrow::record_batch::RecordBatch,
            _row_operations: RowOperations,
        ) -> Result<Stat, WriterError> {
            unreachable!("schema catalog does not write rows")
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
                .push((table_path.clone(), table_descriptor.clone()));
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
            if self.fail_get {
                return Err(WriterError::ConnectionNotInitialized);
            }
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
    fn given_table_descriptor_when_loading_should_store_descriptor_and_arrow_schema() {
        let table = TablePath::new("fluss", "orders");
        let arrow_schema = Schema::new(vec![Field::new("id", DataType::Utf8, false)]);
        let table_descriptor = table_descriptor_from_schema(&arrow_schema, &table, None)
            .expect("Table descriptor should build");
        let expected_table_descriptor = table_descriptor.clone();
        let catalog = SchemaCatalog::default();

        let loaded_entry = catalog
            .load_from_table_descriptor(&table, table_descriptor, &RowOperations::UpsertAll)
            .expect("Schema entry should load");
        let cached_entry = catalog
            .get_schema_entry(&table)
            .expect("Schema entry should be cached");

        assert_eq!(loaded_entry.table_descriptor, expected_table_descriptor);
        assert_eq!(loaded_entry.arrow_schema.fields().len(), 1);
        assert_eq!(loaded_entry.arrow_schema.field(0).name(), "id");
        assert!(Arc::ptr_eq(&loaded_entry, &cached_entry));
    }

    #[test]
    fn given_integer_above_i64_when_sampling_should_reject_inference() {
        let cases = [
            (r#"{"id":18446744073709551615}"#, "id"),
            (
                r#"{"id":1,"order":{"total":9223372036854775808}}"#,
                "order.total",
            ),
            (
                r#"{"id":1,"parts":[1,{"qty":18446744073709551615}]}"#,
                "parts[].qty",
            ),
        ];

        for (payload, expected_field) in cases {
            let messages = [json_message(1, r#"{"id":1}"#), json_message(2, payload)];

            let error = sample_and_infer_schema(&messages)
                .expect_err("An integer above BIGINT should fail inference");

            assert!(
                matches!(&error, Error::IntegerAboveBigint { field } if field == expected_field),
                "{payload}: {error:?}"
            );
        }
    }

    #[test]
    fn given_integers_within_i64_when_sampling_should_infer_bigint() {
        let messages = [json_message(
            1,
            r#"{"max":9223372036854775807,"min":-9223372036854775808}"#,
        )];

        let schema = sample_and_infer_schema(&messages).expect("Schema should infer");

        for name in ["max", "min"] {
            assert_eq!(
                schema
                    .field_with_name(name)
                    .expect("Field should be inferred")
                    .data_type(),
                &DataType::Int64
            );
        }
    }

    #[test]
    fn given_integer_above_i64_when_inferring_should_not_create_or_cache_table() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":18446744073709551615}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Inference should fail");

        assert!(matches!(
            error,
            Error::InferSchemaFailed { table_path, reason }
                if table_path == table && reason.contains("Field id holds an integer above the BIGINT range")
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_json_messages_when_sampling_should_infer_fields() {
        let messages = [
            json_message(1, r#"{"id":1,"name":"first"}"#),
            json_message(2, r#"{"id":2,"name":"second"}"#),
        ];

        let schema = sample_and_infer_schema(&messages).expect("JSON schema should infer");

        assert_eq!(
            schema.field_with_name("id").expect("ID field").data_type(),
            &DataType::Int64
        );
        assert_eq!(
            schema
                .field_with_name("name")
                .expect("Name field")
                .data_type(),
            &DataType::Utf8
        );
    }

    #[test]
    fn given_non_json_message_when_sampling_should_return_sample_error() {
        let mut message = json_message(7, r#"{"id":7}"#);
        message.payload = iggy_connector_sdk::Payload::Text("not JSON".to_owned());

        let error = sample_and_infer_schema(&[message]).expect_err("Non-JSON should fail");

        assert!(matches!(error, Error::SampleFailed { reason } if reason.contains("[7]")));
    }

    #[test]
    fn given_unsupported_arrow_field_when_building_descriptor_should_return_conversion_error() {
        let table = TablePath::new("fluss", "orders");
        let schema = Schema::new(vec![Field::new("unsupported", DataType::Null, true)]);

        let error = table_descriptor_from_schema(&schema, &table, None)
            .expect_err("Null Arrow field should not convert to Fluss");

        assert!(
            matches!(error, Error::ArrowSchemaToFlussRowType { table_path, .. } if table_path == table)
        );
    }

    #[test]
    fn given_missing_table_when_loading_should_return_none() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");

        let entry = run_async(catalog.load_from_table(
            &table,
            &RecordingWriter::default(),
            &RowOperations::UpsertAll,
        ))
        .expect("Missing table should not fail");

        assert!(entry.is_none());
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_writer_failure_when_loading_should_preserve_error() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter {
            fail_get: true,
            ..RecordingWriter::default()
        };

        let error = run_async(catalog.load_from_table(&table, &writer, &RowOperations::UpsertAll))
            .expect_err("Writer failure should propagate");

        assert!(matches!(
            error,
            Error::Writer(WriterError::ConnectionNotInitialized)
        ));
    }

    fn existing_keyed_table(
        table: &TablePath,
        fields: Vec<Field>,
        primary_keys: &[&str],
    ) -> RecordingWriter {
        let table_config = TableConfig {
            primary_keys: Some(primary_keys.iter().map(|&key| key.to_owned()).collect()),
            ..TableConfig::default()
        };
        let table_descriptor =
            table_descriptor_from_schema(&Schema::new(fields), table, Some(&table_config))
                .expect("Table descriptor should build");
        RecordingWriter {
            existing: Mutex::new(HashMap::from([(table.clone(), table_descriptor)])),
            ..RecordingWriter::default()
        }
    }

    fn load_refused_table(fields: Vec<Field>, primary_keys: &[&str]) -> WriterError {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::default();
        let writer = existing_keyed_table(&table, fields, primary_keys);

        let error = run_async(catalog.load_from_table(
            &table,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("A table the writer refuses should not load");

        assert!(catalog.get_schema_entry(&table).is_none());
        assert_eq!(catalog.len(), 0);
        let Error::Writer(source) = error else {
            panic!("Expected a writer error, got {error:?}");
        };
        source
    }

    #[test]
    fn given_existing_table_without_string_operation_column_when_loading_should_not_cache_it() {
        let id = Field::new("id", DataType::Utf8, false);
        let numeric_op = Field::new("op", DataType::Int64, true);

        for fields in [vec![id.clone()], vec![id, numeric_op]] {
            assert!(matches!(
                load_refused_table(fields, &["id"]),
                WriterError::MissingOperationColumn { .. }
            ));
        }
    }

    #[test]
    fn given_existing_table_with_operation_column_in_key_when_loading_should_not_cache_it() {
        let fields = vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("op", DataType::Utf8, false),
        ];

        assert!(matches!(
            load_refused_table(fields, &["id", "op"]),
            WriterError::OperationColumnInPrimaryKey { .. }
        ));
    }

    #[test]
    fn given_existing_keyed_table_without_operation_column_when_upserting_all_should_cache_it() {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::default();
        let writer = existing_keyed_table(
            &table,
            vec![Field::new("id", DataType::Utf8, false)],
            &["id"],
        );

        let entry = run_async(catalog.load_from_table(&table, &writer, &RowOperations::UpsertAll))
            .expect("Static routing should load any table")
            .expect("Table should exist");

        assert!(Arc::ptr_eq(
            &entry,
            &catalog
                .get_schema_entry(&table)
                .expect("Table should be cached")
        ));
    }

    #[test]
    fn given_json_messages_when_inferring_should_create_and_cache_table() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":1,"name":"first"}"#)];

        let entry = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect("Table should be inferred and created");
        let cached = catalog
            .get_schema_entry(&table)
            .expect("Table should be cached");
        let created = writer
            .created
            .lock()
            .expect("created tables lock should not be poisoned");

        assert!(Arc::ptr_eq(&entry, &cached));
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].0, table);
        assert_eq!(created[0].1, entry.table_descriptor);
        assert_eq!(entry.arrow_schema.fields().len(), 2);
    }

    #[test]
    fn given_table_created_concurrently_when_inferring_should_cache_existing_table_schema() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let winner_schema = Schema::new(vec![Field::new("id", DataType::Utf8, true)]);
        let winner_descriptor = table_descriptor_from_schema(&winner_schema, &table, None)
            .expect("Winner descriptor should build");
        let writer = RecordingWriter::default();
        writer
            .existing
            .lock()
            .expect("existing tables lock should not be poisoned")
            .insert(table.clone(), winner_descriptor.clone());
        let messages = [json_message(1, r#"{"id":1}"#)];

        let entry = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect("Existing table should be loaded");
        let cached = catalog
            .get_schema_entry(&table)
            .expect("Table should be cached");

        assert_eq!(entry.table_descriptor, winner_descriptor);
        assert_eq!(cached.table_descriptor, winner_descriptor);
        assert_eq!(
            entry
                .arrow_schema
                .field_with_name("id")
                .expect("id field should exist")
                .data_type(),
            &DataType::Utf8
        );
    }

    #[test]
    fn given_null_and_empty_fields_when_inferring_should_create_table_without_them() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let messages = [json_message(
            1,
            r#"{"id":1,"note":null,"tags":[],"meta":{"source":null}}"#,
        )];

        let entry = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect("Table should be created from the remaining fields");
        let names = entry
            .arrow_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();

        assert_eq!(names, ["id"]);
    }

    #[test]
    fn given_struct_with_null_child_when_inferring_should_keep_populated_children() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let messages = [json_message(
            1,
            r#"{"id":1,"customer":{"name":"Ada","middle":null},"items":[{"sku":"a","note":null}]}"#,
        )];

        let entry = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect("Table should be created with the populated children");
        let schema = &entry.arrow_schema;
        let customer = schema
            .field_with_name("customer")
            .expect("Customer should be kept");
        let items = schema
            .field_with_name("items")
            .expect("Items should be kept");

        assert_eq!(
            customer.data_type(),
            &DataType::Struct(Fields::from(vec![Field::new("name", DataType::Utf8, true)]))
        );
        let DataType::List(item) = items.data_type() else {
            panic!("Items should stay a list, got {:?}", items.data_type());
        };
        assert_eq!(
            item.data_type(),
            &DataType::Struct(Fields::from(vec![Field::new("sku", DataType::Utf8, true)]))
        );
        assert_eq!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .len(),
            1
        );
    }

    #[test]
    fn given_nested_null_parts_when_pruning_should_report_each_dropped_path() {
        let entries = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Null, true),
            ])),
            false,
        );
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(
                "customer",
                DataType::Struct(Fields::from(vec![
                    Field::new("name", DataType::Utf8, true),
                    Field::new("middle", DataType::Null, true),
                    Field::new(
                        "address",
                        DataType::Struct(Fields::from(vec![Field::new(
                            "zip",
                            DataType::Null,
                            true,
                        )])),
                        true,
                    ),
                ])),
                true,
            ),
            Field::new_list("tags", Field::new_list_field(DataType::Null, true), true),
            Field::new_list(
                "items",
                Field::new_list_field(
                    DataType::Struct(Fields::from(vec![
                        Field::new("sku", DataType::Utf8, true),
                        Field::new("note", DataType::Null, true),
                    ])),
                    true,
                ),
                true,
            ),
            Field::new("labels", DataType::Map(Arc::new(entries), false), true),
        ]);
        let mut dropped = Vec::new();

        let kept = schema
            .fields()
            .iter()
            .filter_map(|field| without_null_children(field, field.name(), &mut dropped))
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();

        assert_eq!(kept, ["id", "customer", "items"]);
        assert_eq!(
            dropped,
            [
                "customer.middle",
                "customer.address.zip",
                "tags",
                "items[].note",
                "labels"
            ]
        );
    }

    #[test]
    fn given_only_null_fields_when_inferring_should_not_create_or_cache_table() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"note":null,"tags":[]}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Inference should fail without any typed field");

        assert!(matches!(
            error,
            Error::InferSchemaFailed { table_path, reason }
                if table_path == table && reason.contains("null or empty")
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_non_json_message_when_inferring_should_not_create_or_cache_table() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter::default();
        let mut message = json_message(7, r#"{"id":7}"#);
        message.payload = iggy_connector_sdk::Payload::Text("not JSON".to_owned());

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &[message],
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Inference should fail");

        assert!(
            matches!(error, Error::InferSchemaFailed { table_path, .. } if table_path == table)
        );
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_invalid_primary_key_when_inferring_should_not_create_or_cache_table() {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::new(
            1,
            HashMap::from([(
                table.to_string(),
                TableConfig {
                    primary_keys: Some(vec!["missing".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
        );
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":1}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Invalid primary key should prevent table creation");

        assert!(
            matches!(error, Error::InferSchemaFailed { table_path, .. } if table_path == table)
        );
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_primary_key_without_op_field_when_inferring_should_not_create_or_cache_table() {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::new(
            1,
            HashMap::from([(
                table.to_string(),
                TableConfig {
                    primary_keys: Some(vec!["id".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
        );
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":1}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Primary-key table without op should not be created");

        assert!(matches!(
            error,
            Error::Writer(WriterError::MissingOperationColumn { table_path, operation_column })
                if table_path == table && &*operation_column == "op"
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_op_field_in_primary_key_when_inferring_should_not_create_or_cache_table() {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::new(
            1,
            HashMap::from([(
                table.to_string(),
                TableConfig {
                    primary_keys: Some(vec!["id".to_owned(), "op".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
        );
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":1,"op":"u"}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("A primary key with the op column should not be created");

        assert!(matches!(
            error,
            Error::Writer(WriterError::OperationColumnInPrimaryKey { table_path, operation_column })
                if table_path == table && &*operation_column == "op"
        ));
        assert!(
            writer
                .created
                .lock()
                .expect("created tables lock should not be poisoned")
                .is_empty()
        );
        assert!(catalog.get_schema_entry(&table).is_none());
    }

    #[test]
    fn given_primary_key_with_op_field_when_inferring_should_create_table() {
        let table = TablePath::new("fluss", "orders");
        let catalog = SchemaCatalog::new(
            1,
            HashMap::from([(
                table.to_string(),
                TableConfig {
                    primary_keys: Some(vec!["id".to_owned()]),
                    ..TableConfig::default()
                },
            )]),
        );
        let writer = RecordingWriter::default();
        let messages = [json_message(1, r#"{"id":1,"op":"u"}"#)];

        let entry = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect("Primary-key table with op should be created");

        assert!(entry.table_descriptor.has_primary_key());
        assert!(entry.arrow_schema.field_with_name("op").is_ok());
    }

    #[test]
    fn given_create_failure_when_inferring_should_not_cache_table() {
        let catalog = SchemaCatalog::default();
        let table = TablePath::new("fluss", "orders");
        let writer = RecordingWriter {
            fail_create: true,
            ..RecordingWriter::default()
        };
        let messages = [json_message(1, r#"{"id":1}"#)];

        let error = run_async(catalog.infer_and_create_table(
            &table,
            &messages,
            &writer,
            &RowOperations::FromColumn("op".into()),
        ))
        .expect_err("Create failure should propagate");

        assert!(matches!(
            error,
            Error::Writer(WriterError::ConnectionNotInitialized)
        ));
        assert!(catalog.get_schema_entry(&table).is_none());
    }
}
