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
    fmt::{self},
    ops::AddAssign,
    str::FromStr,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use arrow::{
    array::{Array, RecordBatch, StringArray},
    datatypes::{DataType, Schema},
};
use fluss::{
    client::{AppendWriter, FlussConnection, FlussTable, UpsertWriter, WriteResultFuture},
    error::{Error as FlussError, FlussError as FlussApiError},
    metadata::{TableDescriptor, TablePath},
    row::ColumnarRow,
};
use iggy_connector_sdk::Error as ConnectorError;
use thiserror::Error;
use tracing::warn;

use crate::{
    ResolvedFlussSinkConfig,
    config::{ConfigError, validate_writer_config},
};

const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_REQUEST: &str = "write";
const TABLE_LOOKUP_REQUEST: &str = "table lookup";
const TABLE_CREATION_REQUEST: &str = "table creation";
/// Value of the operation column that upserts the row.
const UPSERT_OPERATION: &str = "u";
/// Value of the operation column that deletes the row.
const DELETE_OPERATION: &str = "d";

#[derive(Debug, Error)]
pub enum WriterError {
    #[error("Fluss connection is not initialized")]
    ConnectionNotInitialized,
    #[error("Failed to connect to Fluss: {source}")]
    Connect {
        #[source]
        source: Box<FlussError>,
    },
    #[error(
        "Fluss at '{bootstrap_servers}' did not finish the bootstrap within {} ms",
        timeout.as_millis()
    )]
    ConnectTimeout {
        bootstrap_servers: String,
        timeout: Duration,
    },
    #[error("Unsupported Fluss sink configuration: {0}")]
    UnsupportedConfig(#[from] ConfigError),
    #[error("Invalid Fluss writer configuration: {source}")]
    InvalidWriterConfig {
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to close Fluss connection: {source}")]
    CloseConnection {
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to get Fluss admin client: {source}")]
    GetAdminClient {
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to create Fluss table '{table_path}': {source}")]
    CreateTable {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to get Fluss table, table not found: '{table_path}'")]
    TableNotFound { table_path: TablePath },
    #[error("Failed to get Fluss table '{table_path}' because of error: {source}")]
    GetTableFailed {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to read Fluss table descriptor for '{table_path}': {source}")]
    BuildTableDescriptor {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to create appender for Fluss table '{table_path}': {source}")]
    CreateAppender {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to create writer for Fluss table '{table_path}': {source}")]
    CreateWriter {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to append Arrow batch to Fluss table '{table_path}': {source}")]
    AppendArrowBatch {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Failed to enqueue row {row} for Fluss table '{table_path}': {source}")]
    EnqueueRow {
        table_path: TablePath,
        row: usize,
        #[source]
        source: Box<FlussError>,
    },
    #[error("Fluss rejected a write to table '{table_path}': {source}")]
    WriteRejected {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error(
        "Failed to flush rows to Fluss table, data can be partially stored, append operation can duplicate data '{table_path}': {source}"
    )]
    FlushRows {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
    #[error(
        "Fluss did not answer the {operation} for table '{table_path}' within {} ms",
        timeout.as_millis()
    )]
    RequestTimeout {
        operation: &'static str,
        table_path: TablePath,
        timeout: Duration,
    },

    #[error(
        "Fluss table '{table_path}' has a primary key but no STRING `{operation_column}` column, so the sink cannot tell an upsert from a delete"
    )]
    MissingOperationColumn {
        table_path: TablePath,
        operation_column: Arc<str>,
    },

    #[error(
        "Fluss table '{table_path}' has the operation column `{operation_column}` in its primary key, so a delete would target a different row than the upsert it should remove"
    )]
    OperationColumnInPrimaryKey {
        table_path: TablePath,
        operation_column: Arc<str>,
    },

    #[error(
        "Failed to create row reader for arrow batch record for table: '{table_path}': {source}"
    )]
    CreateColumnarRow {
        table_path: TablePath,
        #[source]
        source: Box<FlussError>,
    },
}

#[derive(Clone)]
enum Writer {
    Append(Arc<AppendWriter>),
    Upsert(Arc<UpsertWriter>),
}

impl From<WriterError> for ConnectorError {
    fn from(error: WriterError) -> Self {
        let message = error.to_string();
        match error {
            WriterError::ConnectionNotInitialized
            | WriterError::Connect { .. }
            | WriterError::ConnectTimeout { .. } => Self::InitError(message),
            WriterError::UnsupportedConfig(_) | WriterError::InvalidWriterConfig { .. } => {
                Self::InvalidConfigValue(message)
            }
            WriterError::CloseConnection { .. } | WriterError::RequestTimeout { .. } => {
                Self::Connection(message)
            }
            WriterError::TableNotFound { .. }
            | WriterError::MissingOperationColumn { .. }
            | WriterError::OperationColumnInPrimaryKey { .. } => Self::SchemaMismatch(message),
            WriterError::GetAdminClient { source }
            | WriterError::CreateTable { source, .. }
            | WriterError::GetTableFailed { source, .. }
            | WriterError::BuildTableDescriptor { source, .. }
            | WriterError::CreateAppender { source, .. }
            | WriterError::CreateWriter { source, .. }
            | WriterError::AppendArrowBatch { source, .. }
            | WriterError::EnqueueRow { source, .. }
            | WriterError::WriteRejected { source, .. }
            | WriterError::FlushRows { source, .. }
            | WriterError::CreateColumnarRow { source, .. } => {
                WriterError::classify_source(&source, message)
            }
        }
    }
}

impl WriterError {
    fn append_arrow_batch(table_path: &TablePath, source: FlussError) -> Self {
        Self::AppendArrowBatch {
            table_path: table_path.clone(),
            source: Box::new(source),
        }
        .dropped_table_as_not_found()
    }

    fn enqueue_row(table_path: &TablePath, row: usize, source: FlussError) -> Self {
        Self::EnqueueRow {
            table_path: table_path.clone(),
            row,
            source: Box::new(source),
        }
        .dropped_table_as_not_found()
    }

    fn write_rejected(table_path: &TablePath, source: FlussError) -> Self {
        Self::WriteRejected {
            table_path: table_path.clone(),
            source: Box::new(source),
        }
        .dropped_table_as_not_found()
    }

    /// A cached writer skips `get_table`, so a dropped table shows up only as a failed write.
    /// Reporting it as `TableNotFound` lets the router evict its schema and its writer.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only write errors can report a dropped table, every other error passes through"
    )]
    fn dropped_table_as_not_found(self) -> Self {
        match self {
            Self::AppendArrowBatch { table_path, source }
            | Self::EnqueueRow {
                table_path, source, ..
            }
            | Self::WriteRejected { table_path, source }
                if matches!(source.api_error(), Some(FlussApiError::TableNotExist)) =>
            {
                Self::TableNotFound { table_path }
            }
            other => other,
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Fluss errors outside the listed connection and configuration kinds are storage failures"
    )]
    fn classify_source(source: &FlussError, message: String) -> ConnectorError {
        match source {
            FlussError::RowConvertError { .. } | FlussError::ArrowError { .. } => {
                ConnectorError::SchemaMismatch(message)
            }
            FlussError::JsonSerdeError { .. } => ConnectorError::InvalidRecordValue(message),
            FlussError::IllegalArgument { .. }
            | FlussError::IoUnsupported { .. }
            | FlussError::UnsupportedOperation { .. }
            | FlussError::UnsupportedVersion { .. }
            | FlussError::InvalidServerType { .. } => ConnectorError::InvalidConfigValue(message),
            FlussError::RpcError { .. } | FlussError::IoUnexpectedError { .. } => {
                ConnectorError::Connection(message)
            }
            FlussError::FlussAPIError { .. } => match source.api_error() {
                Some(
                    FlussApiError::TableNotExist
                    | FlussApiError::SchemaNotExist
                    | FlussApiError::InvalidTableException
                    | FlussApiError::NonPrimaryKeyTableException
                    | FlussApiError::InvalidColumnProjection
                    | FlussApiError::InvalidTargetColumn
                    | FlussApiError::TableNotPartitionedException
                    | FlussApiError::PartitionSpecInvalidException
                    | FlussApiError::InvalidAlterTableException,
                ) => ConnectorError::SchemaMismatch(message),
                Some(
                    FlussApiError::CorruptMessage
                    | FlussApiError::RecordTooLargeException
                    | FlussApiError::CorruptRecordException
                    | FlussApiError::InvalidTimestampException,
                ) => ConnectorError::InvalidRecordValue(message),
                Some(
                    FlussApiError::UnsupportedVersion
                    | FlussApiError::DatabaseNotExist
                    | FlussApiError::InvalidDatabaseException
                    | FlussApiError::InvalidReplicationFactor
                    | FlussApiError::InvalidRequiredAcks
                    | FlussApiError::InvalidConfigException
                    | FlussApiError::LakeStorageNotConfiguredException
                    | FlussApiError::AuthenticateException
                    | FlussApiError::SecurityDisabledException
                    | FlussApiError::AuthorizationException
                    | FlussApiError::DeletionDisabledException,
                ) => ConnectorError::InvalidConfigValue(message),
                _ => ConnectorError::CannotStoreData(message),
            },
            _ => ConnectorError::CannotStoreData(message),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp {
    Upsert,
    Delete,
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("op must be \"u\" or \"d\"")]
pub struct UnknownRowOp;

impl FromStr for RowOp {
    type Err = UnknownRowOp;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            UPSERT_OPERATION => Ok(Self::Upsert),
            DELETE_OPERATION => Ok(Self::Delete),
            _ => Err(UnknownRowOp),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowOperations {
    UpsertAll,
    /// Reads upsert or delete per row from the named `STRING` column.
    FromColumn(Arc<str>),
}

impl RowOperations {
    /// A primary-key table needs the operation column as a `STRING` outside the key. With the
    /// column in the key, a delete of `(id, "d")` would leave the row stored as `(id, "u")`.
    pub fn ensure_supported(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        schema: &Schema,
    ) -> Result<(), WriterError> {
        let Self::FromColumn(column) = self else {
            return Ok(());
        };
        let Some(primary_key) = table_descriptor.schema().primary_key() else {
            return Ok(());
        };
        if primary_key
            .column_names()
            .iter()
            .any(|name| name.as_str() == &**column)
        {
            return Err(WriterError::OperationColumnInPrimaryKey {
                table_path: table_path.clone(),
                operation_column: Arc::clone(column),
            });
        }
        if !schema
            .field_with_name(column)
            .is_ok_and(|field| field.data_type() == &DataType::Utf8)
        {
            return Err(WriterError::MissingOperationColumn {
                table_path: table_path.clone(),
                operation_column: Arc::clone(column),
            });
        }
        Ok(())
    }

    fn operation_column(
        &self,
        table_path: &TablePath,
        batch: &RecordBatch,
    ) -> Result<Option<StringArray>, WriterError> {
        match self {
            Self::UpsertAll => Ok(None),
            Self::FromColumn(column) => batch
                .column_by_name(column)
                .and_then(|values| values.as_any().downcast_ref::<StringArray>())
                .cloned()
                .map(Some)
                .ok_or_else(|| WriterError::MissingOperationColumn {
                    table_path: table_path.clone(),
                    operation_column: Arc::clone(column),
                }),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Stat {
    pub errors: u64,
    pub written: u64,
}

impl Stat {
    pub const fn from_written(written: u64) -> Self {
        Self { errors: 0, written }
    }
}

impl AddAssign for Stat {
    fn add_assign(&mut self, other: Self) {
        self.errors += other.errors;
        self.written += other.written;
    }
}

pub trait TableWriter: Sync {
    /// Returns the rows that Fluss acknowledged as written and the rows skipped for an unknown
    /// `op` as errors. Any failed row fails the call, and rows enqueued before the failure can
    /// still be stored. Log tables ignore `row_operations`.
    fn write_to_table(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        batch: RecordBatch,
        row_operations: RowOperations,
    ) -> impl Future<Output = Result<Stat, WriterError>> + Send;

    fn create_table_if_not_exists(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
    ) -> impl Future<Output = Result<(), WriterError>> + Send;

    fn get_table_descriptor(
        &self,
        table_path: &TablePath,
    ) -> impl Future<Output = Result<TableDescriptor, WriterError>> + Send;

    fn evict_writer(&self, table_path: &TablePath);
}

struct TableWriterCache<W = Writer> {
    cache: Mutex<HashMap<TablePath, W>>,
}

impl<W> Default for TableWriterCache<W> {
    fn default() -> Self {
        Self {
            cache: Mutex::default(),
        }
    }
}

impl<W: Clone> TableWriterCache<W> {
    fn get(&self, table: &TablePath) -> Option<W> {
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(table)
            .cloned()
    }

    fn store(&self, table: &TablePath, entry: W) {
        let _: Option<_> = self
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(table.to_owned(), entry);
    }

    fn evict(&self, table: &TablePath) {
        let _: Option<_> = self
            .cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(table);
    }
}

pub struct FlussWriter {
    connector_id: u32,
    connection: Option<FlussConnection>,
    config: ResolvedFlussSinkConfig,
    cache: TableWriterCache,
}

impl fmt::Debug for FlussWriter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FlussWriter")
            .finish_non_exhaustive()
    }
}

impl FlussWriter {
    pub fn new(connector_id: u32, config: ResolvedFlussSinkConfig) -> Self {
        Self {
            connector_id,
            config,
            connection: None,
            cache: TableWriterCache::default(),
        }
    }

    pub async fn connect(&mut self) -> Result<(), WriterError> {
        validate_writer_config(&self.config.fluss)?;
        let config = self.config.fluss.clone();
        let timeout = self.config.request_timeout;
        let connection = with_deadline(
            timeout,
            async {
                FlussConnection::new(config)
                    .await
                    .map_err(|source| WriterError::Connect {
                        source: Box::new(source),
                    })
            },
            || WriterError::ConnectTimeout {
                bootstrap_servers: self.config.fluss.bootstrap_servers.clone(),
                timeout,
            },
        )
        .await?;
        let _: Arc<_> = connection.get_or_create_writer_client().map_err(|source| {
            WriterError::InvalidWriterConfig {
                source: Box::new(source),
            }
        })?;
        self.connection = Some(connection);
        Ok(())
    }

    pub async fn close(&mut self) -> Result<(), WriterError> {
        let connection = self
            .connection
            .take()
            .ok_or(WriterError::ConnectionNotInitialized)?;

        connection
            .close(CLOSE_TIMEOUT)
            .await
            .map_err(|source| WriterError::CloseConnection {
                source: Box::new(source),
            })
    }

    async fn append_record_batch(
        &self,
        table_path: &TablePath,
        batch: RecordBatch,
    ) -> Result<u64, WriterError> {
        let rows = batch.num_rows() as u64;
        let writer = self.create_append_writer(table_path).await?;
        let pending = writer
            .append_arrow_batch(batch)
            .map_err(|source| WriterError::append_arrow_batch(table_path, source))?;
        self.within_request_timeout(WRITE_REQUEST, table_path, async {
            self.flush_appender(&writer, table_path).await?;
            pending
                .await
                .map_err(|source| WriterError::write_rejected(table_path, source))
        })
        .await?;
        Ok(rows)
    }

    async fn append_record_batch_as_rows(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        batch: RecordBatch,
    ) -> Result<u64, WriterError> {
        let writer = self.create_append_writer(table_path).await?;
        let (rows, mut row) = to_columnar_row(table_path, table_descriptor, batch)?;
        let mut pending = Vec::with_capacity(rows);
        let mut enqueue_error = None;
        for i in 0..rows {
            row.set_row_id(i);
            match writer.append(&row) {
                Ok(future) => pending.push(future),
                Err(source) => {
                    enqueue_error = Some(WriterError::enqueue_row(table_path, i, source));
                    break;
                }
            }
        }
        self.within_request_timeout(WRITE_REQUEST, table_path, async {
            self.flush_appender(&writer, table_path).await?;
            finish_rows(table_path, pending, enqueue_error).await
        })
        .await
    }

    async fn upsert_or_delete_arrow_batch_as_rows(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        batch: RecordBatch,
        row_operations: RowOperations,
    ) -> Result<Stat, WriterError> {
        row_operations.ensure_supported(table_path, table_descriptor, &batch.schema())?;
        let operations_column = row_operations.operation_column(table_path, &batch)?;

        let writer = self.create_upsert_writer(table_path).await?;
        let (rows, mut row) = to_columnar_row(table_path, table_descriptor, batch)?;
        let mut pending = Vec::with_capacity(rows);
        let mut enqueue_error = None;
        let mut skipped_rows = 0usize;
        let mut first_skipped = None;
        for i in 0..rows {
            row.set_row_id(i);
            let row_op = match &operations_column {
                None => RowOp::Upsert,
                Some(column) => {
                    let value = column.is_valid(i).then(|| column.value(i));
                    if let Some(Ok(row_op)) = value.map(str::parse::<RowOp>) {
                        row_op
                    } else {
                        skipped_rows += 1;
                        if first_skipped.is_none() {
                            first_skipped = Some((i, value.map(str::to_owned)));
                        }
                        continue;
                    }
                }
            };
            let enqueued = match row_op {
                RowOp::Upsert => writer.upsert(&row),
                RowOp::Delete => writer.delete(&row),
            };
            match enqueued {
                Ok(future) => pending.push(future),
                Err(source) => {
                    enqueue_error = Some(WriterError::enqueue_row(table_path, i, source));
                    break;
                }
            }
        }
        if let Some((skipped_row, value)) = first_skipped {
            warn!(
                "Fluss sink ID {}: Skipped {skipped_rows} rows for table '{table_path}' because the operation column is not \"u\" or \"d\". First skipped row {skipped_row} has {}",
                self.connector_id,
                value.map_or_else(|| "null".to_owned(), |value| format!("{value:?}"))
            );
        }
        let written = self
            .within_request_timeout(WRITE_REQUEST, table_path, async {
                self.flush_upserter(&writer, table_path).await?;
                finish_rows(table_path, pending, enqueue_error).await
            })
            .await?;
        Ok(Stat {
            errors: skipped_rows as u64,
            written,
        })
    }

    async fn get_table(&self, table_path: &TablePath) -> Result<FlussTable<'_>, WriterError> {
        self.within_request_timeout(
            TABLE_LOOKUP_REQUEST,
            table_path,
            self.fetch_table(table_path),
        )
        .await
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only a missing table needs its own error, every other Fluss error fails the lookup"
    )]
    async fn fetch_table(&self, table_path: &TablePath) -> Result<FlussTable<'_>, WriterError> {
        let connection = self.get_connection()?;

        // The fluss get table API at the moment, doesn't return a specific error for table not
        // found, so we need to check if the table exists first.
        let table_id = connection
            .get_metadata()
            .fetch_table_id(table_path)
            .await
            .map_err(|source| WriterError::GetTableFailed {
                table_path: table_path.clone(),
                source: Box::new(source),
            })?;

        if table_id.is_none() {
            return Err(WriterError::TableNotFound {
                table_path: table_path.clone(),
            });
        }

        connection
            .get_table(table_path)
            .await
            .map_err(|source| match source {
                FlussError::FlussAPIError { api_error }
                    if api_error.code == fluss::rpc::FlussError::TableNotExist.code() =>
                {
                    WriterError::TableNotFound {
                        table_path: table_path.clone(),
                    }
                }
                _ => WriterError::GetTableFailed {
                    table_path: table_path.clone(),
                    source: Box::new(source),
                },
            })
    }

    fn get_connection(&self) -> Result<&FlussConnection, WriterError> {
        self.connection
            .as_ref()
            .ok_or(WriterError::ConnectionNotInitialized)
    }

    async fn create_append_writer(
        &self,
        table_path: &TablePath,
    ) -> Result<Arc<AppendWriter>, WriterError> {
        match self.cache.get(table_path) {
            Some(Writer::Append(writer)) => return Ok(writer),
            Some(Writer::Upsert(_)) => warn!(
                "Fluss sink ID {}: Cached writer for table '{table_path}' is an upsert writer, rebuilding it as an append writer",
                self.connector_id
            ),
            None => {}
        }

        let table = self.get_table(table_path).await?;
        let writer = table
            .new_append()
            .map_err(|source| WriterError::CreateAppender {
                table_path: table_path.clone(),
                source: Box::new(source),
            })?
            .create_writer()
            .map_err(|source| WriterError::CreateWriter {
                table_path: table_path.clone(),
                source: Box::new(source),
            })?;

        let writer = Arc::new(writer);
        self.cache
            .store(table_path, Writer::Append(Arc::clone(&writer)));
        Ok(writer)
    }

    async fn create_upsert_writer(
        &self,
        table_path: &TablePath,
    ) -> Result<Arc<UpsertWriter>, WriterError> {
        match self.cache.get(table_path) {
            Some(Writer::Upsert(writer)) => return Ok(writer),
            Some(Writer::Append(_)) => warn!(
                "Fluss sink ID {}: Cached writer for table '{table_path}' is an append writer, rebuilding it as an upsert writer",
                self.connector_id
            ),
            None => {}
        }

        let table = self.get_table(table_path).await?;
        let writer = table
            .new_upsert()
            .map_err(|source| WriterError::CreateWriter {
                table_path: table_path.clone(),
                source: Box::new(source),
            })?
            .create_writer()
            .map_err(|source| WriterError::CreateWriter {
                table_path: table_path.clone(),
                source: Box::new(source),
            })?;

        let writer = Arc::new(writer);
        self.cache
            .store(table_path, Writer::Upsert(Arc::clone(&writer)));
        Ok(writer)
    }

    async fn within_request_timeout<T>(
        &self,
        operation: &'static str,
        table_path: &TablePath,
        request: impl Future<Output = Result<T, WriterError>>,
    ) -> Result<T, WriterError> {
        with_request_timeout(self.config.request_timeout, operation, table_path, request).await
    }

    async fn flush_appender(
        &self,
        writer: &AppendWriter,
        table_path: &TablePath,
    ) -> Result<(), WriterError> {
        writer
            .flush()
            .await
            .map_err(|source| WriterError::FlushRows {
                table_path: table_path.clone(),
                source: Box::new(source),
            })
    }

    async fn flush_upserter(
        &self,
        writer: &UpsertWriter,
        table_path: &TablePath,
    ) -> Result<(), WriterError> {
        writer
            .flush()
            .await
            .map_err(|source| WriterError::FlushRows {
                table_path: table_path.clone(),
                source: Box::new(source),
            })
    }
}

impl TableWriter for FlussWriter {
    async fn create_table_if_not_exists(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
    ) -> Result<(), WriterError> {
        let admin =
            self.get_connection()?
                .get_admin()
                .map_err(|source| WriterError::GetAdminClient {
                    source: Box::new(source),
                })?;
        self.within_request_timeout(TABLE_CREATION_REQUEST, table_path, async {
            admin
                .create_table(table_path, table_descriptor, true)
                .await
                .map_err(|source| WriterError::CreateTable {
                    table_path: table_path.clone(),
                    source: Box::new(source),
                })
        })
        .await
    }

    async fn write_to_table(
        &self,
        table_path: &TablePath,
        table_descriptor: &TableDescriptor,
        batch: RecordBatch,
        row_operations: RowOperations,
    ) -> Result<Stat, WriterError> {
        if table_descriptor.has_primary_key() {
            self.upsert_or_delete_arrow_batch_as_rows(
                table_path,
                table_descriptor,
                batch,
                row_operations,
            )
            .await
        } else if table_descriptor.is_partitioned() {
            // fallback to rows if table is partitioned
            self.append_record_batch_as_rows(table_path, table_descriptor, batch)
                .await
                .map(Stat::from_written)
        } else {
            self.append_record_batch(table_path, batch)
                .await
                .map(Stat::from_written)
        }
    }

    async fn get_table_descriptor(
        &self,
        table_path: &TablePath,
    ) -> Result<TableDescriptor, WriterError> {
        self.get_table(table_path)
            .await?
            .get_table_info()
            .to_table_descriptor()
            .map_err(|source| WriterError::BuildTableDescriptor {
                table_path: table_path.clone(),
                source: Box::new(source),
            })
    }

    fn evict_writer(&self, table_path: &TablePath) {
        self.cache.evict(table_path);
    }
}

async fn with_request_timeout<T>(
    timeout: Duration,
    operation: &'static str,
    table_path: &TablePath,
    request: impl Future<Output = Result<T, WriterError>>,
) -> Result<T, WriterError> {
    with_deadline(timeout, request, || WriterError::RequestTimeout {
        operation,
        table_path: table_path.clone(),
        timeout,
    })
    .await
}

/// fluss-rs bounds only the TCP connect. A server that accepts the connection and never answers
/// would otherwise block `open` or `consume` forever, with no error and no log line.
async fn with_deadline<T>(
    timeout: Duration,
    request: impl Future<Output = Result<T, WriterError>>,
    timed_out: impl FnOnce() -> WriterError,
) -> Result<T, WriterError> {
    tokio::time::timeout(timeout, request)
        .await
        .unwrap_or_else(|_| Err(timed_out()))
}

async fn await_acknowledgements(
    table_path: &TablePath,
    pending: Vec<WriteResultFuture>,
) -> Result<u64, WriterError> {
    let rows = pending.len() as u64;
    for future in pending {
        future
            .await
            .map_err(|source| WriterError::write_rejected(table_path, source))?;
    }
    Ok(rows)
}

/// Rows enqueued before a failed row still finish before the call fails, so that a retry
/// starts from a settled table.
async fn finish_rows(
    table_path: &TablePath,
    pending: Vec<WriteResultFuture>,
    enqueue_error: Option<WriterError>,
) -> Result<u64, WriterError> {
    let acknowledged = await_acknowledgements(table_path, pending).await;
    enqueue_error.map_or(acknowledged, Err)
}

fn to_columnar_row(
    table: &TablePath,
    table_descriptor: &TableDescriptor,
    batch: RecordBatch,
) -> Result<(usize, ColumnarRow), WriterError> {
    let row_type = table_descriptor.schema().row_type().clone();
    let rows = batch.num_rows();
    let row = ColumnarRow::new(Arc::new(batch), Arc::new(row_type), 0, None).map_err(|source| {
        WriterError::CreateColumnarRow {
            table_path: table.clone(),
            source: Box::new(source),
        }
    })?;
    Ok((rows, row))
}

#[cfg(test)]
mod tests {
    use std::{future, sync::Arc, time::Duration};

    use arrow::{
        array::{ArrayRef, Int32Array, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use fluss::{
        error::Error as FlussError,
        metadata::{Column, DataTypes, TableDescriptor, TablePath},
    };
    use iggy_connector_sdk::Error as ConnectorError;
    use tokio::net::TcpListener;

    use super::{
        FlussWriter, RowOp, RowOperations, Stat, TableWriterCache, UnknownRowOp, WRITE_REQUEST,
        WriterError, to_columnar_row, with_request_timeout,
    };
    use crate::{
        ResolvedFlussSinkConfig,
        config::{ConfigError, FlussSinkConfig},
    };

    type ErrorConstructor = fn(String) -> ConnectorError;

    #[tokio::test]
    async fn given_unsupported_acks_when_connecting_should_fail_before_contacting_fluss() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            bootstrap_servers: Some("unreachable.invalid:9123".to_owned()),
            writer_acks: Some("2".to_owned()),
            writer_enable_idempotence: Some(false),
            ..FlussSinkConfig::default()
        });
        let mut writer = FlussWriter::new(1, config);

        let error = writer
            .connect()
            .await
            .expect_err("Unsupported acks should fail the connect");

        assert!(matches!(
            &error,
            WriterError::UnsupportedConfig(ConfigError::UnsupportedWriterAcks { acks })
                if acks == "2"
        ));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InvalidConfigValue(_)
        ));
    }

    #[tokio::test]
    async fn given_coordinator_that_never_answers_when_connecting_should_time_out() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Test listener should bind");
        let address = listener
            .local_addr()
            .expect("Test listener should have an address");
        // Accepts every connection and keeps it open without ever replying.
        let silent_coordinator = tokio::spawn(async move {
            #[expect(
                clippy::collection_is_never_read,
                reason = "Holding the streams keeps the connections open without replying"
            )]
            let mut connections = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                connections.push(stream);
            }
        });
        let mut config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            bootstrap_servers: Some(address.to_string()),
            ..FlussSinkConfig::default()
        });
        config.request_timeout = Duration::from_millis(200);
        let mut writer = FlussWriter::new(1, config);

        let error = writer
            .connect()
            .await
            .expect_err("A silent coordinator should fail the connect");
        silent_coordinator.abort();

        assert!(matches!(
            &error,
            WriterError::ConnectTimeout { bootstrap_servers, timeout }
                if *bootstrap_servers == address.to_string()
                    && *timeout == Duration::from_millis(200)
        ));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InitError(_)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn given_unanswered_request_when_timeout_elapses_should_return_connection_error() {
        let table = TablePath::new("fluss", "orders");

        let error = with_request_timeout(
            Duration::from_millis(100),
            WRITE_REQUEST,
            &table,
            future::pending::<Result<(), WriterError>>(),
        )
        .await
        .expect_err("An unanswered request should time out");

        assert!(matches!(
            &error,
            WriterError::RequestTimeout { operation, timeout, .. }
                if *operation == WRITE_REQUEST && *timeout == Duration::from_millis(100)
        ));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::Connection(_)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn given_answered_request_when_within_timeout_should_return_its_result() {
        let table = TablePath::new("fluss", "orders");

        let rows = with_request_timeout(Duration::from_millis(100), WRITE_REQUEST, &table, async {
            Ok::<_, WriterError>(7)
        })
        .await
        .expect("An answered request should keep its result");

        assert_eq!(rows, 7);
    }

    fn string_table_descriptor() -> TableDescriptor {
        let schema = fluss::metadata::Schema::builder()
            .with_columns(vec![Column::new("id", DataTypes::string())])
            .build()
            .expect("Fluss schema should build");
        TableDescriptor::builder()
            .schema(schema)
            .build()
            .expect("Table descriptor should build")
    }

    #[test]
    fn given_matching_batch_when_creating_columnar_row_should_preserve_rows() {
        let table = TablePath::new("fluss", "orders");
        let descriptor = string_table_descriptor();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["first", "second"]))],
        )
        .expect("Record batch should build");

        let (rows, row) = to_columnar_row(&table, &descriptor, batch)
            .expect("Matching batch should create a columnar row");

        assert_eq!(rows, 2);
        assert_eq!(row.get_row_id(), 0);
        assert_eq!(
            row.get_record_batch()
                .expect("Batch should be available")
                .num_rows(),
            2
        );
    }

    #[test]
    fn given_mismatched_batch_when_creating_columnar_row_should_return_table_context() {
        let table = TablePath::new("fluss", "orders");
        let descriptor = string_table_descriptor();
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));

        let error =
            to_columnar_row(&table, &descriptor, batch).expect_err("Mismatched batch should fail");

        assert!(
            matches!(error, WriterError::CreateColumnarRow { table_path, .. } if table_path == table)
        );
    }

    #[test]
    fn given_missing_connection_when_converting_should_return_init_error() {
        let error: ConnectorError = WriterError::ConnectionNotInitialized.into();

        assert_eq!(
            error,
            ConnectorError::InitError("Fluss connection is not initialized".to_string())
        );
    }

    #[test]
    fn given_arrow_append_failure_when_converting_should_return_cannot_store_data() {
        let error: ConnectorError = WriterError::AppendArrowBatch {
            table_path: TablePath::new("fluss", "iggy_messages"),
            source: Box::new(FlussError::WriterClosed {
                message: "writer closed".to_string(),
            }),
        }
        .into();

        assert!(matches!(
            error,
            ConnectorError::CannotStoreData(message)
                if message.contains("fluss.iggy_messages") && message.contains("writer closed")
        ));
    }
    #[test]
    fn given_permanent_schema_failure_when_converting_should_return_schema_mismatch() {
        for source in [
            FlussError::invalid_table("invalid primary key"),
            FlussError::invalid_partition("invalid partition columns"),
            FlussError::RowConvertError {
                message: "column type mismatch".into(),
            },
            FlussError::from(arrow::error::ArrowError::SchemaError(
                "incompatible fields".into(),
            )),
        ] {
            let error = WriterError::AppendArrowBatch {
                table_path: TablePath::new("fluss", "orders"),
                source: Box::new(source),
            };
            let expected = ConnectorError::SchemaMismatch(error.to_string());
            assert_eq!(ConnectorError::from(error), expected);
        }
    }

    #[test]
    fn given_transient_failure_when_converting_should_return_cannot_store_data() {
        for source in [
            FlussError::leader_not_available("leader election"),
            FlussError::BufferExhausted {
                message: "buffer full".into(),
            },
        ] {
            let error = WriterError::FlushRows {
                table_path: TablePath::new("fluss", "orders"),
                source: Box::new(source),
            };
            assert!(matches!(
                ConnectorError::from(error),
                ConnectorError::CannotStoreData(_)
            ));
        }
    }

    #[test]
    fn given_invalid_api_request_when_converting_should_classify_record_and_config_errors() {
        let cases: [(fluss::error::FlussError, ErrorConstructor); 4] = [
            (
                fluss::error::FlussError::CorruptMessage,
                ConnectorError::InvalidRecordValue,
            ),
            (
                fluss::error::FlussError::RecordTooLargeException,
                ConnectorError::InvalidRecordValue,
            ),
            (
                fluss::error::FlussError::InvalidConfigException,
                ConnectorError::InvalidConfigValue,
            ),
            (
                fluss::error::FlussError::AuthorizationException,
                ConnectorError::InvalidConfigValue,
            ),
        ];
        for (kind, expected) in cases {
            let error = WriterError::FlushRows {
                table_path: TablePath::new("fluss", "orders"),
                source: Box::new(FlussError::from(fluss::error::ApiError {
                    code: kind.code(),
                    message: "rejected request".into(),
                })),
            };
            let expected = expected(error.to_string());
            assert_eq!(ConnectorError::from(error), expected);
        }
    }

    fn table_not_exist() -> FlussError {
        FlussError::from(fluss::error::ApiError {
            code: fluss::error::FlussError::TableNotExist.code(),
            message: "Table fluss.orders (table_id=7) no longer exists.".into(),
        })
    }

    #[test]
    fn given_dropped_table_when_a_write_fails_should_report_table_not_found() {
        let table = orders_table();
        for error in [
            WriterError::append_arrow_batch(&table, table_not_exist()),
            WriterError::enqueue_row(&table, 3, table_not_exist()),
            WriterError::write_rejected(&table, table_not_exist()),
        ] {
            assert!(
                matches!(&error, WriterError::TableNotFound { table_path } if *table_path == table),
                "{error}"
            );
        }
    }

    #[test]
    fn given_other_failure_when_a_write_fails_should_keep_the_write_error() {
        let table = orders_table();
        let enqueue = WriterError::enqueue_row(&table, 3, FlussError::leader_not_available("x"));
        let rejected = WriterError::write_rejected(&table, FlussError::leader_not_available("x"));

        assert!(matches!(enqueue, WriterError::EnqueueRow { row: 3, .. }));
        assert!(matches!(rejected, WriterError::WriteRejected { .. }));
    }

    type TestCache = TableWriterCache<Arc<String>>;

    fn orders_table() -> TablePath {
        TablePath::new("fluss", "orders")
    }

    fn users_table() -> TablePath {
        TablePath::new("fluss", "users")
    }

    #[test]
    fn given_empty_cache_when_getting_should_return_none() {
        let cache = TestCache::default();

        assert!(cache.get(&orders_table()).is_none());
    }

    #[test]
    fn given_stored_writer_when_getting_should_share_the_same_allocation() {
        let cache = TestCache::default();
        let writer = Arc::new("orders writer".to_owned());
        cache.store(&orders_table(), Arc::clone(&writer));

        let cached = cache.get(&orders_table()).expect("writer should be cached");

        assert!(Arc::ptr_eq(&cached, &writer));
        assert!(cache.get(&users_table()).is_none());
    }

    #[test]
    fn given_stored_writer_when_storing_again_should_replace_it() {
        let cache = TestCache::default();
        cache.store(&orders_table(), Arc::new("old writer".to_owned()));
        let replacement = Arc::new("new writer".to_owned());

        cache.store(&orders_table(), Arc::clone(&replacement));

        let cached = cache.get(&orders_table()).expect("writer should be cached");
        assert!(Arc::ptr_eq(&cached, &replacement));
    }

    #[test]
    fn given_two_stored_writers_when_evicting_one_should_keep_the_other() {
        let cache = TestCache::default();
        cache.store(&orders_table(), Arc::new("orders writer".to_owned()));
        cache.store(&users_table(), Arc::new("users writer".to_owned()));

        cache.evict(&orders_table());

        assert!(cache.get(&orders_table()).is_none());
        assert!(cache.get(&users_table()).is_some());
    }

    #[test]
    fn given_missing_table_when_evicting_should_keep_cached_writers() {
        let cache = TestCache::default();
        cache.store(&users_table(), Arc::new("users writer".to_owned()));

        cache.evict(&orders_table());

        assert!(cache.get(&users_table()).is_some());
    }

    fn single_column_batch(name: &str, column: ArrayRef) -> RecordBatch {
        let schema = Schema::new(vec![Field::new(name, column.data_type().clone(), true)]);
        RecordBatch::try_new(Arc::new(schema), vec![column]).expect("batch should build")
    }

    #[test]
    fn given_two_stats_when_adding_should_sum_errors_and_written() {
        let mut stat = Stat::from_written(3);

        stat += Stat {
            errors: 2,
            written: 1,
        };

        assert_eq!(
            stat,
            Stat {
                errors: 2,
                written: 4,
            }
        );
    }

    #[test]
    fn given_op_value_when_parsing_should_accept_only_u_and_d() {
        assert_eq!("u".parse::<RowOp>(), Ok(RowOp::Upsert));
        assert_eq!("d".parse::<RowOp>(), Ok(RowOp::Delete));
        for value in ["", "U", "x", "upsert", "delete"] {
            assert_eq!(value.parse::<RowOp>(), Err(UnknownRowOp));
        }
    }

    fn keyed_descriptor(primary_key: &[&str]) -> TableDescriptor {
        let mut builder = fluss::metadata::Schema::builder().with_columns(vec![
            Column::new("id", DataTypes::string().as_non_nullable()),
            Column::new("change", DataTypes::string()),
        ]);
        if !primary_key.is_empty() {
            builder = builder
                .primary_key(primary_key.iter().map(|&name| name.to_owned()))
                .expect("Primary key should be valid");
        }
        TableDescriptor::builder()
            .schema(builder.build().expect("Fluss schema should build"))
            .build()
            .expect("Table descriptor should build")
    }

    #[test]
    fn given_primary_key_table_when_checking_from_column_should_require_string_operation_field() {
        let schema = |data_type| Schema::new(vec![Field::new("change", data_type, true)]);
        let table = orders_table();
        let descriptor = keyed_descriptor(&["id"]);
        let from_column = RowOperations::FromColumn("change".into());

        assert!(
            from_column
                .ensure_supported(&table, &descriptor, &schema(DataType::Utf8))
                .is_ok()
        );
        for unsupported in [schema(DataType::Int32), Schema::empty()] {
            assert!(matches!(
                from_column.ensure_supported(&table, &descriptor, &unsupported),
                Err(WriterError::MissingOperationColumn { operation_column, .. })
                    if &*operation_column == "change"
            ));
        }
    }

    #[test]
    fn given_operation_column_in_primary_key_when_checking_should_return_schema_mismatch() {
        let schema = Schema::new(vec![Field::new("change", DataType::Utf8, false)]);
        let descriptor = keyed_descriptor(&["id", "change"]);

        let error = RowOperations::FromColumn("change".into())
            .ensure_supported(&orders_table(), &descriptor, &schema)
            .expect_err("The operation column should not be part of the primary key");

        assert!(matches!(
            &error,
            WriterError::OperationColumnInPrimaryKey { operation_column, .. }
                if &**operation_column == "change"
        ));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::SchemaMismatch(_)
        ));
    }

    #[test]
    fn given_log_table_or_upsert_all_when_checking_should_accept_any_schema() {
        let table = orders_table();

        assert!(
            RowOperations::FromColumn("change".into())
                .ensure_supported(&table, &keyed_descriptor(&[]), &Schema::empty())
                .is_ok()
        );
        assert!(
            RowOperations::UpsertAll
                .ensure_supported(
                    &table,
                    &keyed_descriptor(&["id", "change"]),
                    &Schema::empty()
                )
                .is_ok()
        );
    }

    #[test]
    fn given_op_column_when_upserting_all_should_ignore_it() {
        let batch = single_column_batch("op", Arc::new(StringArray::from(vec!["d"])));

        let column = RowOperations::UpsertAll
            .operation_column(&orders_table(), &batch)
            .expect("upsert all should not need an op column");

        assert!(column.is_none());
    }

    #[test]
    fn given_string_op_column_when_reading_from_column_should_return_it() {
        let batch = single_column_batch("op", Arc::new(StringArray::from(vec!["u", "d"])));

        let column = RowOperations::FromColumn("op".into())
            .operation_column(&orders_table(), &batch)
            .expect("op column should be found")
            .expect("op column should be returned");

        assert_eq!(column.value(1), "d");
    }

    #[test]
    fn given_missing_or_non_string_op_column_when_reading_from_column_should_return_schema_mismatch()
     {
        for batch in [
            single_column_batch("id", Arc::new(StringArray::from(vec!["1"]))),
            single_column_batch("op", Arc::new(Int32Array::from(vec![1]))),
        ] {
            let error = RowOperations::FromColumn("op".into())
                .operation_column(&orders_table(), &batch)
                .expect_err("op column should be required");

            assert!(matches!(error, WriterError::MissingOperationColumn { .. }));
            assert!(matches!(
                ConnectorError::from(error),
                ConnectorError::SchemaMismatch(_)
            ));
        }
    }
}
