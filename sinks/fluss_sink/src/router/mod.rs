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

mod multi_table;
mod static_table;

use arrow::datatypes::DataType;
use fluss::metadata::TablePath;
use iggy_connector_sdk::Error as ConnectorError;
use thiserror::Error;

use crate::{ResolvedFlussSinkConfig, schema_catalog, writer};

pub use multi_table::MultiTableRouter;
pub use static_table::StaticTableRouter;

#[derive(Debug)]
pub enum Router {
    StaticTable(StaticTableRouter),
    MultiTable(MultiTableRouter),
}

impl Router {
    pub fn from_config(connector_id: u32, config: &ResolvedFlussSinkConfig) -> Self {
        if config.dynamic_routing {
            Self::MultiTable(MultiTableRouter::new(connector_id, config))
        } else {
            Self::StaticTable(StaticTableRouter::new(connector_id, config))
        }
    }

    /// Checks the routing settings that need no connection, so `open` can fail before it
    /// reaches Fluss.
    pub fn validate(&self) -> Result<(), Error> {
        match self {
            Self::StaticTable(_) => Ok(()),
            Self::MultiTable(router) => router.validate(),
        }
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("Failed to init router because: [{reason}]")]
    Init { reason: String },
    #[error(transparent)]
    WriterError(writer::WriterError),
    #[error(transparent)]
    SchemaCatalog(schema_catalog::Error),
    #[error("Failed to extract string value for [{key}] for message: [{id}] because: [{reason}]")]
    ExtractStringField {
        id: u128,
        key: String,
        reason: String,
    },
    #[error("Failed to create table path: [{reason}]")]
    FailedToExtractTablePath { reason: String },
    #[error("Failed to create record batch: [{reason}]")]
    FailedToCreateRecordBatch { reason: String },
    #[error("Failed to add record to record batch: [{reason}]")]
    FailedToAddToRecordBatch { reason: String },
    #[error("Failed to resolve schema for table [{table_path}]: [{reason}]")]
    FailedToResolveSchema {
        table_path: TablePath,
        reason: String,
    },
    #[error(
        "Message [{id}]: primary key column [{column}] of type {data_type} cannot hold {value} exactly"
    )]
    LossyPrimaryKey {
        id: u128,
        column: String,
        data_type: DataType,
        value: String,
    },
    #[error(
        "Message [{id}]: value of column [{column}] of type {data_type} {problem}, the column does not allow nulls"
    )]
    MalformedBinary {
        id: u128,
        column: String,
        data_type: DataType,
        problem: BinaryProblem,
    },
    #[error(
        "Primary key table [{table_path}] does not exist yet and no message of the batch upserts a row to create it from"
    )]
    NoUpsertToCreateTable { table_path: TablePath },
    #[error("Table [{table_path}] is in a database that allowed_databases does not list")]
    DatabaseNotAllowed { table_path: TablePath },
    #[error(
        "Table [{table_path}] is refused because the sink already routes to max_tables = {max_tables} tables"
    )]
    TableLimitReached {
        table_path: TablePath,
        max_tables: usize,
    },
    #[error(
        "dynamic_route_field and operation_column are both \"{field}\", the route field cannot also select upsert or delete per row"
    )]
    RouteFieldIsOperationColumn { field: String },
    #[error("operation_column must not be empty")]
    EmptyOperationColumn,
    #[error("max_tables must be at least 1, with 0 dynamic routing refuses every table")]
    ZeroMaxTables,
    #[error(
        "tables.\"{table}\".primary_keys includes the operation column \"{operation_column}\", so a delete would target a different row than the upsert it should remove"
    )]
    OperationColumnInConfiguredPrimaryKey {
        table: String,
        operation_column: String,
    },
}

impl From<writer::WriterError> for Error {
    fn from(error: writer::WriterError) -> Self {
        Self::WriterError(error)
    }
}

impl From<schema_catalog::Error> for Error {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Only a failed inference maps to its own router error, the rest are wrapped"
    )]
    fn from(value: schema_catalog::Error) -> Self {
        match value {
            schema_catalog::Error::InferSchemaFailed { table_path, reason } => {
                Self::FailedToResolveSchema { table_path, reason }
            }
            _ => Self::SchemaCatalog(value),
        }
    }
}

/// Why a JSON value cannot be decoded into a binary column, which takes hex strings.
#[derive(Debug, Error)]
pub enum BinaryProblem {
    #[error("is not a string")]
    NotAString,
    #[error("is not a hex string")]
    InvalidHex,
    #[error("decodes to {bytes} bytes")]
    WrongLength { bytes: usize },
}

impl From<Error> for ConnectorError {
    fn from(error: Error) -> Self {
        let message = error.to_string();
        match error {
            Error::Init { .. } => Self::InitError(message),
            Error::WriterError(source)
            | Error::SchemaCatalog(schema_catalog::Error::Writer(source)) => source.into(),
            Error::SchemaCatalog(_)
            | Error::FailedToCreateRecordBatch { .. }
            | Error::FailedToResolveSchema { .. } => Self::SchemaMismatch(message),
            Error::ExtractStringField { .. }
            | Error::FailedToExtractTablePath { .. }
            | Error::FailedToAddToRecordBatch { .. }
            | Error::DatabaseNotAllowed { .. }
            | Error::LossyPrimaryKey { .. }
            | Error::MalformedBinary { .. }
            | Error::NoUpsertToCreateTable { .. } => Self::InvalidRecordValue(message),
            Error::TableLimitReached { .. }
            | Error::RouteFieldIsOperationColumn { .. }
            | Error::EmptyOperationColumn
            | Error::ZeroMaxTables
            | Error::OperationColumnInConfiguredPrimaryKey { .. } => {
                Self::InvalidConfigValue(message)
            }
        }
    }
}

pub struct RouteOutcome {
    pub stat: writer::Stat,
    pub last_error: Option<Error>,
}

#[cfg(test)]
mod tests {
    use fluss::{
        error::{Error as FlussError, RpcError},
        metadata::TablePath,
    };
    use iggy_connector_sdk::Error as ConnectorError;

    use std::collections::HashMap;

    use super::{Error, Router};
    use crate::{ResolvedFlussSinkConfig, TableConfig, schema_catalog, writer::WriterError};

    fn dynamic_router(route_field: &str, operation_column: &str) -> Router {
        Router::from_config(
            1,
            &ResolvedFlussSinkConfig {
                dynamic_routing: true,
                dynamic_route_field: route_field.to_owned(),
                operation_column: operation_column.to_owned(),
                ..ResolvedFlussSinkConfig::default()
            },
        )
    }

    #[test]
    fn given_route_field_equal_to_operation_column_when_validating_should_return_config_error() {
        for (route_field, operation_column) in [("op", "op"), ("change", "change")] {
            let error = dynamic_router(route_field, operation_column)
                .validate()
                .expect_err("The route field should not be the operation column");

            assert!(matches!(
                &error,
                Error::RouteFieldIsOperationColumn { field } if field == route_field
            ));
            assert!(matches!(
                ConnectorError::from(error),
                ConnectorError::InvalidConfigValue(_)
            ));
        }
    }

    #[test]
    fn given_empty_operation_column_when_validating_should_return_config_error() {
        let error = dynamic_router("table", "")
            .validate()
            .expect_err("An empty operation column should be refused");

        assert!(matches!(error, Error::EmptyOperationColumn));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InvalidConfigValue(_)
        ));
    }

    #[test]
    fn given_zero_max_tables_when_validating_should_return_config_error() {
        let router = Router::from_config(
            1,
            &ResolvedFlussSinkConfig {
                dynamic_routing: true,
                max_tables: 0,
                ..ResolvedFlussSinkConfig::default()
            },
        );

        let error = router
            .validate()
            .expect_err("max_tables = 0 should be refused");

        assert!(matches!(error, Error::ZeroMaxTables));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InvalidConfigValue(_)
        ));
    }

    #[test]
    fn given_static_routing_when_validating_should_ignore_zero_max_tables() {
        let router = Router::from_config(
            1,
            &ResolvedFlussSinkConfig {
                max_tables: 0,
                ..ResolvedFlussSinkConfig::default()
            },
        );

        assert!(router.validate().is_ok());
    }

    #[test]
    fn given_distinct_route_field_and_operation_column_when_validating_should_accept() {
        for (route_field, operation_column) in [("table", "op"), ("op", "change")] {
            assert!(
                dynamic_router(route_field, operation_column)
                    .validate()
                    .is_ok()
            );
        }
    }

    fn router_with_primary_keys(dynamic_routing: bool, tables: &[(&str, &[&str])]) -> Router {
        let tables = tables
            .iter()
            .map(|(table, primary_keys)| {
                (
                    (*table).to_owned(),
                    TableConfig {
                        primary_keys: Some(
                            primary_keys.iter().map(|&key| key.to_owned()).collect(),
                        ),
                        ..TableConfig::default()
                    },
                )
            })
            .collect::<HashMap<_, _>>();
        Router::from_config(
            1,
            &ResolvedFlussSinkConfig {
                dynamic_routing,
                operation_column: "change".to_owned(),
                tables,
                ..ResolvedFlussSinkConfig::default()
            },
        )
    }

    #[test]
    fn given_operation_column_in_configured_primary_key_when_validating_should_return_config_error()
    {
        let error = router_with_primary_keys(
            true,
            &[
                ("db.orders", &["id"]),
                ("db.zeta", &["id", "change"]),
                ("db.alpha", &["change"]),
            ],
        )
        .validate()
        .expect_err("A configured primary key with the operation column should be refused");

        assert!(matches!(
            &error,
            Error::OperationColumnInConfiguredPrimaryKey { table, operation_column }
                if table == "db.alpha" && operation_column == "change"
        ));
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InvalidConfigValue(_)
        ));
    }

    #[test]
    fn given_configured_primary_keys_without_operation_column_when_validating_should_accept() {
        let router =
            router_with_primary_keys(true, &[("db.orders", &["id", "op"]), ("db.events", &[])]);

        assert!(router.validate().is_ok());
    }

    #[test]
    fn given_static_routing_when_validating_should_ignore_configured_primary_keys() {
        let router = router_with_primary_keys(false, &[("db.orders", &["id", "change"])]);

        assert!(router.validate().is_ok());
    }

    #[test]
    fn given_static_routing_when_validating_should_ignore_operation_column() {
        let router = Router::from_config(
            1,
            &ResolvedFlussSinkConfig {
                dynamic_route_field: "op".to_owned(),
                operation_column: String::new(),
                ..ResolvedFlussSinkConfig::default()
            },
        );

        assert!(router.validate().is_ok());
    }

    #[test]
    fn given_dynamic_routing_when_selecting_should_create_matching_router() {
        let static_config = ResolvedFlussSinkConfig::default();
        let multi_config = ResolvedFlussSinkConfig {
            dynamic_routing: true,
            ..ResolvedFlussSinkConfig::default()
        };

        assert!(matches!(
            Router::from_config(1, &static_config),
            Router::StaticTable(_)
        ));
        assert!(matches!(
            Router::from_config(1, &multi_config),
            Router::MultiTable(_)
        ));
    }

    #[test]
    fn given_invalid_table_when_routed_should_return_schema_mismatch_with_context() {
        let writer_error = WriterError::CreateTable {
            table_path: TablePath::new("fluss", "orders"),
            source: Box::new(FlussError::invalid_table("invalid primary key")),
        };
        let expected = ConnectorError::SchemaMismatch(writer_error.to_string());
        let actual = ConnectorError::from(Error::SchemaCatalog(schema_catalog::Error::Writer(
            writer_error,
        )));
        assert_eq!(actual, expected);
    }

    #[test]
    fn given_rpc_failure_when_routed_should_return_connection_error() {
        let error = Error::WriterError(WriterError::GetTableFailed {
            table_path: TablePath::new("fluss", "orders"),
            source: Box::new(FlussError::from(RpcError::ConnectionError(
                "disconnected".into(),
            ))),
        });
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::Connection(_)
        ));
    }

    #[test]
    fn given_schema_conversion_failure_when_routed_should_return_schema_mismatch() {
        for error in [
            Error::FailedToCreateRecordBatch {
                reason: "expected integer".into(),
            },
            Error::SchemaCatalog(schema_catalog::Error::FlussToArrowSchemaFailed {
                reason: "unsupported column type".into(),
            }),
            Error::FailedToResolveSchema {
                table_path: TablePath::new("fluss", "orders"),
                reason: "missing schema".into(),
            },
        ] {
            assert!(matches!(
                ConnectorError::from(error),
                ConnectorError::SchemaMismatch(_)
            ));
        }
    }

    #[test]
    fn given_table_outside_limits_when_routed_should_return_permanent_errors() {
        let table_path = TablePath::new("fluss", "orders");

        assert!(matches!(
            ConnectorError::from(Error::DatabaseNotAllowed {
                table_path: table_path.clone(),
            }),
            ConnectorError::InvalidRecordValue(_)
        ));
        assert!(matches!(
            ConnectorError::from(Error::TableLimitReached {
                table_path,
                max_tables: 1,
            }),
            ConnectorError::InvalidConfigValue(_)
        ));
    }

    #[test]
    fn given_invalid_route_when_routed_should_return_invalid_record_value() {
        let error = Error::FailedToExtractTablePath {
            reason: "missing database".into(),
        };
        assert!(matches!(
            ConnectorError::from(error),
            ConnectorError::InvalidRecordValue(_)
        ));
    }
}
