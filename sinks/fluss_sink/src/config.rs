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
    time::Duration,
};

use fluss::{
    config::{Config as FlussConfig, NoKeyAssigner},
    metadata::{SchemaBuilder, TableDescriptorBuilder},
};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Deserializer};
use thiserror::Error;

/// Column type of the payload in the static table.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadFormat {
    /// Raw payload bytes in a `BYTES` column.
    Bytea,
    /// JSON text in a `STRING` column.
    #[default]
    Json,
    /// Text payload in a `STRING` column.
    Text,
}

const DEFAULT_FLUSS_WRITER_RETRIES: i32 = 3;
const DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_TARGET_DATABASE: &str = "fluss";
const DEFAULT_TARGET_TABLE: &str = "iggy_messages";
const DEFAULT_DYNAMIC_ROUTE_FIELD: &str = "table";
const DEFAULT_OPERATION_COLUMN: &str = "op";
const DEFAULT_MAX_TABLES: usize = 1000;
const DEFAULT_AUTO_CREATE_TABLE: bool = false;
const DEFAULT_INCLUDE_METADATA: bool = true;
const DEFAULT_INCLUDE_CHECKSUM: bool = true;
const DEFAULT_INCLUDE_TIMESTAMP: bool = true;

/// Plugin configuration of the Fluss sink, read from `plugin_config`. Unset fields take their
/// defaults.
#[derive(Default, Deserialize, Clone)]
pub struct FlussSinkConfig {
    /// Fluss coordinator address.
    pub bootstrap_servers: Option<String>,
    /// Maximum writer request size in bytes.
    pub writer_request_max_size: Option<i32>,
    /// Required acknowledgements: `all`, `-1`, `0` or `1`, as a string or an integer.
    #[serde(default, deserialize_with = "deserialize_writer_acks")]
    pub writer_acks: Option<String>,
    /// Maximum retries for transient writer failures.
    pub writer_retries: Option<i32>,
    /// Target writer batch size in bytes.
    pub writer_batch_size: Option<i32>,
    /// Bucket selection for tables without bucket keys.
    pub writer_bucket_no_key_assigner: Option<NoKeyAssigner>,
    /// Maximum time in milliseconds to wait for a writer batch to fill before sending it.
    pub writer_batch_timeout_ms: Option<i64>,
    /// Tag batches with writer IDs and per-bucket sequence numbers so Fluss can deduplicate retried batches.
    pub writer_enable_idempotence: Option<bool>,
    /// Maximum unacknowledged requests per bucket.
    pub writer_max_inflight_requests_per_bucket: Option<usize>,
    /// Total memory in bytes available for buffered write batches.
    pub writer_buffer_memory_size: Option<usize>,
    /// Maximum time in milliseconds to wait for writer buffer memory.
    pub writer_buffer_wait_timeout_ms: Option<u64>,
    /// TCP connection timeout in milliseconds.
    pub connect_timeout_ms: Option<u64>,
    /// Maximum time in milliseconds for a flush with its acknowledgements, a table lookup, or a table creation.
    pub request_timeout_ms: Option<u64>,
    /// `PLAINTEXT` without authentication or `sasl` for SASL authentication.
    pub security_protocol: Option<String>,
    /// SASL mechanism.
    pub security_sasl_mechanism: Option<String>,
    /// SASL username, required when `security_protocol` is `sasl`.
    pub security_sasl_username: Option<String>,
    /// SASL password, required when `security_protocol` is `sasl`.
    pub security_sasl_password: Option<SecretString>,
    /// Target database for static routing.
    pub target_database: Option<String>,
    /// Target table for static routing.
    pub target_table: Option<String>,
    /// Create missing tables.
    pub auto_create_table: Option<bool>,
    /// Include the Iggy offset, timestamp, stream, topic and partition columns in an automatically created static table.
    pub include_metadata: Option<bool>,
    /// Include the checksum column in an automatically created static table.
    pub include_checksum: Option<bool>,
    /// Include the origin timestamp column in an automatically created static table.
    pub include_origin_timestamp: Option<bool>,
    /// Payload column format of the static table.
    pub payload_format: Option<PayloadFormat>,
    /// Select the target table from each JSON payload instead of writing to one table.
    pub dynamic_routing: Option<bool>,
    /// JSON string field that holds `database.table` when dynamic routing is on.
    pub dynamic_route_field: Option<String>,
    /// `STRING` column that selects upsert (`"u"`) or delete (`"d"`) per row of a primary-key
    /// table when dynamic routing is on.
    pub operation_column: Option<String>,
    /// Databases that dynamic routing may write to. Unset allows every database.
    pub allowed_databases: Option<Vec<String>>,
    /// Maximum number of tables that dynamic routing caches at once.
    pub max_tables: Option<usize>,
    /// Creation options per table, keyed by `database.table`.
    pub tables: Option<HashMap<String, TableConfig>>,
    /// Log one info line per batch.
    pub verbose_logging: Option<bool>,
}

/// Options the sink applies when it creates a table. They do not alter an existing table.
#[derive(Debug, Default, Deserialize, Clone, PartialEq, Eq)]
pub struct TableConfig {
    /// Column names of the primary key. Absent or empty creates a log table.
    pub primary_keys: Option<Vec<String>>,
    /// Columns that partition the table.
    pub partitioned_by: Option<Vec<String>>,
    /// Columns that distribute rows across buckets.
    pub bucket_keys: Option<Vec<String>>,
    /// Number of buckets.
    pub bucket_count: Option<i32>,
    /// Fluss table properties.
    pub properties: Option<HashMap<String, String>>,
}

impl TableConfig {
    /// Whether the table is created with a primary key rather than as a log table.
    #[must_use]
    pub fn has_primary_key(&self) -> bool {
        self.primary_keys
            .as_ref()
            .is_some_and(|primary_keys| !primary_keys.is_empty())
    }

    /// Whether `column` is one of the configured primary key columns.
    #[must_use]
    pub fn primary_key_contains(&self, column: &str) -> bool {
        self.primary_keys
            .as_ref()
            .is_some_and(|primary_keys| primary_keys.iter().any(|key| key == column))
    }

    /// Adds the configured primary key to `builder`.
    ///
    /// # Errors
    ///
    /// Returns the Fluss error when the schema builder rejects the primary key.
    pub fn enrich_schema_builder(
        &self,
        mut builder: SchemaBuilder,
    ) -> fluss::error::Result<SchemaBuilder> {
        if let Some(primary_keys) = &self.primary_keys
            && !primary_keys.is_empty()
        {
            builder = builder.primary_key(primary_keys.clone())?;
        }

        Ok(builder)
    }

    /// Adds the configured buckets, partition keys and properties to `builder`.
    #[must_use]
    pub fn enrich_descriptor_builder(
        &self,
        mut builder: TableDescriptorBuilder,
    ) -> TableDescriptorBuilder {
        if self.bucket_keys.is_some() || self.bucket_count.is_some() {
            builder = builder.distributed_by(
                self.bucket_count,
                self.bucket_keys.clone().unwrap_or_default(),
            );
        }
        if let Some(partitioned_by) = &self.partitioned_by {
            builder = builder.partitioned_by(partitioned_by.to_owned());
        }
        if let Some(properties) = &self.properties {
            builder = builder.properties(properties.to_owned());
        }
        builder
    }
}

#[derive(Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each flag mirrors an independent boolean setting of the plugin configuration"
)]
pub struct ResolvedFlussSinkConfig {
    pub fluss: FlussConfig,
    pub request_timeout: Duration,
    pub target_database: String,
    pub target_table: String,
    pub auto_create_table: bool,
    pub include_metadata: bool,
    pub include_checksum: bool,
    pub include_origin_timestamp: bool,
    pub payload_format: PayloadFormat,
    pub dynamic_routing: bool,
    pub dynamic_route_field: String,
    pub operation_column: String,
    /// `None` allows every database.
    pub allowed_databases: Option<HashSet<String>>,
    pub max_tables: usize,
    pub tables: HashMap<String, TableConfig>,
    pub verbose_logging: bool,
}

impl Default for ResolvedFlussSinkConfig {
    fn default() -> Self {
        Self {
            fluss: FlussConfig {
                writer_retries: DEFAULT_FLUSS_WRITER_RETRIES,
                writer_buffer_wait_timeout_ms: DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS,
                ..FlussConfig::default()
            },
            request_timeout: Duration::from_millis(DEFAULT_REQUEST_TIMEOUT_MS),
            target_database: DEFAULT_TARGET_DATABASE.to_owned(),
            target_table: DEFAULT_TARGET_TABLE.to_owned(),
            auto_create_table: DEFAULT_AUTO_CREATE_TABLE,
            include_metadata: DEFAULT_INCLUDE_METADATA,
            include_checksum: DEFAULT_INCLUDE_CHECKSUM,
            include_origin_timestamp: DEFAULT_INCLUDE_TIMESTAMP,
            payload_format: PayloadFormat::default(),
            dynamic_routing: false,
            dynamic_route_field: DEFAULT_DYNAMIC_ROUTE_FIELD.to_owned(),
            operation_column: DEFAULT_OPERATION_COLUMN.to_owned(),
            allowed_databases: None,
            max_tables: DEFAULT_MAX_TABLES,
            tables: HashMap::new(),
            verbose_logging: false,
        }
    }
}

impl From<FlussSinkConfig> for ResolvedFlussSinkConfig {
    fn from(config: FlussSinkConfig) -> Self {
        let defaults = Self::default();
        let fluss_defaults = defaults.fluss;
        let writer_batch_size = config
            .writer_batch_size
            .unwrap_or(fluss_defaults.writer_batch_size);
        let fluss = FlussConfig {
            bootstrap_servers: config
                .bootstrap_servers
                .unwrap_or(fluss_defaults.bootstrap_servers),
            writer_request_max_size: config
                .writer_request_max_size
                .unwrap_or(fluss_defaults.writer_request_max_size),
            writer_acks: config.writer_acks.unwrap_or(fluss_defaults.writer_acks),
            writer_retries: config
                .writer_retries
                .unwrap_or(fluss_defaults.writer_retries),
            writer_batch_size,
            // Fluss rejects a dynamic minimum above the batch size, and its default
            // minimum is 256 KB, so a smaller writer_batch_size would fail to open.
            writer_dynamic_batch_size_min: fluss_defaults
                .writer_dynamic_batch_size_min
                .min(writer_batch_size),
            writer_bucket_no_key_assigner: config
                .writer_bucket_no_key_assigner
                .unwrap_or(fluss_defaults.writer_bucket_no_key_assigner),
            writer_batch_timeout_ms: config
                .writer_batch_timeout_ms
                .unwrap_or(fluss_defaults.writer_batch_timeout_ms),
            writer_enable_idempotence: config
                .writer_enable_idempotence
                .unwrap_or(fluss_defaults.writer_enable_idempotence),
            writer_max_inflight_requests_per_bucket: config
                .writer_max_inflight_requests_per_bucket
                .unwrap_or(fluss_defaults.writer_max_inflight_requests_per_bucket),
            writer_buffer_memory_size: config
                .writer_buffer_memory_size
                .unwrap_or(fluss_defaults.writer_buffer_memory_size),
            writer_buffer_wait_timeout_ms: config
                .writer_buffer_wait_timeout_ms
                .unwrap_or(fluss_defaults.writer_buffer_wait_timeout_ms),
            connect_timeout_ms: config
                .connect_timeout_ms
                .unwrap_or(fluss_defaults.connect_timeout_ms),
            security_protocol: config
                .security_protocol
                .unwrap_or(fluss_defaults.security_protocol),
            security_sasl_mechanism: config
                .security_sasl_mechanism
                .unwrap_or(fluss_defaults.security_sasl_mechanism),
            security_sasl_username: config
                .security_sasl_username
                .unwrap_or(fluss_defaults.security_sasl_username),
            security_sasl_password: config
                .security_sasl_password
                .map(|password| password.expose_secret().to_owned())
                .unwrap_or(fluss_defaults.security_sasl_password),
            ..fluss_defaults
        };

        Self {
            fluss,
            request_timeout: config
                .request_timeout_ms
                .map_or(defaults.request_timeout, Duration::from_millis),
            target_database: config.target_database.unwrap_or(defaults.target_database),
            target_table: config.target_table.unwrap_or(defaults.target_table),
            auto_create_table: config
                .auto_create_table
                .unwrap_or(defaults.auto_create_table),
            include_metadata: config.include_metadata.unwrap_or(defaults.include_metadata),
            include_checksum: config.include_checksum.unwrap_or(defaults.include_checksum),
            include_origin_timestamp: config
                .include_origin_timestamp
                .unwrap_or(defaults.include_origin_timestamp),
            payload_format: config.payload_format.unwrap_or(defaults.payload_format),
            dynamic_routing: config.dynamic_routing.unwrap_or(defaults.dynamic_routing),
            dynamic_route_field: config
                .dynamic_route_field
                .unwrap_or(defaults.dynamic_route_field),
            operation_column: config.operation_column.unwrap_or(defaults.operation_column),
            allowed_databases: config
                .allowed_databases
                .map(|databases| databases.into_iter().collect()),
            max_tables: config.max_tables.unwrap_or(defaults.max_tables),
            tables: config.tables.unwrap_or(defaults.tables),
            verbose_logging: config.verbose_logging.unwrap_or(defaults.verbose_logging),
        }
    }
}

/// Settings that fluss-rs accepts but that would make every write fail or lose data.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("writer_acks must be \"all\", \"-1\", \"0\" or \"1\", got \"{acks}\"")]
    UnsupportedWriterAcks { acks: String },
    #[error(
        "writer_retries is {retries}, which requires writer_enable_idempotence = true, otherwise a retried write can land after a newer one"
    )]
    RetriesWithoutIdempotence { retries: i32 },
}

/// Checks the writer settings before the sink connects.
///
/// fluss-rs checks `writer_acks` only when idempotence is on, and parses any other
/// integer, so a value such as `2` would open the sink and then fail every write.
/// Without idempotence a retried batch can land after a newer one, so an older upsert
/// could restore a row that a later delete removed.
///
/// # Errors
///
/// Returns the first setting that the sink does not support.
pub fn validate_writer_config(config: &FlussConfig) -> Result<(), ConfigError> {
    let acks = config.writer_acks.as_str();
    if !(acks.eq_ignore_ascii_case("all") || matches!(acks, "-1" | "0" | "1")) {
        return Err(ConfigError::UnsupportedWriterAcks {
            acks: acks.to_owned(),
        });
    }
    if !config.writer_enable_idempotence && config.writer_retries > 0 {
        return Err(ConfigError::RetriesWithoutIdempotence {
            retries: config.writer_retries,
        });
    }
    Ok(())
}

/// Env overrides and TOML integers reach serde as numbers, so `-1` must be
/// accepted as well as `"all"`.
#[derive(Deserialize)]
#[serde(untagged)]
enum WriterAcks {
    Text(String),
    Number(i64),
}

fn deserialize_writer_acks<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(
        Option::<WriterAcks>::deserialize(deserializer)?.map(|acks| match acks {
            WriterAcks::Text(text) => text,
            WriterAcks::Number(number) => number.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        time::Duration,
    };

    use fluss::config::Config as FlussConfig;
    use serde_json::json;

    use super::{
        ConfigError, DEFAULT_FLUSS_WRITER_RETRIES, DEFAULT_MAX_TABLES, DEFAULT_REQUEST_TIMEOUT_MS,
        DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS, FlussSinkConfig, PayloadFormat,
        ResolvedFlussSinkConfig, TableConfig, validate_writer_config,
    };

    #[test]
    fn given_default_sink_config_when_converting_should_use_connector_retry_default() {
        let sink_config = ResolvedFlussSinkConfig::from(FlussSinkConfig::default());
        let fluss_config = sink_config.fluss;
        let actual = serde_json::to_value(fluss_config).expect("Fluss config should serialize");
        let expected = serde_json::to_value(FlussConfig {
            writer_retries: DEFAULT_FLUSS_WRITER_RETRIES,
            writer_buffer_wait_timeout_ms: DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS,
            ..FlussConfig::default()
        })
        .expect("Fluss config should serialize");

        assert_eq!(actual, expected);
    }

    #[test]
    fn given_explicit_writer_retries_when_converting_should_preserve_value() {
        let config = FlussSinkConfig {
            writer_retries: Some(i32::MAX),
            ..FlussSinkConfig::default()
        };
        let config = ResolvedFlussSinkConfig::from(config);

        let fluss_config = config.fluss;

        assert_eq!(fluss_config.writer_retries, i32::MAX);
    }

    #[test]
    fn given_existing_sink_config_when_resolving_should_apply_fluss_defaults() {
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "bootstrap_servers": "localhost:9123",
            "target_database": "analytics",
            "target_table": "events",
            "auto_create_table": true,
            "include_metadata": true,
            "include_checksum": true,
            "include_origin_timestamp": true,
            "payload_format": "json"
        }))
        .expect("Existing Fluss sink config should deserialize");
        let config = ResolvedFlussSinkConfig::from(config);

        assert_eq!(config.fluss.writer_batch_size, 2 * 1024 * 1024);
        assert_eq!(config.fluss.writer_retries, DEFAULT_FLUSS_WRITER_RETRIES);
        assert_eq!(
            config.fluss.writer_buffer_wait_timeout_ms,
            DEFAULT_WRITER_BUFFER_WAIT_TIMEOUT_MS
        );
        assert_eq!(
            config.request_timeout,
            Duration::from_millis(DEFAULT_REQUEST_TIMEOUT_MS)
        );
        assert_eq!(config.payload_format, PayloadFormat::Json);
        assert_eq!(config.target_database, "analytics");
        assert_eq!(config.target_table, "events");
        assert!(config.tables.is_empty());
    }

    #[test]
    fn given_table_settings_when_resolving_should_preserve_settings_by_qualified_table_name() {
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "tables": {
                "analytics.orders": {
                    "primary_keys": ["order_id", "region"],
                    "partitioned_by": ["region"],
                    "bucket_keys": ["customer_id"],
                    "bucket_count": 12,
                    "properties": {
                        "table.datalake.enabled": "true"
                    }
                }
            }
        }))
        .expect("Table settings should deserialize");

        let config = ResolvedFlussSinkConfig::from(config);

        assert_eq!(
            config.tables.get("analytics.orders"),
            Some(&TableConfig {
                primary_keys: Some(vec!["order_id".to_string(), "region".to_string()]),
                partitioned_by: Some(vec!["region".to_string()]),
                bucket_keys: Some(vec!["customer_id".to_string()]),
                bucket_count: Some(12),
                properties: Some(HashMap::from([(
                    "table.datalake.enabled".to_string(),
                    "true".to_string(),
                )])),
            })
        );
    }

    #[test]
    fn given_supported_payload_formats_when_deserializing_should_return_matching_variants() {
        for (value, expected) in [
            ("bytea", PayloadFormat::Bytea),
            ("json", PayloadFormat::Json),
            ("text", PayloadFormat::Text),
        ] {
            let config: FlussSinkConfig = serde_json::from_value(json!({
                "payload_format": value
            }))
            .expect("Supported payload format should deserialize");

            assert_eq!(config.payload_format, Some(expected));
        }
    }

    #[test]
    fn given_unsupported_payload_format_when_deserializing_should_fail() {
        let config = serde_json::from_value::<FlussSinkConfig>(json!({
            "payload_format": "xml"
        }));

        assert!(config.is_err());
    }

    #[test]
    fn given_numeric_buffer_wait_timeout_when_converting_should_use_value() {
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "writer_buffer_wait_timeout_ms": 100
        }))
        .expect("Numeric timeout should deserialize");
        let fluss_config = ResolvedFlussSinkConfig::from(config).fluss;

        assert_eq!(fluss_config.writer_buffer_wait_timeout_ms, 100);
    }

    #[test]
    fn given_request_timeout_when_converting_should_use_value() {
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "request_timeout_ms": 250
        }))
        .expect("Request timeout should deserialize");
        let config = ResolvedFlussSinkConfig::from(config);

        assert_eq!(config.request_timeout, Duration::from_millis(250));
    }

    #[test]
    fn given_string_or_numeric_acks_when_deserializing_should_resolve_to_string() {
        for (value, expected) in [(json!("all"), "all"), (json!(-1), "-1"), (json!(1), "1")] {
            let config: FlussSinkConfig = serde_json::from_value(json!({ "writer_acks": value }))
                .expect("Acks should deserialize");

            assert_eq!(config.writer_acks.as_deref(), Some(expected));
        }
    }

    #[test]
    fn given_supported_acks_when_validating_should_accept() {
        for acks in ["all", "ALL", "All", "-1", "0", "1"] {
            let config = FlussConfig {
                writer_acks: acks.to_owned(),
                ..FlussConfig::default()
            };

            assert_eq!(validate_writer_config(&config), Ok(()), "acks {acks}");
        }
    }

    #[test]
    fn given_unsupported_acks_when_validating_should_reject() {
        for acks in ["2", "-2", "", "none", " all"] {
            let config = FlussConfig {
                writer_acks: acks.to_owned(),
                writer_enable_idempotence: false,
                ..FlussConfig::default()
            };

            assert_eq!(
                validate_writer_config(&config),
                Err(ConfigError::UnsupportedWriterAcks {
                    acks: acks.to_owned()
                }),
                "acks {acks}"
            );
        }
    }

    #[test]
    fn given_idempotence_off_with_retries_when_validating_should_reject() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            writer_enable_idempotence: Some(false),
            writer_retries: Some(2),
            ..FlussSinkConfig::default()
        });

        assert_eq!(
            validate_writer_config(&config.fluss),
            Err(ConfigError::RetriesWithoutIdempotence { retries: 2 })
        );
    }

    #[test]
    fn given_idempotence_off_without_retries_when_validating_should_accept() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            writer_enable_idempotence: Some(false),
            writer_retries: Some(0),
            ..FlussSinkConfig::default()
        });

        assert_eq!(validate_writer_config(&config.fluss), Ok(()));
    }

    #[test]
    fn given_default_sink_config_when_validating_should_accept() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig::default());

        assert_eq!(validate_writer_config(&config.fluss), Ok(()));
    }

    #[test]
    fn given_small_writer_batch_size_when_converting_should_cap_dynamic_minimum() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            writer_batch_size: Some(64 * 1024),
            ..FlussSinkConfig::default()
        });

        let fluss_config = config.fluss;

        assert_eq!(fluss_config.writer_dynamic_batch_size_min, 64 * 1024);
        assert_eq!(fluss_config.validate_writer(), Ok(()));
    }

    #[test]
    fn given_explicit_boolean_values_when_resolving_should_preserve_values() {
        let default_config = ResolvedFlussSinkConfig::from(FlussSinkConfig::default());
        let explicit_config = ResolvedFlussSinkConfig::from(FlussSinkConfig {
            auto_create_table: Some(false),
            include_metadata: Some(false),
            verbose_logging: Some(true),
            ..FlussSinkConfig::default()
        });

        assert!(!default_config.verbose_logging);
        assert!(!default_config.auto_create_table);
        assert!(!explicit_config.auto_create_table);
        assert!(!explicit_config.include_metadata);
        assert!(explicit_config.verbose_logging);
    }

    #[test]
    fn given_dynamic_routing_settings_when_resolving_should_preserve_values() {
        let default_config = ResolvedFlussSinkConfig::from(FlussSinkConfig::default());
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "dynamic_routing": true,
            "dynamic_route_field": "destination",
            "operation_column": "change"
        }))
        .expect("Dynamic routing settings should deserialize");
        let config = ResolvedFlussSinkConfig::from(config);

        assert!(!default_config.dynamic_routing);
        assert_eq!(default_config.dynamic_route_field, "table");
        assert_eq!(default_config.operation_column, "op");
        assert!(config.dynamic_routing);
        assert_eq!(config.dynamic_route_field, "destination");
        assert_eq!(config.operation_column, "change");
    }

    #[test]
    fn given_table_config_when_checking_primary_key_should_match_exact_column_names() {
        let keyed = TableConfig {
            primary_keys: Some(vec!["id".to_owned(), "op".to_owned()]),
            ..TableConfig::default()
        };

        assert!(keyed.primary_key_contains("op"));
        assert!(keyed.primary_key_contains("id"));
        assert!(!keyed.primary_key_contains("o"));
        assert!(!keyed.primary_key_contains("OP"));
        assert!(!TableConfig::default().primary_key_contains("op"));
    }

    #[test]
    fn given_no_table_limits_when_resolving_should_allow_every_database_and_cap_tables() {
        let config = ResolvedFlussSinkConfig::from(FlussSinkConfig::default());

        assert_eq!(config.allowed_databases, None);
        assert_eq!(config.max_tables, DEFAULT_MAX_TABLES);
    }

    #[test]
    fn given_table_limits_when_resolving_should_preserve_values() {
        let config: FlussSinkConfig = serde_json::from_value(json!({
            "allowed_databases": ["analytics", "audit"],
            "max_tables": 5
        }))
        .expect("Table limits should deserialize");
        let config = ResolvedFlussSinkConfig::from(config);

        assert_eq!(
            config.allowed_databases,
            Some(HashSet::from(["analytics".to_owned(), "audit".to_owned()]))
        );
        assert_eq!(config.max_tables, 5);
    }
}
