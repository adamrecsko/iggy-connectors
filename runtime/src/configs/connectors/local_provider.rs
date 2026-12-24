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

use crate::configs::connectors::{
    ConnectorConfig, ConnectorConfigVersionInfo, ConnectorConfigVersions, ConnectorKey,
    ConnectorsConfig, ConnectorsConfigProvider, CreateSinkConfig, CreateSourceConfig, SinkConfig,
    SourceConfig,
};
use crate::error::RuntimeError;
use crate::state::{FileStateProvider, tmp_path_for};
use ::configs::{ConfigProvider, FileConfigProvider, PLUGIN_CONFIG_ENV_SEGMENT, TypedEnvProvider};
use async_trait::async_trait;
use dashmap::DashMap;
use figment::value::Dict;
use figment::{Metadata, Profile, Provider};
use iggy_common::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

const PLUGIN_CONFIG_FORMAT_ENV_SUFFIX: &str = "FORMAT";

#[derive(Eq, PartialEq, Hash, Clone, Debug)]
struct ConnectorId {
    key: String,
    version: u64,
}

impl ConnectorId {
    fn to_filename_key(&self) -> String {
        format!("{}_{}", self.key, self.version)
    }
}

impl From<&ConnectorConfig> for ConnectorId {
    fn from(value: &ConnectorConfig) -> Self {
        match value {
            ConnectorConfig::Sink(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
            ConnectorConfig::Source(config) => Self {
                key: config.key.clone(),
                version: config.version,
            },
        }
    }
}

#[derive(Clone)]
struct SinkConfigFile {
    config: SinkConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Clone)]
struct SourceConfigFile {
    config: SourceConfig,
    #[expect(
        dead_code,
        reason = "The version query exposes file creation time when the provider is inspected"
    )]
    created_at: DateTime<Utc>,
    path: String,
}

#[derive(Default)]
struct ImportedConfigurations {
    sinks: DashMap<ConnectorId, SinkConfigFile>,
    sources: DashMap<ConnectorId, SourceConfigFile>,
}

impl ImportedConfigurations {
    const fn sinks(&self) -> &DashMap<ConnectorId, SinkConfigFile> {
        &self.sinks
    }

    fn sinks_grouped_by_key(&self) -> HashMap<String, Vec<SinkConfigFile>> {
        let mut grouped: HashMap<String, Vec<SinkConfigFile>> = HashMap::new();
        for entry in &self.sinks {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }

    const fn sources(&self) -> &DashMap<ConnectorId, SourceConfigFile> {
        &self.sources
    }

    fn sources_grouped_by_key(&self) -> HashMap<String, Vec<SourceConfigFile>> {
        let mut grouped: HashMap<String, Vec<SourceConfigFile>> = HashMap::new();
        for entry in &self.sources {
            let key = entry.key().key.clone();
            grouped.entry(key).or_default().push(entry.value().clone());
        }
        grouped
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct ActiveConfigVersions {
    #[serde(default)]
    sinks: HashMap<String, u64>,
    #[serde(default)]
    sources: HashMap<String, u64>,
}

pub trait ProviderState {}

pub struct Created {}

impl ProviderState for Created {}

#[derive(Default)]
pub struct Initialized {
    connectors_config: ImportedConfigurations,
    /// Held from the read to the write of `.active_versions.toml`, so two
    /// selections cannot overwrite each other.
    active_versions_lock: Mutex<()>,
}

impl ProviderState for Initialized {}

pub struct LocalConnectorsConfigProvider<S: ProviderState> {
    config_dir: String,
    state: S,
}

impl LocalConnectorsConfigProvider<Created> {
    pub fn new(config_dir: &str) -> Self {
        Self {
            config_dir: config_dir.to_owned(),
            state: Created {},
        }
    }

    pub async fn init(&self) -> Result<LocalConnectorsConfigProvider<Initialized>, RuntimeError> {
        if self.config_dir.is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "Connectors configuration directory not provided".to_string(),
            ));
        }
        if !std::fs::exists(&self.config_dir)? {
            warn!(
                "Connectors configuration directory does not exist: {}",
                self.config_dir
            );
            std::fs::create_dir_all(&self.config_dir)?;
            return Ok(LocalConnectorsConfigProvider {
                config_dir: self.config_dir.clone(),
                state: Initialized::default(),
            });
        }

        let sinks: DashMap<ConnectorId, SinkConfigFile> = DashMap::new();
        let sources: DashMap<ConnectorId, SourceConfigFile> = DashMap::new();
        let cwd = std::env::current_dir()
            .map_or_else(|_| "unknown".to_string(), |path| path.display().to_string());
        info!(
            "Loading connectors configuration from: {}, current directory: {cwd}",
            self.config_dir
        );
        let entries = std::fs::read_dir(&self.config_dir)?;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
                    debug!("Skipping non-TOML file: {}", path.display());
                    continue;
                }

                if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
                    if file_name.starts_with('.') {
                        debug!("Skipping hidden file: {}", path.display());
                        continue;
                    }
                    let file_name_lower = file_name.to_lowercase();
                    if file_name_lower == "cargo.toml" {
                        debug!("Skipping Cargo.toml: {}", path.display());
                        continue;
                    }
                }

                Self::load_file(&entry, &path, &sinks, &sources).await?;
            }
        }
        Ok(LocalConnectorsConfigProvider {
            config_dir: self.config_dir.clone(),
            state: Initialized {
                connectors_config: ImportedConfigurations { sinks, sources },
                active_versions_lock: Mutex::default(),
            },
        })
    }

    async fn load_file(
        entry: &std::fs::DirEntry,
        path: &Path,
        sinks: &DashMap<ConnectorId, SinkConfigFile>,
        sources: &DashMap<ConnectorId, SourceConfigFile>,
    ) -> Result<(), RuntimeError> {
        info!("Loading connector configuration from: {}", path.display());
        let base_config = Self::read_base_config(path)?;
        debug!("Loaded base configuration: {:?}", base_config);
        let path = path
            .to_str()
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!(
                    "Non-UTF8 connector config path: {}",
                    path.display()
                ))
            })?
            .to_string();
        let connector_config: ConnectorConfig =
            Self::create_file_config_provider(path.clone(), &base_config)
                .load_config()
                .await
                .map_err(|e| {
                    RuntimeError::InvalidConfiguration(format!(
                        "Failed to load connector configuration from '{path}': {e}"
                    ))
                })?;

        let metadata = entry.metadata()?;
        let created_at: DateTime<Utc> = metadata
            .created()
            .or_else(|_| metadata.modified())
            .map_or_else(
                |_| {
                    warn!(
                        "Could not read created or modified time for '{path}', using current time",
                    );
                    Utc::now()
                },
                Into::into,
            );
        let connector_id: ConnectorId = (&connector_config).into();
        let version = connector_config.version();
        Self::reject_conflicting_identity_overrides(&base_config, version, &path, |name| {
            std::env::var(name).ok()
        })?;

        match connector_config {
            ConnectorConfig::Sink(mut sink_config) => {
                Self::apply_plugin_config_env_overrides(
                    &mut sink_config.plugin_config,
                    &base_config,
                );
                let _: Option<_> = sinks.insert(
                    connector_id,
                    SinkConfigFile {
                        config: sink_config,
                        created_at,
                        path,
                    },
                );
            }
            ConnectorConfig::Source(mut source_config) => {
                Self::apply_plugin_config_env_overrides(
                    &mut source_config.plugin_config,
                    &base_config,
                );
                let _: Option<_> = sources.insert(
                    connector_id,
                    SourceConfigFile {
                        config: source_config,
                        created_at,
                        path,
                    },
                );
            }
        }

        info!(
            "Loaded connector configuration with key: {}, version: {}, created at {}",
            base_config.key(),
            version,
            created_at.to_rfc3339()
        );
        Ok(())
    }
}

impl LocalConnectorsConfigProvider<Initialized> {
    fn active_versions_file_path(&self) -> String {
        format!("{}/.active_versions.toml", self.config_dir)
    }

    async fn load_active_versions(&self) -> ActiveConfigVersions {
        let path = self.active_versions_file_path();
        match tokio::fs::read(&path).await {
            Ok(data) => toml::from_slice(&data).unwrap_or_else(|err| {
                warn!(
                    "Failed to parse active versions file '{}': {}",
                    path,
                    err.message()
                );
                ActiveConfigVersions::default()
            }),
            Err(err) if err.kind() == ErrorKind::NotFound => ActiveConfigVersions::default(),
            Err(err) => {
                warn!("Failed to read active versions file '{}': {}", path, err);
                ActiveConfigVersions::default()
            }
        }
    }

    async fn update_active_versions(
        &self,
        update: impl FnOnce(&mut ActiveConfigVersions) + Send,
    ) -> Result<(), RuntimeError> {
        let _guard = self.state.active_versions_lock.lock().await;
        let mut versions = self.load_active_versions().await;
        update(&mut versions);
        self.save_active_versions(&versions).await
    }

    /// Writes a temporary file and renames it over the selection, so a
    /// concurrent read gets the old or the new file, never a partial one.
    async fn save_active_versions(
        &self,
        versions: &ActiveConfigVersions,
    ) -> Result<(), RuntimeError> {
        let path = PathBuf::from(self.active_versions_file_path());
        let content = toml::to_string(versions).map_err(|err| {
            RuntimeError::InvalidConfiguration(format!(
                "Failed to serialize active versions: {err}"
            ))
        })?;
        let tmp_path = tmp_path_for(&path);
        let tmp = tokio::fs::File::create(&tmp_path).await?;
        FileStateProvider::write_and_sync(tmp, content.as_bytes()).await?;
        tokio::fs::rename(&tmp_path, &path).await?;
        Ok(())
    }
}

impl<S: ProviderState> LocalConnectorsConfigProvider<S> {
    fn create_file_config_provider(
        path: String,
        base_config: &BaseConnectorConfig,
    ) -> FileConfigProvider<ConnectorEnvProvider> {
        FileConfigProvider::new(
            path,
            ConnectorEnvProvider::with_connector_base_config(base_config),
            false,
            None,
        )
    }

    fn read_base_config(path: &Path) -> Result<BaseConnectorConfig, RuntimeError> {
        let config_data = std::fs::read(path)?;
        toml::from_slice(&config_data).map_err(|err| {
            RuntimeError::InvalidConfiguration(format!(
                "parsing TOML file '{}' raised an error: {}",
                path.display(),
                err.message()
            ))
        })
    }

    /// `KEY` and `VERSION` no longer come from the environment. An override that
    /// differs from the file would silently select another checkpoint (sources)
    /// or consumer group (sinks) on upgrade, so fail instead of ignoring it.
    fn reject_conflicting_identity_overrides(
        base_config: &BaseConnectorConfig,
        version: u64,
        path: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<(), RuntimeError> {
        let key = base_config.key();
        let prefix = connector_env_prefix(
            &base_config.connector_type().to_uppercase(),
            &key.to_uppercase(),
        );
        for (suffix, file_value) in [("KEY", key.to_owned()), ("VERSION", version.to_string())] {
            let name = format!("{prefix}{suffix}");
            if let Some(value) = env(&name)
                && value != file_value
            {
                return Err(RuntimeError::InvalidConfiguration(format!(
                    "Environment variable '{name}' is set to '{value}' but '{path}' defines {} '{file_value}'. \
                     Connector key and version can no longer be overridden from the environment: \
                     remove '{name}', or put the value in the config file (a new key or version \
                     starts without the previous state).",
                    suffix.to_lowercase()
                )));
            }
        }
        Ok(())
    }

    fn apply_plugin_config_env_overrides(
        plugin_config: &mut Option<serde_json::Value>,
        base_config: &BaseConnectorConfig,
    ) {
        let connector_type = base_config.connector_type().to_uppercase();
        let key = base_config.key().to_uppercase();
        let prefix = format!(
            "{}{PLUGIN_CONFIG_ENV_SEGMENT}",
            connector_env_prefix(&connector_type, &key)
        );

        for (env_key, env_value) in std::env::vars() {
            let env_key_upper = env_key.to_uppercase();
            if !env_key_upper.starts_with(&prefix) {
                continue;
            }

            let field_path = &env_key_upper[prefix.len()..];
            // ConfigEnv handles plugin_config_format on the connector itself.
            if field_path == PLUGIN_CONFIG_FORMAT_ENV_SUFFIX {
                continue;
            }
            let field_name = field_path.to_lowercase();
            let parsed_value = ::configs::parse_env_value_to_json(&env_value);

            let config = plugin_config.get_or_insert_with(|| serde_json::json!({}));
            if let serde_json::Value::Object(map) = config {
                let _: Option<_> = map.insert(field_name, parsed_value);
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum BaseConnectorConfig {
    Sink { key: String },
    Source { key: String },
}

impl BaseConnectorConfig {
    pub(crate) fn key(&self) -> &str {
        match self {
            Self::Sink { key, .. } | Self::Source { key, .. } => key,
        }
    }

    pub(crate) const fn connector_type(&self) -> &str {
        match self {
            Self::Sink { .. } => "sink",
            Self::Source { .. } => "source",
        }
    }
}

/// Builds the env-var prefix a connector's config and plugin-config overrides
/// are matched against: `IGGY_CONNECTORS_{TYPE}_{KEY}_`. `connector_type` and
/// `key` are expected uppercased, as `BaseConnectorConfig`'s callers already
/// do. Shared by the runtime's actual override lookup here and by
/// `--list-config-env-vars`'s listing in `main.rs` (passing the literal
/// `<KEY>` as the key), so the two can't drift apart on the prefix the
/// connectors runtime actually reads.
pub fn connector_env_prefix(connector_type: &str, key: &str) -> String {
    format!(
        "{}{connector_type}_{key}_",
        crate::configs::runtime::ConnectorsRuntimeConfig::ENV_PREFIX
    )
}

#[async_trait]
impl ConnectorsConfigProvider for LocalConnectorsConfigProvider<Initialized> {
    async fn create_sink_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSinkConfig,
    ) -> Result<SinkConfig, RuntimeError> {
        let sinks = self.state.connectors_config.sinks();
        let next_version = sinks
            .iter()
            .filter(|entry| entry.key().key == key.as_str())
            .max_by_key(|entry| entry.config.version)
            .map_or(0, |entry| entry.config.version + 1);

        let config = cmd.into_sink_config(key, next_version);
        let connector_config = ConnectorConfig::Sink(config.clone());
        let connector_id: ConnectorId = (&connector_config).into();

        let path = format!(
            "{}/sink_{}.toml",
            self.config_dir,
            connector_id.to_filename_key()
        );
        std::fs::write(
            &path,
            toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?,
        )?;
        let _: Option<_> = sinks.insert(
            connector_id,
            SinkConfigFile {
                config: config.clone(),
                created_at: Utc::now(),
                path,
            },
        );

        Ok(config)
    }

    async fn create_source_config(
        &self,
        key: &ConnectorKey,
        cmd: CreateSourceConfig,
    ) -> Result<SourceConfig, RuntimeError> {
        let sources = &self.state.connectors_config.sources;
        let next_version = sources
            .iter()
            .filter(|entry| entry.key().key == key.as_str())
            .max_by_key(|entry| entry.config.version)
            .map_or(0, |entry| entry.config.version + 1);

        let config = cmd.into_source_config(key, next_version);
        let connector_config = ConnectorConfig::Source(config.clone());
        let connector_id: ConnectorId = (&connector_config).into();

        let path = format!(
            "{}/source_{}.toml",
            self.config_dir,
            connector_id.to_filename_key()
        );
        std::fs::write(
            &path,
            toml::to_string(&connector_config)
                .map_err(|_| RuntimeError::CannotConvertConfiguration)?,
        )?;
        let _: Option<_> = sources.insert(
            connector_id,
            SourceConfigFile {
                config: config.clone(),
                created_at: Utc::now(),
                path,
            },
        );

        Ok(config)
    }

    async fn get_active_configs(&self) -> Result<ConnectorsConfig, RuntimeError> {
        let all_configs = &self.state.connectors_config;
        let active_versions = self.load_active_versions().await;

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sinks.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| (key.clone(), config_file.config.clone()))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sources.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| (key.clone(), config_file.config.clone()))
            })
            .collect();

        Ok(ConnectorsConfig::new(sinks, sources))
    }

    async fn get_active_configs_versions(&self) -> Result<ConnectorConfigVersions, RuntimeError> {
        let all_configs = &self.state.connectors_config;
        let active_versions = self.load_active_versions().await;

        let sinks = all_configs
            .sinks_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sinks.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| ConnectorConfigVersionInfo {
                    version: config_file.config.version,
                    created_at: config_file.created_at,
                })
                .map(|config| (key.clone(), config))
            })
            .collect();

        let sources = all_configs
            .sources_grouped_by_key()
            .iter()
            .filter_map(|(key, config_files)| {
                active_config_file(
                    config_files,
                    active_versions.sources.get(key).copied(),
                    |config_file| config_file.config.version,
                )
                .map(|config_file| ConnectorConfigVersionInfo {
                    version: config_file.config.version,
                    created_at: config_file.created_at,
                })
                .map(|config| (key.clone(), config))
            })
            .collect();

        Ok(ConnectorConfigVersions { sinks, sources })
    }

    async fn set_active_sink_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        if self
            .state
            .connectors_config
            .sinks()
            .get(&connector_id)
            .is_none()
        {
            return Err(RuntimeError::SinkConfigNotFound(key.to_owned(), version));
        }

        self.update_active_versions(|active_versions| {
            let _: Option<_> = active_versions.sinks.insert(key.to_owned(), version);
        })
        .await
    }

    async fn set_active_source_version(&self, key: &str, version: u64) -> Result<(), RuntimeError> {
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        if self
            .state
            .connectors_config
            .sources()
            .get(&connector_id)
            .is_none()
        {
            return Err(RuntimeError::SourceConfigNotFound(key.to_owned(), version));
        }

        self.update_active_versions(|active_versions| {
            let _: Option<_> = active_versions.sources.insert(key.to_owned(), version);
        })
        .await
    }

    async fn get_sink_configs(&self, key: &str) -> Result<Vec<SinkConfig>, RuntimeError> {
        Ok(self
            .state
            .connectors_config
            .sinks_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SinkConfig>, RuntimeError> {
        let sinks = self.state.connectors_config.sinks();
        let version = match version {
            Some(version) => Some(version),
            None => active_version(
                self.load_active_versions().await.sinks.get(key).copied(),
                sinks
                    .iter()
                    .filter(|entry| entry.key().key == key)
                    .map(|entry| entry.key().version),
            ),
        };
        let Some(version) = version else {
            return Ok(None);
        };
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        Ok(sinks.get(&connector_id).map(|entry| entry.config.clone()))
    }

    async fn get_source_configs(&self, key: &str) -> Result<Vec<SourceConfig>, RuntimeError> {
        Ok(self
            .state
            .connectors_config
            .sources_grouped_by_key()
            .get(key)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|config_file| config_file.config)
            .collect())
    }

    async fn get_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<Option<SourceConfig>, RuntimeError> {
        let sources = self.state.connectors_config.sources();
        let version = match version {
            Some(version) => Some(version),
            None => active_version(
                self.load_active_versions().await.sources.get(key).copied(),
                sources
                    .iter()
                    .filter(|entry| entry.key().key == key)
                    .map(|entry| entry.key().version),
            ),
        };
        let Some(version) = version else {
            return Ok(None);
        };
        let connector_id = ConnectorId {
            key: key.to_owned(),
            version,
        };
        Ok(sources.get(&connector_id).map(|entry| entry.config.clone()))
    }

    async fn delete_sink_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting sink config: {}@{:?}", &key, &version);
        let sinks = self.state.connectors_config.sinks();
        let current_versions = self.load_active_versions().await;

        let version_to_delete = version
            .or_else(|| current_versions.sinks.get(key).copied())
            .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.to_owned(), 0))?;

        let connector_id = ConnectorId {
            key: key.to_owned(),
            version: version_to_delete,
        };

        let config_file = {
            sinks
                .get(&connector_id)
                .ok_or_else(|| RuntimeError::SinkConfigNotFound(key.to_owned(), version_to_delete))?
                .value()
                .clone()
        };

        std::fs::remove_file(&config_file.path)?;
        let _: Option<_> = sinks.remove(&connector_id);

        let latest_version = sinks
            .iter()
            .filter(|entry| entry.key().key == key)
            .map(|entry| entry.key().version)
            .max();
        self.update_active_versions(|active_versions| match latest_version {
            None => {
                let _: Option<_> = active_versions.sinks.remove(key);
            }
            Some(latest_version)
                if Some(version_to_delete) == active_versions.sinks.get(key).copied() =>
            {
                let _: Option<_> = active_versions.sinks.insert(key.to_owned(), latest_version);
            }
            Some(_) => {}
        })
        .await?;
        debug!("Deleted sink configuration: {}@{:?}", &key, &version);
        Ok(())
    }

    async fn delete_source_config(
        &self,
        key: &str,
        version: Option<u64>,
    ) -> Result<(), RuntimeError> {
        debug!("Deleting source config: {}@{:?}", &key, &version);
        let sources = self.state.connectors_config.sources();
        let current_versions = self.load_active_versions().await;

        let version_to_delete = version
            .or_else(|| current_versions.sources.get(key).copied())
            .ok_or_else(|| RuntimeError::SourceConfigNotFound(key.to_owned(), 0))?;

        let connector_id = ConnectorId {
            key: key.to_owned(),
            version: version_to_delete,
        };

        let config_file = {
            sources
                .get(&connector_id)
                .ok_or_else(|| {
                    RuntimeError::SourceConfigNotFound(key.to_owned(), version_to_delete)
                })?
                .value()
                .clone()
        };

        std::fs::remove_file(&config_file.path)?;
        let _: Option<_> = sources.remove(&connector_id);

        let latest_version = sources
            .iter()
            .filter(|entry| entry.key().key == key)
            .map(|entry| entry.key().version)
            .max();
        self.update_active_versions(|active_versions| match latest_version {
            None => {
                let _: Option<_> = active_versions.sources.remove(key);
            }
            Some(latest_version)
                if Some(version_to_delete) == active_versions.sources.get(key).copied() =>
            {
                let _: Option<_> = active_versions
                    .sources
                    .insert(key.to_owned(), latest_version);
            }
            Some(_) => {}
        })
        .await?;
        debug!("Deleted source configuration: {}@{:?}", &key, &version);
        Ok(())
    }
}

/// The config file of the active version in one key group, see `active_version`.
fn active_config_file<T>(
    config_files: &[T],
    saved: Option<u64>,
    version_of: impl Fn(&T) -> u64,
) -> Option<&T> {
    let version = active_version(saved, config_files.iter().map(&version_of))?;
    config_files
        .iter()
        .find(|config_file| version_of(config_file) == version)
}

/// The version that a start of the runtime and a connector restart both run:
/// the saved selection, or the highest of `versions` when none is saved.
fn active_version(saved: Option<u64>, versions: impl Iterator<Item = u64>) -> Option<u64> {
    saved.or_else(|| versions.max())
}

#[derive(Debug, Clone)]
pub enum ConnectorEnvProvider {
    Sink {
        connector_name: String,
        provider: TypedEnvProvider<SinkConfig>,
    },
    Source {
        connector_name: String,
        provider: TypedEnvProvider<SourceConfig>,
    },
}

impl ConnectorEnvProvider {
    fn with_connector_base_config(base_config: &BaseConnectorConfig) -> Self {
        let connector_type = base_config.connector_type().to_uppercase();
        let key = base_config.key().to_uppercase();
        let prefix = connector_env_prefix(&connector_type, &key);
        let connector_name = base_config.key().to_owned();

        match base_config {
            BaseConnectorConfig::Sink { .. } => Self::Sink {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
            BaseConnectorConfig::Source { .. } => Self::Source {
                connector_name,
                provider: TypedEnvProvider::with_runtime_prefix(&prefix, &[]),
            },
        }
    }
}

impl Provider for ConnectorEnvProvider {
    fn metadata(&self) -> Metadata {
        let name = match self {
            Self::Sink { connector_name, .. } | Self::Source { connector_name, .. } => {
                connector_name
            }
        };
        Metadata::named(format!("iggy-connectors-{name}-config"))
    }

    fn data(&self) -> Result<figment::value::Map<Profile, Dict>, figment::Error> {
        match self {
            Self::Sink { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
            Self::Source { provider, .. } => provider
                .deserialize_with_runtime_prefix()
                .map_err(|e| figment::Error::from(format!("Failed to deserialize env vars: {e}"))),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "Tests reuse fixture names and verify state after each operation"
)]
mod tests {
    use std::process::Command;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::configs::connectors::ConfigFormat;

    const VERSIONED_KEY: &str = "versioned";

    #[tokio::test]
    async fn given_valid_key_when_creating_source_config_should_write_prefixed_file() {
        let dir = TempDir::new().unwrap();
        let provider = LocalConnectorsConfigProvider::new(dir.path().to_str().unwrap())
            .init()
            .await
            .unwrap();
        let key: ConnectorKey = "random".parse().unwrap();

        let config = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .unwrap();

        assert_eq!(config.key, "random");
        assert_eq!(config.version, 0);
        let entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["source_random_0.toml"]);
    }

    #[tokio::test]
    async fn given_older_active_version_when_read_without_version_should_return_active() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1, 2]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 1)
            .await
            .expect("Source version 1 should be activated");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;
        let active_configs = provider
            .get_active_configs()
            .await
            .expect("Active configs should load");
        let pinned_sink = provider
            .get_sink_config(VERSIONED_KEY, Some(2))
            .await
            .expect("Sink config lookup should succeed");
        let pinned_source = provider
            .get_source_config(VERSIONED_KEY, Some(2))
            .await
            .expect("Source config lookup should succeed");

        assert_eq!(sink.map(|config| config.version), Some(0));
        assert_eq!(source.map(|config| config.version), Some(1));
        assert_eq!(
            active_configs
                .sinks()
                .get(VERSIONED_KEY)
                .map(|config| config.version),
            Some(0)
        );
        assert_eq!(
            active_configs
                .sources()
                .get(VERSIONED_KEY)
                .map(|config| config.version),
            Some(1)
        );
        assert_eq!(pinned_sink.map(|config| config.version), Some(2));
        assert_eq!(pinned_source.map(|config| config.version), Some(2));
    }

    #[tokio::test]
    async fn given_unusable_active_versions_when_read_without_version_should_return_highest() {
        let unparsable = "sinks = 7\n";
        let other_keys_only = "[sinks]\nother = 0\n\n[sources]\nother = 0\n";
        for active_versions in [unparsable, other_keys_only] {
            let dir = TempDir::new().expect("Config directory should be created");
            write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
            std::fs::write(dir.path().join(".active_versions.toml"), active_versions)
                .expect("Active versions should be written");
            let provider = init_provider(dir.path()).await;

            let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

            assert_eq!(
                sink.map(|config| config.version),
                Some(1),
                "{active_versions}"
            );
            assert_eq!(
                source.map(|config| config.version),
                Some(1),
                "{active_versions}"
            );
        }
    }

    #[tokio::test]
    async fn given_active_version_when_higher_version_created_should_keep_active() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 0)
            .await
            .expect("Source version 0 should be activated");
        let key: ConnectorKey = VERSIONED_KEY.parse().expect("Key should be valid");
        let created_sink = provider
            .create_sink_config(&key, CreateSinkConfig::default())
            .await
            .expect("Sink config should be created");
        let created_source = provider
            .create_source_config(&key, CreateSourceConfig::default())
            .await
            .expect("Source config should be created");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(created_sink.version, 1);
        assert_eq!(created_source.version, 1);
        assert_eq!(sink.map(|config| config.version), Some(0));
        assert_eq!(source.map(|config| config.version), Some(0));
    }

    #[tokio::test]
    async fn given_deleted_active_version_when_read_without_version_should_return_highest() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1, 2]);
        let provider = init_provider(dir.path()).await;
        provider
            .set_active_sink_version(VERSIONED_KEY, 1)
            .await
            .expect("Sink version 1 should be activated");
        provider
            .set_active_source_version(VERSIONED_KEY, 1)
            .await
            .expect("Source version 1 should be activated");
        provider
            .delete_sink_config(VERSIONED_KEY, Some(1))
            .await
            .expect("Sink version 1 should be deleted");
        provider
            .delete_source_config(VERSIONED_KEY, Some(1))
            .await
            .expect("Source version 1 should be deleted");

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(sink.map(|config| config.version), Some(2));
        assert_eq!(source.map(|config| config.version), Some(2));
    }

    #[tokio::test]
    async fn given_no_active_version_when_read_without_version_should_return_highest() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        let provider = init_provider(dir.path()).await;

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;

        assert_eq!(sink.map(|config| config.version), Some(1));
        assert_eq!(source.map(|config| config.version), Some(1));
    }

    #[tokio::test]
    async fn given_missing_active_version_when_read_without_version_should_return_none() {
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        std::fs::write(
            dir.path().join(".active_versions.toml"),
            format!("[sinks]\n{VERSIONED_KEY} = 5\n\n[sources]\n{VERSIONED_KEY} = 5\n"),
        )
        .expect("Active versions should be written");
        let provider = init_provider(dir.path()).await;

        let (sink, source) = configs_without_version(&provider, VERSIONED_KEY).await;
        let active_configs = provider
            .get_active_configs()
            .await
            .expect("Active configs should load");

        assert!(sink.is_none(), "{sink:?}");
        assert!(source.is_none(), "{source:?}");
        assert!(active_configs.sinks().is_empty());
        assert!(active_configs.sources().is_empty());
    }

    #[tokio::test]
    async fn given_concurrent_selections_when_saved_should_keep_each() {
        let dir = TempDir::new().expect("Config directory should be created");
        let keys: Vec<String> = (0..8)
            .map(|index| format!("{VERSIONED_KEY}_{index}"))
            .collect();
        for key in &keys {
            write_connector_versions(dir.path(), key, &[0, 1]);
        }
        let provider = init_provider(dir.path()).await;

        let selections = keys
            .iter()
            .map(|key| provider.set_active_sink_version(key, 0));
        for result in futures::future::join_all(selections).await {
            result.expect("Sink version 0 should be activated");
        }

        for key in &keys {
            let sink = provider
                .get_sink_config(key, None)
                .await
                .expect("Sink config lookup should succeed");
            assert_eq!(sink.map(|config| config.version), Some(0), "{key}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn given_selection_rewritten_when_read_concurrently_should_return_saved_version() {
        const OTHER_KEY: &str = "other";
        const REWRITES: u64 = 100;
        let dir = TempDir::new().expect("Config directory should be created");
        write_connector_versions(dir.path(), VERSIONED_KEY, &[0, 1]);
        write_connector_versions(dir.path(), OTHER_KEY, &[0, 1]);
        let provider = Arc::new(init_provider(dir.path()).await);
        provider
            .set_active_sink_version(VERSIONED_KEY, 0)
            .await
            .expect("Sink version 0 should be activated");

        let writer = {
            let provider = Arc::clone(&provider);
            tokio::spawn(async move {
                for round in 0..REWRITES {
                    provider
                        .set_active_sink_version(OTHER_KEY, round % 2)
                        .await
                        .expect("Other sink version should be activated");
                }
            })
        };
        while !writer.is_finished() {
            let sink = provider
                .get_sink_config(VERSIONED_KEY, None)
                .await
                .expect("Sink config lookup should succeed");
            assert_eq!(sink.map(|config| config.version), Some(0));
        }
        writer.await.expect("Writer should finish");
    }

    #[test]
    fn given_identity_env_overrides_when_checked_should_reject_only_conflicts() {
        let base_config = BaseConnectorConfig::Source {
            key: "stdout".to_owned(),
        };
        let check = |env: &[(&str, &str)]| {
            LocalConnectorsConfigProvider::<Initialized>::reject_conflicting_identity_overrides(
                &base_config,
                2,
                "source_stdout_2.toml",
                |name| {
                    env.iter()
                        .find(|(env_name, _)| *env_name == name)
                        .map(|(_, value)| (*value).to_owned())
                },
            )
        };

        assert!(check(&[]).is_ok());
        assert!(
            check(&[
                ("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "stdout"),
                ("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "2"),
            ])
            .is_ok()
        );
        let key_error = check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_KEY", "other")])
            .unwrap_err()
            .to_string();
        assert!(
            key_error.contains("IGGY_CONNECTORS_SOURCE_STDOUT_KEY"),
            "{key_error}"
        );
        assert!(key_error.contains("remove"), "{key_error}");
        assert!(check(&[("IGGY_CONNECTORS_SOURCE_STDOUT_VERSION", "3")]).is_err());
    }

    const CHILD_PROCESS_ENV: &str = "IGGY_CONNECTORS_FORMAT_OVERRIDE_TEST";
    const CONNECTOR_KEY: &str = "format_override_test";
    const FORMAT_ONLY_KEY: &str = "format_only_test";

    fn run_override_test_in_child() {
        let mut command =
            Command::new(std::env::current_exe().expect("Test binary path should be available"));
        command
            .arg("--exact")
            .arg(
                std::thread::current()
                    .name()
                    .expect("Test thread should have a name"),
            )
            .env_clear()
            .env(CHILD_PROCESS_ENV, "1");
        for connector_type in ["SINK", "SOURCE"] {
            let prefix = format!(
                "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_",
                CONNECTOR_KEY.to_uppercase()
            );
            command
                .env(format!("{prefix}FORMAT"), "yaml")
                .env(format!("{prefix}URL"), "http://overridden.test")
                .env(format!("{prefix}FORMAT_OPTIONS"), r#"["compact","json"]"#)
                .env(
                    format!(
                        "IGGY_CONNECTORS_{connector_type}_{}_PLUGIN_CONFIG_FORMAT",
                        FORMAT_ONLY_KEY.to_uppercase()
                    ),
                    "yaml",
                );
        }
        let output = command.output().expect("Config override test should run");
        assert!(
            output.status.success(),
            "Config override test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn given_runtime_format_env_when_loading_configs_should_preserve_plugin_overrides() {
        if std::env::var_os(CHILD_PROCESS_ENV).is_none() {
            // Environment overrides stay in a child process to avoid racing other tests.
            run_override_test_in_child();
            return;
        }

        let dir = TempDir::new().expect("Config directory should be created");
        for connector_type in ["sink", "source"] {
            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let mut config = format!(
                    r#"
type = "{connector_type}"
key = "{key}"
enabled = true
version = 0
name = "format override test"
path = "unused"
streams = []
plugin_config_format = "json"
"#
                );
                if key == CONNECTOR_KEY {
                    config.push_str(
                        r#"
[plugin_config]
url = "http://original.test"
format_options = ["original"]
[plugin_config.headers]
content_type = "application/json"
"#,
                    );
                }
                std::fs::write(
                    dir.path().join(format!("{connector_type}_{key}.toml")),
                    config,
                )
                .expect("Connector config should be written");
            }
        }

        let runtime = tokio::runtime::Runtime::new().expect("Test runtime should be created");
        runtime.block_on(async {
            let provider = LocalConnectorsConfigProvider::new(
                dir.path()
                    .to_str()
                    .expect("Config directory should be UTF-8"),
            )
            .init()
            .await
            .expect("Connector configs should load");

            for key in [CONNECTOR_KEY, FORMAT_ONLY_KEY] {
                let sink = provider
                    .get_sink_config(key, None)
                    .await
                    .expect("Sink config should be available")
                    .expect("Sink config should exist");
                let source = provider
                    .get_source_config(key, None)
                    .await
                    .expect("Source config should be available")
                    .expect("Source config should exist");
                let expected_plugin_config = (key == CONNECTOR_KEY).then(|| {
                    serde_json::json!({
                        "url": "http://overridden.test",
                        "headers": {"content_type": "application/json"},
                        "format_options": ["compact", "json"]
                    })
                });
                for (connector_type, format, plugin_config) in [
                    ("sink", sink.plugin_config_format, sink.plugin_config),
                    ("source", source.plugin_config_format, source.plugin_config),
                ] {
                    assert_eq!(format, Some(ConfigFormat::Yaml), "{connector_type} {key}");
                    assert_eq!(
                        plugin_config, expected_plugin_config,
                        "{connector_type} {key}"
                    );
                }
            }
        });
    }

    async fn init_provider(dir: &Path) -> LocalConnectorsConfigProvider<Initialized> {
        LocalConnectorsConfigProvider::new(dir.to_str().expect("Config directory should be UTF-8"))
            .init()
            .await
            .expect("Connector configs should load")
    }

    /// Writes a sink and a source config file under `key` for each version.
    fn write_connector_versions(dir: &Path, key: &str, versions: &[u64]) {
        for connector_type in ["sink", "source"] {
            for version in versions {
                std::fs::write(
                    dir.join(format!("{connector_type}_{key}_{version}.toml")),
                    format!(
                        r#"
type = "{connector_type}"
key = "{key}"
enabled = true
version = {version}
name = "{key} v{version}"
path = "unused"
streams = []
"#
                    ),
                )
                .expect("Connector config should be written");
            }
        }
    }

    async fn configs_without_version(
        provider: &LocalConnectorsConfigProvider<Initialized>,
        key: &str,
    ) -> (Option<SinkConfig>, Option<SourceConfig>) {
        let sink = provider
            .get_sink_config(key, None)
            .await
            .expect("Sink config lookup should succeed");
        let source = provider
            .get_source_config(key, None)
            .await
            .expect("Source config lookup should succeed");
        (sink, source)
    }
}
