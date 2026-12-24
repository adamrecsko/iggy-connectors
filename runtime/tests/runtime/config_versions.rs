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

//! A restart through the API runs the configuration version that
//! `PUT .../configs/active` selected. Each connector in
//! `config_versions_config/` has versions 0 and 1 and no saved selection,
//! so a start of the runtime runs version 1. Each test runs on its own copy
//! of that directory, because a selection writes `.active_versions.toml`
//! into it.

use async_trait::async_trait;
use iggy_connector_sdk::api::ConnectorStatus;
use integration::harness::{TestBinaryError, TestFixture, TestHarness, seeds};
use integration::iggy_harness;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

const SINK_KEY: &str = "stdout_versioned";
const SOURCE_KEY: &str = "random_versioned";
const HIGHEST_VERSION: u64 = 1;
const OLDER_VERSION: u64 = 0;
/// A version that no file in `config_versions_config/` holds.
const MISSING_VERSION: u64 = 5;
const FIXTURE_DIR: &str = "tests/runtime/config_versions_config";
const STATUS_BUDGET: Duration = Duration::from_secs(30);
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Deserialize, Serialize)]
struct ConfigVersion {
    version: u64,
}

#[derive(Debug, Deserialize)]
struct ConnectorInfo {
    status: ConnectorStatus,
}

/// A copy of `config_versions_config/` in a temporary directory, which the
/// runtime uses as its `config_dir`.
pub struct ConfigVersionsFixture {
    dir: TempDir,
}

impl ConfigVersionsFixture {
    fn path(&self) -> &Path {
        self.dir.path()
    }
}

#[async_trait]
impl TestFixture for ConfigVersionsFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let setup_error = |message: String| TestBinaryError::FixtureSetup {
            fixture_type: "ConfigVersionsFixture".to_string(),
            message,
        };
        let dir = tempfile::tempdir()
            .map_err(|e| setup_error(format!("Failed to create config dir: {e}")))?;
        let entries = std::fs::read_dir(FIXTURE_DIR)
            .map_err(|e| setup_error(format!("Failed to read {FIXTURE_DIR}: {e}")))?;
        for entry in entries {
            let entry =
                entry.map_err(|e| setup_error(format!("Failed to list {FIXTURE_DIR}: {e}")))?;
            std::fs::copy(entry.path(), dir.path().join(entry.file_name())).map_err(|e| {
                setup_error(format!("Failed to copy {}: {e}", entry.path().display()))
            })?;
        }
        Ok(Self { dir })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        HashMap::from([(
            "IGGY_CONNECTORS_CONNECTORS_CONFIG_DIR".to_string(),
            self.path().display().to_string(),
        )])
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_sink_older_version_selected_when_restarted_through_api_should_run_selected_version(
    harness: &TestHarness,
    _fixture: ConfigVersionsFixture,
) {
    assert_restart_runs_selected_version(&api_url(harness), "sinks", SINK_KEY).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_source_older_version_selected_when_restarted_through_api_should_run_selected_version(
    harness: &TestHarness,
    _fixture: ConfigVersionsFixture,
) {
    assert_restart_runs_selected_version(&api_url(harness), "sources", SOURCE_KEY).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_sink_selected_version_without_config_when_restarted_through_api_should_keep_running(
    harness: &TestHarness,
    fixture: ConfigVersionsFixture,
) {
    assert_failed_restart_keeps_running(&api_url(harness), "sinks", SINK_KEY, fixture.path()).await;
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/runtime/config_versions.toml")),
    seed = seeds::connector_stream
)]
async fn given_source_selected_version_without_config_when_restarted_through_api_should_keep_running(
    harness: &TestHarness,
    fixture: ConfigVersionsFixture,
) {
    assert_failed_restart_keeps_running(&api_url(harness), "sources", SOURCE_KEY, fixture.path())
        .await;
}

fn api_url(harness: &TestHarness) -> String {
    harness
        .connectors_runtime()
        .expect("connector runtime should be available")
        .http_url()
}

/// `connectors` is the path segment of the connector type, `sinks` or
/// `sources`.
async fn assert_restart_runs_selected_version(api_url: &str, connectors: &str, key: &str) {
    let http = Client::new();
    wait_for_running(&http, api_url, connectors, key).await;
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        HIGHEST_VERSION,
        "without a saved selection, the runtime start should run the highest version of {connectors}/{key}"
    );

    let response = http
        .put(format!("{api_url}/{connectors}/{key}/configs/active"))
        .json(&ConfigVersion {
            version: OLDER_VERSION,
        })
        .send()
        .await
        .expect("selection request should complete");
    assert_eq!(response.status().as_u16(), 204, "selection should succeed");
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        HIGHEST_VERSION,
        "the selection alone should not change the running {connectors}/{key}"
    );

    restart(&http, api_url, connectors, key, 204).await;
    wait_for_running(&http, api_url, connectors, key).await;
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        OLDER_VERSION,
        "the restart should run the selected version of {connectors}/{key}"
    );
}

/// The selection names a version without a config file, which a hand edit
/// leaves, or a delete that removed the file but failed to save the next
/// selection.
async fn assert_failed_restart_keeps_running(
    api_url: &str,
    connectors: &str,
    key: &str,
    config_dir: &Path,
) {
    let http = Client::new();
    wait_for_running(&http, api_url, connectors, key).await;
    std::fs::write(
        config_dir.join(".active_versions.toml"),
        format!("[{connectors}]\n{key} = {MISSING_VERSION}\n"),
    )
    .expect("active versions should be written");

    restart(&http, api_url, connectors, key, 404).await;

    assert_eq!(
        status(&http, api_url, connectors, key).await,
        ConnectorStatus::Running,
        "a restart that finds no config should leave {connectors}/{key} running"
    );
    assert_eq!(
        running_version(&http, api_url, connectors, key).await,
        HIGHEST_VERSION,
        "a restart that finds no config should leave {connectors}/{key} on its version"
    );
}

async fn restart(http: &Client, api_url: &str, connectors: &str, key: &str, expected: u16) {
    let response = http
        .post(format!("{api_url}/{connectors}/{key}/restart"))
        .send()
        .await
        .expect("restart request should complete");
    assert_eq!(
        response.status().as_u16(),
        expected,
        "unexpected restart status for {connectors}/{key}"
    );
}

/// The version of the configuration that the connector runs, which
/// `GET .../configs/active` reads from the running connector.
async fn running_version(http: &Client, api_url: &str, connectors: &str, key: &str) -> u64 {
    http.get(format!("{api_url}/{connectors}/{key}/configs/active"))
        .send()
        .await
        .expect("active config request should complete")
        .error_for_status()
        .expect("active config endpoint should succeed")
        .json::<ConfigVersion>()
        .await
        .expect("active config response should decode")
        .version
}

async fn status(http: &Client, api_url: &str, connectors: &str, key: &str) -> ConnectorStatus {
    http.get(format!("{api_url}/{connectors}/{key}"))
        .send()
        .await
        .expect("connector request should complete")
        .error_for_status()
        .expect("connector endpoint should succeed")
        .json::<ConnectorInfo>()
        .await
        .expect("connector response should decode")
        .status
}

async fn wait_for_running(http: &Client, api_url: &str, connectors: &str, key: &str) {
    let deadline = Instant::now() + STATUS_BUDGET;
    loop {
        let status = status(http, api_url, connectors, key).await;
        if status == ConnectorStatus::Running {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{connectors}/{key} should be running within {STATUS_BUDGET:?}, last status: {status:?}"
        );
        sleep(STATUS_POLL_INTERVAL).await;
    }
}
