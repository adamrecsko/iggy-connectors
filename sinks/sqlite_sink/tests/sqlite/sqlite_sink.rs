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

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use iggy::prelude::{Identifier, IggyClient, IggyMessage, MessageClient, Partitioning};
use iggy_connector_sdk::api::ConnectorRuntimeStats;
use integration::harness::{TestBinaryError, TestFixture, seeds};
use integration::iggy_harness;
use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

const BLOB_PAYLOADS: [&[u8]; 3] = [b"first", b"second", b"\x00\xff"];
const JSON_PAYLOADS: [&[u8]; 2] = [br#"{"count": 42}"#, br#"{"count": 7}"#];
const TEXT_PAYLOADS: [&str; 2] = ["plain text", "café"];
const PARTIAL_FAILURE_PAYLOADS: [&[u8]; 5] = [
    br#"{"id":1}"#,
    br#"{"id":2}"#,
    br#"{"id":3}"#,
    b"invalid JSON",
    br#"{"id":5}"#,
];

struct SqliteSinkFixture {
    directory: TempDir,
}

impl SqliteSinkFixture {
    fn runtime_envs(&self, schema: &str, payload_format: &str) -> HashMap<String, String> {
        let path = self.directory.path().join("messages.db");
        // The env provider replaces the stream list, so provide the full entry.
        [
            ("PLUGIN_CONFIG_DATABASE_PATH", path.display().to_string()),
            ("PLUGIN_CONFIG_PAYLOAD_FORMAT", payload_format.to_owned()),
            ("STREAMS_0_STREAM", seeds::names::STREAM.to_owned()),
            ("STREAMS_0_TOPICS", format!("[{}]", seeds::names::TOPIC)),
            ("STREAMS_0_SCHEMA", schema.to_owned()),
            ("STREAMS_0_BATCH_LENGTH", "100".to_owned()),
            ("STREAMS_0_CONSUMER_GROUP", "sqlite-test".to_owned()),
        ]
        .into_iter()
        .map(|(key, value)| (format!("IGGY_CONNECTORS_SINK_SQLITE_{key}"), value))
        .collect()
    }
}

#[async_trait]
impl TestFixture for SqliteSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let directory = tempfile::tempdir().map_err(TestBinaryError::Io)?;
        Ok(Self { directory })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.runtime_envs("raw", "blob")
    }
}

struct JsonSinkFixture(SqliteSinkFixture);

#[async_trait]
impl TestFixture for JsonSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self(SqliteSinkFixture::setup().await?))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.runtime_envs("json", "json")
    }
}

struct TextSinkFixture(SqliteSinkFixture);

#[async_trait]
impl TestFixture for TextSinkFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self(SqliteSinkFixture::setup().await?))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        self.0.runtime_envs("text", "text")
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/sqlite/sink.toml")),
    seed = seed_blob_messages
)]
async fn binary_messages_sink_stores_as_blob(fixture: SqliteSinkFixture) {
    let values = stored_payloads(&fixture, BLOB_PAYLOADS.len()).await;
    for (value, expected) in values.into_iter().zip(BLOB_PAYLOADS) {
        assert_eq!(value, Value::Blob(expected.to_vec()));
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/sqlite/sink.toml")),
    seed = seed_json_messages
)]
async fn json_messages_sink_stores_as_json_text(fixture: JsonSinkFixture) {
    let values = stored_payloads(&fixture.0, JSON_PAYLOADS.len()).await;
    for (value, expected) in values.into_iter().zip(JSON_PAYLOADS) {
        let Value::Text(text) = value else {
            panic!("expected SQLite TEXT for JSON, got {value:?}");
        };
        let actual: serde_json::Value = serde_json::from_str(&text).expect("stored JSON");
        let expected: serde_json::Value = serde_json::from_slice(expected).expect("seed JSON");
        assert_eq!(actual, expected);
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/sqlite/sink.toml")),
    seed = seed_text_messages
)]
async fn text_messages_sink_stores_as_text(fixture: TextSinkFixture) {
    let values = stored_payloads(&fixture.0, TEXT_PAYLOADS.len()).await;
    for (value, expected) in values.into_iter().zip(TEXT_PAYLOADS) {
        assert_eq!(value, Value::Text(expected.to_owned()));
    }
}

struct PartialFailureFixture(SqliteSinkFixture);

#[async_trait]
impl TestFixture for PartialFailureFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        Ok(Self(SqliteSinkFixture::setup().await?))
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut env = self.0.runtime_envs("raw", "json");
        // Deliver all five messages in one consume call, with the invalid one inside a chunk.
        env.insert(
            "IGGY_CONNECTORS_SINK_SQLITE_STREAMS_0_MIN_COUNT".to_owned(),
            PARTIAL_FAILURE_PAYLOADS.len().to_string(),
        );
        env
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/sqlite/sink.toml")),
    seed = seed_partial_failure_messages
)]
async fn invalid_message_sink_skips_it_and_reports_runtime_error(
    harness: &TestHarness,
    fixture: PartialFailureFixture,
) {
    let runtime = harness.connectors_runtime().expect("connectors runtime");
    let stats_url = format!("{}/stats", runtime.http_url());
    let http_client = reqwest::Client::new();
    let stats = timeout(Duration::from_secs(10), async {
        loop {
            let snapshot: ConnectorRuntimeStats = http_client
                .get(&stats_url)
                .send()
                .await
                .expect("request stats")
                .error_for_status()
                .expect("stats status")
                .json()
                .await
                .expect("decode stats");
            let sink = snapshot
                .connectors
                .into_iter()
                .find(|sink| sink.key == "sqlite")
                .expect("SQLite sink stats");
            if sink.errors > 0 {
                break sink;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("runtime should record the failed consume call");

    assert_eq!(stats.errors, 1);
    assert_eq!(stats.messages_consumed, Some(5));
    assert_eq!(stats.messages_processed, Some(0));

    let rows = wait_for_rows(&fixture.0, 4).await;
    assert_eq!(rows.len(), 4);
    for (row, (id, offset)) in rows
        .into_iter()
        .zip([("1", 0), ("2", 1), ("3", 2), ("5", 4)])
    {
        assert_eq!(row.id, id);
        assert_eq!(row.offset, offset);
        assert_eq!(row.payload, Value::Text(format!(r#"{{"id":{id}}}"#)));
    }
}

async fn wait_for_rows(fixture: &SqliteSinkFixture, expected_count: usize) -> Vec<StoredRow> {
    let path = fixture.directory.path().join("messages.db");
    let mut last_status = String::from("no read attempted");
    timeout(Duration::from_secs(10), async {
        loop {
            match Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .and_then(|connection| read_rows(&connection))
            {
                Ok(rows) if rows.len() >= expected_count => break rows,
                Ok(rows) => last_status = format!("found {} of {expected_count} rows", rows.len()),
                Err(error) => last_status = error.to_string(),
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "Timed out waiting for {expected_count} rows in '{}': {last_status}",
            path.display()
        )
    })
}

async fn stored_payloads(fixture: &SqliteSinkFixture, expected_count: usize) -> Vec<Value> {
    let rows = wait_for_rows(fixture, expected_count).await;
    assert_eq!(rows.len(), expected_count);
    rows.into_iter()
        .enumerate()
        .map(|(index, row)| {
            assert_eq!(row.id, (index + 1).to_string());
            assert_eq!(
                row.offset,
                i64::try_from(index).expect("offset fits in SQLite INTEGER")
            );
            assert_eq!(row.stream, seeds::names::STREAM);
            assert_eq!(row.topic, seeds::names::TOPIC);
            row.payload
        })
        .collect()
}

struct StoredRow {
    id: String,
    offset: i64,
    stream: String,
    topic: String,
    payload: Value,
}

fn read_rows(connection: &Connection) -> rusqlite::Result<Vec<StoredRow>> {
    let mut statement = connection.prepare(
        "SELECT id, iggy_offset, iggy_stream, iggy_topic, payload FROM messages ORDER BY iggy_offset",
    )?;
    statement
        .query_map([], |row| {
            Ok(StoredRow {
                id: row.get(0)?,
                offset: row.get(1)?,
                stream: row.get(2)?,
                topic: row.get(3)?,
                payload: row.get(4)?,
            })
        })?
        .collect()
}

async fn seed_blob_messages(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seed_messages(client, &BLOB_PAYLOADS).await
}

async fn seed_json_messages(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seed_messages(client, &JSON_PAYLOADS).await
}

async fn seed_text_messages(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seed_messages(client, &TEXT_PAYLOADS.map(str::as_bytes)).await
}

async fn seed_partial_failure_messages(client: &IggyClient) -> Result<(), seeds::SeedError> {
    seed_messages(client, &PARTIAL_FAILURE_PAYLOADS).await
}

async fn seed_messages(
    client: &IggyClient,
    payloads: &[&'static [u8]],
) -> Result<(), seeds::SeedError> {
    seeds::connector_stream(client).await?;
    let stream: Identifier = seeds::names::STREAM.try_into()?;
    let topic: Identifier = seeds::names::TOPIC.try_into()?;
    let mut messages = Vec::with_capacity(payloads.len());
    for (index, payload) in payloads.iter().copied().enumerate() {
        messages.push(
            IggyMessage::builder()
                .id(index as u128 + 1)
                .payload(Bytes::from_static(payload))
                .build()?,
        );
    }
    client
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await?;
    Ok(())
}
