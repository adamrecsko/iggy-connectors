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

//! The connector as the connectors runtime runs it: the runtime loads the plugin, reads the rows of an outbound server
//! and writes them to a topic of a real Iggy server. The runtime process needs the Oracle client library, so run this
//! test where the library is installed (see the README).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs;
use std::io::{Read, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use async_trait::async_trait;
use iggy_common::MessageClient;
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{CommitPolicy, Consumer, Identifier, PollOptions, PollingStrategy};
use iggy_connector_sdk::ConnectorState;
use integration::harness::{
    ConnectorsRuntimeHandle, TestBinary, TestBinaryError, TestFixture, seeds,
};
use integration::iggy_harness;
use serde_json::Value;
use tokio::time::{sleep, timeout};

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::SavedState;

const ENV_PREFIX: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_PLUGIN_CONFIG";
const ENV_STREAM: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_STREAM";
const ENV_TOPIC: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_TOPIC";
const ENV_SCHEMA: &str = "IGGY_CONNECTORS_SOURCE_ORACLE_STREAMS_0_SCHEMA";
const STREAM_SCHEMA: &str = "json";
const ROW_COUNT: usize = 3;
const ROWS_AFTER_RESTART: usize = 2;
const POLL_BATCH: u32 = 10;
const RETRY_INTERVAL: Duration = Duration::from_millis(200);
const DELIVERY_DEADLINE: Duration = Duration::from_secs(120);
const CONSUMER_NAME: &str = "oracle_test_consumer";
const STATE_FILE: &str = "source_oracle.state";
const CONNECTOR_KEY: &str = "oracle";
const SHUTDOWN_COMPLETE: &str = "Runtime shutdown complete";
const RESTORED_STATE: &str = "Restored state for";
const VERBOSE_ENV: &str = "IGGY_TEST_VERBOSE";
const STATS_TIMEOUT: Duration = Duration::from_secs(10);
const LATE_DUPLICATE_WINDOW: Duration = Duration::from_secs(10);

/// `oracle` is `None` when the Oracle settings are missing, so that the test skips like the other Oracle tests.
struct OracleRuntimeFixture {
    oracle: Option<OracleFixture>,
}

#[async_trait]
impl TestFixture for OracleRuntimeFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let oracle = OracleEnv::require().map(|env| {
            OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY, V VARCHAR2(50))")])
        });
        Ok(Self { oracle })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        let mut envs = HashMap::new();
        let Some(oracle) = &self.oracle else {
            return envs;
        };
        for (field, value) in oracle.plugin_settings(&[&oracle.table("T")]) {
            envs.insert(format!("{ENV_PREFIX}_{field}"), value);
        }
        envs.insert(ENV_STREAM.to_string(), seeds::names::STREAM.to_string());
        envs.insert(ENV_TOPIC.to_string(), seeds::names::TOPIC.to_string());
        envs.insert(ENV_SCHEMA.to_string(), STREAM_SCHEMA.to_string());
        envs
    }
}

/// Polls the topic once as the test consumer. The consumer commits on read, so a later call starts after the events
/// of the earlier ones.
async fn poll_once(
    client: &(impl MessageClient + Sync),
) -> Result<Vec<Value>, iggy_common::IggyError> {
    let stream_id: Identifier = seeds::names::STREAM.try_into().expect("stream id");
    let topic_id: Identifier = seeds::names::TOPIC.try_into().expect("topic id");
    let consumer = Consumer::new(CONSUMER_NAME.try_into().expect("consumer id"));
    let polled = client
        .poll_messages(
            &stream_id,
            &topic_id,
            DEFAULT_PARTITION_ID,
            &consumer,
            &PollingStrategy::next(),
            PollOptions {
                count: POLL_BATCH,
                commit: CommitPolicy::OnRead,
                ..PollOptions::default()
            },
        )
        .await?;
    Ok(polled
        .messages
        .iter()
        .map(|message| serde_json::from_slice(&message.payload).expect("JSON payload"))
        .collect())
}

/// Polls the topic until `count` events arrived.
async fn poll_events(client: &(impl MessageClient + Sync), count: usize) -> Vec<Value> {
    let mut events: Vec<Value> = Vec::new();
    let mut last_error = None;
    timeout(DELIVERY_DEADLINE, async {
        while events.len() < count {
            match poll_once(client).await {
                Ok(polled) => events.extend(polled),
                Err(error) => last_error = Some(error),
            }
            sleep(RETRY_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected {count} events within {DELIVERY_DEADLINE:?}, got {}, last poll error: {last_error:?}",
            events.len()
        )
    });
    events
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/oracle/runtime.toml")),
    seed = seeds::connector_stream
)]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_committed_rows_when_runtime_restarts_the_source_should_write_each_row_once(
    harness: &mut TestHarness,
    fixture: OracleRuntimeFixture,
) {
    let Some(oracle) = &fixture.oracle else {
        return;
    };
    assert!(
        std::env::var_os(VERBOSE_ENV).is_none(),
        "this test reads the runtime log, and {VERBOSE_ENV} sends that log to the terminal: unset it"
    );
    let table = oracle.table("T");
    oracle.sql(&insert_script(&table, 1..=ROW_COUNT));

    let client = harness.root_client().await.expect("root client");
    let events = poll_events(&client, ROW_COUNT).await;

    assert_eq!(
        events.len(),
        ROW_COUNT,
        "expected exactly {ROW_COUNT} events"
    );
    for (index, event) in events.iter().enumerate() {
        let id = index + 1;
        assert_eq!(event["table"], table);
        assert_eq!(event["op"], "insert");
        assert_eq!(event["after"]["ID"], id);
        assert_eq!(event["after"]["V"], format!("row_{id}"));
    }

    let runtime = harness
        .server_mut()
        .connectors_runtime_mut()
        .expect("connectors runtime");
    let state_file = runtime.state_path().join(STATE_FILE);
    let acknowledged =
        wait_for_checkpoint_past(&state_file, &event_position(&events[ROW_COUNT - 1])).await;

    // The runtime saves the checkpoint before it calls the plugin, so the state file alone does not show that Oracle
    // received the acknowledgement.
    oracle.wait_until_processed(&acknowledged);

    assert_eq!(
        messages_produced(runtime.http_address()),
        ROW_COUNT as u64,
        "the first run must have produced exactly the first rows"
    );
    assert!(
        !runtime_logs(runtime).contains(RESTORED_STATE),
        "the first run must start without a saved state, or the restart below proves nothing"
    );
    stop_gracefully(runtime);

    let saved = saved_position(&state_file);
    assert!(
        saved >= acknowledged,
        "the state file lost the acknowledged position"
    );
    runtime.start().expect("start the runtime");

    let first_new = ROW_COUNT + 1;
    for id in first_new..=ROW_COUNT + ROWS_AFTER_RESTART {
        oracle.sql(&insert_script(&table, id..=id));
    }
    let resumed = poll_events(&client, ROWS_AFTER_RESTART).await;
    let ids: Vec<u64> = resumed
        .iter()
        .map(|event| event["after"]["ID"].as_u64().expect("numeric ID"))
        .collect();
    let expected: Vec<u64> = (first_new as u64..).take(ROWS_AFTER_RESTART).collect();
    assert_eq!(
        ids, expected,
        "after the restart the source must continue behind the saved position, without a replay, in commit order"
    );

    // Oracle resumes from its own processed position even when the runtime loses its checkpoint, so the topic alone
    // cannot tell a restored state from a fresh start. The plugin logs the position that it restored.
    let saved_hex = hex::encode_upper(&saved);
    assert!(
        runtime_logs(runtime).lines().any(|line| {
            line.contains(RESTORED_STATE) && line.contains(&format!("position: {saved_hex}"))
        }),
        "the restarted source did not restore the saved position {saved_hex}"
    );
    // The counter belongs to the new process, so it counts only what the restarted source produced.
    assert_eq!(
        messages_produced(runtime.http_address()),
        ROWS_AFTER_RESTART as u64,
        "the restarted source must produce only the rows after the restart"
    );

    let covering_both_commits = wait_for_checkpoint_past(
        &state_file,
        &event_position(&resumed[ROWS_AFTER_RESTART - 1]),
    )
    .await;
    assert!(
        covering_both_commits > acknowledged,
        "the checkpoint did not move behind the commit of the last row"
    );
    oracle.wait_until_processed(&covering_both_commits);

    // A late duplicate shows in the counter during this quiet window or in the topic after the stop. The window is a
    // bounded check, not a proof that no duplicate comes later.
    sleep(LATE_DUPLICATE_WINDOW).await;
    assert_eq!(
        messages_produced(runtime.http_address()),
        ROWS_AFTER_RESTART as u64,
        "the source produced more rows after the last commit"
    );
    stop_gracefully(runtime);
    let late = poll_once(&client).await.expect("poll after the stop");
    assert!(
        late.is_empty(),
        "the topic holds events after the last row: {late:?}"
    );
}

/// A forced stop (`SIGKILL` after the grace period) skips the shutdown and returns success from the harness, so the
/// runtime log must name the completed shutdown.
fn stop_gracefully(runtime: &mut ConnectorsRuntimeHandle) {
    let before = runtime_logs(runtime).matches(SHUTDOWN_COMPLETE).count();
    runtime.stop().expect("stop the runtime");
    let after = runtime_logs(runtime).matches(SHUTDOWN_COMPLETE).count();
    assert!(
        after > before,
        "the runtime did not complete its shutdown before the stop ended"
    );
}

fn runtime_logs(runtime: &ConnectorsRuntimeHandle) -> String {
    let (stdout, stderr) = runtime.collect_logs();
    format!("{stdout}\n{stderr}")
}

fn saved_position(state_file: &std::path::Path) -> Vec<u8> {
    let bytes = fs::read(state_file).expect("read the state file");
    SavedState::acked_position(&ConnectorState(bytes))
}

/// The runtime counts the rows that the source returned to it. The counter lives in the process, so it starts at
/// zero after a restart. A plain request keeps the test free of an HTTP client dependency.
fn messages_produced(address: SocketAddr) -> u64 {
    let mut stream =
        TcpStream::connect_timeout(&address, STATS_TIMEOUT).expect("connect to the runtime API");
    stream
        .set_read_timeout(Some(STATS_TIMEOUT))
        .expect("set the read timeout");
    stream
        .write_all(b"GET /stats HTTP/1.1\r\nHost: runtime\r\nConnection: close\r\n\r\n")
        .expect("send the stats request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read the stats response");
    let (_, body) = response.split_once("\r\n\r\n").expect("HTTP response body");
    let stats: Value = serde_json::from_str(body).expect("stats JSON");
    stats["connectors"]
        .as_array()
        .and_then(|connectors| {
            connectors
                .iter()
                .find(|connector| connector["key"] == CONNECTOR_KEY)
        })
        .and_then(|connector| connector["messages_produced"].as_u64())
        .expect("messages_produced of the Oracle source")
}

fn event_position(event: &Value) -> Vec<u8> {
    hex::decode(event["position"].as_str().expect("position of the event")).expect("hex position")
}

/// Waits until the saved position lies behind `row_position`, the position of a row that the topic delivered. The
/// position of a commit follows the positions of its rows, so this proves that the commit of that row is saved.
/// Counting produced rows would accept a batch that ends before the commit.
async fn wait_for_checkpoint_past(state_file: &std::path::Path, row_position: &[u8]) -> Vec<u8> {
    timeout(DELIVERY_DEADLINE, async {
        loop {
            if let Ok(bytes) = fs::read(state_file)
                && let Some(state) = SavedState::decode(&ConnectorState(bytes))
                && let Some(position) = state.last_acked_position
                && position.as_slice() > row_position
            {
                return position;
            }
            sleep(RETRY_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "state file {} did not move behind the position of the last delivered row",
            state_file.display()
        )
    })
}

fn insert_script(table: &str, ids: std::ops::RangeInclusive<usize>) -> String {
    let mut script = String::new();
    for id in ids {
        writeln!(script, "INSERT INTO {table} VALUES ({id}, 'row_{id}');")
            .expect("writing to a String cannot fail");
    }
    script.push_str("COMMIT;\n");
    script
}
