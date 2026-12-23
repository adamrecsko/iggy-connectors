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

use std::collections::HashSet;
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::{ConnectorState, Source};
use serde_json::Value;
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, acknowledge, collect, poll_before, settle};

const RESTART_OBSERVATION: Duration = Duration::from_secs(20);
const EXPECTED_CHANGES: usize = 5;

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_captured_changes_when_restarting_should_deliver_them_once() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY, V VARCHAR2(50))")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1, 'one');\nINSERT INTO {table} VALUES (2, 'two');\nCOMMIT;\n\
         INSERT INTO {table} VALUES (3, 'three');\nCOMMIT;\n\
         UPDATE {table} SET V = UNISTR('\\00fc\\00f1\\00f6\\4e2d') WHERE ID = 1;\nCOMMIT;\n\
         DELETE FROM {table} WHERE ID = 2;\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source
        .open()
        .await
        .expect("open attaches to the outbound server");
    let mut ids = HashSet::new();
    let mut events: Vec<Value> = Vec::new();
    let mut state: Option<ConnectorState> = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while ids.len() < EXPECTED_CHANGES && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        for message in &batch.messages {
            let event: Value = serde_json::from_slice(&message.payload).expect("JSON payload");
            assert_eq!(event["table"], table);
            assert!(
                ids.insert(message.id.expect("message id")),
                "duplicate id inside one run"
            );
            events.push(event);
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert_eq!(
        ids.len(),
        EXPECTED_CHANGES,
        "expected {EXPECTED_CHANGES} changes within {DEFAULT_DEADLINE:?}"
    );
    let ops: Vec<&str> = events
        .iter()
        .map(|event| event["op"].as_str().expect("op"))
        .collect();
    assert_eq!(ops, ["insert", "insert", "insert", "update", "delete"]);
    assert_eq!(events[3]["before"]["V"], "one");
    assert_eq!(events[3]["after"]["V"], "\u{fc}\u{f1}\u{f6}\u{4e2d}");
    assert_eq!(events[4]["before"]["ID"], 2);
    settle(&source, &mut state).await;
    source.close().await.expect("close detaches");

    let mut restarted = OracleSource::new(1, fixture.config(None, None), state);
    restarted.open().await.expect("reopen with the saved state");
    let observation = Instant::now() + RESTART_OBSERVATION;
    while Instant::now() < observation {
        let batch = poll_before(&restarted, Instant::now() + DEFAULT_DEADLINE)
            .await
            .expect("poll after restart");
        assert!(
            batch.messages.is_empty(),
            "a change was delivered again after the restart: {}",
            String::from_utf8_lossy(&batch.messages[0].payload)
        );
        acknowledge(&restarted).await;
    }

    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (4, 'four');\nCOMMIT;\n"
    ));
    let mut restarted_state = None;
    let events = collect(&restarted, &mut restarted_state, 1).await;
    assert_eq!(
        events[0].1["after"]["ID"], 4,
        "the restarted source must deliver the new row first, and it delivered {}",
        events[0].1
    );
    settle(&restarted, &mut restarted_state).await;
    restarted.close().await.expect("close");
}
