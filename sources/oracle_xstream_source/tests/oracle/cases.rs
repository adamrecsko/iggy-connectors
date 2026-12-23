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

//! Behavior of the source against a real outbound server: order of changes, DDL, and the acknowledgement protocol.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Source};
use serde_json::Value;
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{
    DEFAULT_DEADLINE, SavedState, acknowledge, collect, insert_rows, poll_before, row_id, settle,
};

fn ops(events: &[(u128, serde_json::Value)]) -> Vec<&str> {
    events
        .iter()
        .map(|(_, event)| event["op"].as_str().expect("op"))
        .collect()
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_insert_update_and_delete_of_one_row_when_polling_should_keep_the_commit_order() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY, V VARCHAR2(20))")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1, 'new');\nCOMMIT;\nUPDATE {table} SET V = 'changed' WHERE ID = 1;\nCOMMIT;\nDELETE FROM {table} WHERE ID = 1;\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 3).await;
    assert_eq!(ops(&events), ["insert", "update", "delete"]);
    assert_eq!(events[1].1["before"]["V"], "new");
    assert_eq!(events[1].1["after"]["V"], "changed");
    assert_eq!(events[2].1["before"]["V"], "changed");
    assert_eq!(events[2].1.get("after"), Some(&Value::Null));
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_column_added_between_two_rows_when_polling_should_deliver_the_ddl_between_them() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\nCOMMIT;\nALTER TABLE {table} ADD (W VARCHAR2(10));\nINSERT INTO {table} VALUES (2, 'wide');\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 3).await;
    assert_eq!(ops(&events), ["insert", "ddl", "insert"]);
    assert_eq!(events[1].1["command"], "ALTER TABLE");
    assert_eq!(events[1].1["table"], table);
    assert!(
        events[1].1["statement"]
            .as_str()
            .is_some_and(|statement| statement.contains("ADD (W")),
        "the DDL event does not carry the statement: {}",
        events[1].1
    );
    assert_eq!(events[2].1["after"]["W"], "wide");
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_table_created_after_the_server_when_polling_should_deliver_the_ddl_before_its_rows()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("OLD", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("LATE");
    fixture.sql(&format!(
        "CREATE TABLE {table} (ID NUMBER PRIMARY KEY);\nINSERT INTO {table} VALUES (1);\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 2).await;
    assert_eq!(ops(&events), ["ddl", "insert"]);
    assert_eq!(events[0].1["command"], "CREATE TABLE");
    assert_eq!(events[0].1["table"], table);
    assert!(
        events[0].1["statement"]
            .as_str()
            .is_some_and(|statement| statement.contains("LATE")),
        "the DDL event does not carry the statement: {}",
        events[0].1
    );
    assert_eq!(events[1].1["table"], table);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// What a batch must repeat after a rejection: the message ids, headers and payloads, and the checkpoint bytes.
fn batch_view(batch: &iggy_connector_sdk::ProducedMessages) -> String {
    let messages: Vec<_> = batch
        .messages
        .iter()
        .map(|message| (message.id, &message.headers, &message.payload))
        .collect();
    let state = batch.state.as_ref().map(|state| &state.0);
    format!("{messages:?} {state:?}")
}

/// A rejected batch must come back unchanged, and the rows must not count as delivered until one batch is acknowledged.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_rejected_batch_when_polling_again_should_resend_the_same_messages() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1);\nINSERT INTO {table} VALUES (2);\nINSERT INTO {table} VALUES (3);\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    let mut first = None;
    while first.is_none() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        if batch.messages.is_empty() {
            acknowledge(&source).await;
        } else {
            first = Some(batch);
        }
    }
    let first = first.expect("no batch arrived");
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .expect("nack");

    let second = poll_before(&source, Instant::now() + DEFAULT_DEADLINE)
        .await
        .expect("poll after the nack");
    assert_eq!(batch_view(&first), batch_view(&second));
    acknowledge(&source).await;

    assert!(
        second.messages.len() <= 3,
        "the batch after the nack holds {} messages, but only 3 rows exist",
        second.messages.len()
    );
    let mut state: Option<ConnectorState> = None;
    let mut delivered = HashSet::new();
    for message in &second.messages {
        let id = message.id.expect("every replayed message has an id");
        assert!(delivered.insert(id), "a change arrived twice");
    }
    for (id, _) in collect(&source, &mut state, 3 - delivered.len()).await {
        assert!(delivered.insert(id), "a change arrived twice");
    }
    assert_eq!(delivered.len(), 3);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// The session of the connector is killed on the database side while the connector runs. The connector must attach
/// again, deliver the next change once, and not deliver the acknowledged one again. The connector itself is not
/// stopped and started again.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_killed_session_when_polling_should_attach_again_without_replaying_acknowledged_rows()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!("INSERT INTO {table} VALUES (1);\nCOMMIT;\n"));

    let mut config = fixture.config(None, None);
    config.reattach_backoff = Some("1s".to_owned());
    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open");
    let mut state = None;
    let first = collect(&source, &mut state, 1).await;
    assert_eq!(first.len(), 1);
    settle(&source, &mut state).await;

    fixture.query_root(&format!(
        "BEGIN\n  FOR s IN (SELECT sid, serial# FROM v$xstream_outbound_server WHERE server_name = '{}') LOOP\n    EXECUTE IMMEDIATE 'ALTER SYSTEM KILL SESSION ''' || s.sid || ',' || s.serial# || ''' IMMEDIATE';\n  END LOOP;\nEND;\n/\n",
        fixture.server()
    ));
    fixture.sql(&format!("INSERT INTO {table} VALUES (2);\nCOMMIT;\n"));

    let (mut failures, mut rows, mut last_error) = (0, Vec::new(), None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while rows.is_empty() && Instant::now() < deadline {
        match poll_before(&source, deadline).await {
            Ok(batch) => {
                rows.extend(
                    batch
                        .messages
                        .iter()
                        .map(|message| row_id(&message.payload)),
                );
                source
                    .on_batch_result(SourceBatchResult::Ack)
                    .await
                    .unwrap_or_else(|error| {
                        panic!("acknowledgement failed after {failures} failed polls: {error:?}")
                    });
            }
            Err(error) => {
                failures += 1;
                last_error = Some(error);
            }
        }
    }
    assert!(
        failures > 0,
        "the connector did not notice the killed session"
    );
    assert_eq!(
        rows,
        [2],
        "{failures} polls failed, the last error was {last_error:?}"
    );
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// One transaction of 300,000 rows must arrive complete, in order and in bounded batches. The test does not restart the
/// source in the middle of it.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_transaction_of_300000_rows_when_polling_should_deliver_every_row_in_order() {
    const ROWS: i64 = 300_000;
    const BATCH_EVENTS: usize = 1000;
    const DEADLINE: Duration = Duration::from_mins(30);
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&insert_rows(&fixture.table("T"), ROWS));

    let mut source = OracleSource::new(1, fixture.config(Some(BATCH_EVENTS), None), None);
    source.open().await.expect("open");
    let (mut next, mut state) = (1, None);
    let deadline = Instant::now() + DEADLINE;
    while next <= ROWS && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        assert!(batch.messages.len() <= BATCH_EVENTS, "batch over the limit");
        for message in &batch.messages {
            assert_eq!(row_id(&message.payload), next, "row out of order or lost");
            next += 1;
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert_eq!(next, ROWS + 1, "rows missing after {DEADLINE:?}");
    settle(&source, &mut state).await;
    let checkpoint = state
        .as_ref()
        .expect("the transaction produced no checkpoint");
    fixture.wait_until_processed(&SavedState::acked_position(checkpoint));
    source.close().await.expect("close");
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_columns_of_every_supported_type_when_polling_should_deliver_the_documented_values() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[(
            "TYPES",
            "(ID NUMBER PRIMARY KEY, SCALED NUMBER(10,2), NEG NUMBER, BIG NUMBER, D DATE, TS TIMESTAMP(6), TSZ TIMESTAMP(6) WITH TIME ZONE, R RAW(4), BF BINARY_FLOAT, BD BINARY_DOUBLE, V VARCHAR2(20), C CHAR(4), EMPTY VARCHAR2(5))",
        )],
    );
    let table = fixture.table("TYPES");
    fixture.sql(&format!(
        "INSERT INTO {table} VALUES (1, 12345.67, -0.5, 12345678901234567890123456789012345678, TO_DATE('2026-11-25 10:11:12', 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP '2026-11-25 10:11:12.123456', TIMESTAMP '2026-11-25 10:11:12.5 +05:30', HEXTORAW('DEADBEEF'), 1.5f, -2.25d, UNISTR('calf\\00e9 \\4e2d'), 'ab', NULL);\nCOMMIT;\n"
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 1).await;
    let after = &events[0].1["after"];
    assert_eq!(after["ID"], 1);
    assert_eq!(after["SCALED"], 12345.67);
    assert_eq!(after["NEG"], -0.5);
    assert_eq!(after["BIG"], "12345678901234567890123456789012345678");
    assert_eq!(after["D"], "2026-11-25T10:11:12");
    assert_eq!(after["TS"], "2026-11-25T10:11:12.123456000");
    assert_eq!(after["TSZ"], "2026-11-25T10:11:12.500000000+05:30");
    assert_eq!(after["R"], "3q2+7w==");
    assert_eq!(after["BF"], 1.5);
    assert_eq!(after["BD"], -2.25);
    assert_eq!(after["V"], "calf\u{e9} \u{4e2d}");
    assert_eq!(after["C"], "ab  ");
    assert_eq!(after.get("EMPTY"), Some(&Value::Null));
    settle(&source, &mut state).await;

    fixture.sql(&format!(
        "UPDATE {table} SET V = 'changed' WHERE ID = 1;\nCOMMIT;\n"
    ));
    let events = collect(&source, &mut state, 1).await;
    assert_eq!(events[0].1["after"]["V"], "changed");
    assert_eq!(
        events[0].1["after"]["BF"], 1.5,
        "with full supplemental logging, `after` of an update carries the unchanged columns too"
    );
    assert_eq!(events[0].1["before"]["V"], "calf\u{e9} \u{4e2d}");
    assert_eq!(events[0].1["before"]["ID"], 1);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}
