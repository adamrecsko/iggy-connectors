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

//! Behavior of the source against a real `XStream` outbound server that the smoke test does not cover.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, Source};
use serde_json::Value;
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{
    DEFAULT_DEADLINE, STATE_CONNECTOR_NAME, SavedState, acknowledge, collect, insert_rows,
    poll_before, row_id, settle,
};

const NO_REPLAY_OBSERVATION: Duration = Duration::from_secs(20);
const SPLIT_BATCH_EVENTS: usize = 100;
const LARGE_TRANSACTION_ROWS: usize = 350;
const EXCLUDED_ROWS: usize = 20_000;
const UNSUPPORTED_COLUMN: &str = "C";
const STATUS_ATTACHED: &str = "ATTACHED";
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(500);
const STATUS_DEADLINE: Duration = Duration::from_secs(60);

/// One transaction of 350 rows arrives in order across several batches, each row once. After the last acknowledgement
/// a restarted source must not deliver any of it again.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_large_transaction_when_restarting_after_it_should_not_replay_any_row() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&insert_rows(&fixture.table("T"), LARGE_TRANSACTION_ROWS));

    let config = || fixture.config(Some(SPLIT_BATCH_EVENTS), None);
    let mut source = OracleSource::new(1, config(), None);
    source.open().await.expect("open");
    let (mut ids, mut rows, mut batches) = (HashSet::new(), Vec::new(), 0);
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while ids.len() < LARGE_TRANSACTION_ROWS && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        batches += usize::from(!batch.messages.is_empty());
        for message in &batch.messages {
            assert!(
                ids.insert(message.id.expect("message id")),
                "duplicate id in one run"
            );
            rows.push(row_id(&message.payload));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert_eq!(ids.len(), LARGE_TRANSACTION_ROWS);
    settle(&source, &mut state).await;
    assert!(batches > 1, "the transaction was not split across batches");
    assert!(
        rows.windows(2).all(|pair| pair[0] < pair[1]),
        "rows out of order"
    );
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(), state);
    restarted.open().await.expect("reopen");
    let until = Instant::now() + NO_REPLAY_OBSERVATION;
    while Instant::now() < until {
        let batch = poll_before(&restarted, Instant::now() + DEFAULT_DEADLINE)
            .await
            .expect("poll");
        assert!(
            batch.messages.is_empty(),
            "a row was delivered again after the final acknowledgement: {}",
            String::from_utf8_lossy(&batch.messages[0].payload)
        );
        acknowledge(&restarted).await;
    }

    let new_row = LARGE_TRANSACTION_ROWS + 1;
    fixture.sql(&format!(
        "INSERT INTO {} VALUES ({new_row});\nCOMMIT;\n",
        fixture.table("T")
    ));
    let mut restarted_state = None;
    let events = collect(&restarted, &mut restarted_state, 1).await;
    assert_eq!(
        events[0].1["after"]["ID"], new_row,
        "the restarted source must deliver the new row first, and it delivered {}",
        events[0].1
    );
    settle(&restarted, &mut restarted_state).await;
    restarted.close().await.expect("close");
}

/// The same transaction. The test stops after its first batch and starts again with the last checkpoint it saw. The
/// first batch ends inside the transaction, so a checkpoint is unlikely, and the test does not check whether one
/// exists. Oracle replays the whole transaction. Every row must arrive, and a row delivered before the restart must
/// come back with the same message id.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_restart_in_the_middle_of_a_transaction_when_replaying_should_keep_the_message_ids() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&insert_rows(&fixture.table("T"), LARGE_TRANSACTION_ROWS));

    let config = || fixture.config(Some(SPLIT_BATCH_EVENTS), None);
    let mut source = OracleSource::new(1, config(), None);
    source.open().await.expect("open");
    let mut first = Vec::new();
    let mut state = None;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while first.is_empty() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        for message in &batch.messages {
            first.push((row_id(&message.payload), message.id.expect("message id")));
        }
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert!(!first.is_empty(), "no batch arrived");
    source.close().await.expect("close");

    let mut restarted = OracleSource::new(1, config(), state);
    restarted.open().await.expect("reopen");
    let mut second = Vec::new();
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while second.len() < LARGE_TRANSACTION_ROWS && Instant::now() < deadline {
        let batch = poll_before(&restarted, deadline).await.expect("poll");
        for message in &batch.messages {
            second.push((row_id(&message.payload), message.id.expect("message id")));
        }
        acknowledge(&restarted).await;
    }
    settle(&restarted, &mut None).await;
    let expected: Vec<i64> = (1..).take(LARGE_TRANSACTION_ROWS).collect();
    let replayed: Vec<i64> = second.iter().map(|(row, _)| *row).collect();
    assert_eq!(
        replayed, expected,
        "the replay is not each row once, in order"
    );
    let ids: HashMap<i64, u128> = second.iter().copied().collect();
    for (row, id) in &first {
        assert_eq!(
            ids.get(row),
            Some(id),
            "row {row} came back with another id"
        );
    }
    let distinct: HashSet<&u128> = ids.values().collect();
    assert_eq!(
        distinct.len(),
        LARGE_TRANSACTION_ROWS,
        "two rows share an id"
    );
    restarted.close().await.expect("close");
}

/// Config: `tables = ["KEPT"]`. One transaction writes 20,000 rows into another table and one row into the kept one.
/// Only the kept row must arrive. That a poll yields when its budget expires is tested without a database, by
/// `given_long_excluded_transaction_when_budget_expires_should_yield_and_resume_next_drain` in `src/stream.rs`.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_large_excluded_transaction_when_polling_should_deliver_only_the_kept_row() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[
            ("KEPT", "(ID NUMBER PRIMARY KEY)"),
            ("OTHER", "(ID NUMBER PRIMARY KEY)"),
        ],
    );
    fixture.sql(&format!(
        "BEGIN\n  FOR i IN 1..{EXCLUDED_ROWS} LOOP\n    INSERT INTO {other} VALUES (i);\n  END LOOP;\n  INSERT INTO {kept} VALUES (1);\n  COMMIT;\nEND;\n/\n",
        other = fixture.table("OTHER"),
        kept = fixture.table("KEPT"),
    ));

    let kept_table = fixture.table("KEPT");
    let mut source = OracleSource::new(1, fixture.config(None, Some(&[kept_table.as_str()])), None);
    source.open().await.expect("open");
    let (mut delivered, mut state) = (Vec::new(), None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while delivered.is_empty() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        delivered = batch.messages;
        state = batch.state.or(state);
        acknowledge(&source).await;
    }
    assert!(!delivered.is_empty(), "the forwarded row never arrived");
    assert_eq!(
        delivered.len(),
        1,
        "a row of the excluded table was delivered"
    );
    let event: Value = serde_json::from_slice(&delivered[0].payload).expect("json payload");
    assert_eq!(
        event["table"], kept_table,
        "the row is not from the kept table"
    );
    assert_eq!(row_id(&delivered[0].payload), 1);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}

/// A row with a CLOB column is committed after a plain row. The commit before the CLOB row must be delivered, then the
/// source must stop with an error that names the column.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_unsupported_column_when_polling_should_deliver_earlier_commits_then_stop() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[
            ("PLAIN", "(ID NUMBER PRIMARY KEY)"),
            ("WITH_CLOB", "(ID NUMBER PRIMARY KEY, C CLOB)"),
        ],
    );
    fixture.sql(&format!(
        "INSERT INTO {plain} VALUES (1);\nCOMMIT;\nINSERT INTO {clob} VALUES (1, 'text');\nCOMMIT;\n",
        plain = fixture.table("PLAIN"),
        clob = fixture.table("WITH_CLOB"),
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (Vec::new(), None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        delivered.extend(batch.messages);
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    let clob_column = format!("{}.{UNSUPPORTED_COLUMN}", fixture.table("WITH_CLOB"));
    assert!(
        matches!(&stop, Error::SchemaMismatch(message)
            if message.contains("unsupported column") && message.contains(&clob_column)),
        "{stop:?}"
    );
    assert_eq!(
        delivered.len(),
        1,
        "only the commit before the unsupported row must arrive"
    );
    let event: Value = serde_json::from_slice(&delivered[0].payload).expect("json payload");
    assert_eq!(event["table"], fixture.table("PLAIN"));
    assert_eq!(row_id(&delivered[0].payload), 1);
    source.close().await.expect("close");
}

/// A saved state that belongs to another database must stop the source with an error, before it delivers the row. The
/// saved database name is made up. `multi_pdb.rs` uses a real second PDB, without a saved state.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_state_of_another_database_when_polling_should_stop_without_delivering() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    fixture.sql(&format!(
        "INSERT INTO {} VALUES (1);\nCOMMIT;\n",
        fixture.table("T")
    ));

    let saved = SavedState {
        version: 1,
        server_name: fixture.server().to_owned(),
        last_acked_position: None,
        messages_produced: 0,
        source_database: Some("NOT_THIS_DATABASE".to_owned()),
    };
    let state = ConnectorState::serialize(&saved, STATE_CONNECTOR_NAME, 1).expect("serialize");
    let mut source = OracleSource::new(1, fixture.config(None, None), Some(state));
    source.open().await.expect("open");
    let (mut delivered, mut stop) = (0, None);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while stop.is_none() && Instant::now() < deadline {
        let batch = poll_before(&source, deadline).await.expect("poll");
        delivered += batch.messages.len();
        stop = source.on_batch_result(SourceBatchResult::Ack).await.err();
    }
    let stop = stop.expect("the source did not stop");
    assert!(
        matches!(&stop, Error::SchemaMismatch(message) if message.contains("NOT_THIS_DATABASE")),
        "{stop:?}"
    );
    assert_eq!(delivered, 0, "a row of the wrong database was delivered");
    source.close().await.expect("close");
}

/// With the checkpoint of the first commit, saved after the first commit was acknowledged, a restart after the second
/// commit finds that position below the server's processed low position. It must fail unless `allow_position_reset` is
/// set, and then it must attach.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_saved_position_below_the_low_position_when_opening_should_need_allow_position_reset()
{
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!("INSERT INTO {table} VALUES (1);\nCOMMIT;\n"));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    assert_eq!(collect(&source, &mut state, 1).await.len(), 1);
    settle(&source, &mut state).await;
    let first_state = state.take().expect("checkpoint of the first commit");

    fixture.sql(&format!("INSERT INTO {table} VALUES (2);\nCOMMIT;\n"));
    assert_eq!(collect(&source, &mut state, 1).await.len(), 1);
    settle(&source, &mut state).await;
    source.close().await.expect("close");

    fixture.wait_until_processed(&SavedState::acked_position(
        &state.take().expect("checkpoint of the second commit"),
    ));

    let saved = || Some(ConnectorState(first_state.0.clone()));
    let mut refused = OracleSource::new(1, fixture.config(None, None), saved());
    let error = refused.open().await.expect_err("the position is gone");
    assert!(
        error.to_string().contains("allow_position_reset"),
        "{error}"
    );

    let mut allowed_config = fixture.config(None, None);
    allowed_config.allow_position_reset = Some(true);
    let mut allowed = OracleSource::new(1, allowed_config, saved());
    allowed
        .open()
        .await
        .expect("open with allow_position_reset");
    fixture.sql(&format!("INSERT INTO {table} VALUES (3);\nCOMMIT;\n"));
    let mut allowed_state = None;
    let events = collect(&allowed, &mut allowed_state, 1).await;
    assert_eq!(
        events[0].1["after"]["ID"], 3,
        "after the reset the source must attach at the position of the server and not replay the gap, and it delivered {}",
        events[0].1
    );
    settle(&allowed, &mut allowed_state).await;
    allowed.close().await.expect("close");
}

/// A row with `NVARCHAR2`, `NCHAR` and `VARCHAR2` columns, on a database whose national character set is AL16UTF16.
/// The text of the national columns must arrive as readable UTF-8, with `NCHAR(6)` padded to six characters.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_national_character_columns_when_polling_should_deliver_readable_text() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(
        env,
        &[(
            "NAMES",
            "(ID NUMBER PRIMARY KEY, NV NVARCHAR2(20), NC NCHAR(6), V VARCHAR2(20))",
        )],
    );
    fixture.sql(&format!(
        "INSERT INTO {} VALUES (1, UNISTR('h\\00e9llo \\2603 \\65e5\\672c'), UNISTR('\\00e9\\00e8\\65e5'), UNISTR('na\\00efve'));\nCOMMIT;\n",
        fixture.table("NAMES")
    ));

    let mut source = OracleSource::new(1, fixture.config(None, None), None);
    source.open().await.expect("open");
    let mut state = None;
    let events = collect(&source, &mut state, 1).await;
    settle(&source, &mut state).await;
    source.close().await.expect("close");
    let after = &events[0].1["after"];
    assert_eq!(after["NV"], "héllo ☃ 日本");
    assert_eq!(after["NC"], "éè日   ");
    assert_eq!(after["V"], "naïve");
}

/// Cancelling `open` while the attach runs in the blocking task must not lose the session: the task still attaches and
/// stores it, and `close` finds it and detaches it. Without that, the outbound server stays attached to a client that
/// no longer exists, and the next start cannot attach.
///
/// A zero timeout drops the `open` future at its first suspension, which is the wait for the blocking task that was
/// just spawned, and the retry loop of `open` ends with it. So the server shows an attached session only when that
/// one attach succeeded, and the test waits for it before `close`. Then the server must show it detached again, and a
/// second source must attach.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_open_cancelled_during_attach_when_closing_should_detach_the_attached_session() {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("PLAIN", "(ID NUMBER PRIMARY KEY)")]);
    let mut source = OracleSource::new(1, fixture.config(None, None), None);

    let cancelled = tokio::time::timeout(Duration::ZERO, source.open()).await;
    assert!(
        cancelled.is_err(),
        "open finished within one poll, so the test checks nothing"
    );
    wait_for_attached(&fixture, true);
    source.close().await.expect("close");
    wait_for_attached(&fixture, false);

    let mut restarted = OracleSource::new(1, fixture.config(None, None), None);
    restarted
        .open()
        .await
        .expect("the server must be free after close");
    wait_for_attached(&fixture, true);
    restarted.close().await.expect("close");
}

fn wait_for_attached(fixture: &OracleFixture, expected: bool) {
    let deadline = Instant::now() + STATUS_DEADLINE;
    loop {
        let status = fixture.query_root_until(
            &format!(
                "SELECT status FROM dba_xstream_outbound WHERE server_name = '{}';\n",
                fixture.server()
            ),
            deadline,
        );
        let attached = status.trim() == STATUS_ATTACHED;
        if attached == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the server status is {:?}, expected attached = {expected}",
            status.trim()
        );
        std::thread::sleep(STATUS_POLL_INTERVAL);
    }
}

/// A run that died leaves its objects behind. The suite does not delete them, because a name does not prove who owns an
/// object. It stops and names them, and it counts neither the objects of the fixture nor its own.
#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_test_objects_of_an_earlier_run_when_checking_should_name_them_and_ask_for_the_teardown()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let leftover = format!("{}9", fixture.server());
    fixture.sql(&format!(
        "CREATE USER {leftover} IDENTIFIED BY \"Iggy_test_1\";\n"
    ));
    let found = fixture.find_leftovers(Some(fixture.server()));
    let at_start = fixture.find_leftovers(None);
    fixture.sql(&format!("DROP USER {leftover} CASCADE;\n"));

    let message = found.expect_err("the leftover was not found");
    assert!(
        message.contains(&format!("xstream_teardown.sql schema {leftover} ")),
        "{message}"
    );
    assert!(
        message.contains("(1)"),
        "the objects of the fixture were counted: {message}"
    );
    let at_start = at_start.expect_err("the objects of the fixture were not counted at start");
    assert!(
        at_start.contains("(3)") && at_start.contains(fixture.server()),
        "a check that excludes nothing must also name the object with the name of the fixture: {at_start}"
    );
    fixture
        .find_leftovers(Some(fixture.server()))
        .expect("nothing is left after the drop");
}
