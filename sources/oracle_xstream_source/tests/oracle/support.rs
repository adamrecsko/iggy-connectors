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

//! Helpers that every test uses to drive the source.

use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::source::SourceBatchResult;
use iggy_connector_sdk::{ConnectorState, Error, ProducedMessages, Source};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const STATE_CONNECTOR_NAME: &str = "Oracle source";
pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(180);
/// Polls in a row that return nothing, which show that the stream has no more records to read.
const QUIET_POLLS: u32 = 2;

/// One PL/SQL block that inserts the ids 1 to `rows` into a table of one numeric column and commits them together.
pub fn insert_rows(table: &str, rows: impl std::fmt::Display) -> String {
    format!(
        "BEGIN\n  FOR i IN 1..{rows} LOOP\n    INSERT INTO {table} VALUES (i);\n  END LOOP;\n  COMMIT;\nEND;\n/\n"
    )
}

/// The state that the source saves, as the tests read and write it. The fields mirror `State` of the plugin.
#[derive(Debug, Serialize, Deserialize)]
pub struct SavedState {
    pub version: u16,
    pub server_name: String,
    pub last_acked_position: Option<Vec<u8>>,
    pub messages_produced: u64,
    pub source_database: Option<String>,
}

impl SavedState {
    pub fn decode(state: &ConnectorState) -> Option<Self> {
        ConnectorState(state.0.clone()).deserialize(STATE_CONNECTOR_NAME, 0)
    }

    /// The commit position that an acknowledged batch saved.
    pub fn acked_position(state: &ConnectorState) -> Vec<u8> {
        Self::decode(state)
            .and_then(|saved| saved.last_acked_position)
            .expect("an acknowledged batch must save the commit position")
    }
}

pub async fn acknowledge(source: &OracleSource) {
    before(
        Instant::now() + DEFAULT_DEADLINE,
        source.on_batch_result(SourceBatchResult::Ack),
    )
    .await
    .expect("acknowledgement");
}

/// Polls once and fails the test when the poll does not return before `deadline`, so that a loop which checks its
/// deadline only between polls cannot accept a batch that arrives late.
pub async fn poll_before(
    source: &OracleSource,
    deadline: Instant,
) -> Result<ProducedMessages, Error> {
    before(deadline, source.poll()).await
}

/// Awaits `call` for at most the time that is left until `deadline`, and panics when it is not done by then.
async fn before<T>(deadline: Instant, call: impl Future<Output = T>) -> T {
    let result = tokio::time::timeout_at(deadline.into(), call)
        .await
        .unwrap_or_else(|_| panic!("a call did not return before its deadline"));
    assert!(
        Instant::now() <= deadline,
        "a call returned after its deadline"
    );
    result
}

/// A batch that fills with the last row ends before the commit record is read, and only a later batch checkpoints the
/// transaction. Polling until the stream is quiet makes the test independent of the row count. The caller has read
/// every expected message, so a message here is a duplicate or an extra change, and the test fails. A batch that holds
/// only a checkpoint is allowed.
pub async fn settle(source: &OracleSource, state: &mut Option<ConnectorState>) {
    let mut quiet = 0;
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while quiet < QUIET_POLLS {
        assert!(
            Instant::now() < deadline,
            "the stream was not quiet after {DEFAULT_DEADLINE:?}"
        );
        let batch = before(deadline, source.poll()).await.expect("poll");
        assert!(
            batch.messages.is_empty(),
            "{} more messages arrived after the expected ones, the first is {}",
            batch.messages.len(),
            String::from_utf8_lossy(&batch.messages[0].payload)
        );
        quiet = if batch.state.is_none() { quiet + 1 } else { 0 };
        *state = batch.state.or_else(|| state.take());
        before(deadline, acknowledge(source)).await;
    }
}

/// Polls until `count` messages arrived and fails the test when the deadline passes first or more than `count` arrived,
/// because a surplus message is a duplicate or an extra change. Every batch is acknowledged, and `state` keeps the last
/// checkpoint.
pub async fn collect(
    source: &OracleSource,
    state: &mut Option<ConnectorState>,
    count: usize,
) -> Vec<(u128, Value)> {
    let mut events = Vec::with_capacity(count);
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while events.len() < count && Instant::now() < deadline {
        let batch = before(deadline, source.poll()).await.expect("poll");
        for message in &batch.messages {
            events.push((message.id.expect("message id"), event(&message.payload)));
        }
        *state = batch.state.or_else(|| state.take());
        before(deadline, acknowledge(source)).await;
    }
    assert_eq!(
        events.len(),
        count,
        "expected exactly {count} events within {DEFAULT_DEADLINE:?}"
    );
    events
}

pub fn event(payload: &[u8]) -> Value {
    serde_json::from_slice(payload).unwrap_or_else(|error| {
        panic!(
            "payload is not JSON ({error}): {}",
            String::from_utf8_lossy(payload)
        )
    })
}

pub fn row_id(payload: &[u8]) -> i64 {
    event(payload)["after"]["ID"]
        .as_i64()
        .expect("numeric ID column")
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::before;

    #[tokio::test]
    async fn given_call_done_in_time_when_awaiting_should_return_its_value() {
        let value = before(Instant::now() + Duration::from_secs(5), async { 7 }).await;
        assert_eq!(value, 7);
    }

    #[tokio::test]
    #[should_panic(expected = "returned after its deadline")]
    async fn given_ready_call_when_the_deadline_has_passed_should_fail() {
        let deadline = Instant::now();
        tokio::time::sleep(Duration::from_millis(5)).await;
        before(deadline, std::future::ready(())).await;
    }

    #[tokio::test]
    #[should_panic(expected = "did not return before its deadline")]
    async fn given_call_past_the_deadline_when_awaiting_should_fail() {
        before(
            Instant::now() + Duration::from_millis(50),
            tokio::time::sleep(Duration::from_secs(5)),
        )
        .await;
    }
}
