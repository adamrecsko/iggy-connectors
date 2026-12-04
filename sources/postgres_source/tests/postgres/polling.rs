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

use iggy_connector_postgres_source::{PostgresSource, PostgresSourceConfig};
use iggy_connector_sdk::{Source, source::SourceBatchResult};
use iggy_connector_testing::postgres::PostgresContainer;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn given_vector_rows_when_polling_should_preserve_coordinates_and_checkpoint_replays() {
    let postgres = PostgresContainer::start_with_pgvector().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA extensions; CREATE EXTENSION vector WITH SCHEMA extensions;
         CREATE TYPE public.vector AS ENUM ('north');
         CREATE TABLE embeddings (id BYTEA PRIMARY KEY, embedding extensions.vector(3), half extensions.halfvec(2), sparse extensions.sparsevec(8));
         INSERT INTO embeddings VALUES
         ('\\x0080', '[0.1,-2,0]', '[0.5,-3]', '{2:4,8:-1}/8'),
         ('\\x00ff', NULL, NULL, NULL);
         ALTER TABLE embeddings ADD COLUMN direction public.vector NOT NULL DEFAULT 'north'",
    )
    .execute(&pool).await.unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "mode": "polling", "tables": ["embeddings"], "batch_size": 1,
        "connection_string": postgres.connection_string, "poll_interval": "2s", "backlog_poll_interval": "0s",
    })).unwrap();
    let mut source = PostgresSource::new(1, config.clone(), None);
    source.open().await.unwrap();
    let first = source.poll().await.unwrap();
    let row: Value = serde_json::from_slice(&first.messages[0].payload).unwrap();
    assert_eq!(row["data"]["embedding"], json!([0.1, -2.0, 0.0]));
    assert_eq!(row["data"]["half"], json!([0.5, -3.0]));
    assert_eq!(row["data"]["direction"], "north");
    let sparse = row["data"]["sparse"].as_str().unwrap();
    assert_eq!(sparse, "{2:4,8:-1}/8");
    let matches: bool = sqlx::query_scalar(
        "SELECT sparse OPERATOR(extensions.=) $1::text::extensions.sparsevec FROM embeddings WHERE sparse IS NOT NULL",
    )
    .bind(sparse)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(matches);
    source
        .on_batch_result(SourceBatchResult::Nack)
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(30), source.poll())
            .await
            .is_err()
    );
    let replay = source.poll().await.unwrap();
    let replayed: Value = serde_json::from_slice(&replay.messages[0].payload).unwrap();
    assert_eq!(row["data"], replayed["data"]);
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    let next = timeout(Duration::from_secs(1), source.poll())
        .await
        .expect("a full batch should use the backlog interval")
        .unwrap();
    let second: Value = serde_json::from_slice(&next.messages[0].payload).unwrap();
    assert!(second["data"]["embedding"].is_null());
    assert_ne!(row["data"]["id"], second["data"]["id"]);
    source.close().await.unwrap();
    let mut config = config;
    config.payload_format = Some("row".into());
    config.custom_query = Some(
        "SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit -- last line".into(),
    );
    config.poll_interval = Some("0s".into());
    let mut restored = PostgresSource::new(1, config, replay.state);
    restored.open().await.unwrap();
    let next_after_restart = restored.poll().await.unwrap();
    let restored_row: Value =
        serde_json::from_slice(&next_after_restart.messages[0].payload).unwrap();
    assert_eq!(restored_row["id"], r"\x00ff");
    assert!(restored_row["embedding"].is_null());
    restored
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    assert!(restored.poll().await.unwrap().messages.is_empty());
    restored.close().await.unwrap();
}

#[tokio::test]
async fn given_selected_json_column_when_polling_should_only_require_read_access_to_payload_and_key()
 {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE ROLE limited_reader LOGIN PASSWORD 'reader';
         CREATE TABLE events (id bigint PRIMARY KEY, payload json, private text);
         GRANT SELECT (id, payload) ON events TO limited_reader;
         INSERT INTO events VALUES (1, '{\"value\": 9007199254740993.001}', repeat('a', 100000))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "mode": "polling", "tables": ["events"], "poll_interval": "0s",
        "connection_string": format!("{}/postgres", postgres.connection_string.replace("postgres:postgres@", "limited_reader:reader@")),
        "payload_column": "payload", "payload_format": "json_direct",
    })).unwrap();
    let mut source = PostgresSource::new(2, config.clone(), None);
    source.open().await.unwrap();
    let batch = source.poll().await.unwrap();
    assert_eq!(
        batch.messages[0].payload,
        br#"{"value": 9007199254740993.001}"#
    );
    source.close().await.unwrap();

    let mut config = config;
    config.payload_format = Some("bytea".to_string());
    let mut invalid = PostgresSource::new(3, config, None);
    assert!(
        invalid
            .open()
            .await
            .unwrap_err()
            .to_string()
            .contains("payload_format")
    );
}

#[tokio::test]
async fn given_large_cleanup_batch_when_rows_change_before_ack_should_keep_new_versions() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE work (seq bigint NOT NULL UNIQUE, name CHAR(12) PRIMARY KEY, payload text);
         INSERT INTO work SELECT n, 'task_' || n, 'ready' FROM generate_series(1, 8192) n",
    )
    .execute(&pool)
    .await
    .unwrap();
    let config: PostgresSourceConfig = serde_json::from_value(json!({
        "mode": "polling", "tables": ["work"], "connection_string": postgres.connection_string,
        "batch_size": 8192, "poll_interval": "0s", "tracking_column": "seq",
        "primary_key_column": "name", "payload_column": "payload", "payload_format": "text",
        "delete_after_read": true,
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config.clone(), None);
    source.open().await.unwrap();
    let batch = source.poll().await.unwrap();
    assert_eq!(batch.messages.len(), 8192);
    sqlx::query("UPDATE work SET seq = 9000, payload = 'changed' WHERE seq = 1")
        .execute(&pool)
        .await
        .unwrap();
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    source.close().await.unwrap();
    let remaining: Vec<i64> = sqlx::query_scalar("SELECT seq FROM work")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, [9000]);

    let mut restored = PostgresSource::new(1, config, batch.state);
    restored.open().await.unwrap();
    let pending = restored.poll().await.unwrap();
    assert!(pending.messages.is_empty());
    restored
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    let retired = restored.poll().await.unwrap();
    assert!(retired.messages.is_empty());
    restored
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    let updated = restored.poll().await.unwrap();
    assert_eq!(updated.messages.len(), 1);
    assert_eq!(updated.messages[0].payload, b"changed");
    restored.close().await.unwrap();
}

#[tokio::test]
async fn given_prepared_poll_when_table_gains_column_should_emit_new_row_shape() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE growing (id integer PRIMARY KEY); INSERT INTO growing VALUES (1), (2)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let config = serde_json::from_value(json!({
        "mode": "polling", "tables": ["growing"], "connection_string": postgres.connection_string,
        "max_connections": 1, "batch_size": 1, "poll_interval": "0s", "payload_format": "row",
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config, None);
    source.open().await.unwrap();
    for id in 1..=2 {
        let batch = source.poll().await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&batch.messages[0].payload).unwrap(),
            json!({"id": id})
        );
        source
            .on_batch_result(SourceBatchResult::Ack)
            .await
            .unwrap();
    }
    sqlx::raw_sql(
        "ALTER TABLE growing ADD COLUMN label text; INSERT INTO growing VALUES (3, 'new')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let batch = source.poll().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&batch.messages[0].payload).unwrap(),
        json!({"id": 3, "label": "new"})
    );
    source.close().await.unwrap();
}

#[tokio::test]
async fn given_unique_index_with_different_collation_when_opening_should_refuse_polling() {
    let postgres = PostgresContainer::start_with_pgvector().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(r#"CREATE COLLATION folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
        CREATE TABLE work (id text COLLATE folded NOT NULL);
        CREATE UNIQUE INDEX work_keys ON work(id COLLATE "C");
        INSERT INTO work VALUES ('a'), ('A')"#).execute(&pool).await.unwrap();
    let config = serde_json::from_value(json!({"mode":"polling","tables":["work"],"batch_size":1,"connection_string":postgres.connection_string})).unwrap();
    let mut source = PostgresSource::new(1, config, None);
    assert!(
        source
            .open()
            .await
            .unwrap_err()
            .to_string()
            .contains("matching collation")
    );
}

#[tokio::test]
async fn given_malformed_json_in_bytea_when_repaired_should_deliver_the_full_batch_verbatim() {
    let postgres = PostgresContainer::start().await.unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(r#"CREATE TABLE documents(id int PRIMARY KEY, payload bytea);
        INSERT INTO documents VALUES (1,convert_to('{"value":9007199254740993.125}','UTF8')), (2,convert_to('{"value":','UTF8'))"#)
        .execute(&pool).await.unwrap();
    let config = serde_json::from_value(json!({
        "mode":"polling","tables":["documents"],"connection_string":postgres.connection_string,
        "payload_column":"payload","payload_format":"json","json_as_raw":true,"poll_interval":"0s"
    }))
    .unwrap();
    let mut source = PostgresSource::new(1, config, None);
    source.open().await.unwrap();
    assert!(
        source
            .poll()
            .await
            .unwrap_err()
            .to_string()
            .contains("invalid JSON in payload column")
    );
    sqlx::query(r#"UPDATE documents SET payload=convert_to('{"value":null}','UTF8') WHERE id=2"#)
        .execute(&pool)
        .await
        .unwrap();
    let batch = source.poll().await.unwrap();
    assert_eq!(batch.schema, iggy_connector_sdk::Schema::Raw);
    assert_eq!(batch.messages.len(), 2);
    assert_eq!(
        batch.messages[0].payload,
        br#"{"value":9007199254740993.125}"#
    );
    assert_eq!(batch.messages[1].payload, br#"{"value":null}"#);
    source
        .on_batch_result(SourceBatchResult::Ack)
        .await
        .unwrap();
    assert!(source.poll().await.unwrap().messages.is_empty());
    source.close().await.unwrap();
}
