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
use iggy_connector_testing::postgres::{
    ENV_SINK_CONNECTION_STRING, ENV_SOURCE_CONNECTION_STRING, PostgresContainer,
};
use integration::harness::{TestBinaryError, TestFixture, seeds};
use integration::iggy_harness;
use sqlx::PgPool;
use tokio::time::{sleep, timeout};

struct PostgresPipelineFixture {
    container: PostgresContainer,
    pool: PgPool,
}

#[async_trait]
impl TestFixture for PostgresPipelineFixture {
    async fn setup() -> Result<Self, TestBinaryError> {
        let container = PostgresContainer::start_with_pgvector().await?;
        let pool = container.create_pool().await?;
        sqlx::raw_sql(
            "CREATE EXTENSION vector;
             CREATE TABLE items (id bigint PRIMARY KEY, label text, embedding vector(3), attributes jsonb, bytes bytea, reading double precision);
             CREATE TABLE items_copy (LIKE items INCLUDING ALL);
             CREATE TABLE items_offsets (
                stream text NOT NULL, topic text NOT NULL, target_table text NOT NULL, partition_id bigint NOT NULL,
                last_offset bigint NOT NULL, last_commit_lsn pg_lsn, last_event_index bigint,
                PRIMARY KEY (stream, topic, partition_id, target_table)
             );
             CREATE PUBLICATION pipeline_publication FOR TABLE items",
        )
        .execute(&pool)
        .await
        .expect("initialize PostgreSQL pipeline");
        sqlx::query("SELECT pg_create_logical_replication_slot('pipeline_slot', 'pgoutput')")
            .execute(&pool)
            .await
            .expect("create replication slot");
        Ok(Self { container, pool })
    }

    fn connectors_runtime_envs(&self) -> HashMap<String, String> {
        [ENV_SOURCE_CONNECTION_STRING, ENV_SINK_CONNECTION_STRING]
            .into_iter()
            .map(|name| (name.to_string(), self.container.connection_string.clone()))
            .collect()
    }
}

impl PostgresPipelineFixture {
    async fn wait_for_copy(&self, expected: &[(i64, &str, &str)]) {
        timeout(Duration::from_secs(30), async {
            loop {
                let rows: Vec<(i64, String, String)> =
                    sqlx::query_as("SELECT id, label, embedding::text FROM items_copy ORDER BY id")
                        .fetch_all(&self.pool)
                        .await
                        .expect("read destination");
                if rows
                    .iter()
                    .map(|(id, label, vector)| (*id, label.as_str(), vector.as_str()))
                    .eq(expected.iter().copied())
                {
                    return;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("destination should converge");
    }
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/postgres/pipeline.toml")),
    seed = seeds::connector_stream
)]
async fn given_pgoutput_when_rows_change_should_apply_them_to_pgvector(
    fixture: PostgresPipelineFixture,
) {
    sqlx::query(r#"INSERT INTO items VALUES (1, 'first', '[1,2,3]', '{"price": 9007199254740993.125}'), (2, 'second', '[0,2,0]', '{}')"#)
        .execute(&fixture.pool)
        .await
        .expect("insert data");
    fixture
        .wait_for_copy(&[(1, "first", "[1,2,3]"), (2, "second", "[0,2,0]")])
        .await;
    sqlx::raw_sql(
        "BEGIN;
         UPDATE items SET id = 3, label = 'third' WHERE id = 1;
         DELETE FROM items WHERE id = 2;
         COMMIT",
    )
    .execute(&fixture.pool)
    .await
    .expect("change key and delete a second row in one transaction");
    fixture.wait_for_copy(&[(3, "third", "[1,2,3]")]).await;
    let price: String =
        sqlx::query_scalar("SELECT attributes ->> 'price' FROM items_copy WHERE id = 3")
            .fetch_one(&fixture.pool)
            .await
            .expect("read nested JSON number");
    assert_eq!(price, "9007199254740993.125");
    sqlx::raw_sql(
        "BEGIN;
         INSERT INTO items SELECT n, 'bulk', '[1,0,0]'::vector, jsonb_build_object('n', n)
             FROM generate_series(100, 2147) AS n;
         UPDATE items SET embedding = '[0,1,0]' WHERE id BETWEEN 100 AND 115;
         DELETE FROM items WHERE id BETWEEN 116 AND 125;
         COMMIT",
    )
    .execute(&fixture.pool)
    .await
    .expect("commit a transaction larger than the CDC batch target");
    timeout(Duration::from_secs(60), async {
        loop {
            let equal: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS ((TABLE items EXCEPT TABLE items_copy)
                                    UNION ALL (TABLE items_copy EXCEPT TABLE items))",
            )
            .fetch_one(&fixture.pool)
            .await
            .expect("compare every source and destination row");
            if equal {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("all committed changes should reach the destination");
}

#[iggy_harness(
    server(connectors_runtime(config_path = "tests/postgres/polling_pipeline.toml")),
    seed = seeds::connector_stream
)]
async fn given_polling_rows_when_upserted_should_preserve_bytea_and_nonfinite_floats(
    fixture: PostgresPipelineFixture,
) {
    sqlx::query("INSERT INTO items(id, bytes, reading) VALUES (1, decode('00ff805c', 'hex'), 'Infinity'), (2, ''::bytea, 'NaN'), (3, NULL, NULL)")
        .execute(&fixture.pool).await.unwrap();
    timeout(Duration::from_secs(30), async {
        loop {
            let matches: i64 = sqlx::query_scalar("SELECT count(*) FROM items JOIN items_copy USING (id) WHERE items.bytes IS NOT DISTINCT FROM items_copy.bytes AND items.reading IS NOT DISTINCT FROM items_copy.reading")
                .fetch_one(&fixture.pool).await.unwrap();
            if matches == 3 { break; }
            sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("typed destination should preserve every binary and floating-point value");
}
