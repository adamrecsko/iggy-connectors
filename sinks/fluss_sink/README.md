# Apache Fluss Sink Connector

The Apache Fluss sink connector consumes messages from Apache Iggy streams and
writes them to [Apache Fluss](https://fluss.apache.org/) log or primary-key
tables. It can write every message to one configured table or route JSON
messages to tables named in their payloads.

The connector uses the
[Fluss Rust client](https://clients.fluss.apache.org/user-guide/rust/api-reference/)
and exposes its writer, connection, and security configuration.

## Features

- Appends to log tables and upserts or deletes rows in primary-key tables.
- Routes messages to one static table or multiple tables selected by a JSON field.
- Creates tables when configured, using a fixed schema for static routing or
  an inferred schema for multi-table routing.
- Supports per-table primary keys, partition keys, bucket settings, and properties.
- Flushes queued writes before each consumed batch completes.
- Supports Fluss writer retries, idempotence, buffering, and backpressure.
- Supports `PLAINTEXT` and SASL `PLAIN` client configuration.
- Optionally stores Iggy checksum, origin timestamp, and stream metadata.
- Stores payloads as Fluss `BYTES` or `STRING`.

## Build

From the repository root:

```bash
cargo build --release -p iggy_connector_fluss_sink
```

The connector runtime loads the resulting dynamic library from
`target/release/`. Adjust the `path` setting for the working directory and
operating system used by the runtime.

## Configuration

The following example uses the default static routing. See
[`config.toml`](config.toml) for all available settings and table definitions.

```toml
type = "sink"
key = "fluss"
enabled = true
version = 0
name = "Fluss sink"
path = "target/release/libiggy_connector_fluss_sink"
verbose = false

[[streams]]
stream = "user_events"
topics = ["users", "orders"]
schema = "json"
batch_length = 100
max_wait = "1s"
min_count = 1
consumer_group = "fluss_sink"

[plugin_config]
bootstrap_servers = "127.0.0.1:9123"
verbose_logging = false
target_database = "fluss"
target_table = "iggy_messages"
auto_create_table = true
include_metadata = true
include_checksum = true
include_origin_timestamp = true
payload_format = "json"
```

All plugin fields have defaults. Existing configurations remain valid when new
fields are added because missing fields use the connector defaults.

### Connector settings

| Field                      | Type   | Default           | Description                                                                                                      |
| -------------------------- | ------ | ----------------- | ---------------------------------------------------------------------------------------------------------------- |
| `dynamic_routing`          | bool   | `false`           | `false` writes to one target table; `true` selects a table from each JSON payload.                               |
| `dynamic_route_field`      | string | `"table"`         | JSON string field containing `database.table` when `dynamic_routing = true`.                                     |
| `operation_column`         | string | `"op"`            | `STRING` column that selects upsert or delete per row of a primary-key table when `dynamic_routing = true`.      |
| `allowed_databases`        | array  | unset             | Databases that dynamic routing may write to. Messages for other databases are refused. Unset allows all.         |
| `max_tables`               | usize  | `1000`            | Maximum number of tables, at least 1, that dynamic routing keeps open. Messages for further tables are refused.  |
| `target_database`          | string | `"fluss"`         | Target database for static routing. The database must already exist.                                             |
| `target_table`             | string | `"iggy_messages"` | Target table for static routing.                                                                                 |
| `auto_create_table`        | bool   | `false`           | Create missing tables. The static table is checked at startup; multi-table targets are checked when first used.  |
| `include_metadata`         | bool   | `true`            | Include Iggy offset, timestamp, stream, topic, and partition columns in an automatically created static table.   |
| `include_checksum`         | bool   | `true`            | Include the checksum column in an automatically created static table.                                            |
| `include_origin_timestamp` | bool   | `true`            | Include the origin timestamp column in an automatically created static table.                                    |
| `payload_format`           | enum   | `"json"`          | Static-table payload column format: `bytea`, `json`, or `text`. Multi-table routing uses JSON fields as columns. |
| `verbose_logging`          | bool   | `false`           | Log one info line per batch with the message count, stream, topic and offset.                                    |

`target_database`, `target_table`, `include_metadata`, `include_checksum`,
`include_origin_timestamp`, and `payload_format` apply to static routing.
`dynamic_route_field`, `allowed_databases`, and `max_tables` apply to dynamic
routing. `tables` applies to automatic creation in either mode.

### Per-table creation settings

Add a `[plugin_config.tables."database.table"]` section for each table that
needs creation options. Entries for existing tables do not alter their schema.
An absent or empty `primary_keys` list creates a log table.

```toml
[plugin_config.tables."fluss.iggy_messages"]
primary_keys = []
bucket_count = 1

[plugin_config.tables."fluss.iggy_messages".properties]
"table.datalake.enabled" = "false"
```

| Field            | Type         | Description                                                                |
| ---------------- | ------------ | -------------------------------------------------------------------------- |
| `primary_keys`   | string array | Column names for a primary-key table; omit or leave empty for a log table. |
| `partitioned_by` | string array | Columns used to partition the table.                                       |
| `bucket_keys`    | string array | Columns used to distribute rows across buckets.                            |
| `bucket_count`   | integer      | Number of buckets. Works with or without `bucket_keys`.                    |
| `properties`     | string map   | Fluss table properties.                                                    |

Named columns must exist in the table schema. The sink creates the table, but
does not create its database or individual partition values. The
`partitioned_by` setting defines partition keys; it does not add partitions
for every value that messages may contain. Create those partitions separately
unless Fluss is configured to create them automatically.

### Fluss writer and connection settings

| Field                                     | Type   | Default                  | Description                                                                                                                              |
| ----------------------------------------- | ------ | ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `bootstrap_servers`                       | string | `"127.0.0.1:9123"`       | Fluss coordinator address.                                                                                                               |
| `writer_request_max_size`                 | i32    | `10485760`               | Maximum writer request size in bytes.                                                                                                    |
| `writer_acks`                             | string | `"all"`                  | Required acknowledgements: `"all"`, `-1`, `0` or `1`, as a string or an integer. `"all"` waits for all replicas.                         |
| `writer_retries`                          | i32    | `3`                      | Maximum retries for transient writer failures.                                                                                           |
| `writer_batch_size`                       | i32    | `2097152`                | Target writer batch size in bytes. Values below 256 KB also lower the dynamic batch size minimum to match.                               |
| `writer_batch_timeout_ms`                 | i64    | `100`                    | Maximum time to wait for a writer batch to fill before sending it.                                                                       |
| `writer_bucket_no_key_assigner`           | enum   | `"sticky"`               | Bucket selection for tables without bucket keys: `sticky` or `round_robin`.                                                              |
| `writer_enable_idempotence`               | bool   | `true`                   | Add writer IDs and per-bucket sequence numbers so Fluss can deduplicate retried batches.                                                 |
| `writer_max_inflight_requests_per_bucket` | usize  | `5`                      | Maximum unacknowledged requests per bucket. Idempotent writes require a value no greater than `5`.                                       |
| `writer_buffer_memory_size`               | usize  | `67108864`               | Total memory in bytes available for buffered write batches.                                                                              |
| `writer_buffer_wait_timeout_ms`           | u64    | `60000`                  | Maximum time in milliseconds to wait for writer buffer memory. When the wait ends, the row fails and the batch returns an error.         |
| `connect_timeout_ms`                      | u64    | `15000`                  | TCP connection timeout in milliseconds.                                                                                                  |
| `request_timeout_ms`                      | u64    | `30000`                  | Maximum time in milliseconds for the connection bootstrap, a flush with its acknowledgements, a table lookup, or a table creation.       |

Idempotent writes require `writer_acks = "all"` or `"-1"`,
`writer_retries > 0`, and
`writer_max_inflight_requests_per_bucket <= 5`.

The sink refuses to open with `writer_enable_idempotence = false` while
`writer_retries > 0`. Without idempotence a retried batch can land after a newer
one, so an older upsert could restore a row that a later delete removed. To turn
idempotence off, set `writer_retries = 0` too.

### Security settings

| Field                     | Type   | Default       | Description                                                                                                 |
| ------------------------- | ------ | ------------- | ----------------------------------------------------------------------------------------------------------- |
| `security_protocol`       | string | `"PLAINTEXT"` | Use `"PLAINTEXT"` without authentication or `"sasl"` for SASL authentication. Matching is case-insensitive. |
| `security_sasl_mechanism` | string | `"PLAIN"`     | SASL mechanism. The pinned Fluss client supports only `PLAIN`.                                              |
| `security_sasl_username`  | string | `""`          | SASL username. Required when `security_protocol = "sasl"`.                                                  |
| `security_sasl_password`  | string | `""`          | SASL password. Required when `security_protocol = "sasl"`; treated as a secret by the plugin.               |

Example:

```toml
[plugin_config]
bootstrap_servers = "fluss.example.com:9123"
security_protocol = "sasl"
security_sasl_mechanism = "PLAIN"
security_sasl_username = "iggy"
security_sasl_password = "replace-with-secret"
```

## Routing modes

### Static table

`dynamic_routing = false` is the default. Every message goes to
`target_database.target_table`. The sink loads an existing table or, when
`auto_create_table = true`, creates it during startup using the schema below.
It converts each message into one row containing the configured Iggy metadata
and a payload column. Set `payload_format` to select the payload column type.

If a per-table configuration adds `primary_keys`, the sink uses a Fluss upsert
writer. Static rows have no operation column, so this mode does not issue deletes.
Partitioned log tables are written row by row; other log tables use an Arrow
record batch.

### Multiple tables

Set `dynamic_routing = true` to route each JSON message by `dynamic_route_field`. The
field must contain a string in `database.table` form. The sink refuses to start when
`dynamic_route_field` equals `operation_column` or `operation_column` is empty. For example:

```toml
[plugin_config]
bootstrap_servers = "127.0.0.1:9123"
dynamic_routing = true
dynamic_route_field = "table"
auto_create_table = true

[plugin_config.tables."fluss.orders"]
primary_keys = ["id"]
bucket_keys = ["id"]
bucket_count = 1
```

```json
{ "table": "fluss.orders", "id": 42, "name": "updated", "op": "u" }
```

The Iggy stream must use `schema = "json"` so the sink receives JSON payloads.
For an existing table, the sink loads its Fluss schema. For a missing table
with automatic creation enabled, it infers columns and types from the JSON
messages in the first batch for that table, then applies its `tables` settings.
When `tables` gives the table a primary key, only the upserts (`"u"`) of the
batch shape it, because a delete carries only the key and a row with another
operation is never written. The sink creates such a table with the first batch
that has an upsert for it. Until then it skips deletes for that table, which
have no row to remove, without counting them as errors, counts messages with
any other operation as errors, and logs a warning.
Nested JSON objects and arrays become corresponding Fluss fields. The sink does
not create the table when a sampled field holds an integer above the `BIGINT`
range, because a `DOUBLE` column would round it. It skips the table's messages
in that batch and counts them as errors. Create such a table with a
`DECIMAL(20, 0)` or `STRING` column for that field. Later messages use the
cached schema; the sink does not evolve an existing table.

The sink drops payload fields that are not columns of the table schema. It
does not log or count them, and it writes the rest of the row. With automatic
creation, this includes a field that first appears after the batch that
creates the table. It also includes a field whose sampled values in that batch
were all null or empty, but the sink logs a warning with those column names
when it creates the table. Inside a nested object only that field is left out,
for example `customer.middle`, and the object keeps its other fields.

Each JSON value is decoded as the type of its column in that schema. A JSON
number or boolean becomes text only when its column is `STRING`, for example
`42` is stored as `"42"`. In a column of any other type it is decoded as that
type. A value that cannot be decoded as its column type, for example `"abc"`
or `true` for an `INT` column, is written as null, and the rest of the row
is kept. The sink
does not count or log these nulls. A null in a column that does not allow
nulls, such as a primary key column, fails the conversion of every message
for that table in the batch. The sink skips those messages and counts them
as errors.

A JSON number in an integer primary key column must fit that column exactly.
The sink skips a message whose key is fractional, such as `42.5`, or outside
the column's range, logs a warning, and counts it as an error. Decoding would
otherwise truncate `42.5` to `42` and upsert or delete a different row. A key
written with a fraction or an exponent, such as `9007199254740993.0` or `1e16`,
must be below 2^53 in magnitude, because the JSON parser stores it as a double
and rounds larger values before the sink sees them. Write large keys as plain
integers, such as `9007199254740993`, which the sink reads exactly. In a column
outside the primary key, a fractional number is truncated.

A `BYTES` or `BINARY(n)` column takes a JSON string of hex digits, for example
`"00ff"`. The sink writes null in place of a value that is not such a string,
or that does not decode to `n` bytes for `BINARY(n)`, keeps the rest of the
row and logs a warning. When the column does not allow nulls, the sink skips
the message, logs a warning, and counts it as an error.

The `dynamic_route_field` value comes from the message payload, and the sink does not
restrict it to the tables listed in `tables`. With `auto_create_table = true`,
any producer that can write to the stream can make the sink create tables in
any database that `allowed_databases` lists, or in any existing database when
`allowed_databases` is unset. Set `allowed_databases` when you enable automatic
creation. The sink refuses a message for another database, logs a warning, and
counts the message as an error.

The sink keeps one writer and one schema per routed table. When it already
routes to `max_tables` tables, it refuses messages for a new table in the same
way, and it does not look up or create that table. A dropped table frees its
place. Concurrent topics can pass the limit by the number of topics that open a
new table at the same time.

Tables without a primary key receive appends. A table with a primary key
must have a `STRING` operation column, named by `operation_column` (default
`op`). Rows with the value `"u"` are upserted and rows with `"d"` are deleted.
The sink skips rows with any other or a null value, logs one warning per batch,
and counts them as errors. The sink refuses writes to a primary-key table
without that column, or with that column in its primary key, and counts its
rows as errors. With the column in the key, a delete would target a different
row than the upsert it should remove. A refused table is not cached and does
not count against `max_tables`, so the sink checks it again on the next batch
and writes to it once the table is fixed. With dynamic routing, the sink refuses
to start when a `tables` entry lists `operation_column` in `primary_keys`.
With automatic creation, the sink creates a primary-key table only from a batch
with an upsert, as described above. The route and operation fields are regular columns when they
are present in the table schema.

Messages without a valid route are skipped. If a table cannot be found and
`auto_create_table = false`, messages for that table are skipped. The sink
still writes the other messages of the batch, adds the skipped messages to
its error count, and returns an error for the batch. The runtime logs that
error but does not replay the batch, because it commits offsets on read.

## Static-table payload formats

| Value   | Fluss type | Behavior                                                                |
| ------- | ---------- | ----------------------------------------------------------------------- |
| `bytea` | `BYTES`    | Stores raw payload bytes; JSON payloads are serialized to bytes.        |
| `json`  | `STRING`   | Serializes JSON payloads, or stores text and Proto payloads as strings. |
| `text`  | `STRING`   | Uses the same conversion as `json`.                                     |

`json` and `text` currently use the same Fluss schema and Arrow conversion. The
sink does not parse or validate JSON itself. Configure the Iggy stream with
`schema = "json"` when JSON validation is required before the sink receives the
message.

Any Iggy payload variant can be written with `bytea`. The `json` and `text`
formats skip raw, Avro, and FlatBuffer payloads, including valid UTF-8 bytes
in those variants.

## Generated static-table schema

With automatic creation and no `primary_keys` setting, static routing creates
a Fluss log table. Columns are generated in the following order:

| Column                  | Fluss type          | Included when                     |
| ----------------------- | ------------------- | --------------------------------- |
| `id`                    | `STRING`            | Always                            |
| `iggy_checksum`         | `DECIMAL(20, 0)`    | `include_checksum = true`         |
| `iggy_offset`           | `DECIMAL(20, 0)`    | `include_metadata = true`         |
| `iggy_timestamp`        | `TIMESTAMP_LTZ(6)`  | `include_metadata = true`         |
| `iggy_stream`           | `STRING`            | `include_metadata = true`         |
| `iggy_topic`            | `STRING`            | `include_metadata = true`         |
| `iggy_partition_id`     | `BIGINT`            | `include_metadata = true`         |
| `iggy_origin_timestamp` | `TIMESTAMP_LTZ(6)`  | `include_origin_timestamp = true` |
| `payload`               | `BYTES` or `STRING` | Always                            |

Message IDs are encoded as 32-character lowercase hexadecimal strings.
`DECIMAL(20, 0)` preserves the complete unsigned 64-bit range for offsets and
checksums. Timestamps are interpreted as microseconds since the Unix epoch.

### Manual table creation with Flink SQL

When `auto_create_table = false`, create the database and table through a
[Fluss catalog in Flink SQL](https://fluss.apache.org/docs/engine-flink/getting-started/)
before starting the connector. The following definition matches the default
`target_database = "fluss"`, `target_table = "iggy_messages"`, and
`payload_format = "json"` settings:

```sql
USE CATALOG fluss_catalog;

CREATE DATABASE IF NOT EXISTS `fluss`;
USE `fluss`;

CREATE TABLE `iggy_messages` (
    `id` STRING COMMENT 'Apache Iggy message ID',
    `iggy_checksum` DECIMAL(20, 0) COMMENT 'Apache Iggy message checksum',
    `iggy_offset` DECIMAL(20, 0) COMMENT 'Apache Iggy message offset',
    `iggy_timestamp` TIMESTAMP_LTZ(6)
        COMMENT 'Apache Iggy message timestamp',
    `iggy_stream` STRING COMMENT 'Apache Iggy stream name',
    `iggy_topic` STRING COMMENT 'Apache Iggy topic name',
    `iggy_partition_id` BIGINT COMMENT 'Apache Iggy partition ID',
    `iggy_origin_timestamp` TIMESTAMP_LTZ(6)
        COMMENT 'Apache Iggy message origin timestamp',
    `payload` STRING COMMENT 'Apache Iggy message payload'
)
COMMENT 'Stores Apache Iggy messages written by the Fluss sink connector';
```

Replace `fluss_catalog` with the name of the Fluss catalog configured in the
Flink SQL client. If `payload_format = "bytea"`, define `payload` as `BYTES`
instead of `STRING`.

Omit `iggy_checksum` when `include_checksum = false`. Omit `iggy_offset`,
`iggy_timestamp`, `iggy_stream`, `iggy_topic`, and `iggy_partition_id` when
`include_metadata = false`. Omit `iggy_origin_timestamp` when
`include_origin_timestamp = false`. The sink reads the column order from the
existing table, so the columns can appear in any order.

Message headers are not stored.

The connector does not migrate or alter existing tables. A manually created
static table must use supported column names and compatible Fluss data types,
and must contain a `payload` column. The sink fails at start-up when a column
of an existing table has a type other than the one in the table above.
Tables created by connector versions that used `STRING` for checksum, offset,
and timestamps must be recreated or migrated before using this schema.

## Write behavior

For each consumed batch, the sink converts messages into Arrow rows, opens an
append or upsert writer for each destination table, and flushes queued writes.
Message conversion and row-write errors are counted by the sink and logged.
Any such error, a failed flush, or a request that exceeds `request_timeout_ms`
returns an error for the batch. If the Fluss coordinator does not finish the
connection bootstrap within `request_timeout_ms`, the sink fails to start. The
sink reports its accumulated
processed and error counts when it closes, then closes the Fluss connection
with a 30-second graceful shutdown timeout.

The effective message count per call is controlled by the stream
`batch_length`. Fluss may combine those rows into byte-sized writer batches
according to `writer_batch_size` and `writer_batch_timeout_ms`.

## Limitations

- Databases must already exist. Partition values must exist before writes
  unless Fluss creates them automatically through its partitioning settings.
- Existing table schemas are not migrated.
- Multi-table routing requires JSON payloads and a string route field.
- Multi-table routing accepts any `database.table` from the payload. Payloads
  can create tables when `auto_create_table` is enabled, and the sink caches a
  writer and a schema for every table it routes to.

## Testing

Run the Fluss sink unit tests from the repository root:

```bash
cargo test -p iggy_connector_fluss_sink
```

The integration tests in `sinks/fluss_sink/tests/fluss/` exercise table
creation, partitioned writes, primary-key updates and deletes, and
multi-table schema inference against a Fluss cluster. They require Docker, the
test server at the core pin, and fresh builds of the runtime and the plugin:

```bash
./scripts/build-test-server.sh
cargo build -p iggy-connectors -p iggy_connector_fluss_sink
cargo nextest run -p iggy_connector_fluss_sink --test fluss
```
