# PostgreSQL Source Connector

The PostgreSQL source connector fetches data from PostgreSQL databases and streams it to Iggy topics. It supports table polling and Change Data Capture (CDC) modes with flexible payload extraction.

## Features

- **Table Polling**: Incrementally fetch data from PostgreSQL tables
- **Change Data Capture**: Monitor database changes using PostgreSQL logical replication
- **Flexible Payload Extraction**: Extract BYTEA, TEXT, or JSONB columns directly as payload
- **Custom Queries**: Use custom SQL queries with parameter substitution
- **Delete After Read**: Delete rows after delivery and checkpoint acknowledgement
- **Mark as Processed**: Mark rows after acknowledgement using a boolean column
- **Multiple Tables**: Poll multiple tables sequentially
- **Batch Processing**: Fetch data in configurable batch sizes
- **Offset Tracking**: Resume from acknowledged per-table offsets; retries can duplicate rows

## Configuration

Use the broker credentials and main runtime configuration from the
[source guide](https://iggy.apache.org/docs/connectors/sources/source/#configuration).
Build from the root of this repository:

```bash
cargo build --release -p iggy_connector_postgres_source
```

The examples use the `iggy` database and `iggy`/`iggy` credentials. Create the
`users` and `orders` tables using the SQL on the
[Postgres source page](https://iggy.apache.org/docs/connectors/sources/postgres/).
Save one connector entry in the runtime's connector directory and run the runtime
from the root of this repository. The runtime creates the destination stream and topic
when they do not exist. An existing topic must use `durability = "persisted"`.

```toml
type = "source"
key = "postgres"
enabled = true
version = 0
name = "Postgres source"
path = "target/release/libiggy_connector_postgres_source"
plugin_config_format = "toml"

[[streams]]
stream = "user_events"
topic = "users"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["users", "orders"]
poll_interval = "1s"
backlog_poll_interval = "0s"
batch_size = 1000
tracking_column = "id"
initial_offset = "0"
max_connections = 10
snake_case_columns = false
include_metadata = true

# Payload extraction requires a matching column and stream schema.
# payload_column = "payload"
# payload_format = "bytea"

# Delete/mark processed (optional)
delete_after_read = false
# processed_column = "is_processed"
primary_key_column = "id"

# Custom query (optional)
# custom_query = "SELECT * FROM $table WHERE id > $offset ORDER BY id LIMIT $limit"

# CDC options (only used when mode = "cdc")
replication_slot = "iggy_slot"
capture_operations = ["INSERT", "UPDATE", "DELETE"]
cdc_backend = "builtin"
```

## Configuration Options

| Option | Type | Default | Description |
| ------ | ---- | ------- | ----------- |
| `connection_string` | string | required | PostgreSQL connection string |
| `mode` | string | required | `polling` or `cdc` |
| `tables` | array | required | Polling tables; empty polls none. Empty captures all tables in CDC |
| `poll_interval` | string | `10s` | Delay before the first poll, after partial batches, and after delivery errors. Invalid values use the default. |
| `backlog_poll_interval` | string | `poll_interval` | Delay after a full acknowledged batch when the source can advance. Set to `0s` to drain a backlog at database and broker speed. |
| `batch_size` | u32 | `1000` | Polling limit per table. CDC requires at least 1 and checks the limit at transaction boundaries |
| `tracking_column` | string | `id` | Unique, non-null column for incremental updates |
| `initial_offset` | string | none | Exclusive starting value when a saved table offset is absent |
| `max_connections` | u32 | `10` | Max database connections |
| `snake_case_columns` | bool | `false` | Polling only. CDC preserves published column names |
| `include_metadata` | bool | `true` | Polling layout; false currently adds `data.data` while retaining the envelope |
| `payload_column` | string | none | Column to extract as payload |
| `payload_format` | string | `json` | Use `row` for a whole polling row or select a payload column and its format below |
| `delete_after_read` | bool | `false` | Delete selected rows after Ack |
| `processed_column` | string | none | Boolean column to filter on FALSE and mark after Ack |
| `primary_key_column` | string | tracking_column | Unique, non-null key for delete/mark operations |
| `custom_query` | string | none | Custom SQL with parameter substitution |
| `replication_slot` | string | `iggy_slot` | Replication slot name (only used when `mode = "cdc"`) |
| `capture_operations` | array | `["INSERT","UPDATE","DELETE"]` | CDC operations to capture |
| `cdc_backend` | string | `builtin` | Output plugin, either `builtin` for test_decoding or `pgoutput` for a native publication |
| `publication` | string | none | Existing PostgreSQL publication name, required with pgoutput |
| `json_as_raw` | bool | `false` | Pass encoded JSON bytes through raw streams. Polling requires a selected JSON payload column |
| `create_replication_slot` | bool | `true` | Create the logical slot if missing. Set to false for an operator-managed slot |
| `verbose_logging` | bool | `false` | Log at info level instead of debug |
| `max_retries` | u32 | `3` | Total attempts for transient errors, including the first; zero still makes one attempt |
| `retry_delay` | string | `1s` | Base delay between retries (e.g., `500ms`, `2s`) |

## Delivery Failures

Each batch selected by the polling query is delivered at least once, so
consumers must tolerate duplicates. Complete polling capture additionally
requires transactions to become visible in tracking-column order. A transaction
that commits below an already acknowledged cursor is not selected by a later
poll, even when the tracking column is unique. A failed send NACKs the batch and
leaves its database progress uncommitted for redelivery.
After five consecutive NACKs, the source stops and requires a manual connector
restart.

Cleanup work and replication-slot advances are stored with the acknowledged
checkpoint before they run. After a restart, the connector replays that work
before polling new rows and then saves a state-only checkpoint to retire it.
Checkpoints created by older connector versions remain compatible unless they
contain unfinished row cleanup without the row-version receipt required for
safe replay. In that case, verify the affected rows and clear the connector
state before restarting.

## Output Modes

### JSON Mode (Default)

With the default payload format and no `payload_column`, polling wraps each row in a `DatabaseRecord` JSON structure.

```json
{
  "table_name": "users",
  "operation_type": "SELECT",
  "timestamp": "2024-01-15T10:30:00Z",
  "data": {
    "id": 123,
    "name": "John Doe",
    "email": "john@example.com"
  },
  "old_data": null
}
```

Use `schema = "json"` for whole-row output. With the default envelope, `include_metadata = false` nests the fields under `data.data`. The timestamp in the envelope records the polling time.

### Whole-row JSON and pgvector

Use `payload_format = "row"` and `schema = "json"` to send a JSON object with the table's column names at the top level. Omit `payload_column` in this mode. This shape can feed a PostgreSQL sink that maps message fields to destination columns.

Whole-row polling encodes pgvector `vector` and `halfvec` values as JSON arrays of coordinates. A `sparsevec` becomes a PostgreSQL input string such as `{2:4,8:-1}/8`, with one-based indices and the dimension after the slash. The PostgreSQL sink can insert this value into a sparse vector column. SQL NULL becomes JSON null. Install pgvector in the database that owns the vector columns.

### Payload Column Extraction

In polling mode, an existing `payload_column` bypasses the envelope. The `payload_format` option determines how the column is read:

| Format | Column Type | Schema | Description |
| ------ | ----------- | ------ | ----------- |
| `bytea` / `raw` | `BYTEA` | `raw` | Raw bytes passthrough |
| `text` | `TEXT` | `text` | UTF-8 text |
| `json_direct` / `jsonb` / `jsonb_direct` | `JSON`, `JSONB` | `json` | The JSON value serialized to bytes |
| `json` (default) | `BYTEA` | `json` | Bytes must already contain valid JSON |

Null BYTEA and TEXT payloads become empty bytes. Iggy rejects empty payloads, so the batch receives Nack. Use non-null, non-empty values for byte and text extraction. SQL NULL in a JSON column becomes the JSON literal `null`. JSON extraction preserves the database's JSON number precision.

The generated query selects the payload, tracking value and any key or row version needed for cleanup. The reader needs access to those columns. At startup, the connector checks the payload column and its type for every configured table. For a custom query, missing or incompatible columns reject the batch before checkpointing.

## Payload Format Examples

Keep the connector-entry header from the configuration above, and replace its
`[[streams]]` and `[plugin_config]` sections with one variant. Run the matching
SQL first; insert rows with increasing unique IDs to produce messages.

### BYTEA (Raw Bytes)

Extract raw bytes from a BYTEA column:

```sql
CREATE TABLE message_queue (
    id SERIAL PRIMARY KEY,
    payload BYTEA NOT NULL
);
```

```toml
[[streams]]
stream = "messages"
topic = "queue"
schema = "raw"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["message_queue"]
tracking_column = "id"
payload_column = "payload"
payload_format = "bytea"
```

### TEXT

Extract text from a TEXT column:

```sql
CREATE TABLE logs (
    id SERIAL PRIMARY KEY,
    message TEXT NOT NULL
);
```

```toml
[[streams]]
stream = "logs"
topic = "app_logs"
schema = "text"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["logs"]
tracking_column = "id"
payload_column = "message"
payload_format = "text"
```

### JSONB (Direct)

Extract JSONB directly as JSON payload (without `DatabaseRecord` wrapper):

```sql
CREATE TABLE events (
    id SERIAL PRIMARY KEY,
    data JSONB NOT NULL
);
```

```toml
[[streams]]
stream = "events"
topic = "user_events"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["events"]
tracking_column = "id"
payload_column = "data"
payload_format = "json_direct"
```

## Custom Query Parameters

A `custom_query` replaces the entire default query, including its ordering,
limit and processed-row filter. These placeholders use textual substitution.
The connector quotes and escapes `$offset` as a SQL value, including templates
that already wrap it in single quotes. Other substitutions are inserted directly:

| Placeholder | Replaced With |
| ----------- | ------------- |
| `$table` | Current table name |
| `$offset` | Last acknowledged offset, `initial_offset`, or an empty string if neither exists |
| `$limit` | `batch_size` value |
| `$now` | Current UTC timestamp (RFC3339) |
| `$now_unix` | Current Unix timestamp (seconds) |

This template requires a non-null, unique, increasing `created_at` column, an
optional `scheduled_at` timestamp, and an RFC3339 `initial_offset` before the
first row. Set `tracking_column = "created_at"` and save it as the
`custom_query` string:

```sql
SELECT * FROM $table
WHERE created_at > $offset
  AND (scheduled_at IS NULL OR scheduled_at <= '$now')
ORDER BY created_at
LIMIT $limit
```

Custom queries containing `$offset` advance the connector-managed offset after
the batch is acknowledged. The tracking column must be unique and non-null, and
the query must return rows ordered by that column in ascending order. Custom
queries without `$offset` do not advance the connector-managed offset. Cleanup
operations remain bounded by the selected primary keys rather than by the custom
query's cursor. When cleanup is enabled, the query result must include the
resolved cleanup key. The connector joins the result to the configured source
table in the same PostgreSQL snapshot to capture each selected row's version.

The generated polling query also uses this scalar cursor. At startup, the
connector rejects any generated query or `$offset` custom query whose tracking
column lacks a valid single-column unique index or permits null values.

## Delete After Read / Mark as Processed

Apply these options inside the existing `[plugin_config]` section.

The resolved cleanup key is `primary_key_column`, or `tracking_column` when the
former is unset. For every configured table, it must be a non-null column with
a valid single-column unique index. The connector validates this requirement
at startup before enabling delete or mark operations.
The resolved key, tracking column, cleanup action, and selected row versions are
stored in the acknowledged checkpoint. A restart rejects incompatible cleanup
configuration instead of applying old work to a different column or action.

### Delete After Read

Deletes selected rows after the runtime forwards the batch, saves its checkpoint and sends Ack:

```toml
[plugin_config]
delete_after_read = true
primary_key_column = "id"
```

### Mark as Processed

Updates a boolean column after Ack instead of deleting:

```toml
[plugin_config]
processed_column = "is_processed"
primary_key_column = "id"
```

Each configured table needs the boolean column:

```sql
ALTER TABLE users ADD COLUMN is_processed BOOLEAN DEFAULT false;
ALTER TABLE orders ADD COLUMN is_processed BOOLEAN DEFAULT false;
```

When `processed_column` is set, the default polling query adds an
`is_processed = FALSE` condition. A custom query must add its own filter.
`delete_after_read = true` takes precedence over marking. Cleanup keys are staged
during polling and discarded on Nack or a failed poll, leaving rows available
for replay. Cleanup runs after delivery and checkpointing. Unfinished cleanup
is retried before polling more rows and restored from the checkpoint after a
restart. Three consecutive cleanup failures stop the source. Cleanup across
tables is not atomic.

Cleanup matches the key and the PostgreSQL row version captured by the poll. If another transaction updates a row or replaces it under the same key before acknowledgement, cleanup leaves that newer version in the table.

## Supported Column Types

The connector handles these PostgreSQL types in JSON mode:

| PostgreSQL Type | JSON Output |
| --------------- | ----------- |
| `BOOL` | boolean |
| `INT2`, `INT4`, `INT8` | number |
| `FLOAT4`, `FLOAT8` | Finite numbers, or the strings `NaN`, `Infinity` and `-Infinity`. Array elements use the same representation. |
| `NUMERIC` | exact decimal string; non-finite values become `"NaN"`, `"Infinity"`, or `"-Infinity"` |
| `VARCHAR`, `TEXT`, `BPCHAR` (`CHAR(n)`), `NAME` | string |
| `TIMESTAMP` | string without a timezone, such as `2024-01-15 10:30:00` |
| `TIMESTAMPTZ` | RFC3339 string |
| `DATE`, `TIME`, `TIMETZ`, `INTERVAL` | formatted string |
| `UUID` | string |
| `JSON`, `JSONB` | original JSON value, including scalars, arrays and null |
| `BYTEA` | PostgreSQL hex in `row` format, base64 in the polling envelope |
| Supported arrays | JSON array, preserving null elements |
| Other | UTF-8 driver bytes if valid, otherwise base64; not a general semantic conversion |

Finite NUMERIC values are decoded through BigDecimal without floating-point
conversion, preserving exact tracking boundaries. SQL NULL remains JSON null.
The array mappings cover boolean, integer/OID, floating-point, text, UUID,
JSON/JSONB, date/time/timestamp and interval arrays.

## CDC Mode

Use PostgreSQL 11 or later. Set `wal_level = logical` and restart PostgreSQL before creating the logical replication slot. Give each source a dedicated logical slot in its database.

The source peeks at WAL over SQL, emits committed changes in commit order, and advances the slot after the runtime acknowledges the batch. A NACK leaves the changes available for replay. A transaction can exceed `batch_size` because PostgreSQL checks the limit at commit boundaries. Size the runtime and broker for the largest transaction the publication can emit.

### Native PostgreSQL publications

For `cdc_backend = "pgoutput"`, create the publication in the source database. PostgreSQL applies its publication membership, operation selection, and any row filters or column lists supported by that server version. The login must be able to read a logical slot.

On Aurora PostgreSQL, configure logical replication for the cluster and connect to the writer endpoint with the required database privileges. [Aurora logical replication](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.Replication.Logical.html)

```sql
CREATE PUBLICATION order_changes FOR TABLE public.orders;
SELECT pg_create_logical_replication_slot('iggy_orders', 'pgoutput');
```

```toml
[plugin_config]
connection_string = "postgresql://iggy@localhost/iggy"
mode = "cdc"
cdc_backend = "pgoutput"
publication = "order_changes"
replication_slot = "iggy_orders"
create_replication_slot = false
tables = []
capture_operations = ["INSERT", "UPDATE", "DELETE"]
poll_interval = "5s"
batch_size = 1000
```

Each SQL peek decodes WAL from the slot restart position. Advancing the slot reads WAL again. Large transactions on unpublished tables can make an empty poll expensive. Increase `poll_interval` if repeated scans compete with database work. Set `partition_id = 0` on the Iggy source stream to preserve order.

A new slot starts with subsequent changes. Load existing rows separately when a pipeline needs a baseline. To manage the slot through the connector, omit the SQL slot creation and set `create_replication_slot = true`. The connector always uses an existing publication. Keep the publication and the slot in place across restarts. A slot with a different output plugin or database causes startup to fail.

The pgoutput JSON envelope includes `schema_name`, `table_name`, `operation_type`, `data`, `old_data`, the transaction commit `timestamp`, `transaction_id`, `commit_lsn` and a zero-based `transaction_event_index`.

A replay of the same transaction keeps its message IDs. New checkpoints derive the IDs from the database endpoint, database, slot, publication, PostgreSQL system identifier and WAL timeline. Existing checkpoints preserve the IDs that the source used before the upgrade. Reconfiguring the publication can change which events and positions PostgreSQL emits. One transaction can contain several events for a single key. Preserve their order downstream.

SQL NULL and a top-level JSON or JSONB null document both become JSON null. The typed sink writes SQL NULL for both. A destination that must distinguish them needs a separate indicator column.

An unchanged out-of-line TOAST column is absent from the update object. A key change includes the previous replica identity in `old_data`. A delete puts its replica identity in `data`. Use a primary key or a suitable replica identity for published updates and deletes. Full replica identity supplies additional old values at the cost of more WAL.

Booleans and integers are JSON primitives. JSON and JSONB decode into JSON values. NUMERIC, dates, PostgreSQL arrays and other text-format types retain PostgreSQL's text representation. Dense pgvector `vector` and `halfvec` values decode into JSON arrays. Install the extension before opening the source so it can resolve these types in the database catalog.

To receive truncate notifications, add `"TRUNCATE"` to `capture_operations` and enable truncates in the publication. Each affected relation produces one event with an empty `data` object. An empty `tables` list captures all relations supplied by the publication. A nonempty list adds a client-side filter. Qualify names when schemas share a table name.

### Preserve JSON bytes through Iggy

For PostgreSQL-to-PostgreSQL CDC or direct JSON-column delivery, set `json_as_raw = true` in the source plugin configuration and `schema = "raw"` on the source stream and the receiving sink stream. The payload still contains JSON. Raw transport passes the encoded bytes through Iggy without parsing JSON numbers into machine numeric types.

Use it when a nested JSONB number must retain its precision or when the pipeline needs no JSON transforms. The default `false` keeps JSON available to runtime transforms. The paired PostgreSQL runtime examples use raw transport.

### Existing test_decoding slots

The default `cdc_backend = "builtin"` requires the `test_decoding` output plugin. It filters tables and INSERT, UPDATE and DELETE operations in the connector. It uses polling time and random message IDs. Quoted values retain the existing string representation, and unchanged TOAST values use JSON null. Both backends emit JSON envelopes. Payload-column extraction belongs to polling mode.

### Slot retention and recovery

Monitor `confirmed_flush_lsn`, `restart_lsn` and retained WAL in `pg_replication_slots`. A stopped or lagging source can retain WAL until the disk fills or the server invalidates the slot. A dedicated slot must have a single consumer.

A saved CDC checkpoint binds the source to its database endpoint, database, slot, backend and publication. Keep the original endpoint name for a saved checkpoint, including when DNS changes. To bind a new endpoint, stop the pipeline, seed a consistent destination from the new slot snapshot, and start with fresh source and destination checkpoints.

The checkpoint also records the PostgreSQL system identifier and WAL timeline. A timeline identifies a branch of the WAL history. The source checks both values on the same connection that reads or advances the slot. If either value changes, the source refuses the operation. After promotion to another timeline, seed the destination from the new slot snapshot and start with fresh source and destination checkpoints.

Older checkpoints lack the WAL history. On upgrade, the source reads the existing slot again before it advances any previously acknowledged position. This can deliver the last batch twice.

On a streaming standby, the source checks that the receiver and checkpoint share a timeline and that replay reached the start of streaming. The login needs access to the receiver statistics in `pg_stat_wal_receiver`, for example through `pg_read_all_stats`. If the standby cannot establish the replay timeline, use the writer endpoint.

A missing slot on resume requires operator recovery. Starting from a newly created slot would leave a gap. When permanently decommissioning a connector, stop it and have the slot owner drop its slot. [PostgreSQL replication slot functions](https://www.postgresql.org/docs/current/functions-admin.html)

## Example Configs

### Basic Polling (JSON Mode)

```toml
[[streams]]
stream = "user_events"
topic = "users"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["users"]
poll_interval = "1s"
tracking_column = "id"
```

### Raw Payload Passthrough

```toml
[[streams]]
stream = "messages"
topic = "queue"
schema = "raw"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["message_queue"]
poll_interval = "100ms"
tracking_column = "id"
payload_column = "payload"
payload_format = "bytea"
delete_after_read = true
```

### JSONB Direct Extraction

```toml
[[streams]]
stream = "events"
topic = "user_events"
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "polling"
tables = ["events"]
poll_interval = "1s"
tracking_column = "id"
payload_column = "data"
payload_format = "json_direct"
```

### CDC with Custom Operations

```toml
[[streams]]
stream = "audit"
topic = "changes"
partition_id = 0
schema = "json"
batch_length = 100

[plugin_config]
connection_string = "postgresql://iggy:iggy@localhost:5432/iggy"
mode = "cdc"
tables = ["users", "orders"]
capture_operations = ["INSERT", "UPDATE"]
```

## Reliability Features

### Automatic Retries

The connector automatically retries transient database errors (connection issues, deadlocks, serialization failures) with linear backoff. Configure with `max_retries` (default: 3) and `retry_delay` (default: `1s`). The actual delay is `retry_delay * attempt_number`. Non-transient errors fail immediately.

After an ACK, row cleanup retries within a shared ten-second deadline. Each cleanup statement has a nine-second PostgreSQL timeout. The source retains unfinished cleanup in its checkpoint and retries it before polling more rows.

The next poll advances the replication slot after the runtime acknowledges the CDC batch. Slot advancement and CDC reads use the PostgreSQL connection’s configured timeout.

The connector stops after three consecutive row-cleanup or replication-slot advance failures. This prevents permanent cleanup errors from stalling polling while the connector continues to report healthy progress, and prevents repeated CDC delivery while WAL continues to grow.

### SQL Injection Protection

Generated queries quote identifiers and escape the saved watermark as a SQL literal. PostgreSQL reads the literal using the tracking column’s current type. This preserves exact decimal, text and BYTEA keys after a restart or type change when the saved value remains meaningful in the new ordering.

Cleanup binds arrays of acknowledged keys and row versions, and resolves the key type inside the cleanup transaction. Custom query substitution quotes and escapes `$offset`. Keep the template and configured names trusted and quote other substitutions for their SQL context.

### Cursor and Checkpoint Limits

The default polling query uses `tracking_column > last_offset`, ascending order
and a per-table limit. Tracking values must be non-null, unique and increasing
in the database's sort order, with a valid single-column unique index checked
at startup. Transactions must become visible in tracking-column order; late
inserts or updates at or below the watermark can be missed. Polling does not
capture deletions.

Polling stages its per-table offsets, last-poll time and processed-row
count until the runtime forwards the batch, saves its MessagePack checkpoint
and sends Ack. Nack discards that candidate. Delivery followed by a failed
checkpoint can duplicate messages; each poll assigns fresh random UUIDs.
The default file checkpoint is `local_state/source_postgres.state`; the runtime
also supports HTTP state storage. Polling starts fresh if its checkpoint is missing or unreadable. CDC refuses to start with an unreadable checkpoint. Storage access errors prevent startup. Stop the connector before
resetting its checkpoint. Five consecutive Nacks stop the SDK polling loop.
Delete/mark operations and CDC slot advances run after Ack, as described above.

Use a separate connector key and checkpoint when switching a polling source to a different database or replacing a table. Polling checkpoints identify their tables by configured name, and pending cleanup contains database-local row versions. Finish pending cleanup against the original database before retiring its checkpoint.

## Usage with Sink Connector

The source and sink connectors can work together for pass-through scenarios.
For incremental reads of a sink-created table, use one input stream/topic/partition,
keep `include_metadata = true` on the sink, and set
`tracking_column = "iggy_offset"` with `initial_offset = "-1"` on the source,
so the first message at offset zero is included. Message IDs are not an increasing
cursor, and offsets from different partitions are not globally unique.
The source requires `iggy_offset` to be non-null and backed by a single-column
unique index; enforce both constraints on the sink-created table before starting
the source.

### Raw Bytes Pass-through

1. **Sink** with `payload_format = "bytea"` stores messages as BYTEA
2. **Source** with `payload_column = "payload"` and `payload_format = "bytea"` reads them back

### JSON Pass-through

1. **Sink** with `payload_format = "json"` stores messages as JSONB
2. **Source** with `payload_column = "payload"` and `payload_format = "json_direct"` reads JSONB directly

### Flat-Schema Sinks (Iceberg, Delta)

In the default JSON mode (no `payload_column`), the Postgres source wraps each row in a
`DatabaseRecord` envelope containing `table_name`, `operation_type`, `timestamp`, `data`, and
`old_data`. Sinks like Iceberg and Delta expect JSON matching the target table schema.
For a table whose columns match the source row, unwrap the envelope before delivery.

**Option A - use the `unwrap_envelope` transform** on the sink side to extract the `data` field:

```toml
[transforms.unwrap_envelope]
enabled = true
field = "data"
```

**Option B** uses `payload_format = "row"` to publish the table columns directly. For a single JSON or JSONB column, set `payload_column` and use `payload_format = "json_direct"`.

### Seed a PostgreSQL destination before starting pgoutput

For an initial copy of an existing table, seed the destination from the snapshot PostgreSQL exports when it creates the slot. This gives the bulk copy and CDC the same starting point while the application continues to write. The initial rows go directly to the destination. Iggy carries subsequent changes.

The example uses a whole-table publication for `public.items`, an empty destination with the same table definition, and PostgreSQL 16 clients. Prepare the required extensions and indexes in the destination. Keep the connectors stopped while loading it. A publication with row filters or a column list requires an initial copy with the same projection and predicates.

1. In a regular source connection, run `CREATE PUBLICATION items_changes FOR TABLE public.items`.
2. Open an interactive replication connection with `psql "dbname=source replication=database"`. Supply host, port and authentication as appropriate. Run `CREATE_REPLICATION_SLOT items_slot LOGICAL pgoutput (SNAPSHOT 'export');`. Keep that connection open and idle. Copy the returned `snapshot_name`.
3. In a separate shell, set `SNAPSHOT_NAME` to that value. Run `pg_dump --dbname=source --snapshot="$SNAPSHOT_NAME" --table=public.items --strict-names --data-only --file=items.sql`. After the dump succeeds, close the replication connection. Monitor free space and retained WAL during the copy.
4. Run `psql --dbname=destination --set=ON_ERROR_STOP=1 --single-transaction --file=items.sql` and verify the destination. Preserve the dump until the seed is accepted.
5. Start the source with `cdc_backend = "pgoutput"`, `publication = "items_changes"`, `replication_slot = "items_slot"` and `create_replication_slot = false`. Use the CDC sink to apply changes to the populated table. The slot retains writes that committed after the snapshot, including writes made while the dump or restore was running.

If the exporting connection closes before the dump can take its snapshot, start a fresh snapshot and slot for that copy. Pair each successful dump with its own slot. [PostgreSQL replication commands](https://www.postgresql.org/docs/16/protocol-replication.html) and [pg_dump snapshot option](https://www.postgresql.org/docs/16/app-pgdump.html).
