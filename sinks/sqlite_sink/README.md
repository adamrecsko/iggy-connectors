# SQLite Sink Connector

The SQLite sink appends one row per Iggy message to a table in a local SQLite database file. Use it for local analytics, debugging, or a queryable copy of messages on an edge host.

## Configuration

```toml
type = "sink"
key = "sqlite"
enabled = true
version = 0
name = "SQLite sink"
path = "target/release/libiggy_connector_sqlite_sink"

[[streams]]
stream = "user_events"
topics = ["events"]
schema = "json"
consumer_group = "sqlite_sink"

[plugin_config]
database_path = "events.db"
target_table = "iggy_messages"
auto_create_db = true
auto_create_table = true
payload_format = "json"
journal_mode = "wal"
```

`database_path` and `target_table` are required. Without the creation flags, the database file and the table must already exist. `payload_format` stores the payload as `blob` (default), validated UTF-8 `text`, or validated `json`. WAL mode keeps readers of the database from blocking the sink's commits.

The [SQLite sink docs](https://iggy.apache.org/docs/connectors/sinks/sqlite/) cover every option, the stored columns, schema checks on existing tables, and delivery semantics.
