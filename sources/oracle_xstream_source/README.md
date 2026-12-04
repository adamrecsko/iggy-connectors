# Oracle Source

The Oracle Source connector streams committed row changes (`INSERT`, `UPDATE`, `DELETE`) from Oracle Database into Apache Iggy through **XStream Out**. An outbound server inside the database captures changes from the redo log, assembles whole transactions and delivers them in commit order. The connector is the client of that outbound server.

> **Licence.** Per Oracle documentation, the XStream APIs are available with the Oracle GoldenGate product. Every user of this connector needs it. The Oracle client library is loaded at run time and is never redistributed with Iggy.

Target: Oracle 19c Enterprise Edition and later, multitenant (CDB) and non-CDB.

## Requirements

- An outbound server created by a DBA (see [Database setup](#database-setup)). The connector never runs DDL.
- Oracle Instant Client (Basic) on the host that runs the connectors runtime, and `libaio` on Linux. `oci_library_path` points at `libclntsh`; the platform default name is used when it is absent.
- `DIAG_SIGHANDLER_ENABLED=FALSE` in the client's `sqlnet.ora` (found through `TNS_ADMIN` or the client's `network/admin` directory). Without it the first OCI call installs signal handlers for `SIGINT`, `SIGQUIT`, `SIGILL`, `SIGTRAP`, `SIGABRT`, `SIGFPE`, `SIGXCPU`, `SIGXFSZ` and `SIGSYS` in the runtime process.
- Character conversion does not depend on `NLS_LANG`: the connector asks the client for AL32UTF8.

## Configuration

- `connect_string`: Easy Connect string of the CDB root service, for example `dbhost:1521/ORCLCDB`.
- `username`, `password`: the user that ran `CREATE_OUTBOUND`. The password is a secret and is not logged.
- `outbound_server`: the outbound server name, at most 30 bytes.
- `oci_library_path`: optional path of `libclntsh`.
- `tables`: optional list of `OWNER.TABLE` names or `OWNER.*`, which also covers tables created later. Write bare names: an entry with a quote is rejected. Names match without regard to case, so a table created with a quoted mixed-case name, such as `APP."Orders"`, and `APP.ORDERS` are not told apart. Absent or empty forwards every table the outbound server captures.
- `poll_interval`: pause after a poll that returned no changes. A poll that returned changes is followed by the next one at once. Defaults to `"100ms"`.
- `poll_budget`: time a poll may spend collecting a batch when the stream is busy, including time spent skipping rows of tables that are not captured. Defaults to `"500ms"`. An idle receive blocks for about 2 seconds on Oracle 19c, which Oracle decides, regardless.
- `max_batch_events`: changes (rows and schema changes) per batch. Defaults to `1000`.
- `reattach_backoff`, `max_reattach_attempts`: pause and attempt limit for re-attaching after a stale session, a database or outbound server that is down or restarting, or any other attach error. Default `"5s"` and `5`. When the attempts are used up the connector stops instead of trying again on the next poll.
- A rejected login (wrong password, locked or expired account) stops the connector at once, because retrying could lock the account. A receive that fails `max_reattach_attempts` times in a row stops it too, but only after those attempts.
- `verbose_logging`: log every batch.
- `allow_position_reset`: defaults to `false`. When the saved position is below the outbound server's processed low position (`ORA-21560`), the connector stops with an error. Set it to `true` to attach from the server's own position instead, which skips every change in between. The saved position stays until the next acknowledged commit replaces it, so a restart before then resets again, from the same server position.

```toml
[plugin_config]
connect_string = "dbhost:1521/ORCLCDB"
username = "c##xstrmadmin"
password = "change-me"
outbound_server = "IGGY_XOUT"
tables = ["APP.ORDERS"]
```

## Database setup

Run as a DBA, once. The sketch below is the 19c form.

```sql
-- in the CDB root
ALTER SYSTEM SET streams_pool_size = 300M;
EXEC DBMS_XSTREAM_AUTH.GRANT_ADMIN_PRIVILEGE(grantee => 'C##XSTRMADMIN', privilege_type => 'CAPTURE', grant_select_privileges => TRUE, container => 'ALL');
-- as C##XSTRMADMIN, with no long transaction open: CREATE_OUTBOUND waits for them
BEGIN
  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => 'IGGY_XOUT', source_database => 'PDB1', schema_names => 'APP', include_ddl => TRUE);
END;
/
```

The database must be in `ARCHIVELOG` mode, and the captured tables need supplemental logging (`ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS` for full before images on updates). A schema rule is required for new tables to be captured: a table rule misses `CREATE TABLE` of new tables and stops following a renamed table.

`include_ddl => TRUE` creates the DDL rule that the `ddl` messages below depend on. On the 19.3 database we tested, the rule also exists when the argument is left out, but set it anyway so that the setup does not depend on the default. To check, run `SELECT rule_type FROM dba_xstream_rules WHERE streams_name = 'IGGY_XOUT'`: both `DML` and `DDL` must appear.

## Delivery

- The runtime requires `persisted` durability on the destination topic. It creates a missing topic that way and refuses to start with a topic created with another durability, so create a topic ahead of time with `persisted`.
- Order follows the commit order of Oracle only within one partition. Set `partition_id = 0` on the stream (see the example config), or use a topic with one partition. Without it the runtime spreads messages over the partitions of an existing topic, and the commit order is lost. One Iggy message is produced per row change, with the payload:

```json
{
  "table": "APP.ORDERS",
  "source_database": "PDB1",
  "op": "update",
  "position": "00000000001934F7...",
  "xid": "10.25.831",
  "source_time": "2026-11-25T10:11:12",
  "before": {"ID": 7, "STATUS": "NEW"},
  "after": {"ID": 7, "STATUS": "SHIPPED"}
}
```

- Headers `table` and `op` carry the table name and the operation (`insert`, `update`, `delete` or `ddl`). `source_database` names the database that wrote the change. The `table` header and the `tables` filter do not carry it, so capture one PDB per outbound server. If the server sends a change from a second database, the commits read before it are delivered and acknowledged, then the connector stops with an error that names both databases.
- Column values: `NUMBER` is a JSON number when it is an integer that fits 64 bits, or when its decimal text survives a round trip through a double, and otherwise a string with the exact decimal text, so a 38 digit value is never rounded. A JSON number beyond 2^53 is exact in the payload, but `JSON.parse` in JavaScript rounds it, so a consumer must use a lossless JSON parser or read such values as text.
- Other column values: character columns are strings. `DATE` is an ISO 8601 string without fractions. `TIMESTAMP` has nine fraction digits, and `TIMESTAMP WITH TIME ZONE` also carries its offset. `RAW` is base64. `BINARY_FLOAT` and `BINARY_DOUBLE` are numbers, except `NaN` and infinities, which are strings. A NULL is `null`.
- A DDL statement on a captured table never stops the connector. `COMMENT`, `CREATE INDEX` and `GRANT OBJECT` are skipped. Everything else is forwarded in stream order as one message with `op` `ddl`, the Oracle `command` and the `statement` text, and without `before` or `after`. This covers `ALTER TABLE` (add, modify, rename or drop column), `CREATE TABLE`, `TRUNCATE TABLE`, `DROP TABLE` and `RENAME`.
- Row messages carry exactly the columns of their LCR, so apply a schema change to the target when its message arrives. Stopping on DDL is not offered because Oracle replays the DDL record after a restart.
- Delivery is at least once. A batch is staged until the runtime acknowledges it. On acknowledgement the connector commits its checkpoint and tells Oracle the processed low position, which lets the database purge redo it no longer needs. On a negative acknowledgement the same batch is sent again from memory without detaching from the outbound server.
- The message id is derived from the position of the change, which Oracle makes unique per change and keeps identical on every replay. A replay carries the same ids, also when `tables` or the outbound rules have changed in between.
- Each message carries the headers `table` (`OWNER.TABLE`) and `op`. A header value is limited to 255 bytes, so a table name that long loses only its header, and the payload still names the table.
- A batch that fills in the middle of a transaction ends there. Acknowledging it does not move the low position into the open transaction, so a crash replays that whole transaction.
- Unacknowledged transactions are replayed in full after a restart, a killed runtime or a lost session.
- Order is guaranteed for the first delivery only. After a negative acknowledgement that follows publication, a restart or a lost session, the connector sends commits again that may already be in the topic, behind later commits. The replayed messages carry the same message ids, so a consumer must deduplicate by message id and must not rely on arrival order for replayed changes.
- Do not set `exactly_once = true` on this source. The runtime then expects the plugin to reproduce the same messages from its saved state, and a replay of the connector can cut its batches differently, for example after a restart with another `max_batch_events`, `poll_budget` or `tables`. Use the message id for deduplication instead.
- If Oracle reports that the saved position is below its processed low position (`ORA-21560`), the changes in between are no longer available. The connector stops, unless `allow_position_reset` is `true`: it then attaches without a position, the outbound server picks its own start, and the changes in between are not replayed.
- The runtime stops a source after 5 consecutive negative acknowledgements (the SDK default). Nothing is lost, because the position only moves on acknowledgement, so a restart replays the unacknowledged transactions.

## State

The checkpoint holds a version, the outbound server name, the opaque position of the last acknowledged commit, the source database of the first change and a counter.

A change from another database ends the stream with an error, also after a reconnect. A checkpoint written for another outbound server fails `open`, and so does one with the same layout and another version number. A checkpoint that cannot be decoded also fails the start, unless `allow_position_reset` is `true`: the connector then starts from the outbound server's own position, which replays everything after its processed low position.

## Limits

- `NUMBER`, `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `DATE`, `TIMESTAMP` and `TIMESTAMP WITH TIME ZONE`, `RAW`, `BINARY_FLOAT` and `BINARY_DOUBLE` are forwarded. A forwarded row with any other column type (LOB, `LONG`, `XMLType`, `INTERVAL`, `ROWID`, `TIMESTAMP WITH LOCAL TIME ZONE`) ends the poll there. The commits read before it are delivered and acknowledged, then the connector stops.
- The error that names the table and column is written to the connector log. The runtime reports only a generic stop reason.
- Oracle replays the stopped transaction from its redo, with the column still in it, so the connector cannot get past it by itself. Rows of tables excluded by `tables` are skipped and never stop the connector: list the tables you want without the offending one, then restart.
- A row LCR with a command other than `INSERT`, `UPDATE`, `DELETE` or `COMMIT` (for example `LOB WRITE`) is handled the same way. When a transaction spans several batches, the earlier batches have already been delivered.
- There is no initial snapshot: the stream starts at the outbound server's position.
- On shutdown the connector waits up to 30 seconds for a receive in progress. Each OCI call has a 10 second call timeout (`OCI_ATTR_CALL_TIMEOUT`), so a receive on a connection that died without a reset (the database host vanished) fails with `ORA-03156` and the connector attaches again. The timeout is set after the login, so a connect to a host that does not answer is limited only by the network timeouts of the connector host. If a receive still does not end, close returns without detaching.
- Redo retention is set by the capture process, not by the connector. The connector moves the processed low position only on acknowledgement, so it stays put while the captured tables are quiet.
- On Oracle 19c, with quiet tables, the database kept every archived log from `FIRST_SCN` onward and followed the low position only after minutes (`APPLIED_SCN` lagged it). No extra retention from a stale low position was seen, but runs past `checkpoint_retention_time` (default 60 days) were not tested. Monitor `DBA_CAPTURE.REQUIRED_CHECKPOINT_SCN` and set `checkpoint_retention_time` to the retention you need.
- An excluded row can carry LOB data. Oracle requires all pending chunks of an LCR before the next LCR, so the connector reads them first, and a very large excluded LOB can keep the drain past `poll_budget` until the chunks end. Commits read before it are held back for that time.
- Not tested: Standard Edition 2, RAC, Data Guard, managed cloud databases.

## Known issues

These are planned for later PRs.

- Messages carry the `table` and `op` headers only. A sink that deduplicates has to read `xid` and `position` from the payload. Headers for both are planned.
- The payload has no commit SCN, only the opaque `position` of each row and the `xid`. A decoded `commit_scn` field is planned.
- The connector cannot route a change to a partition by table or primary key, because a produced message has no key or partition field in the connector SDK. Commit order holds only within one partition, so use `partition_id = 0`. Key routing needs an SDK change and is planned as a separate PR.
- SDK: when `open` fails, the SDK returns only a status code and drops the error, so the runtime logs a generic "Plugin initialization failed". The Oracle source logs the cause itself before it returns. A fix belongs in the connector SDK and affects every connector.
- Runtime: the plugin `open` and `close` calls run directly on a Tokio worker, so the Oracle login and retries on open and the up to 30 second wait on close hold that worker. A fix belongs in the runtime (`spawn_blocking`) and affects every connector.
- The runtime does not tell the plugin that `exactly_once` is on, so the Oracle source cannot refuse it. Do not set `exactly_once = true` on this source.
- An excluded row with LOB data is read through before the next row, which can run a drain past `poll_budget`. Oracle requires all pending chunks of an LCR first, so the connector has no way around it.

## Performance

Measured on Oracle 19c Enterprise in Docker on the same host as the connector, with small rows of about 10 columns. Your numbers will differ.

- The time from a commit to the message is a few seconds, 3.6 to 4.7 seconds in the measurement. Oracle's capture process sets it. The connector returns the batch about a millisecond after it reads the commit.
- A poll with no changes lasts about 2 seconds, the idle receive of Oracle. `OCI_ATTR_XSTREAM_IDLE_TIMEOUT` defaults to 1 second and a larger value only lengthens the wait, so the connector does not set it.
- The connector itself handled about 170,000 rows per second in batches of 1000 rows, so Oracle's capture speed is the limit. A larger `max_batch_events` saves one acknowledgement per batch, and `poll_interval` only applies after a poll that returned nothing.
- Rows of tables that `tables` excludes are skipped before their columns are decoded, so a large excluded transaction costs little.

## Tests

CI has no Oracle database, so it runs only the unit tests. The `unsafe` OCI code in `src/oci/` is exercised only by the ignored tests below and by manual runs.

`cargo nextest run -p iggy_connector_oracle_xstream_source --lib` needs no Oracle. `tests/smoke.rs` runs against a real outbound server and is ignored by default:

```bash
ORACLE_XSTREAM_CONNECT=dbhost:1521/ORCLCDB ORACLE_XSTREAM_USER=c##xstrmadmin ORACLE_XSTREAM_PASSWORD=... \
ORACLE_XSTREAM_SERVER=IGGY_XOUT ORACLE_XSTREAM_LIBRARY=/opt/oracle/instantclient/libclntsh.so \
ORACLE_XSTREAM_EXPECT_ROWS=1 \
cargo test -p iggy_connector_oracle_xstream_source --test smoke -- --ignored
```

`tests/scenarios.rs` holds six more tests against a real database: a transaction split across batches, a restart in the middle of one, a large excluded transaction, an unsupported column, a saved position below the low position and national character columns. Each test needs an outbound server of its own and SQL run in another session while it waits. The SQL is in the doc comment of the test, and `SCENARIO_ROWS` and `SCENARIO_TABLE` give the row count and the kept table.
