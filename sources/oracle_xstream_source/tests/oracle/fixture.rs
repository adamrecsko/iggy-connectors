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

//! One schema and one outbound server per test, created before the test and removed after it, also when it fails.
//! The tables exist before the outbound server, so their `CREATE TABLE` never reaches the stream. All SQL runs in a DBA
//! session of the PDB, which captures the same changes as a session of the table owner.
//!
//! A fixture removes only what it created itself. It never removes the objects of a run that died. The suite refuses to
//! start while they exist, names them, and prints the `xstream_teardown.sql` command that removes each one.

use std::fmt::Write;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSourceConfig;
use serde_json::{Value, json};

use crate::env::OracleEnv;

/// Every schema and outbound server of the tests is named `IGGYT_<number>`. Names are unique because only one suite
/// runs on a database at a time and `OracleFixture::start` refuses to run while an object of that form exists. The
/// name is the only mark of a test object. `xstream_teardown.sql` repeats `NAME_PATTERN`,
/// so change them together.
const NAME_PREFIX: &str = "IGGYT";
const NAME_PATTERN: &str = "^IGGYT_[0-9]+$";
const NO_OWN_OBJECT: &str = "-";
const TEARDOWN_COMMAND: &str = "sqlplus / as sysdba @scripts/oracle/xstream_teardown.sql";
const POLL_INTERVAL: &str = "50ms";
const POLL_BUDGET: &str = "1s";
const SCHEMA_PASSWORD: &str = "Iggy_test_1";
const SCRIPT_PREVIEW_CHARS: usize = 300;
const PROGRESS_INTERVAL: Duration = Duration::from_secs(2);
const PROGRESS_DEADLINE: Duration = Duration::from_secs(120);

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);
static LEFTOVERS: OnceLock<Result<(), String>> = OnceLock::new();

/// Its calls run `sqlplus` and sleep on the calling thread, so each blocks the one runtime thread of an async test.
pub struct OracleFixture {
    env: OracleEnv,
    name: String,
    /// The PDBs in which this fixture created the schema, and whether it created the outbound server. `Drop` removes
    /// only these, so a failed `CREATE USER` on a name that exists never drops the existing user.
    schema_pdbs: Vec<String>,
    server_created: bool,
}

impl OracleFixture {
    /// Creates the schema, the tables and the outbound server. `tables` holds the table name and its column list,
    /// for example `("ORDERS", "(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(20))")`. Every table gets full supplemental
    /// logging, so updates carry their before image.
    pub fn start(env: OracleEnv, tables: &[(&str, &str)]) -> Self {
        let name = format!(
            "{NAME_PREFIX}_{}",
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        );
        let mut fixture = Self {
            env,
            name,
            schema_pdbs: Vec::new(),
            server_created: false,
        };
        if let Err(error) = LEFTOVERS.get_or_init(|| fixture.find_leftovers(None)) {
            panic!("{error}");
        }
        let pdb = fixture.env.pdb.clone();
        fixture.create_schema(&pdb, tables);
        fixture.create_outbound_server();
        fixture
    }

    /// `SCHEMA.TABLE` of a table made by `start`, for SQL and for the `tables` setting of the connector.
    pub fn table(&self, table: &str) -> String {
        format!("{}.{table}", self.name)
    }

    pub fn server(&self) -> &str {
        &self.name
    }

    /// Runs the script in a DBA session of the PDB and fails the test on the first Oracle error. Each statement ends
    /// with a semicolon, and a PL/SQL block ends with a line holding a slash. Commit explicitly.
    pub fn sql(&self, script: &str) {
        self.sql_in(&self.env.pdb, script);
    }

    /// Runs the script in a DBA session of the CDB root, for statements that act on sessions of every container, and
    /// returns what the script printed.
    pub fn query_root(&self, script: &str) -> String {
        self.run_checked(&self.env.dba_login, script)
    }

    fn run_checked(&self, connect: &str, script: &str) -> String {
        match self.env.sqlplus.run(connect, script) {
            Ok(output) => output,
            Err(error) => panic!(
                "SQL failed for {}: {error}\n--- script ---\n{}",
                self.name,
                script
                    .chars()
                    .take(SCRIPT_PREVIEW_CHARS)
                    .collect::<String>()
            ),
        }
    }

    /// Like `query_root`, and fails when the query is still running at `deadline`.
    pub fn query_root_until(&self, script: &str, deadline: Instant) -> String {
        match self
            .env
            .sqlplus
            .run_until(&self.env.dba_login, script, deadline)
        {
            Ok(output) => output,
            Err(error) => panic!("SQL failed for {}: {error}", self.name),
        }
    }

    /// Waits until Oracle's processed low position for this server covers `position`, the commit position that a saved
    /// state holds. The acknowledgement reaches Oracle after the checkpoint is saved, so a test that depends on the low
    /// position must wait for it.
    pub fn wait_until_processed(&self, position: &[u8]) {
        let position = hex::encode_upper(position);
        let query = format!(
            "SELECT COUNT(*) FROM dba_xstream_outbound_progress WHERE server_name = '{}' AND processed_low_position >= HEXTORAW('{position}');\n",
            self.name
        );
        let deadline = Instant::now() + PROGRESS_DEADLINE;
        while self.query_root_until(&query, deadline).trim() != "1" {
            assert!(
                Instant::now() < deadline,
                "Oracle did not reach the saved commit position {position} within {PROGRESS_DEADLINE:?}"
            );
            std::thread::sleep(PROGRESS_INTERVAL);
        }
    }

    /// The name that Oracle puts into the changes of `pdb` as their source database. It carries the database domain
    /// when one is set, so it can differ from the PDB name.
    pub fn global_name(&self, pdb: &str) -> String {
        self.query_root(&format!(
            "ALTER SESSION SET CONTAINER = {pdb};\nSELECT global_name FROM global_name;\n"
        ))
        .trim()
        .to_owned()
    }

    /// Like `sql`, in another PDB. Use it for a PDB that `add_pdb` added.
    pub fn sql_in(&self, pdb: &str, script: &str) {
        self.query_root(&format!("ALTER SESSION SET CONTAINER = {pdb};\n{script}"));
    }

    /// The connector configuration for this fixture's outbound server. `tables` limits the captured tables.
    pub fn config(
        &self,
        max_batch_events: Option<usize>,
        tables: Option<&[&str]>,
    ) -> OracleSourceConfig {
        let mut value = json!({
            "connect_string": self.env.connect_string,
            "username": self.env.user,
            "password": self.env.password,
            "outbound_server": self.name,
            "oci_library_path": self.env.library,
            "poll_interval": POLL_INTERVAL,
            "poll_budget": POLL_BUDGET,
        });
        if let Some(max_batch_events) = max_batch_events {
            value["max_batch_events"] = Value::from(max_batch_events);
        }
        if let Some(tables) = tables {
            value["tables"] = json!(tables);
        }
        serde_json::from_value(value).expect("valid source configuration")
    }

    /// The connection settings of the plugin as `(field, value)` pairs, for a runtime that reads them from the
    /// environment. `tables` limits the captured tables.
    pub fn plugin_settings(&self, tables: &[&str]) -> Vec<(&'static str, String)> {
        vec![
            ("CONNECT_STRING", self.env.connect_string.clone()),
            ("USERNAME", self.env.user.clone()),
            ("PASSWORD", self.env.password.clone()),
            ("OUTBOUND_SERVER", self.name.clone()),
            ("OCI_LIBRARY_PATH", self.env.library.clone()),
            ("TABLES", format!("[{}]", tables.join(","))),
        ]
    }

    /// Makes the outbound server read the same schema in a second PDB, with the same tables. This is the DBA step that
    /// the README gives for one connector over several PDBs.
    pub fn add_pdb(&mut self, pdb: &str, tables: &[(&str, &str)]) {
        self.create_schema(pdb, tables);
        let rules = format!(
            "DECLARE\n  capture VARCHAR2(128);\n  queue VARCHAR2(128);\nBEGIN\n  SELECT capture_name, queue_name INTO capture, queue FROM dba_xstream_outbound WHERE server_name = '{name}';\n  DBMS_XSTREAM_ADM.ADD_SCHEMA_RULES(schema_name => '{name}', streams_type => 'capture', streams_name => capture, queue_name => queue, include_dml => TRUE, include_ddl => TRUE, source_database => '{pdb}', source_container_name => '{pdb}');\n  DBMS_XSTREAM_ADM.ADD_SCHEMA_RULES(schema_name => '{name}', streams_type => 'apply', streams_name => '{name}', queue_name => queue, include_dml => TRUE, include_ddl => TRUE, source_database => '{pdb}');\nEND;\n/\n",
            name = self.name
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &rules) {
            panic!(
                "cannot add {pdb} to the outbound server {}: {error}",
                self.name
            );
        }
    }

    /// Creates the schema and its tables. `CREATE USER` fails on a name that exists, and the fixture remembers the PDB
    /// only after it succeeded, so `Drop` never removes a user that this fixture did not create.
    fn create_schema(&mut self, pdb: &str, tables: &[(&str, &str)]) {
        self.sql_in(pdb, &format!("{};\n", self.create_user_statement()));
        self.schema_pdbs.push(pdb.to_owned());
        self.sql_in(pdb, &self.create_tables_sql(tables));
    }

    fn create_user_statement(&self) -> String {
        format!(
            "CREATE USER {schema} IDENTIFIED BY \"{SCHEMA_PASSWORD}\" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users",
            schema = self.name
        )
    }

    fn create_tables_sql(&self, tables: &[(&str, &str)]) -> String {
        tables
            .iter()
            .map(|(table, columns)| {
                format!(
                    "CREATE TABLE {schema}.{table} {columns};\nALTER TABLE {schema}.{table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;\n",
                    schema = self.name
                )
            })
            .collect::<Vec<_>>()
            .concat()
    }

    /// The login of the `XStream` administrator in the `sqlplus` session. The password is quoted, because SQL*Plus reads
    /// an unquoted `@` in it as the start of the connect string.
    fn login(&self) -> String {
        format!(
            "{}/\"{}\"@{}",
            self.env.user, self.env.password, self.env.sqlplus_connect_string
        )
    }

    /// Creates the server. Server names are shared by all PDBs, so a run in another PDB can hold the same name, and
    /// `CREATE_OUTBOUND` then fails. The flag is set only after the call succeeded, so `Drop` never removes the server
    /// of another run. A call that fails after it made the server leaves it for the teardown script.
    fn create_outbound_server(&mut self) {
        let script = format!(
            "BEGIN\n  DBMS_XSTREAM_ADM.CREATE_OUTBOUND(server_name => '{name}', source_database => '{pdb}', schema_names => '{name}', include_ddl => TRUE);\nEND;\n/\n",
            name = self.name,
            pdb = self.env.pdb
        );
        if let Err(error) = self.env.sqlplus.run(&self.login(), &script) {
            panic!("cannot create the outbound server {}: {error}", self.name);
        }
        self.server_created = true;
    }

    /// Lists the test objects of an earlier run, and deletes nothing. A run that died leaves its schema and its outbound
    /// server, which hold capture and apply processes. Deleting them by name could hit the objects of someone else, so
    /// the suite stops and prints one teardown command for each object, which a person runs on an idle database,
    /// servers first because a server holds its schema. `own` names objects
    /// that exist because of this fixture and are not counted. `start` passes `None`, because the fixture has created
    /// nothing yet, so even an object with the name it is about to take is a leftover.
    pub fn find_leftovers(&self, own: Option<&str>) -> Result<(), String> {
        let own = own.unwrap_or(NO_OWN_OBJECT);
        let script = format!(
            "SELECT line FROM (SELECT 1 AS kind, 'server ' || server_name AS line FROM dba_xstream_outbound WHERE REGEXP_LIKE(server_name, '{NAME_PATTERN}') AND server_name <> '{own}' UNION ALL SELECT 2 AS kind, 'schema ' || u.username || ' ' || p.pdb_name AS line FROM cdb_users u JOIN cdb_pdbs p ON p.con_id = u.con_id WHERE REGEXP_LIKE(u.username, '{NAME_PATTERN}') AND u.username <> '{own}') ORDER BY kind, line;\n"
        );
        let output = self
            .env
            .sqlplus
            .run(&self.env.dba_login, &script)
            .map_err(|error| format!("cannot look for the objects of an earlier run: {error}"))?;
        let commands: Vec<String> = output
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(|object| format!("{TEARDOWN_COMMAND} {object}"))
            .collect();
        if commands.is_empty() {
            return Ok(());
        }
        Err(format!(
            "Test objects of an earlier run exist ({}). On an idle database, run these commands in the directory of the crate, then run the suite again:\n{}",
            commands.len(),
            commands.join("\n")
        ))
    }

    fn teardown_commands(&self) -> String {
        let server = self
            .server_created
            .then(|| format!("{TEARDOWN_COMMAND} server {}", self.name));
        let schemas = self
            .schema_pdbs
            .iter()
            .map(|pdb| format!("{TEARDOWN_COMMAND} schema {} {pdb}", self.name));
        server
            .into_iter()
            .chain(schemas)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Drop for OracleFixture {
    fn drop(&mut self) {
        if self.schema_pdbs.is_empty() && !self.server_created {
            return;
        }
        let mut script = String::new();
        if self.server_created {
            script.push_str(&drop_server_script(&self.name));
        }
        for pdb in &self.schema_pdbs {
            write!(
                script,
                "ALTER SESSION SET CONTAINER = {pdb};\nDROP USER {name} CASCADE;\n",
                name = self.name
            )
            .expect("writing to a String cannot fail");
        }
        let result = self.env.sqlplus.run(&self.env.dba_login, &script);
        if let Err(error) = result {
            let message = format!(
                "cleanup of {} failed, remove it with:\n{}\n{error}",
                self.name,
                self.teardown_commands()
            );
            if std::thread::panicking() {
                eprintln!("{message}");
            } else {
                panic!("{message}");
            }
        }
    }
}

fn drop_server_script(name: &str) -> String {
    format!(
        "DECLARE\n  found NUMBER;\nBEGIN\n  SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = '{name}';\n  IF found > 0 THEN\n    DBMS_XSTREAM_ADM.DROP_OUTBOUND(server_name => '{name}');\n  END IF;\nEND;\n/\n"
    )
}
