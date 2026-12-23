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

use crate::sqlplus::Sqlplus;

const CONNECT: &str = "ORACLE_XSTREAM_CONNECT";
const USER: &str = "ORACLE_XSTREAM_USER";
const PASSWORD: &str = "ORACLE_XSTREAM_PASSWORD";
const LIBRARY: &str = "ORACLE_XSTREAM_LIBRARY";
const PDB: &str = "ORACLE_XSTREAM_PDB";
const SECOND_PDB: &str = "ORACLE_XSTREAM_PDB2";
const SQLPLUS: &str = "ORACLE_XSTREAM_SQLPLUS";
const DBA_LOGIN: &str = "ORACLE_XSTREAM_DBA_LOGIN";
const DEFAULT_DBA_LOGIN: &str = "/ as sysdba";
const SQLPLUS_CONNECT: &str = "ORACLE_XSTREAM_SQLPLUS_CONNECT";
const REQUIRE_ALL: &str = "ORACLE_XSTREAM_REQUIRE_ALL";
const IDENTIFIER_SYMBOLS: &str = "_#$";

/// The settings of the tests. `CONNECT`, `USER` and `PASSWORD` name the `XStream` administrator and the Easy Connect
/// string of the CDB root, as in the connector configuration. `SQLPLUS` starts `sqlplus` for the DBA session that
/// creates schemas and runs the SQL of the tests, and `DBA_LOGIN` is that session's login. `SQLPLUS_CONNECT` is the
/// connect string that `sqlplus` itself uses for the `XStream` administrator. It differs from `CONNECT` when `sqlplus`
/// runs inside the database container, where the listener port is not the published one. A test whose setting is
/// missing skips, unless `REQUIRE_ALL` is `1`, which turns every skip into a failure. `REQUIRE_ALL` accepts only `0`
/// and `1`.
#[derive(Clone)]
pub struct OracleEnv {
    pub sqlplus: Sqlplus,
    pub dba_login: String,
    pub pdb: String,
    pub connect_string: String,
    pub sqlplus_connect_string: String,
    pub user: String,
    pub password: String,
    pub library: String,
    pub second_pdb: Option<String>,
}

impl OracleEnv {
    /// Returns `None` and prints the missing setting, so a run without Oracle skips and does not fail.
    pub fn require() -> Option<Self> {
        match Self::read() {
            Ok(env) => {
                env.validate();
                Some(env)
            }
            Err(name) => skip(name, "run the Oracle tests"),
        }
    }

    /// The settings for a test of two PDBs: one for the PDB of `ORACLE_XSTREAM_PDB` and one for `ORACLE_XSTREAM_PDB2`.
    pub fn require_two_pdbs() -> Option<(Self, Self)> {
        let first = Self::require()?;
        let Some(second_pdb) = first.second_pdb.clone() else {
            return skip(SECOND_PDB, "run the tests of two PDBs");
        };
        let mut second = first.clone();
        second.pdb = second_pdb;
        Some((first, second))
    }

    /// The settings go into SQL text, so a value that would change the statement fails here and names its variable.
    fn validate(&self) {
        let names = [
            (PDB, Some(&self.pdb)),
            (SECOND_PDB, self.second_pdb.as_ref()),
            (USER, Some(&self.user)),
        ];
        for (name, value) in names
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?)))
        {
            assert!(
                !value.is_empty()
                    && value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || IDENTIFIER_SYMBOLS.contains(c)),
                "{name} must hold only letters, digits and {IDENTIFIER_SYMBOLS}, got {value:?}"
            );
        }
        let sqlplus_input = [
            (CONNECT, &self.connect_string),
            (SQLPLUS_CONNECT, &self.sqlplus_connect_string),
            (DBA_LOGIN, &self.dba_login),
        ];
        for (name, value) in sqlplus_input {
            assert!(
                !value.contains(['\n', '\r']),
                "{name} must not hold a line break"
            );
        }
        assert!(
            !self.password.contains(['"', '&', '\n']),
            "{PASSWORD} must not hold a double quote, an ampersand or a line break"
        );
        let runtime_settings = [
            (CONNECT, &self.connect_string),
            (USER, &self.user),
            (PASSWORD, &self.password),
        ];
        for (name, value) in runtime_settings {
            assert!(
                configs::parse_env_value_to_json(value) == serde_json::Value::String(value.clone()),
                "{name} must stay a string when the runtime reads it from an environment variable, but the runtime reads it as a number, a boolean or a list (for example `TRUE` or `00123`). The suite passes it that way and the source would fail to load"
            );
        }
    }

    fn read() -> Result<Self, &'static str> {
        let setting = |name: &'static str| std::env::var(name).map_err(|_| name);
        let connect_string = setting(CONNECT)?;
        Ok(Self {
            sqlplus: Sqlplus::new(&setting(SQLPLUS)?).ok_or(SQLPLUS)?,
            dba_login: std::env::var(DBA_LOGIN).unwrap_or_else(|_| DEFAULT_DBA_LOGIN.to_owned()),
            pdb: setting(PDB)?.to_uppercase(),
            sqlplus_connect_string: std::env::var(SQLPLUS_CONNECT)
                .unwrap_or_else(|_| connect_string.clone()),
            connect_string,
            user: setting(USER)?,
            password: setting(PASSWORD)?,
            library: setting(LIBRARY)?,
            second_pdb: std::env::var(SECOND_PDB).ok().map(|pdb| pdb.to_uppercase()),
        })
    }
}

fn skip<T>(name: &str, goal: &str) -> Option<T> {
    let message = format!("set {name} to {goal}, see the README");
    assert!(!require_all(), "{message}");
    eprintln!("skipped: {message}");
    None
}

fn require_all() -> bool {
    match std::env::var(REQUIRE_ALL).as_deref() {
        Ok("1") => true,
        Ok("0") | Err(_) => false,
        Ok(other) => panic!("{REQUIRE_ALL} must be 0 or 1, got {other:?}"),
    }
}
