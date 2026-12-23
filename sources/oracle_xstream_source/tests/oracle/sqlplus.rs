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

//! Runs SQL on a second connection through `sqlplus`, so the tests need no Rust Oracle driver. The password goes in
//! on standard input and never shows in the process list.

use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const ARGUMENTS: [&str; 3] = ["-s", "-L", "/nolog"];
const SETTINGS: &str = "SET ECHO OFF FEEDBACK OFF HEADING OFF PAGESIZE 0 LINESIZE 32767 TRIMSPOOL ON VERIFY OFF SERVEROUTPUT ON SIZE UNLIMITED";
const CALL_TIMEOUT: Duration = Duration::from_mins(15);
const WAIT_STEP: Duration = Duration::from_millis(50);
const ERROR_PREFIXES: [&str; 3] = ["ORA-", "SP2-", "PLS-"];

#[derive(Debug, Clone)]
pub struct Sqlplus {
    command: Vec<String>,
}

impl Sqlplus {
    /// `command` is the program and its leading arguments, for example
    /// `docker exec -i -e NLS_LANG=.AL32UTF8 iggy-test-oracle-19c sqlplus`.
    pub fn new(command: &str) -> Option<Self> {
        let command: Vec<String> = command.split_whitespace().map(str::to_owned).collect();
        (!command.is_empty()).then_some(Self { command })
    }

    /// Runs `script` after `connect` and fails on the first Oracle error.
    pub fn run(&self, connect: &str, script: &str) -> Result<String, String> {
        self.run_before(connect, script, Instant::now() + CALL_TIMEOUT)
    }

    /// Like `run`, and kills `sqlplus` when it is still running at `deadline`, so that one slow query cannot outlast
    /// the wait that polls it. A result that comes after the deadline is an error and not a late answer.
    pub fn run_until(
        &self,
        connect: &str,
        script: &str,
        deadline: Instant,
    ) -> Result<String, String> {
        self.run_before(connect, script, deadline.min(Instant::now() + CALL_TIMEOUT))
    }

    fn run_before(&self, connect: &str, script: &str, deadline: Instant) -> Result<String, String> {
        let output = self.execute(connect, script, deadline)?;
        match first_error(&output.text) {
            Some(line) => Err(format!("{line}\n--- output ---\n{}", output.text)),
            None if !output.success => Err(format!("sqlplus failed\n{}", output.text)),
            None => Ok(output.text),
        }
    }

    fn execute(&self, connect: &str, script: &str, deadline: Instant) -> Result<Output, String> {
        if Instant::now() >= deadline {
            return Err("the deadline passed before the query started".to_owned());
        }
        let input = format!(
            "{SETTINGS}\nWHENEVER SQLERROR EXIT FAILURE\nWHENEVER OSERROR EXIT FAILURE\nCONNECT {connect}\n{script}\nEXIT\n"
        );
        let mut child = Command::new(&self.command[0])
            .args(&self.command[1..])
            .args(ARGUMENTS)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("cannot start {}: {error}", self.command[0]))?;
        let mut stdin = child.stdin.take().ok_or("no stdin")?;
        let writer = thread::spawn(move || stdin.write_all(input.as_bytes()));
        let stdout = read_in_thread(child.stdout.take().ok_or("no stdout")?);
        let stderr = read_in_thread(child.stderr.take().ok_or("no stderr")?);

        let status = loop {
            let exited = child.try_wait().map_err(|error| error.to_string())?;
            if Instant::now() >= deadline {
                child.kill().ok();
                child.wait().ok();
                return Err("sqlplus did not finish before the deadline. The command that started it is stopped, but a \
                     `sqlplus` inside a container can keep running its statement"
                    .to_owned());
            }
            if let Some(status) = exited {
                break status;
            }
            thread::sleep(WAIT_STEP);
        };
        let written = writer
            .join()
            .map_err(|_| "the thread that writes the script to sqlplus panicked".to_owned())?;
        let mut text = join_reader(stdout)?;
        text.push_str(&join_reader(stderr)?);
        // A failed `sqlplus` that closed its input early makes the write fail too, and its output names the cause. A
        // clean exit with a failed write means that the script did not run to its end.
        if let Err(error) = written
            && status.success()
        {
            return Err(format!(
                "the script was not written to sqlplus completely: {error}"
            ));
        }
        Ok(Output {
            text,
            success: status.success(),
        })
    }
}

struct Output {
    text: String,
    success: bool,
}

type Reader = thread::JoinHandle<Result<String, String>>;

fn read_in_thread(mut source: impl Read + Send + 'static) -> Reader {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|error| format!("cannot read the output of sqlplus: {error}"))?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    })
}

fn join_reader(reader: Reader) -> Result<String, String> {
    reader
        .join()
        .map_err(|_| "the thread that reads the output of sqlplus panicked".to_owned())?
}

fn first_error(text: &str) -> Option<&str> {
    text.lines().find(|line| {
        ERROR_PREFIXES.iter().any(|prefix| {
            line.find(prefix).is_some_and(|at| {
                line[at + prefix.len()..]
                    .chars()
                    .next()
                    .is_some_and(|next| next.is_ascii_digit())
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::first_error;

    #[test]
    fn given_oracle_error_line_when_scanning_should_find_it() {
        assert!(first_error("ok\nORA-00942: table or view does not exist\n").is_some());
        assert!(first_error("SP2-0640: Not connected").is_some());
    }

    #[test]
    fn given_plain_output_when_scanning_should_find_nothing() {
        assert!(first_error("PL/SQL procedure successfully completed.\nORA- not a code").is_none());
    }
}
