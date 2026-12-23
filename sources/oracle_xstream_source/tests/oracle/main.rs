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

#![expect(
    clippy::panic,
    clippy::expect_used,
    unused_results,
    clippy::shadow_unrelated,
    reason = "Live tests stop on failed setup or an unexpected Oracle response"
)]

//! Tests of the Oracle source against a real `XStream` outbound server. Every live test is ignored by default, and the
//! unit tests of the SQL*Plus output parser and of the deadline helper run by default. Every live test skips with a
//! message when the `ORACLE_XSTREAM_*` settings of the README are missing, unless `ORACLE_XSTREAM_REQUIRE_ALL=1`
//! turns a skip into a failure. Each test creates its own schema and outbound server and removes them at the end.

mod cases;
mod env;
mod fixture;
mod multi_pdb;
mod runtime;
mod scenarios;
mod smoke;
mod sqlplus;
mod support;

integration::install_log_capture!();
