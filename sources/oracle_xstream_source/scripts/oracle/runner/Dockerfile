# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Linux container that runs the Oracle tests on a machine that has no Oracle Instant Client, such as an Apple silicon
# Mac. It holds the Rust toolchain, libaio (the Instant Client needs it), the packages that build and run `iggy-server`
# for the runtime test, and the Docker CLI, which the tests use to start `sqlplus` inside the database container.
FROM rust:1.100.0-slim-trixie
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates docker-cli libaio1t64 \
    jq git pkg-config libssl-dev cmake build-essential protobuf-compiler libhwloc-dev libudev-dev \
 && ln -s libaio.so.1t64 /lib/$(uname -m)-linux-gnu/libaio.so.1 \
 && rm -rf /var/lib/apt/lists/*
