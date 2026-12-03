#!/usr/bin/env bash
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

set -euo pipefail
shopt -s nullglob

# Replay pull request coverage on master. A squash merge usually commits the
# tree that the last Pre-merge run of the pull request tested. The coverage
# baseline then uploads the coverage of that run again instead of testing the
# same tree a second time.
#
# Usage: coverage-replay.sh bundle <dir> <flag> <parts> <complete> <files>
#   Stage one Codecov upload of a pull request run in <dir>: the
#   comma-separated <files> and a manifest. The manifest records the flag, the
#   git tree that the run tested, the number of bundles that hold the coverage
#   of the flag, and whether the run tested all the code that the master
#   baseline tests for the flag.
#
# Usage: coverage-replay.sh plan <out-dir>
#   Find the pull request merged as GITHUB_SHA and the last successful
#   Pre-merge run of its head. Download its bundles to <out-dir> and emit a
#   comma-separated files output only if every Rust shard covered the merged tree.
#
# Pull request runs write the bundles, so plan validates every manifest value
# and selects regular Rust reports only.

readonly PRE_MERGE_WORKFLOW=pre-merge.yml
# Keep in step with the artifact name in .github/actions/utils/codecov-upload.
readonly BUNDLE_PREFIX=codecov-
readonly MANIFEST=manifest

main() {
  case "${1:-}" in
    bundle) bundle "${@:2}" ;;
    plan) plan "${@:2}" ;;
    *)
      echo "usage: $0 bundle <dir> <flag> <parts> <complete> <files>" >&2
      echo "       $0 plan <out-dir>" >&2
      exit 2
      ;;
  esac
}

bundle() {
  local dir=$1 flag=$2 parts=$3 complete=$4 files=$5
  local -a paths
  local file index=0
  rm -rf "$dir"
  mkdir -p "$dir"
  IFS=, read -r -a paths <<< "$files"
  for file in "${paths[@]}"; do
    index=$((index + 1))
    if [[ -f "$file" ]]; then
      mkdir "$dir/$index"
      cp "$file" "$dir/$index/"
    else
      echo "::warning::Coverage file $file is missing, so master will not replay the $flag flag"
      complete=false
    fi
  done
  printf 'flag=%s\ntree=%s\nparts=%s\ncomplete=%s\n' \
    "$flag" "$(git rev-parse 'HEAD^{tree}')" "$parts" "$complete" > "$dir/$MANIFEST"
}

plan() {
  local bundles=$1 tree head run bundle fields flag bundle_tree parts complete
  local name shard report expected=0
  local -a files=()

  tree=$(git rev-parse "$GITHUB_SHA^{tree}")
  head=$(gh api "repos/$GITHUB_REPOSITORY/commits/$GITHUB_SHA/pulls" |
    jq -r --arg sha "$GITHUB_SHA" 'map(select(.merge_commit_sha == $sha)) | first | .head.sha // empty')
  [[ -n "$head" ]] || skip "No pull request was merged as $GITHUB_SHA"
  run=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/$PRE_MERGE_WORKFLOW/runs?event=pull_request&status=success&head_sha=$head&per_page=1" \
    --jq '.workflow_runs[0].id // empty')
  [[ -n "$run" ]] || skip "No successful Pre-merge run tested pull request head $head"
  gh run download "$run" --repo "$GITHUB_REPOSITORY" --pattern "$BUNDLE_PREFIX*" --dir "$bundles" ||
    skip "Pre-merge run $run has no coverage bundles"

  for bundle in "$bundles/$BUNDLE_PREFIX"*/; do
    bundle=${bundle%/}
    if ! fields=$(read_manifest "$bundle/$MANIFEST"); then
      echo "::warning::Ignoring bundle ${bundle##*/}: its manifest is not valid"
      continue
    fi
    read -r flag bundle_tree parts complete <<< "$fields"
    if [[ "$flag" != rust ]]; then
      echo "::notice::Not replaying $flag: the coverage baseline does not upload it"
      continue
    fi
    name=${bundle##*/}
    shard=${name#"${BUNDLE_PREFIX}rust-"}
    [[ "$shard" =~ ^[1-9][0-9]?$ && "$shard" -le "$parts" ]] ||
      skip "Not replaying rust: invalid shard $name for $parts parts"
    ((expected == 0 || expected == parts)) || skip "Not replaying rust: shard counts differ"
    expected=$parts
    [[ "$bundle_tree" == "$tree" && "$complete" == true ]] ||
      skip "Not replaying rust: $name did not cover the whole merged tree"
    report="$bundle/1/codecov.json"
    [[ ! -L "$bundle" && ! -L "$bundle/1" && -f "$report" && ! -L "$report" ]] ||
      skip "Not replaying rust: bundle $name has no coverage files"
    files+=("$report")
  done
  ((expected > 0 && ${#files[@]} == expected)) ||
    skip "Not replaying rust: ${#files[@]} of $expected shards arrived"
  local IFS=,
  echo "files=${files[*]}" >> "$GITHUB_OUTPUT"
  echo "Replaying $expected Rust shards from Pre-merge run $run"
}

# Ends the plan without a replay, so the coverage baseline runs the tests.
skip() {
  echo "::notice::$1. The coverage baseline runs the tests."
  echo 'files=' >> "$GITHUB_OUTPUT"
  exit 0
}

# Prints the manifest values as "flag tree parts complete". Fails on an
# unknown, repeated, missing or malformed key.
read_manifest() {
  local -A manifest=()
  local key value
  [[ -f "$1" && ! -L "$1" ]] || return 1
  while IFS='=' read -r key value; do
    case "$key" in
      flag | tree | parts | complete) [[ -z "${manifest[$key]+set}" ]] || return 1 ;;
      *) return 1 ;;
    esac
    manifest[$key]=$value
  done < "$1"
  [[ "${manifest[flag]:-}" =~ ^[a-z][a-z0-9-]*$ &&
    "${manifest[tree]:-}" =~ ^[0-9a-f]{40}$ &&
    "${manifest[parts]:-}" =~ ^[1-9][0-9]?$ &&
    "${manifest[complete]:-}" =~ ^(true|false)$ ]] || return 1
  echo "${manifest[flag]} ${manifest[tree]} ${manifest[parts]} ${manifest[complete]}"
}

main "$@"
