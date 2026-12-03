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

"""Exercise scripts/ci/coverage-replay.sh against a fake gh, without a GitHub run."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parents[2]
REPLAY = REPO_ROOT / "scripts/ci/coverage-replay.sh"


def run(*args, env):
    return subprocess.run(args, cwd=REPO_ROOT, env=env, text=True, capture_output=True)


def env_without_git(**extra):
    """Drop GIT_* variables: under a hook or `git rebase --exec`, GIT_DIR and
    GIT_INDEX_FILE aim git at the caller's repository, not at its working directory."""
    env = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
    return env | extra


class CoverageReplay(unittest.TestCase):
    RUN_ID = "4242"
    # Serves canned API responses and copies the staged bundles like `gh run download`.
    FAKE_GH = """#!/usr/bin/env python3
import json, os, shutil, subprocess, sys
from pathlib import Path
root = Path(os.environ["FAKE_GH_ROOT"])
args = sys.argv[1:]
with (root / "gh-calls").open("a") as calls:
    calls.write(json.dumps(args) + "\\n")
if args[0] == "api":
    responses = json.loads((root / "responses.json").read_text())
    body = json.dumps(next(value for key, value in responses.items() if key in args[1]))
    if "--jq" in args:
        body = subprocess.run(["jq", "-r", args[args.index("--jq") + 1]], input=body,
                              text=True, capture_output=True, check=True).stdout
    sys.stdout.write(body)
elif args[:3] == ["run", "download", "4242"]:
    bundles = sorted(root.glob("artifacts/codecov-*"))
    if not bundles:
        sys.exit("no valid artifacts found to download")
    for bundle in bundles:
        shutil.copytree(bundle, Path(args[args.index("--dir") + 1]) / bundle.name, symlinks=True)
else:
    sys.exit(f"unexpected gh call: {args}")
"""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        gh = self.root / "bin/gh"
        gh.parent.mkdir()
        gh.write_text(self.FAKE_GH)
        gh.chmod(0o755)
        sha = run("git", "rev-parse", "HEAD", env=env_without_git()).stdout.strip()
        self.tree = run("git", "rev-parse", "HEAD^{tree}", env=env_without_git()).stdout.strip()
        self.pulls = [{"merge_commit_sha": sha, "head": {"sha": "a" * 40}}]
        self.env = env_without_git(PATH=f"{gh.parent}:{os.environ['PATH']}", FAKE_GH_ROOT=str(self.root),
                                   GITHUB_REPOSITORY="apache/iggy-connectors", GITHUB_SHA=sha,
                                   GITHUB_OUTPUT=str(self.root / "github-output"), TMPDIR=str(self.root))
        self.reset()

    def reset(self):
        for name in ("artifacts", "out", "reports", "gh-calls", "github-output"):
            path = self.root / name
            if path.is_dir():
                shutil.rmtree(path)
            path.unlink(missing_ok=True)
        (self.root / "artifacts").mkdir()

    def bundle(self, name, flag, parts=1, complete="true", content="coverage"):
        report = self.root / "reports" / name / "codecov.json"
        report.parent.mkdir(parents=True)
        report.write_text(content)
        result = run("bash", str(REPLAY), "bundle", str(self.root / "artifacts" / f"codecov-{name}"),
                     flag, str(parts), complete, str(report), env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return self.root / "artifacts" / f"codecov-{name}"

    def rust_shards(self, count=4):
        return [self.bundle(f"rust-{partition}", "rust", parts=4, content=f"shard {partition}")
                for partition in range(1, count + 1)]

    def plan(self):
        (self.root / "responses.json").write_text(json.dumps(
            {"/pulls": self.pulls, "/runs?": {"workflow_runs": [{"id": int(self.RUN_ID)}]}}))
        result = run("bash", str(REPLAY), "plan", str(self.root / "out"), env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        output, = (self.root / "github-output").read_text().splitlines()
        key, value = output.split("=", 1)
        self.assertEqual(key, "files")
        return [Path(path) for path in value.split(",") if path], result.stdout

    def shard_files(self):
        return [self.root / f"out/codecov-rust-{partition}/1/codecov.json" for partition in range(1, 5)]

    def test_rust_shards_that_tested_the_merged_tree_are_replayed(self):
        self.rust_shards()
        self.bundle("python", "python")
        files, stdout = self.plan()
        self.assertEqual(files, self.shard_files())
        self.assertEqual([report.read_text() for report in files], [f"shard {i}" for i in range(1, 5)])
        self.assertIn("Not replaying python: the coverage baseline does not upload it", stdout)

    def test_rust_without_full_coverage_of_the_merged_tree_is_not_replayed(self):
        def other_tree(bundles):
            manifest = bundles[0] / "manifest"
            manifest.write_text(manifest.read_text().replace(self.tree, "b" * 40))

        cases = {
            "a shard is missing": lambda: self.rust_shards(count=3),
            "an extra shard cannot replace a missing shard":
                lambda: self.rust_shards(count=3) + [self.bundle("rust-5", "rust", parts=4)],
            "a shard tested only the affected packages":
                lambda: self.rust_shards(count=3) + [self.bundle("rust-4", "rust", parts=4, complete="false")],
            "a shard tested another tree": lambda: other_tree(self.rust_shards()),
            "the shards disagree on the parts":
                lambda: [self.bundle(f"rust-{partition}", "rust", parts=3) for partition in range(1, 4)] +
                        [self.bundle("rust-4", "rust", parts=4)],
        }
        for case, stage in cases.items():
            with self.subTest(case=case):
                self.reset()
                stage()
                files, stdout = self.plan()
                self.assertEqual(files, [])
                self.assertIn("Not replaying rust", stdout)

    def test_missing_coverage_file_marks_the_bundle_incomplete(self):
        report = self.root / "codecov.json"
        report.write_text("coverage")
        bundle = self.root / "bundle"
        result = run("bash", str(REPLAY), "bundle", str(bundle), "rust", "1", "true",
                     f"{report},{self.root / 'missing.lcov'}", env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("missing.lcov is missing", result.stdout)
        self.assertEqual((bundle / "manifest").read_text(),
                         f"flag=rust\ntree={self.tree}\nparts=1\ncomplete=false\n")
        self.assertEqual((bundle / "1/codecov.json").read_text(), "coverage")

    def test_untrusted_manifests_are_not_evaluated(self):
        self.rust_shards()
        manifests = {
            "evaluated": f"flag=rust$(touch {self.root / 'evaluated'})\ntree={self.tree}\nparts=4\ncomplete=true\n",
            "extra": f"flag=rust\ntree={self.tree}\nparts=4\ncomplete=true\nextra=1\n",
            "repeated": f"flag=rust\nflag=rust\ntree={self.tree}\nparts=4\ncomplete=true\n",
        }
        for name, manifest in manifests.items():
            bundle = self.root / "artifacts" / f"codecov-{name}"
            (bundle / "1").mkdir(parents=True)
            (bundle / "1/codecov.json").write_text("coverage")
            (bundle / "manifest").write_text(manifest)
        files, stdout = self.plan()
        self.assertEqual(files, self.shard_files())
        self.assertFalse((self.root / "evaluated").exists())
        self.assertEqual(stdout.count("its manifest is not valid"), len(manifests))

    def test_symlinked_coverage_files_are_not_followed(self):
        secret = self.root / "secret"
        secret.write_text("runner secret")
        shard = self.rust_shards()[3] / "1/codecov.json"
        shard.unlink()
        shard.symlink_to(secret)
        files, stdout = self.plan()
        self.assertEqual(files, [])
        self.assertIn("Not replaying rust: bundle codecov-rust-4 has no coverage files", stdout)

    def test_push_without_a_merged_pull_request_replays_nothing(self):
        self.pulls = []
        self.rust_shards()
        files, stdout = self.plan()
        self.assertEqual(files, [])
        self.assertIn("No pull request was merged as", stdout)
        self.assertNotIn('"download"', (self.root / "gh-calls").read_text())


if __name__ == "__main__":
    unittest.main()
