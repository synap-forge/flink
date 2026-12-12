# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Offline contract tests for verified Flink-to-Docker dispatch."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("dispatch-docker-release.sh").resolve()
VERSION = "2.3.0-jdk25.2"
SHA = "a" * 40
ARCHIVE = b"test runtime bytes"
DIGEST = hashlib.sha256(ARCHIVE).hexdigest()


class DispatchTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.env = dict(os.environ, PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
                        GITHUB_REPOSITORY="synap-forge/flink", GITHUB_ACTOR="test-user",
                        GITHUB_TOKEN="read-token", FLINK_DOCKER_DISPATCH_TOKEN="dispatch-token",
                        GITHUB_STEP_SUMMARY=str(self.root / "summary"), FIXTURE_ROOT=str(self.root),
                        FIXTURE_DIGEST=DIGEST, FIXTURE_SHA=SHA, FIXTURE_MODE="ok")
        self.stub("gh", r'''
import json, os, pathlib, sys
root = pathlib.Path(os.environ["FIXTURE_ROOT"])
args = sys.argv[1:]
mode = os.environ["FIXTURE_MODE"]
if args == ["api", "repos/synap-forge/flink/commits/release-2.3.0-jdk25.2", "--jq", ".sha"]:
    assert os.environ["GH_TOKEN"] == "read-token"
    print("b" * 40 if mode == "wrong-source" else os.environ["FIXTURE_SHA"])
else:
    assert args[:4] == ["api", "--method", "POST", "repos/synap-forge/flink-docker/dispatches"]
    assert os.environ["GH_TOKEN"] == "dispatch-token"
    payload = pathlib.Path(args[args.index("--input") + 1]).read_text()
    (root / "payload.json").write_text(payload)
    with (root / "posts").open("a") as out:
        out.write("POST\n")
    if mode == "post-failed":
        sys.exit(1)
''')
        self.stub("curl", r'''
import os, pathlib, sys
args = sys.argv[1:]
mode = os.environ["FIXTURE_MODE"]
if mode == "download-failed":
    sys.exit(22)
url = next(arg for arg in args if arg.startswith("https://"))
base = "https://maven.pkg.github.com/synap-forge/flink/org/apache/flink/flink-binary-distribution/2.3.0-jdk25.2/flink-binary-distribution-2.3.0-jdk25.2"
out = pathlib.Path(args[args.index("-o") + 1])
assert args[args.index("--user") + 1] == "test-user:read-token"
if url == base + "-sha256.txt":
    digest = "0" * 64 if mode == "wrong-manifest" else os.environ["FIXTURE_DIGEST"]
    filename = "other.tgz" if mode == "wrong-filename" else "flink-binary-distribution-2.3.0-jdk25.2.tgz"
    out.write_text(digest + "  " + filename + "\n")
elif url == base + ".tgz":
    out.write_bytes(b"tampered" if mode == "tampered" else b"test runtime bytes")
else:
    raise AssertionError(url)
''')
        # Portable checksum implementation for macOS test hosts. The production
        # workflow runs GNU sha256sum on Ubuntu.
        self.stub("sha256sum", r'''
import hashlib, pathlib, sys
assert sys.argv[1:] == ["--check", "-"]
digest, path = sys.stdin.read().strip().split(None, 1)
sys.exit(0 if hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest() == digest else 1)
''')

    def stub(self, name, body):
        path = self.bin / name
        path.write_text("#!/usr/bin/env python3\n" + body)
        path.chmod(0o755)

    def run_sender(self, mode="ok", version=VERSION, sha=SHA, digest=DIGEST):
        self.env["FIXTURE_MODE"] = mode
        result = subprocess.run(["bash", str(SCRIPT), version, sha, digest],
                                env=self.env, text=True, capture_output=True)
        self.assertNotIn("read-token", result.stdout + result.stderr)
        self.assertNotIn("dispatch-token", result.stdout + result.stderr)
        return result

    def test_verified_release_sends_exact_receiver_contract(self):
        result = self.run_sender()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads((self.root / "payload.json").read_text()), {
            "event_type": "flink-released",
            "client_payload": {"flink_version": VERSION, "flink_sha": SHA, "sha256": DIGEST}})
        self.assertEqual((self.root / "posts").read_text().count("POST"), 1)

    def test_unverified_release_never_dispatches(self):
        for mode in ["wrong-source", "wrong-manifest", "wrong-filename", "tampered", "download-failed"]:
            with self.subTest(mode=mode):
                self.assertNotEqual(self.run_sender(mode).returncode, 0)
                self.assertFalse((self.root / "posts").exists())

    def test_invalid_inputs_never_dispatch(self):
        for args in [("2.3-SNAPSHOT", SHA, DIGEST), (VERSION, "short", DIGEST), (VERSION, SHA, "bad")]:
            with self.subTest(args=args):
                self.assertNotEqual(self.run_sender(version=args[0], sha=args[1], digest=args[2]).returncode, 0)
                self.assertFalse((self.root / "posts").exists())

    def test_missing_secret_never_dispatches(self):
        del self.env["FLINK_DOCKER_DISPATCH_TOKEN"]
        self.assertNotEqual(self.run_sender().returncode, 0)
        self.assertFalse((self.root / "posts").exists())

    def test_other_fork_never_dispatches(self):
        self.env["GITHUB_REPOSITORY"] = "other/flink"
        self.assertNotEqual(self.run_sender().returncode, 0)
        self.assertFalse((self.root / "posts").exists())

    def test_failed_post_is_not_retried_or_reported_as_success(self):
        result = self.run_sender("post-failed")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual((self.root / "posts").read_text().count("POST"), 1)
        self.assertFalse((self.root / "summary").exists())


if __name__ == "__main__":
    unittest.main()
