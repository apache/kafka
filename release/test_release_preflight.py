#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import ast
import datetime
import os
import subprocess
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call


def _load_staging():
    # release.py runs interactively at module level. Execute only the staging
    # portion from tag validation through release-note writing, not the build
    # or publishing steps.
    path = Path(__file__).with_name("release.py")
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    def is_git_call(node, name):
        return (isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
                and isinstance(node.value.func, ast.Attribute)
                and isinstance(node.value.func.value, ast.Name)
                and node.value.func.value.id == "git" and node.value.func.attr == name)

    start = next(i for i, node in enumerate(tree.body) if is_git_call(node, "fetch_tags"))
    end = next(i for i, node in enumerate(tree.body) if is_git_call(node, "targz"))
    assert start < end
    return compile(ast.Module(body=tree.body[start:end], type_ignores=[]), str(path), "exec")


class TestReleasePreflight(unittest.TestCase):
    def setUp(self):
        self.ops = Mock()
        self.ops.git.tags.return_value = []
        self.ops.git.current_branch.return_value = "4.3"
        self.ops.git.push_remote_name = "apache"
        self.ops.prompt.return_value = "0"
        self.ops.fail.side_effect = SystemExit(1)
        self.ops.notes.generate.return_value = "<html>release notes</html>"
        self.repo_dir = os.path.abspath("kafka")
        self.ns = {
            "git": self.ops.git,
            "notes": self.ops.notes,
            "textfiles": self.ops.textfiles,
            "svn": self.ops.svn,
            "prompt": self.ops.prompt,
            "fail": self.ops.fail,
            "cmd": self.ops.cmd,
            "append_fail_hook": self.ops.append_fail_hook,
            "os": SimpleNamespace(path=SimpleNamespace(join=os.path.join, exists=lambda _: False),
                                  makedirs=self.ops.makedirs),
            "datetime": datetime,
            "subprocess": subprocess,
            "repo_dir": self.repo_dir,
            "release_version": "4.3.0",
            "dev_branch": "4.3",
        }

    def _assert_rejected_before_staging(self, error):
        self.ops.notes.generate.side_effect = error
        with self.assertRaises(SystemExit):
            exec(_load_staging(), self.ns)
        self.ops.notes.generate.assert_called_once_with("4.3.0")
        self.ops.fail.assert_called_once_with(f"Failed to generate release notes: {error}")
        self.ops.git.create_branch.assert_not_called()
        self.ops.git.create_tag.assert_not_called()
        self.ops.git.commit.assert_not_called()
        self.ops.git.merge_ref.assert_not_called()
        self.ops.git.switch_branch.assert_not_called()
        self.ops.append_fail_hook.assert_not_called()
        self.ops.cmd.assert_not_called()
        self.ops.makedirs.assert_not_called()
        self.ops.textfiles.write.assert_not_called()
        self.ops.svn.checkout_svn_dev.assert_not_called()

    def test_unresolved_jira_issues_stop_before_creating_refs(self):
        self._assert_rejected_before_staging(RuntimeError("unresolved Jira issues"))

    def test_jira_lookup_error_stops_before_creating_refs(self):
        self._assert_rejected_before_staging(OSError("Jira unavailable"))

    def test_write_error_is_distinct_from_jira_failure(self):
        self.ops.textfiles.write.side_effect = OSError("disk full")
        with self.assertRaises(SystemExit):
            exec(_load_staging(), self.ns)
        self.ops.notes.generate.assert_called_once_with("4.3.0")
        self.ops.textfiles.write.assert_called_once()
        self.ops.fail.assert_called_once_with("Failed to write release notes: disk full")

    def test_successful_validation_allows_staging_and_reuses_notes(self):
        exec(_load_staging(), self.ns)
        self.ops.fail.assert_not_called()
        self.ops.notes.generate.assert_called_once_with("4.3.0")
        self.ops.git.create_branch.assert_any_call("4.3.0", "apache/4.3")
        self.ops.git.commit.assert_called_once_with("Bump version to 4.3.0")
        self.ops.git.create_tag.assert_called_once_with("4.3.0-rc0")
        self.ops.git.merge_ref.assert_called_once_with("4.3.0-rc0")
        calls = self.ops.mock_calls
        self.assertLess(calls.index(call.notes.generate("4.3.0")),
                        calls.index(call.git.create_branch("4.3.0", "apache/4.3")))
        self.ops.textfiles.write.assert_called_once_with(
            os.path.join(self.repo_dir, ".release_work_dir", "kafka-4.3.0-rc0", "RELEASE_NOTES.html"),
            "<html>release notes</html>")


if __name__ == "__main__":
    unittest.main()
