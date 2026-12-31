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

"""Run offline from release/: python -m unittest test_check_backports -v"""

import io
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

from jira import JIRAError

import check_backports


PICK = "(cherry picked from commit " + "a" * 40 + ")"


def issue(number, *versions):
    fields = SimpleNamespace(fixVersions=[SimpleNamespace(name=name) for name in versions])
    return SimpleNamespace(key=f"KAFKA-{number}", fields=fields)


class CheckBackportsTest(unittest.TestCase):
    def setUp(self):
        self.repo = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(check_backports, "repo_dir", self.repo))
        self.jira = self.enterContext(patch("notes.JIRA", autospec=True))
        self.search = self.jira.return_value.search_issues
        self.git("init", "-q", "-b", "4.4")
        self.commit(f"KAFKA-1: before the previous release\n\n{PICK}")
        self.git("tag", "4.4.0")

    def git(self, *args):
        return subprocess.check_output(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org",
                                        *args], cwd=self.repo, encoding="utf-8").strip()

    def commit(self, message):
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def report(self, branch="4.4"):
        with redirect_stdout(io.StringIO()) as out:
            check_backports.report("4.4.1", branch)
        return out.getvalue()

    def test_only_review_included_backports_missing_the_exact_version(self):
        first = self.commit(f"KAFKA-2: fix (#100) (#200)\n\n{PICK}")
        second = self.commit(f"KAFKA-3: fix (#101) (#201)\n\nCherry-pick {'b' * 40} to 4.4")
        self.commit("KAFKA-4 fix (#202)\n\nBackport of #102 to 4.4. Adapted tests.")
        self.git("update-ref", "refs/remotes/origin/4.4", "HEAD")
        self.commit(f"KAFKA-5: not on the selected branch\n\n{PICK}")
        self.search.return_value = [issue(2), issue(3, "4.4.10", "4.5.0"), issue(4, "4.4.1")]
        refs = self.git("show-ref")
        result = self.report("origin/4.4")
        self.assertEqual(refs, self.git("show-ref"))
        self.search.assert_called_once_with("project=KAFKA AND key in (KAFKA-2,KAFKA-3,KAFKA-4)",
                                            startAt=0, maxResults=100, fields="fixVersions")
        for number, commit in [(2, first), (3, second)]:
            self.assertIn(f"https://issues.apache.org/jira/browse/KAFKA-{number} "
                          f"https://github.com/apache/kafka/commit/{commit}", result)
        self.assertNotIn("KAFKA-4", result)
        self.assertIn("2 to review, 0 unknown, 1 matched", result)

    def test_ambiguous_and_reverted_picks_are_unknown_without_jira(self):
        self.commit(f"MINOR: no issue\n\n{PICK}")
        self.commit(f"KAFKA-2, KAFKA-3: two keys\n\n{PICK}")
        self.commit("KAFKA-4: another branch\n\nBackport of #101 to 4.3")
        original = self.commit(f"KAFKA-5: pick\n\n{PICK}")
        self.commit(f"Revert patch\n\nThis reverts commit {original}.")
        self.commit("KAFKA-6: unrelated change")
        self.commit("KAFKA-7: potential backport, original unclear")
        result = self.report()
        self.assertIn("UNKNOWN: possible revert https://issues.apache.org/jira/browse/KAFKA-5", result)
        self.assertIn("0 to review, 6 unknown, 0 matched", result)
        self.jira.assert_not_called()

    def test_missing_issue_or_field_is_not_an_empty_list(self):
        self.commit(f"KAFKA-2: hidden\n\n{PICK}")
        self.commit(f"KAFKA-3: missing field\n\n{PICK}")
        self.search.return_value = [SimpleNamespace(key="KAFKA-3", fields=SimpleNamespace())]
        self.assertIn("0 to review, 2 unknown, 0 matched", self.report())

    def test_jira_failure_is_advisory(self):
        self.commit(f"KAFKA-2: fix\n\n{PICK}")
        self.search.side_effect = JIRAError(status_code=503)
        self.assertIn("UNKNOWN: Jira fix versions unavailable", self.report())

    def test_unmarked_history_does_not_start_a_jira_query(self):
        self.commit("KAFKA-2: regular update (#12345)")
        self.assertIn("0 to review, 0 unknown, 0 matched", self.report())
        self.jira.assert_not_called()

    def test_ref_and_version_must_agree_before_querying_jira(self):
        for version, branch in [("4.4.0", "4.4"), ("4.4.1", "origin/4.3"), ("4.4.1", "trunk")]:
            with self.subTest(version=version, branch=branch), self.assertRaises(ValueError):
                check_backports.report(version, branch)
        self.jira.assert_not_called()
