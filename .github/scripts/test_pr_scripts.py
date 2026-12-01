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

# Tests for pr-format.py and pr-reviewers-trailer.py. Both scripts are run as
# subprocesses against a fake `gh` executable, so no network access and no
# GitHub token are needed. Run with:
#
#   python -m unittest discover -s .github/scripts -p 'test_pr_scripts.py'

import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = os.path.dirname(os.path.abspath(__file__))

# Records every call. Serves the PR from pr.json, saves an edited body to
# edited-body.txt, and resolves any reviewer login to "New Person".
FAKE_GH = '''#!{python}
import json, os, sys
args = sys.argv[1:]
state = os.environ["FAKE_GH_DIR"]
with open(os.path.join(state, "calls.log"), "a") as f:
    f.write(json.dumps(args) + "\\n")
if args[:2] == ["pr", "view"]:
    with open(os.path.join(state, "pr.json")) as f:
        sys.stdout.write(f.read())
elif args[:2] == ["pr", "edit"]:
    with open(args[args.index("--body-file") + 1], "rb") as src:
        with open(os.path.join(state, "edited-body.txt"), "wb") as dst:
            dst.write(src.read())
elif args[0] == "api" and "commits?author=" in args[1]:
    print(json.dumps([{{"commit": {{"author": {{"name": "New Person", "email": "new@example.com"}}}}}}]))
else:
    print("[]")
'''

TITLE = "KAFKA-12345: A title that passes the linter"
NEW = "New Person <new@example.com>"
APPROVED = [{"authorAssociation": "MEMBER", "state": "APPROVED"}]
MISPLACED = ("\u274c 'Reviewers:' must be in the last paragraph, with only trailers in it. "
             "Move other text above, and leave an empty line.")


class FakeGh:
    def __init__(self, body, reviews=None, title=TITLE):
        self.dir = tempfile.mkdtemp()
        gh = os.path.join(self.dir, "gh")
        with open(gh, "w") as f:
            f.write(FAKE_GH.format(python=sys.executable))
        os.chmod(gh, os.stat(gh).st_mode | stat.S_IEXEC)
        pr = {"title": title, "body": body, "author": {"login": "author"}, "reviews": reviews or []}
        with open(os.path.join(self.dir, "pr.json"), "w") as f:
            json.dump(pr, f)

    def run(self, script, **env):
        full_env = dict(os.environ, FAKE_GH_DIR=self.dir, GITHUB_ACTIONS="true", PR_NUMBER="1", **env)
        full_env["PATH"] = self.dir + os.pathsep + full_env["PATH"]
        return subprocess.run([sys.executable, os.path.join(SCRIPTS, script)],
                              env=full_env, capture_output=True, text=True)

    def calls(self):
        with open(os.path.join(self.dir, "calls.log")) as f:
            return [json.loads(line) for line in f]

    def edited_body(self):
        path = os.path.join(self.dir, "edited-body.txt")
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            return f.read().decode()


def update_trailer(body, mode):
    """Run pr-reviewers-trailer.py. REVIEW is a review by "newperson". EDIT is an edit of the description."""
    gh = FakeGh(body)
    env = {"REVIEWER_LOGIN": "newperson"} if mode == REVIEW else {}
    return gh, gh.run("pr-reviewers-trailer.py", **env)


def git_trailers(body):
    message = (TITLE + "\n\n" + body).encode()
    out = subprocess.run(["git", "interpret-trailers", "--no-divider", "--parse"], input=message, capture_output=True)
    return [" ".join(line.split()) for line in out.stdout.decode().split("\n") if line]


def person(letter, length):
    """A reviewer whose text is exactly `length` characters long."""
    email = " <%s@example.com>" % letter.lower()
    return letter * (length - len(email)) + email


# What a contributor may write. The tools must leave all of it alone.
AUTHOR_TEXT = (
    "This paragraph has a line that is much longer than seventy-two characters and it must stay on one line.\n"
    "\n"
    "| mode | before | after |\n"
    "|---|---|---|\n"
    "| classic consumer with a long name | 123456 records/sec | 234567 records/sec |\n"
    "\n"
    "Example list:\n"
    " - first item\n"
    " - second item\n"
    "\n"
    "```\n"
    "first command\n"
    "\n"
    "second command\n"
    "    third command, indented\n"
    "```\n"
    "\n"
    "Line with a hard break  \n"
    "next line"
)


REVIEW = "review"
EDIT = "edit"
UNCHANGED = None

# (name, event, description, description after the script ran)
TRAILER_CASES = [
    # The text of the author
    ("no trailer yet", REVIEW,
     "Fix the thing.\n",
     "Fix the thing.\n\nReviewers: " + NEW + "\n"),
    ("author text is kept byte for byte", REVIEW,
     AUTHOR_TEXT + "\n",
     AUTHOR_TEXT + "\n\nReviewers: " + NEW + "\n"),
    ("author text with CRLF is kept byte for byte", REVIEW,
     AUTHOR_TEXT.replace("\n", "\r\n") + "\r\n",
     AUTHOR_TEXT.replace("\n", "\r\n") + "\r\n\r\nReviewers: " + NEW + "\r\n"),
    ("leading indentation is kept", REVIEW,
     "    indented first line\n\nmore text\n",
     "    indented first line\n\nmore text\n\nReviewers: " + NEW + "\n"),
    ("a Markdown rule is not a patch divider", REVIEW,
     "Intro\n\n---\n\nMore text\n",
     "Intro\n\n---\n\nMore text\n\nReviewers: " + NEW + "\n"),
    ("last paragraph ends with a hard break", REVIEW,
     "Text\n\nText with a hard break  \n",
     "Text\n\nText with a hard break  \n\nReviewers: " + NEW + "\n"),
    ("last paragraph is a link, which git reads as a trailer", REVIEW,
     "Text\n\nhttps://issues.apache.org/jira/browse/KAFKA-1\n",
     "Text\n\nhttps://issues.apache.org/jira/browse/KAFKA-1\nReviewers: " + NEW + "\n"),
    ("the description is only a Reviewers trailer", REVIEW,
     "Reviewers: A <a@example.com>\n",
     "Reviewers: A <a@example.com>, " + NEW + "\n"),
    ("an edit of the description adds no trailer", EDIT,
     "Fix the thing.\n",
     UNCHANGED),

    # How the trailer is written
    ("lower case", REVIEW,
     "Text\n\nreviewers: A <a@example.com>\n",
     "Text\n\nReviewers: A <a@example.com>, " + NEW + "\n"),
    ("space before the colon", REVIEW,
     "Text\n\nReviewers : A <a@example.com>\n",
     "Text\n\nReviewers: A <a@example.com>, " + NEW + "\n"),
    ("blank lines with spaces below the trailer", REVIEW,
     "Text\n\nReviewers: A <a@example.com>\n   \n\t\n\n",
     "Text\n\nReviewers: A <a@example.com>, " + NEW + "\n"),
    ("blank lines with spaces below the trailer, CRLF", REVIEW,
     "Text\r\n\r\nReviewers: A <a@example.com>\r\n\r\n\t\r\n",
     "Text\r\n\r\nReviewers: A <a@example.com>, " + NEW + "\r\n"),
    ("comma at the end", REVIEW,
     "Fix the thing.\n\nReviewers: A <a@example.com>,\n",
     "Fix the thing.\n\nReviewers: A <a@example.com>, " + NEW + "\n"),
    ("comma at the end", EDIT,
     "Fix the thing.\n\nReviewers: A <a@example.com>,\n",
     "Fix the thing.\n\nReviewers: A <a@example.com>\n"),
    ("empty Reviewers line", REVIEW,
     "Fix the thing.\n\nReviewers:\n",
     "Fix the thing.\n\nReviewers: " + NEW + "\n"),
    ("empty Reviewers line above a Reviewers trailer", REVIEW,
     "Fix the thing.\n\nReviewers:\nReviewers: A <a@example.com>\n",
     "Fix the thing.\n\nReviewers: A <a@example.com>, " + NEW + "\n"),
    ("the reviewer is already present", REVIEW,
     "Fix the thing.\n\nReviewers: " + NEW + "\n",
     UNCHANGED),
    ("a trailer in the standard format", EDIT,
     "Fix the thing.\n\nReviewers: A <a@example.com>\n",
     UNCHANGED),

    # Lines of at most 72 characters, broken after a comma
    ("first line of 72 characters", EDIT,
     "Text\n\nReviewers: " + person("A", 30) + ", " + person("B", 29) + "\n",
     UNCHANGED),
    ("first line of 73 characters", EDIT,
     "Text\n\nReviewers: " + person("A", 30) + ", " + person("B", 30) + "\n",
     "Text\n\nReviewers: " + person("A", 30) + ",\n " + person("B", 30) + "\n"),
    ("second line of 72 characters", EDIT,
     "Text\n\nReviewers: " + person("A", 60) + ", " + person("B", 35) + ", " + person("C", 34) + "\n",
     "Text\n\nReviewers: " + person("A", 60) + ",\n " + person("B", 35) + ", " + person("C", 34) + "\n"),
    ("second line of 73 characters", EDIT,
     "Text\n\nReviewers: " + person("A", 60) + ", " + person("B", 35) + ", " + person("C", 35) + "\n",
     "Text\n\nReviewers: " + person("A", 60) + ",\n " + person("B", 35) + ",\n " + person("C", 35) + "\n"),
    ("a long trailer typed by hand", EDIT,
     "Fix the thing.\n\nreviewers : Alice <alice@example.com>, Bob <bob@example.com>, Carol <carol@example.com>\n",
     "Fix the thing.\n\nReviewers: Alice <alice@example.com>, Bob <bob@example.com>,\n Carol <carol@example.com>\n"),
    ("a long trailer typed by hand, reviewer already present", REVIEW,
     "Fix the thing.\n\nReviewers: " + NEW + ", Ada Lovelace <ada@example.com>, Alan Turing <alan@example.com>\n",
     "Fix the thing.\n\nReviewers: " + NEW + ", Ada Lovelace <ada@example.com>,\n Alan Turing <alan@example.com>\n"),
    ("a folded trailer gets one more line", REVIEW,
     "Fix the thing.\n\nReviewers: Ada Lovelace <ada@example.com>,\n"
     " Alan Turing <alan@example.com>, Grace Hopper <grace@example.com>\n",
     "Fix the thing.\n\nReviewers: Ada Lovelace <ada@example.com>,\n"
     " Alan Turing <alan@example.com>, Grace Hopper <grace@example.com>,\n"
     " " + NEW + "\n"),
    ("a folded trailer with CRLF", REVIEW,
     "Text\r\n\r\nReviewers: " + person("A", 38) + ",\r\n " + person("B", 20) + "\r\n",
     "Text\r\n\r\nReviewers: " + person("A", 38) + ", " + person("B", 20) + ",\r\n " + NEW + "\r\n"),
    ("a folded trailer in the standard format", EDIT,
     "Text\n\nReviewers: " + person("A", 38) + ", " + person("B", 20) + ",\n " + NEW + "\n",
     UNCHANGED),
    ("a folded trailer in the standard format, CRLF", EDIT,
     "Text\r\n\r\nReviewers: " + person("A", 38) + ", " + person("B", 20) + ",\r\n " + NEW + "\r\n",
     UNCHANGED),
    ("one reviewer longer than a line is broken at a space", REVIEW,
     "Fix the thing.\n\nReviewers: A Reviewer With A Very Long Display Name Indeed <a.very.long.address@example.com>\n",
     "Fix the thing.\n\nReviewers: A Reviewer With A Very Long Display Name Indeed\n"
     " <a.very.long.address@example.com>,\n"
     " " + NEW + "\n"),

    # Other trailers
    ("trailer above Reviewers (KAFKA-21579)", REVIEW,
     "Fix the thing.\n\n"
     "Co-Authored-By: Some Bot <noreply@example.com>\n"
     "Reviewers: Ken Huang <ken@example.com>, Federico Valeri <fede@example.com>\n",
     "Fix the thing.\n\n"
     "Co-Authored-By: Some Bot <noreply@example.com>\n"
     "Reviewers: Ken Huang <ken@example.com>,\n"
     " Federico Valeri <fede@example.com>, " + NEW + "\n"),
    ("trailer below Reviewers: Reviewers becomes the last line", REVIEW,
     "Fix the thing.\n\nReviewers: Ada Lovelace <ada@example.com>\nGenerated-by: Some Tool (v1)\n",
     "Fix the thing.\n\nGenerated-by: Some Tool (v1)\nReviewers: Ada Lovelace <ada@example.com>, " + NEW + "\n"),
    ("trailer below Reviewers, standard format", EDIT,
     "Fix the thing.\n\nReviewers: A <a@example.com>\nGenerated-by: Some Tool\n",
     UNCHANGED),

    # More than one Reviewers trailer
    ("two Reviewers trailers", REVIEW,
     "Fix the thing.\n\nReviewers: A <a@example.com>\nReviewers: B <b@example.com>\n",
     "Fix the thing.\n\nReviewers: A <a@example.com>, B <b@example.com>,\n " + NEW + "\n"),
    ("two Reviewers trailers, the second one typed by hand", EDIT,
     "Fix the thing.\n\n"
     "Reviewers: A <a@example.com>, B <b@example.com>\n"
     "Reviewers: Carol With A Long Name <carol@example.com>, Dave With A Long Name <dave@example.com>\n",
     "Fix the thing.\n\n"
     "Reviewers: A <a@example.com>, B <b@example.com>,\n"
     " Carol With A Long Name <carol@example.com>,\n"
     " Dave With A Long Name <dave@example.com>\n"),
    ("two Reviewers trailers, one folded, around another trailer, CRLF", REVIEW,
     "Fix the thing.\r\n\r\n"
     "Reviewers: A <a@example.com>,\r\n"
     " B <b@example.com>\r\n"
     "Co-authored-by: X <x@example.com>\r\n"
     "Reviewers: C <c@example.com>\r\n",
     "Fix the thing.\r\n\r\n"
     "Co-authored-by: X <x@example.com>\r\n"
     "Reviewers: A <a@example.com>, B <b@example.com>, C <c@example.com>,\r\n"
     " " + NEW + "\r\n"),
    ("a name written twice is kept once", EDIT,
     "Fix the thing.\n\nReviewers: A <a@example.com>, B <b@example.com>\nReviewers: B <b@example.com>, C <c@example.com>\n",
     "Fix the thing.\n\nReviewers: A <a@example.com>, B <b@example.com>, C <c@example.com>\n"),
    ("a name without an email written twice is kept once", EDIT,
     "Fix the thing.\n\nReviewers: Chia-Ping Tsai, Ken Huang\nReviewers: Ken Huang\n",
     "Fix the thing.\n\nReviewers: Chia-Ping Tsai, Ken Huang\n"),

    # git does not read the "Reviewers:" line as a trailer. The PR linter reports it.
    ("text below Reviewers", REVIEW,
     "Fix the thing.\n\nReviewers: A <a@example.com>\n\nPlease backport to 4.2.\n",
     UNCHANGED),
    ("text below Reviewers", EDIT,
     "Fix the thing.\n\nReviewers: A <a@example.com>\n\nPlease backport to 4.2.\n",
     UNCHANGED),
    ("heading below Reviewers", REVIEW,
     "Text\n\nReviewers: A <a@example.com>\n\n## Notes\n",
     UNCHANGED),
]

# (name, description, reviews, message of the status check)
LINTER_CASES = [
    ("author text", AUTHOR_TEXT + "\n", [], "PR format looks good!"),
    ("approved without Reviewers", "Some body\n", APPROVED,
     "❌ Pull Request is approved, but no 'Reviewers' found in commit body"),
    ("approved with Reviewers", "Some body\n\nReviewers: A <a@example.com>\n", APPROVED, "PR format looks good!"),
    ("trailers below a Markdown rule", "Intro\n\n---\n\nMore text\n\nReviewers: A <a@example.com>\n", APPROVED,
     "PR format looks good!"),
    ("folded trailer with CRLF", "Text\r\n\r\nReviewers: A <a@example.com>,\r\n B <b@example.com>\r\n", APPROVED,
     "PR format looks good!"),
    ("trailer on the line below Reviewers",
     "Some body\n\nReviewers: A <a@example.com>\nCo-Authored-By: Bot <b@example.com>\n", [], "PR format looks good!"),
    ("text below Reviewers, after an empty line",
     "Some body\n\nReviewers: A <a@example.com>\n\nPlease backport to 4.2.\n", [], MISPLACED),
    ("text on the line below Reviewers",
     "Some body\n\nReviewers: A <a@example.com>\nPlease backport to 4.2.\n", [], MISPLACED),
    ("text on the line above Reviewers",
     "Some body\n\nOne more note.\nReviewers: A <a@example.com>\n", [], MISPLACED),
    ("trailer below Reviewers, after an empty line",
     "Some body\n\nReviewers: A <a@example.com>\n\nCo-Authored-By: Bot <b@example.com>\n", [], MISPLACED),
    ("heading below Reviewers", "Text\n\nReviewers: A <a@example.com>\n\n## Notes\n", [], MISPLACED),
]


class PrFormatTest(unittest.TestCase):

    def test_linter(self):
        for name, body, reviews, message in LINTER_CASES:
            with self.subTest(name):
                gh = FakeGh(body, reviews)
                result = gh.run("pr-format.py")
                # The message of the status check is one short line.
                self.assertEqual(message, result.stdout.strip())
                self.assertLessEqual(len(message), 140)
                self.assertEqual(0 if message == "PR format looks good!" else 1, result.returncode, result.stderr)
                # The run page shows an example only when the Reviewers check fails.
                self.assertEqual(message == MISPLACED,
                                 "Reviewers: Name &lt;email&gt;, Name &lt;email&gt;" in result.stderr)
                # The linter never edits the description.
                self.assertEqual([], [c for c in gh.calls() if c[:2] == ["pr", "edit"]])

    def test_linter_still_reports_a_bad_title(self):
        result = FakeGh("Some body\n", title="No prefix on this title").run("pr-format.py")
        self.assertEqual(1, result.returncode)
        self.assertEqual("❌ Title is missing KAFKA-XXXXX or MINOR/HOTFIX prefix", result.stdout.strip())


class ReviewersTrailerTest(unittest.TestCase):

    def test_reviewers_trailer(self):
        for name, mode, body, expected in TRAILER_CASES:
            with self.subTest(name + ", " + mode):
                gh, result = update_trailer(body, mode)
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertEqual(expected, gh.edited_body())
                if mode == EDIT:
                    # No reviewer is resolved when the description is edited.
                    self.assertEqual([], [c for c in gh.calls() if c[0] == "api"])
                if expected is UNCHANGED:
                    continue
                # git reads one Reviewers trailer, and no line of it is longer than 72 characters.
                self.assertEqual(1, len([t for t in git_trailers(expected) if t.startswith("Reviewers:")]))
                last_paragraph = expected.replace("\r\n", "\n").rstrip("\n").split("\n\n")[-1]
                trailer = last_paragraph[last_paragraph.index("Reviewers:"):]
                self.assertLessEqual(max(len(line) for line in trailer.split("\n")), 72)
                # The script changes nothing when it runs again, on any event.
                for again in (REVIEW, EDIT) if mode == REVIEW else (EDIT,):
                    gh, result = update_trailer(expected, again)
                    self.assertEqual(0, result.returncode, result.stderr)
                    self.assertIsNone(gh.edited_body(), "run again on " + again)

    def test_description_is_left_alone_when_git_reads_it_differently(self):
        # git skips "#" lines at the end, so its trailer block is above the heading.
        # Adding the trailer below the heading would make Signed-off-by plain text.
        gh, result = update_trailer("Text\n\nSigned-off-by: X <x@example.com>\n\n## Notes\n", REVIEW)
        self.assertEqual(1, result.returncode)
        self.assertIsNone(gh.edited_body())

    def test_description_is_read_after_the_reviewer_is_resolved(self):
        # Resolving a reviewer takes several API calls. Reading the description
        # last keeps the window in which a concurrent edit can be lost small.
        calls = update_trailer("Fix the thing.\n", REVIEW)[0].calls()
        last_api = max(i for i, c in enumerate(calls) if c[0] == "api")
        body_reads = [i for i, c in enumerate(calls) if c[:2] == ["pr", "view"] and "body" in c[-1]]
        self.assertEqual(1, len(body_reads))
        self.assertGreater(body_reads[0], last_api)

    def test_pr_author_is_not_added(self):
        gh = FakeGh("Fix the thing.\n")
        result = gh.run("pr-reviewers-trailer.py", REVIEWER_LOGIN="author")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIsNone(gh.edited_body())


if __name__ == "__main__":
    unittest.main()
