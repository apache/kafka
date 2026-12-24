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

"""Optional, read-only backport report for a Kafka maintenance release."""

import argparse
from collections import Counter
from itertools import batched
import re
import subprocess

from jira import JIRAError
from requests import RequestException

import notes
from runtime import repo_dir


KEY = re.compile(r"\bKAFKA-[0-9]+\b")
PICK = re.compile(r"^\(cherry picked from commit ([0-9a-f]{40})\)$", re.MULTILINE)
PORT = re.compile(r"^(?:Cherry-pick ([0-9a-f]{40})|Backport of #[0-9]+) to ([0-9]+\.[0-9]+)(?:\. |\.?$)",
                  re.IGNORECASE | re.MULTILINE)
REVERT = re.compile(r"^This reverts commit ([0-9a-f]{7,40})\b", re.MULTILINE | re.IGNORECASE)


def git(*args):
    return subprocess.check_output(["git", *args], cwd=repo_dir, encoding="utf-8")


def release_range(version, branch):
    """Pin both ends of a single maintenance interval before consulting Jira."""
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[1-9][0-9]*", version):
        raise ValueError("Expected a maintenance version, e.g. 4.4.1")
    line, patch = version.rsplit(".", 1)
    if branch == line:
        ref = f"refs/heads/{line}"
    elif re.fullmatch(r"[\w.-]+/" + re.escape(line), branch):
        ref = f"refs/remotes/{branch}"
    else:
        raise ValueError(f"Expected branch {line} or <remote>/{line}")
    tag = f"refs/tags/{line}.{int(patch) - 1}"
    base, head = (git("rev-parse", "--verify", f"{name}^{{commit}}").strip() for name in (tag, ref))
    # The previous release tag may be on a separate RC commit. Require shared history.
    git("merge-base", base, head)
    return f"{base}..{head}"


def candidates(revisions, line):
    """Walk newest first so a revert downgrades the original pick to unknown too."""
    log = git("log", "--first-parent", "--no-show-signature", "-z", "--format=%H%x00%P%x00%B", revisions, "--")
    reverted, reverted_keys = set(), set()
    for commit, parents, message in batched(log.split("\0")[:-1], 3):
        subject = message.partition("\n")[0]
        keys = set(KEY.findall(message))
        picks = PICK.findall(message)
        ports = PORT.findall(message)
        sources = [commit] + picks + [sha for sha, _ in ports if sha]
        undo = REVERT.findall(message)
        if undo or re.search(r"\brevert(?:s|ed)?\b", subject, re.IGNORECASE):
            reverted.update(undo)
            reverted_keys.update(keys)
            reason = "revert"
        elif len(parents.split()) > 1:
            reason = "merge"
        elif not picks and not ports:
            if not re.search(r"\b(?:cherry[- ]pick(?:ed)?|backport)\b", message, re.IGNORECASE):
                continue
            reason = "unclear backport"
        elif len(keys) != 1 or not KEY.match(subject):
            reason = "missing or ambiguous Jira key"
        elif len(picks) + len(ports) != 1 or any(target != line for _, target in ports):
            reason = "ambiguous source or target"
        elif keys & reverted_keys or any(sha.startswith(tuple(reverted)) for sha in sources):
            reason = "possible revert"
        else:
            reason = None
        yield commit, keys, reason


def fix_versions(keys):
    """Only an explicitly returned list (including an empty list) is evidence."""
    found = {}
    for group in batched(sorted(keys), 50):
        try:
            issues = notes.query(f"project=KAFKA AND key in ({','.join(group)})", fields="fixVersions")
        except (JIRAError, RequestException, ValueError):
            continue
        for issue in issues:
            versions = getattr(getattr(issue, "fields", None), "fixVersions", None)
            if not isinstance(versions, list) or getattr(issue, "key", None) not in group:
                continue
            if all(isinstance(getattr(v, "name", None), str) and v.name.strip() for v in versions):
                found[issue.key] = {v.name for v in versions}
    return found


def report(version, branch):
    revisions = release_range(version, branch)
    rows = list(candidates(revisions, version.rsplit(".", 1)[0]))
    versions = fix_versions({key for _, keys, reason in rows if not reason for key in keys})
    counts = Counter()
    print(f"Backport review for {version} on {branch} ({revisions})")
    for commit, keys, reason in rows:
        if not reason:
            key, = keys
            if key not in versions:
                reason = "Jira fix versions unavailable"
            elif version in versions[key]:
                counts["matched"] += 1
                continue
        status = "UNKNOWN" if reason else "REVIEW"
        counts[status] += 1
        links = [f"{notes.JIRA_BASE_URL}/browse/{key}" for key in sorted(keys)]
        print(f"{status}:", reason or "target fix version absent",
              *links, f"https://github.com/apache/kafka/commit/{commit}")
    print(f"{counts['REVIEW']} to review, {counts['UNKNOWN']} unknown, {counts['matched']} matched")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", help="maintenance version, e.g. 4.4.1")
    parser.add_argument("branch", help="local or remote-tracking branch, e.g. origin/4.4")
    args = parser.parse_args()
    try:
        report(args.version, args.branch)
    except (ValueError, subprocess.CalledProcessError) as error:
        parser.error(f"Cannot inspect release range: {error}")
