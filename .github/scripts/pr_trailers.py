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

# Code that pr-format.py and pr-reviewers-trailer.py share. Both scripts must
# agree on what a "Reviewers:" trailer is, so there is one definition of it.

from collections import defaultdict
import re
import shlex
import subprocess
import tempfile
from typing import Dict, List, TextIO


def write_commit(io: TextIO, title: str, body: str):
    io.write(title.encode())
    io.write(b"\n\n")
    io.write(body.encode())
    io.flush()


def parse_trailers(title, body) -> Dict:
    """Return the trailers that git reads from the message. Keys are in lower case."""
    trailers = defaultdict(list)

    with tempfile.NamedTemporaryFile() as fp:
        write_commit(fp, title, body)
        # --no-divider: a "---" line is a Markdown rule here, not the start of a patch.
        cmd = f"git interpret-trailers --no-divider --trim-empty --parse {fp.name}"
        p = subprocess.run(shlex.split(cmd), capture_output=True)
        fp.close()

    # Split on "\n" only. With CRLF line endings git leaves a "\r" inside a folded value.
    for line in p.stdout.decode().split("\n"):
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        trailers[key.strip().lower()].append(" ".join(value.split()))

    return trailers


def last_paragraph_start(lines: List[str]) -> int:
    """Index of the first line of the last paragraph. Blank lines at the end are not counted."""
    end = len(lines)
    while end > 0 and not lines[end - 1].strip():
        end -= 1
    return max((i + 1 for i in range(end) if not lines[i].strip()), default=0)


def reviewers_trailer_is_misplaced(title: str, body: str) -> bool:
    """True if a "Reviewers:" line is not a trailer in the last paragraph.

    git reads trailers only from the last paragraph. A "Reviewers:" line
    anywhere else is plain text, and the people on it get no credit.
    """
    lines = body.split("\n")
    # A "Reviewers:" line with no value is not counted. git drops an empty trailer.
    is_reviewers = [bool(re.match(r"\s*reviewers\s*:\s*\S", line, re.IGNORECASE)) for line in lines]
    if any(is_reviewers[:last_paragraph_start(lines)]):
        return True
    return sum(is_reviewers) > len(parse_trailers(title, body).get("reviewers", []))
