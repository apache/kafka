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

"""
Auxiliary functions to rewrite links in the docs so they point to a release.

The docs in the kafka repository link to source files on GitHub using the
`trunk` branch, e.g. https://github.com/apache/kafka/blob/trunk/<path>. When
the docs are staged for a release, these links must point to the release branch
instead, otherwise the released docs would show source code that may have changed
since the release.
"""

import os
import re

TRUNK_SOURCE_LINK_PATTERN = re.compile(r"(https://github\.com/apache/kafka/(?:blob|tree))/trunk/")


def release_branch(version):
    """
    Returns the release branch for the given version, e.g. 4.3 for 4.3.1.
    """
    return ".".join(version.strip().split(".")[:2])


def pin_source_links(text, branch):
    """
    Replaces links to source files on the trunk branch with links to the given branch.
    """
    return TRUNK_SOURCE_LINK_PATTERN.sub(rf"\g<1>/{branch}/", text)


def pin_source_links_in_dir(docs_dir, branch):
    """
    Applies pin_source_links to all markdown and HTML files under docs_dir.
    Returns the paths of the files that were changed.
    """
    changed = []
    for root, _, files in os.walk(docs_dir):
        for name in files:
            if not name.endswith((".md", ".html")):
                continue
            path = os.path.join(root, name)
            with open(path, encoding="utf-8") as f:
                content = f.read()
            updated = pin_source_links(content, branch)
            if updated != content:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(updated)
                changed.append(path)
    return sorted(changed)
