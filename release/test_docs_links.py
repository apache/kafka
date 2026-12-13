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
Unit tests for the docs_links module.
Run with: python -m pytest release/test_docs_links.py -v
   or:    cd release && python -m pytest test_docs_links.py -v
"""

import os
import tempfile
import unittest

import docs_links


class TestReleaseBranch(unittest.TestCase):

    def test_release_branch(self):
        self.assertEqual("4.3", docs_links.release_branch("4.3.0"))
        self.assertEqual("4.3", docs_links.release_branch("4.3.1"))
        self.assertEqual("4.3", docs_links.release_branch("4.3.1-SNAPSHOT"))


class TestPinSourceLinks(unittest.TestCase):

    def test_pins_blob_link(self):
        text = "[Bytes](https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/utils/Bytes.java#L29)"
        self.assertEqual(
            "[Bytes](https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/utils/Bytes.java#L29)",
            docs_links.pin_source_links(text, "4.3"))

    def test_pins_tree_link(self):
        text = "[examples](https://github.com/apache/kafka/tree/trunk/docker/examples)"
        self.assertEqual(
            "[examples](https://github.com/apache/kafka/tree/4.3/docker/examples)",
            docs_links.pin_source_links(text, "4.3"))

    def test_pins_all_links_in_text(self):
        text = ("https://github.com/apache/kafka/blob/trunk/server-common/src/main/java/org/apache/kafka/server/common/MetadataVersion.java and "
                "https://github.com/apache/kafka/tree/trunk/docker/examples")
        self.assertEqual(
            "https://github.com/apache/kafka/blob/4.3/server-common/src/main/java/org/apache/kafka/server/common/MetadataVersion.java and "
            "https://github.com/apache/kafka/tree/4.3/docker/examples",
            docs_links.pin_source_links(text, "4.3"))

    def test_keeps_other_links(self):
        text = "\n".join([
            # already pinned to a specific branch on purpose
            "https://github.com/apache/kafka/blob/2.3/streams/src/main/java/org/apache/kafka/streams/state/internals/RocksDBStore.java#L79",
            # other repositories
            "https://github.com/apache/kafka-site/blob/markdown/README.md",
            # not a link to a source file
            "https://github.com/apache/kafka/pull/24560",
            # javadoc links are handled by the {version} placeholder on the website
            "/{version}/javadoc/org/apache/kafka/clients/admin/Admin.html",
        ])
        self.assertEqual(text, docs_links.pin_source_links(text, "4.3"))


class TestPinSourceLinksInDir(unittest.TestCase):

    def test_rewrites_docs_files_only(self):
        link = "https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/utils/Bytes.java"
        with tempfile.TemporaryDirectory() as docs_dir:
            os.makedirs(os.path.join(docs_dir, "streams"))
            files = {
                "design.md": link,
                os.path.join("streams", "intro.html"): link,
                "unchanged.md": "no links here",
                "image.svg": link,
            }
            for name, content in files.items():
                with open(os.path.join(docs_dir, name), "w", encoding="utf-8") as f:
                    f.write(content)

            changed = docs_links.pin_source_links_in_dir(docs_dir, "4.3")

            self.assertEqual(
                sorted([os.path.join(docs_dir, "design.md"), os.path.join(docs_dir, "streams", "intro.html")]),
                changed)
            pinned = "https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/common/utils/Bytes.java"
            expected = {
                "design.md": pinned,
                os.path.join("streams", "intro.html"): pinned,
                "unchanged.md": "no links here",
                "image.svg": link,
            }
            for name, content in expected.items():
                with open(os.path.join(docs_dir, name), encoding="utf-8") as f:
                    self.assertEqual(content, f.read())


if __name__ == "__main__":
    unittest.main()
