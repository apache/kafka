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

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import textfiles


class TextFilesTest(unittest.TestCase):
    def test_write_uses_utf8_for_release_text(self):
        content = "Thanks to \u674e\u96f7 and Jos\u00e9."
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "release.html"
            with patch.object(textfiles, "open", wraps=open, create=True) as open_file:
                textfiles.write(path, content)
            open_file.assert_called_once_with(path, "w", encoding="utf-8")
            self.assertEqual(path.read_bytes(), content.encode("utf-8"))

    def test_read_uses_utf8_for_release_text(self):
        content = "Thanks to \u674e\u96f7 and Jos\u00e9."
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "release.html"
            path.write_bytes(content.encode("utf-8"))
            with patch.object(textfiles, "open", wraps=open, create=True) as open_file:
                result = textfiles.read(path)
            open_file.assert_called_once_with(path, encoding="utf-8")
            self.assertEqual(result, content)
