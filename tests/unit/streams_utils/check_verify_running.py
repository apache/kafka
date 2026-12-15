# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Regression checks for the verify_running() log monitor race (KAFKA-20971).

The old implementation opened a monitor on STDOUT_FILE *before* calling
processor.start(). Two things make that racy:

1. ducktape's monitor_log records the current file size as an offset and only
   greps bytes written after that offset. start() may recreate the log file
   (clean_node deletes PERSISTENT_ROOT), so the recorded offset can point past
   the *end* of the new, shorter file: every message of the new run lands
   before the offset and the monitor never sees it.
2. start_node() itself opens a nested monitor on the same file while waiting
   for the startup message. A quickly reached RUNNING message can be emitted
   between the two monitors and only one of them sees it.

The fix starts the processor first and opens the monitor afterwards, so the
offset is always recorded after startup completed.

These checks emulate the ducktape monitor semantics (offset = file size at
open time, wait_until greps from offset + 1) with fake account/processor
objects, so they run without an SSH cluster. Each check includes a negative
control that runs the old ordering and asserts it fails.
"""

import os
import re
import tempfile
import threading
import time
from contextlib import contextmanager

from kafkatest.tests.streams.utils.util import verify_running


class TimeoutError(Exception):
    pass


class FakeLogMonitor(object):
    """Emulates ducktape.cluster.remoteaccount.LogMonitor."""

    def __init__(self, account, path, offset, events):
        self.account = account
        self.path = path
        self.offset = offset
        self.events = events

    def wait_until(self, pattern, **kwargs):
        self.events.append(("wait_until", pattern, kwargs))
        timeout_sec = float(kwargs.get("timeout_sec", 60))
        # Poll quickly; cap the wait so a regression fails fast instead of
        # hanging the suite for the full timeout.
        deadline = time.time() + min(timeout_sec, 3.0)
        while True:
            try:
                with open(self.path, "rb") as f:
                    f.seek(max(self.offset, 0))
                    tail = f.read().decode("utf-8", errors="replace")
            except OSError:
                tail = ""
            if re.search(pattern, tail):
                return True
            if time.time() >= deadline:
                raise TimeoutError(kwargs.get("err_msg", "Never saw %r" % pattern))
            time.sleep(0.02)


class FakeAccount(object):
    """Emulates the parts of ducktape's remote account used by verify_running."""

    def __init__(self, events):
        self.events = events

    @contextmanager
    def monitor_log(self, path):
        # ducktape records the current file size here and only greps bytes
        # written after this point.
        try:
            offset = os.path.getsize(path)
        except OSError:
            offset = 0
        self.events.append(("monitor_open", path, offset))
        yield FakeLogMonitor(self, path, offset, self.events)


class FakeNode(object):
    def __init__(self, account):
        self.account = account


class FakeProcessor(object):
    """Emulates StreamsTestBaseService.start_node(): the log file may be
    recreated from scratch and the startup message is emitted during startup,
    while the RUNNING message follows asynchronously shortly after."""

    STDOUT_FILE = "streams.stdout"

    def __init__(self, events, dir_path, running_message, running_delay=0.15):
        self.events = events
        self.node = FakeNode(FakeAccount(events))
        self.STDOUT_FILE = os.path.join(dir_path, self.STDOUT_FILE)
        self.running_message = running_message
        self.running_delay = running_delay
        self.started = False

    def start_node(self, node):
        self.events.append(("start_node", self.STDOUT_FILE))
        # Emulate clean_node + fresh launch: the log file is (re)created and
        # the startup message printed before start_node returns.
        with open(self.STDOUT_FILE, "wb") as f:
            f.write(b"StreamsTest instance started\n")
            f.flush()
        self.started = True
        # The RUNNING state transition happens asynchronously after startup.
        def emit_running():
            time.sleep(self.running_delay)
            with open(self.STDOUT_FILE, "ab") as f:
                f.write((self.running_message + "\n").encode("utf-8"))
                f.flush()
        threading.Thread(target=emit_running, daemon=True).start()


def legacy_verify_running(processor, message):
    """The pre-fix ordering, kept here as a negative control: monitor first,
    then start."""
    with processor.node.account.monitor_log(processor.STDOUT_FILE) as monitor:
        processor.start_node(processor.node)
        monitor.wait_until(message, timeout_sec=60,
                            err_msg="Never saw '%s' message " % message + str(processor.node.account))


class CheckVerifyRunningRaceCondition(object):
    running_message = "REBALANCING -> RUNNING"

    def _make_processor(self, dir_path, pre_existing_bytes=0, events=None, running_delay=0.15):
        events = events if events is not None else []
        processor = FakeProcessor(events, dir_path, self.running_message, running_delay)
        if pre_existing_bytes:
            # Simulate leftovers from a previous run of the same service on
            # the same log path (rolling bounce with CLEAN_NODE_ENABLED=False
            # accumulates output; a later clean start truncates it).
            with open(processor.STDOUT_FILE, "wb") as f:
                f.write(b"old log content line\n" * (pre_existing_bytes // 22 + 1))
        return processor, events

    def check_processor_is_started_before_monitor_is_opened(self):
        """The monitor must be opened after start, otherwise its offset can
        pre-date the recreated (and shorter) log file."""
        with tempfile.TemporaryDirectory() as tmp:
            processor, events = self._make_processor(tmp, pre_existing_bytes=100000)
            verify_running(processor, self.running_message)
            kinds = [e[0] for e in events]
            assert "start_node" in kinds, "verify_running did not start the processor: %r" % kinds
            assert "monitor_open" in kinds, "verify_running did not open a log monitor: %r" % kinds
            assert kinds.index("start_node") < kinds.index("monitor_open"), \
                "log monitor was opened before the processor started: %r" % kinds

    def check_running_message_after_log_recreation_is_seen(self):
        """Regression: with a monitor opened before start, the recorded offset
        points past the recreated (shorter) log file and the RUNNING message
        is missed. After the fix the wait must succeed."""
        with tempfile.TemporaryDirectory() as tmp:
            processor, events = self._make_processor(tmp, pre_existing_bytes=100000)
            verify_running(processor, self.running_message)
            waits = [e for e in events if e[0] == "wait_until"]
            assert waits, "verify_running never waited for the running message"
            waited_for = waits[0][1]
            assert self.running_message in waited_for, \
                "verify_running waited for %r instead of %r" % (waited_for, self.running_message)

            # Negative control: the legacy ordering must fail on the same
            # scenario, proving the test detects the race.
            legacy_processor, _ = self._make_processor(tmp, pre_existing_bytes=100000)
            try:
                legacy_verify_running(legacy_processor, self.running_message)
            except TimeoutError:
                pass
            else:
                raise AssertionError(
                    "legacy ordering unexpectedly succeeded; the regression "
                    "scenario no longer reproduces the race")

    def check_monitor_wait_keeps_timeout_and_error_message(self):
        """The wait must keep the 60s timeout and the descriptive err_msg."""
        with tempfile.TemporaryDirectory() as tmp:
            processor, events = self._make_processor(tmp)
            verify_running(processor, self.running_message)
            waits = [e for e in events if e[0] == "wait_until"]
            assert waits, "verify_running never waited for the running message"
            _, _, kwargs = waits[0]
            assert kwargs.get("timeout_sec") == 60, "timeout_sec changed: %r" % kwargs
            assert self.running_message in kwargs.get("err_msg", ""), \
                "err_msg lost the expected message: %r" % kwargs

    def check_monitor_watches_stdout_file(self):
        """The monitor must be attached to the processor's STDOUT_FILE."""
        with tempfile.TemporaryDirectory() as tmp:
            processor, events = self._make_processor(tmp)
            verify_running(processor, self.running_message)
            opens = [e for e in events if e[0] == "monitor_open"]
            assert opens, "no monitor was opened"
            assert opens[0][1] == processor.STDOUT_FILE, \
                "monitor attached to %r, expected %r" % (opens[0][1], processor.STDOUT_FILE)