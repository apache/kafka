/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.connect.sink;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.RetriableException;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SynchronousShareSinkTaskTest {

    private final SinkRecord first = record(1);
    private final SinkRecord equalCopy = record(1);
    private final SinkRecord second = record(2);

    @Test
    public void acceptsEachRecordOnceAfterWriteReturns() {
        RecordingTask task = new RecordingTask();

        task.put(new ArrayList<>(List.of(first, equalCopy, second)));

        Map<SinkRecord, Ack> verdicts = task.acknowledgements();
        assertEquals(3, verdicts.size());
        assertSame(Ack.ACCEPT, verdicts.get(first));
        assertSame(Ack.ACCEPT, verdicts.get(equalCopy));
        assertSame(Ack.ACCEPT, verdicts.get(second));
        assertTrue(task.acknowledgements().isEmpty());
    }

    @Test
    public void acceptsNothingWhenWriteFails() {
        RecordingTask task = new RecordingTask();
        task.failure = new RetriableException("destination unavailable");

        assertThrows(RetriableException.class, () -> task.put(List.of(first, second)));

        assertTrue(task.acknowledgements().isEmpty());
    }

    @Test
    public void acceptsRecordsEvenWhenWriteClearsTheBatch() {
        RecordingTask task = new RecordingTask();
        task.clearBatch = true;

        task.put(new ArrayList<>(List.of(first, second)));

        assertEquals(Map.of(first, Ack.ACCEPT, second, Ack.ACCEPT), task.acknowledgements());
    }

    @Test
    public void errantVerdictKeepsItsCause() {
        RuntimeException cause = new IllegalArgumentException("malformed value");

        assertEquals(AckType.ACCEPT, Ack.ACCEPT.type());
        assertEquals(AckType.RELEASE, Ack.RELEASE.type());
        assertNull(Ack.ACCEPT.cause());
        assertEquals(AckType.ERRANT_RECORD, Ack.errant(cause).type());
        assertSame(cause, Ack.errant(cause).cause());
        assertNull(Ack.errant(null).cause());
    }

    private static SinkRecord record(long offset) {
        return new SinkRecord("orders", 0, Schema.STRING_SCHEMA, "key", Schema.STRING_SCHEMA, "value", offset);
    }

    private static final class RecordingTask extends SynchronousShareSinkTask {
        private RuntimeException failure;
        private boolean clearBatch;

        @Override
        protected void write(Collection<SinkRecord> records) {
            if (failure != null) {
                throw failure;
            }
            if (clearBatch) {
                records.clear();
            }
        }

        @Override
        public String version() {
            return "1";
        }

        @Override
        public void start(Map<String, String> props) {
        }

        @Override
        public void stop() {
        }
    }
}
