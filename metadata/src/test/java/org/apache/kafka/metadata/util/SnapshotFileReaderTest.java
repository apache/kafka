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

package org.apache.kafka.metadata.util;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.message.KRaftVersionRecord;
import org.apache.kafka.common.message.LeaderChangeMessage;
import org.apache.kafka.common.message.SnapshotFooterRecord;
import org.apache.kafka.common.message.SnapshotHeaderRecord;
import org.apache.kafka.common.message.VotersRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.metadata.MetadataRecordSerde;
import org.apache.kafka.raft.Batch;
import org.apache.kafka.raft.BatchReader;
import org.apache.kafka.raft.RaftClient;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class SnapshotFileReaderTest {

    @Test
    public void testControlBatchesAreSkipped() throws Exception {
        ApiMessageAndVersion topicRecord = new ApiMessageAndVersion(
            new TopicRecord().setName("foo").setTopicId(Uuid.randomUuid()), (short) 0);
        File file = TestUtils.tempFile();
        try (FileRecords fileRecords = FileRecords.open(file)) {
            fileRecords.append(MemoryRecords.withSnapshotHeaderRecord(0, 0, 1,
                ByteBuffer.allocate(256), new SnapshotHeaderRecord()));
            fileRecords.append(MemoryRecords.withLeaderChangeMessage(1, 0, 1,
                ByteBuffer.allocate(256), new LeaderChangeMessage().setLeaderId(1)));
            fileRecords.append(MemoryRecords.withKRaftVersionRecord(2, 0, 1,
                ByteBuffer.allocate(256), new KRaftVersionRecord().setKRaftVersion((short) 1)));
            fileRecords.append(MemoryRecords.withVotersRecord(3, 0, 1,
                ByteBuffer.allocate(256), new VotersRecord()));
            fileRecords.append(MemoryRecords.withRecords(4, Compression.NONE, 1,
                new SimpleRecord(serialize(topicRecord))));
            fileRecords.append(MemoryRecords.withSnapshotFooterRecord(5, 0, 1,
                ByteBuffer.allocate(256), new SnapshotFooterRecord()));
            fileRecords.flush();
        }

        @SuppressWarnings("unchecked")
        RaftClient.Listener<ApiMessageAndVersion> listener = mock(RaftClient.Listener.class);
        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister(SnapshotFileReader.class)) {
            SnapshotFileReader reader = new SnapshotFileReader(file.getAbsolutePath(), listener);
            try {
                reader.startup();
                TestUtils.waitForCondition(() -> reader.highWaterMark().isPresent(),
                    "The reader did not reach the end of the snapshot file");
            } finally {
                reader.close();
            }
            // Closing the reader can race with its last event, so only look at the control record errors.
            assertEquals(List.of(), appender.getEvents().stream()
                .filter(event -> event.getLevel().equals("ERROR") && event.getMessage().contains("control record"))
                .map(LogCaptureAppender.Event::getMessage)
                .toList());
        }

        @SuppressWarnings("unchecked")
        ArgumentCaptor<BatchReader<ApiMessageAndVersion>> captor = ArgumentCaptor.forClass(BatchReader.class);
        verify(listener).handleCommit(captor.capture());
        verify(listener, never()).handleLeaderChange(any());
        try (BatchReader<ApiMessageAndVersion> batchReader = captor.getValue()) {
            Batch<ApiMessageAndVersion> batch = batchReader.next();
            assertEquals(4, batch.baseOffset());
            assertEquals(List.of(topicRecord), batch.records());
            assertFalse(batchReader.hasNext());
        }
    }

    private static byte[] serialize(ApiMessageAndVersion message) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        ByteBuffer buffer = ByteBuffer.allocate(MetadataRecordSerde.INSTANCE.recordSize(message, cache));
        MetadataRecordSerde.INSTANCE.write(message, cache, new ByteBufferAccessor(buffer));
        return buffer.array();
    }
}
