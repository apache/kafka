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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.requests.ByteBufferChannel;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Verifies that a {@link CompositeMemoryRecords} built from a chunk list represents exactly the bytes
 * of the {@link MemoryRecords} it was cut from: it has the same size, sends the same bytes and
 * flattens back into it. The chunk boundaries fall inside the batch header and inside record bodies.
 * Writing a byte range to a channel is inherited and covered by {@code MultiBufferRecordsTest}.
 */
public class CompositeMemoryRecordsTest {

    private MemoryRecords buildRecords() {
        ByteBuffer buffer = ByteBuffer.allocate(1024);
        MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE, TimestampType.CREATE_TIME, 0L);
        builder.append(10L, "key1".getBytes(), "value-one".getBytes());
        builder.append(11L, "key2".getBytes(), "the second, longer value".getBytes());
        builder.append(12L, null, "third".getBytes());
        return builder.build();
    }

    /** Split {@code records}' bytes into chunks of {@code partSizes}, with any leftover in a last chunk. */
    private ByteBuffer[] chunks(MemoryRecords records, int... partSizes) {
        ByteBuffer data = records.buffer();
        List<ByteBuffer> chunks = new ArrayList<>();
        for (int size : partSizes) {
            ByteBuffer chunk = data.duplicate();
            chunk.limit(chunk.position() + Math.min(size, data.remaining()));
            chunks.add(chunk.slice());
            data.position(chunk.limit());
        }
        if (data.hasRemaining()) {
            chunks.add(data.slice());
        }
        return chunks.toArray(new ByteBuffer[0]);
    }

    @Test
    public void testSizeInBytesMatchesFlattened() {
        MemoryRecords flat = buildRecords();
        CompositeMemoryRecords composite = new CompositeMemoryRecords(chunks(flat, 5, 20, 8, 40));
        assertEquals(flat.sizeInBytes(), composite.sizeInBytes());
    }

    @Test
    public void testFlattenMatchesOriginal() {
        MemoryRecords flat = buildRecords();
        CompositeMemoryRecords composite = new CompositeMemoryRecords(chunks(flat, 5, 20, 8, 40));
        assertEquals(flat, composite.flatten());
    }

    @Test
    public void testSendMatchesOriginal() {
        MemoryRecords flat = buildRecords();
        CompositeMemoryRecords composite = new CompositeMemoryRecords(chunks(flat, 4, 13, 6, 30));
        assertEquals(flat.buffer(), ByteBufferChannel.toBuffer(composite.toSend()));
    }

    @Test
    public void testBuffersAreTheGivenBuffers() {
        ByteBuffer[] chunks = chunks(buildRecords(), 5, 20, 8, 40);
        assertSame(chunks, new CompositeMemoryRecords(chunks).buffers());
    }

    @Test
    public void testEmpty() {
        assertEquals(0, CompositeMemoryRecords.EMPTY.sizeInBytes());
        assertEquals(0, CompositeMemoryRecords.EMPTY.buffers().length);
        assertEquals(MemoryRecords.EMPTY, CompositeMemoryRecords.EMPTY.flatten());
    }

    @Test
    public void testRejectsBufferNotAtPositionZero() {
        ByteBuffer first = ByteBuffer.allocate(8);
        ByteBuffer second = ByteBuffer.allocate(8);
        second.position(3);
        assertThrows(IllegalArgumentException.class, () -> new CompositeMemoryRecords(new ByteBuffer[] {first, second}));
    }
}
