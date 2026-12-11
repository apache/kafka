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
package org.apache.kafka.common.record.internal;

import org.apache.kafka.common.network.TransferableChannel;
import org.apache.kafka.common.utils.Utils;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class MultiBufferRecordsTest {

    private static final String CONTENT = "foobarbazqux";

    /**
     * "foobarbazqux" spread over four buffers, one of them empty, some with bytes past their limit
     * that must never be written.
     */
    private static TestRecords records() {
        ByteBuffer first = ByteBuffer.wrap(Utils.utf8("foo--"));
        first.limit(3);
        ByteBuffer second = ByteBuffer.wrap(Utils.utf8("barba"));
        ByteBuffer empty = ByteBuffer.allocate(0);
        ByteBuffer third = ByteBuffer.wrap(Utils.utf8("zqux-"));
        third.limit(4);
        return new TestRecords(first, second, empty, third);
    }

    @Test
    public void testWriteToEveryRange() throws IOException {
        TestRecords records = records();
        assertEquals(CONTENT.length(), records.sizeInBytes());

        for (int position = 0; position <= CONTENT.length(); position++) {
            for (int length = 0; position + length <= CONTENT.length(); length++) {
                CollectingChannel channel = new CollectingChannel();
                assertEquals(length, records.writeTo(channel, position, length));
                assertEquals(CONTENT.substring(position, position + length), channel.content(),
                    "position=" + position + ", length=" + length);
            }
        }
    }

    @Test
    public void testWriteToLeavesBuffersUnchanged() throws IOException {
        TestRecords records = records();
        int[] positions = new int[records.buffers.length];
        int[] limits = new int[records.buffers.length];
        for (int i = 0; i < records.buffers.length; i++) {
            positions[i] = records.buffers[i].position();
            limits[i] = records.buffers[i].limit();
        }

        records.writeTo(new CollectingChannel(), 2, 5);

        for (int i = 0; i < records.buffers.length; i++) {
            assertEquals(positions[i], records.buffers[i].position());
            assertEquals(limits[i], records.buffers[i].limit());
        }
    }

    @Test
    public void testWriteToRejectsRangeBeyondSize() {
        TestRecords records = records();
        CollectingChannel channel = new CollectingChannel();
        assertThrows(IllegalArgumentException.class, () -> records.writeTo(channel, 1, CONTENT.length()));
    }

    @Test
    public void testToSend() throws IOException {
        TestRecords records = records();
        RecordsSend<? extends BaseRecords> send = records.toSend();
        assertEquals(CONTENT.length(), send.size());

        // Accept a few bytes per call, so the send has to resume part way through a buffer
        CollectingChannel channel = new CollectingChannel(5);
        while (!send.completed())
            send.writeTo(channel);
        assertEquals(CONTENT, channel.content());
    }

    /**
     * Collects what is written to it, taking at most {@code maxBytesPerWrite} bytes per call.
     */
    private static final class CollectingChannel implements TransferableChannel {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private final int maxBytesPerWrite;

        private CollectingChannel() {
            this(Integer.MAX_VALUE);
        }

        private CollectingChannel(int maxBytesPerWrite) {
            this.maxBytesPerWrite = maxBytesPerWrite;
        }

        private String content() {
            return Utils.utf8(out.toByteArray());
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) {
            int written = 0;
            for (int i = offset; i < offset + length; i++) {
                while (srcs[i].hasRemaining() && written < maxBytesPerWrite) {
                    out.write(srcs[i].get());
                    written++;
                }
            }
            return written;
        }

        @Override
        public long write(ByteBuffer[] srcs) {
            return write(srcs, 0, srcs.length);
        }

        @Override
        public int write(ByteBuffer src) {
            return (int) write(new ByteBuffer[] {src});
        }

        @Override
        public boolean hasPendingWrites() {
            return false;
        }

        @Override
        public long transferFrom(FileChannel fileChannel, long position, long count) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isOpen() {
            return true;
        }

        @Override
        public void close() {
        }
    }

    private static final class TestRecords extends MultiBufferRecords {
        private final ByteBuffer[] buffers;

        private TestRecords(ByteBuffer... buffers) {
            this.buffers = buffers;
        }

        @Override
        public ByteBuffer[] buffers() {
            return buffers;
        }

        @Override
        public int sizeInBytes() {
            int size = 0;
            for (ByteBuffer buffer : buffers)
                size += buffer.limit();
            return size;
        }
    }
}
