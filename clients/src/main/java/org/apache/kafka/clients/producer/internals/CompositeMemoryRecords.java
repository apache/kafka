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

import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MultiBufferRecords;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * A {@link MultiBufferRecords} over the chunks of the producer's chunked write path, so they can be
 * sent without first copying them into one buffer.
 * <p>
 * It is send-only: it does not expose batches or records. A caller that needs to read the records
 * (the producer when splitting a batch that is too large) uses {@link #flatten()}.
 */
public class CompositeMemoryRecords extends MultiBufferRecords {

    public static final CompositeMemoryRecords EMPTY = new CompositeMemoryRecords(List.of());

    private final ByteBuffer[] buffers;
    private final int sizeInBytes;

    public CompositeMemoryRecords(List<ByteBuffer> buffers) {
        this.buffers = buffers.toArray(new ByteBuffer[0]);
        int size = 0;
        for (ByteBuffer buffer : this.buffers) {
            if (buffer.position() != 0) {
                throw new IllegalArgumentException("CompositeMemoryRecords requires buffers at position 0, but got "
                        + buffer.position());
            }
            size += buffer.limit();
        }
        this.sizeInBytes = size;
    }

    @Override
    public ByteBuffer[] buffers() {
        return buffers;
    }

    @Override
    public int sizeInBytes() {
        return sizeInBytes;
    }

    /**
     * Copy the bytes into a single new buffer, to read them back with the {@link MemoryRecords}
     * read path.
     */
    public MemoryRecords flatten() {
        ByteBuffer flattened = ByteBuffer.allocate(sizeInBytes);
        for (ByteBuffer buffer : buffers) {
            flattened.put(buffer.duplicate());
        }
        flattened.flip();
        return MemoryRecords.readableRecords(flattened);
    }

    @Override
    public String toString() {
        return "CompositeMemoryRecords(size=" + sizeInBytes + ", buffers=" + buffers.length + ")";
    }
}
