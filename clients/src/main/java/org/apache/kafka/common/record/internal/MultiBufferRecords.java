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

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * A {@link TransferableRecords} implementation backed by multiple ByteBuffers that can be
 * transferred in a single send
 */
public abstract class MultiBufferRecords implements TransferableRecords {

    /**
     * The buffers holding the records, in order: one buffer's worth of records split into several. Each
     * buffer is at position 0 and holds its part of the records up to its limit, so {@link #sizeInBytes()}
     * is the sum of their limits. Callers must not change the positions or limits of the returned buffers;
     * they duplicate a buffer before reading from it.
     */
    public abstract ByteBuffer[] buffers();

    @Override
    public RecordsSend<? extends BaseRecords> toSend() {
        return new DefaultRecordsSend<>(this);
    }

    @Override
    public int writeTo(TransferableChannel channel, int position, int length) throws IOException {
        if (((long) position) + length > sizeInBytes())
            throw new IllegalArgumentException("position+length should not be greater than sizeInBytes(), position: "
                    + position + ", length: " + length + ", sizeInBytes(): " + sizeInBytes());

        return Utils.tryWriteTo(channel, position, length, buffers());
    }
}
