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

import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.utils.Utils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

import static org.apache.kafka.common.record.internal.Records.HEADER_SIZE_UP_TO_MAGIC;
import static org.apache.kafka.common.record.internal.Records.LOG_OVERHEAD;
import static org.apache.kafka.common.record.internal.Records.MAGIC_OFFSET;
import static org.apache.kafka.common.record.internal.Records.SIZE_OFFSET;

public class RemoteLogInputStream implements LogInputStream<RecordBatch> {
    private static final int INITIAL_BUFFER_SIZE = 1024 * 1024;

    private final InputStream inputStream;
    // LogHeader buffer up to magic.
    private final ByteBuffer logHeaderBuffer = ByteBuffer.allocate(HEADER_SIZE_UP_TO_MAGIC);

    public RemoteLogInputStream(InputStream inputStream) {
        this.inputStream = inputStream;
    }

    @Override
    public RecordBatch nextBatch() throws IOException {
        logHeaderBuffer.clear();
        Utils.readFully(inputStream, logHeaderBuffer);

        if (logHeaderBuffer.position() < HEADER_SIZE_UP_TO_MAGIC)
            return null;

        logHeaderBuffer.rewind();
        int size = logHeaderBuffer.getInt(SIZE_OFFSET);

        // V0 has the smallest overhead, stricter checking is done later
        if (size < LegacyRecord.RECORD_OVERHEAD_V0)
            throw new CorruptRecordException(String.format("Found record size %d smaller than minimum record " +
                                                                   "overhead (%d).", size, LegacyRecord.RECORD_OVERHEAD_V0));
        if (size > Integer.MAX_VALUE - LOG_OVERHEAD)
            throw new CorruptRecordException(String.format("Found record size %d larger than the maximum record " +
                                                                   "size (%d).", size, Integer.MAX_VALUE - LOG_OVERHEAD));

        // Total size is: "LOG_OVERHEAD + the size of the rest of the content"
        int bufferSize = LOG_OVERHEAD + size;
        // buffer contains the complete payload including header and records.
        ByteBuffer buffer = ByteBuffer.allocate(Math.min(bufferSize, INITIAL_BUFFER_SIZE));

        // write log header into buffer
        buffer.put(logHeaderBuffer);

        // write the records payload into the buffer
        while (true) {
            Utils.readFully(inputStream, buffer);
            if (buffer.hasRemaining())
                return null;
            if (buffer.position() == bufferSize)
                break;
            ByteBuffer larger = ByteBuffer.allocate((int) Math.min(2L * buffer.capacity(), bufferSize));
            buffer.flip();
            larger.put(buffer);
            buffer = larger;
        }
        buffer.rewind();

        byte magic = logHeaderBuffer.get(MAGIC_OFFSET);
        MutableRecordBatch batch;
        if (magic > RecordBatch.MAGIC_VALUE_V1)
            batch = new DefaultRecordBatch(buffer);
        else
            batch = new AbstractLegacyRecordBatch.ByteBufferLegacyRecordBatch(buffer);

        return batch;
    }
}
