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

package org.apache.kafka.common.utils.internals;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;
import java.util.zip.Checksum;

/**
 * A class that can be used to compute the CRC32C (Castagnoli) of a ByteBuffer or array of bytes.
 *
 * NOTE: This class is intended for INTERNAL usage only within Kafka.
 */
public final class Crc32C {

    private Crc32C() {}

    /**
     * Compute the CRC32C (Castagnoli) of the segment of the byte array given by the specified size and offset
     *
     * @param bytes The bytes to checksum
     * @param offset the offset at which to begin the checksum computation
     * @param size the number of bytes to checksum
     * @return The CRC32C
     */
    public static long compute(byte[] bytes, int offset, int size) {
        Checksum crc = new CRC32C();
        crc.update(bytes, offset, size);
        return crc.getValue();
    }

    /**
     * Compute the CRC32C (Castagnoli) of a byte buffer from a given offset (relative to the buffer's current position)
     *
     * @param buffer The buffer with the underlying data
     * @param offset The offset relative to the current position
     * @param size The number of bytes beginning from the offset to include
     * @return The CRC32C
     */
    public static long compute(ByteBuffer buffer, int offset, int size) {
        Checksum crc = new CRC32C();
        Checksums.update(crc, buffer, offset, size);
        return crc.getValue();
    }

    /**
     * Compute the CRC32C (Castagnoli) of several byte buffers treated as one buffer split into several: each holds
     * its part of the data from index 0 up to its limit. Unlike {@link #compute(ByteBuffer, int, int)}, the buffers'
     * current positions are not used. The buffers are not copied and their positions and limits are not modified.
     *
     * @param buffers The buffers with the underlying data, in order
     * @param offset The offset into the buffers, taken as one
     * @param size The number of bytes beginning from the offset to include
     * @return The CRC32C
     */
    public static long compute(ByteBuffer[] buffers, int offset, int size) {
        Checksum crc = new CRC32C();
        int toSkip = offset;
        int remaining = size;
        for (ByteBuffer buffer : buffers) {
            if (remaining == 0) {
                break;
            }
            int available = buffer.limit();
            if (toSkip >= available) {
                toSkip -= available;
                continue;
            }
            int length = Math.min(available - toSkip, remaining);
            // Checksums.update takes its offset relative to the buffer's position
            Checksums.update(crc, buffer, toSkip - buffer.position(), length);
            toSkip = 0;
            remaining -= length;
        }
        if (remaining > 0) {
            throw new IllegalArgumentException("The buffers hold " + remaining + " fewer bytes than the " + size +
                    " requested from offset " + offset);
        }
        return crc.getValue();
    }
}
