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

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class Crc32CTest {

    @Test
    public void testValue() {
        final byte[] bytes = "Some String".getBytes();
        assertEquals(608512271, Crc32C.compute(bytes, 0, bytes.length));
    }

    @Test
    public void testBuffersMatchTheSameBytesInOneArray() {
        byte[] bytes = new byte[100];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31 + 7);
        }
        // Heap and direct buffers of uneven sizes, one of them empty.
        ByteBuffer[] buffers = new ByteBuffer[] {
            ByteBuffer.wrap(bytes, 0, 10).slice(),
            direct(bytes, 10, 1),
            ByteBuffer.allocate(0),
            ByteBuffer.wrap(bytes, 11, 49).slice(),
            direct(bytes, 60, 40)
        };

        for (int offset = 0; offset <= bytes.length; offset++) {
            for (int size = 0; offset + size <= bytes.length; size++) {
                assertEquals(Crc32C.compute(bytes, offset, size), Crc32C.compute(buffers, offset, size),
                    "offset=" + offset + ", size=" + size);
            }
        }
        for (ByteBuffer buffer : buffers) {
            assertEquals(0, buffer.position());
            assertEquals(buffer.capacity(), buffer.limit());
        }
    }

    @Test
    public void testBuffersAreReadFromZeroToTheirLimit() {
        byte[] bytes = "0123456789".getBytes();
        // Bytes past the limit are not part of the data, and the positions are ignored. One buffer is heap
        // and one is direct, since the two are read differently.
        ByteBuffer first = ByteBuffer.wrap("01234yy".getBytes());
        first.position(2).limit(5);
        ByteBuffer second = ByteBuffer.allocateDirect(6);
        second.put("56789y".getBytes());
        second.position(5).limit(5);
        ByteBuffer[] buffers = new ByteBuffer[] {first, second};

        for (int offset = 0; offset <= bytes.length; offset++) {
            for (int size = 0; offset + size <= bytes.length; size++) {
                assertEquals(Crc32C.compute(bytes, offset, size), Crc32C.compute(buffers, offset, size),
                    "offset=" + offset + ", size=" + size);
            }
        }
        assertEquals(2, first.position());
        assertEquals(5, first.limit());
        assertEquals(5, second.position());
        assertEquals(5, second.limit());
    }

    @Test
    public void testBuffersShorterThanRequested() {
        ByteBuffer[] buffers = new ByteBuffer[] {ByteBuffer.allocate(4), ByteBuffer.allocate(4)};
        assertThrows(IllegalArgumentException.class, () -> Crc32C.compute(buffers, 2, 7));
    }

    private static ByteBuffer direct(byte[] bytes, int offset, int length) {
        ByteBuffer buffer = ByteBuffer.allocateDirect(length);
        buffer.put(bytes, offset, length);
        buffer.flip();
        return buffer;
    }

}
