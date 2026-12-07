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
package org.apache.kafka.common.memory;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class SimpleMemoryPoolTest {

    @Test
    public void testZeroSize() {
        assertThrows(IllegalArgumentException.class,
            () -> new SimpleMemoryPool(0, 7, true, null));
    }

    @Test
    public void testNegativeSize() {
        assertThrows(IllegalArgumentException.class,
            () -> new SimpleMemoryPool(-1, 7, false, null));
    }

    @Test
    public void testZeroMaxAllocation() {
        assertThrows(IllegalArgumentException.class,
            () -> new SimpleMemoryPool(100, 0, true, null));
    }

    @Test
    public void testNegativeMaxAllocation() {
        assertThrows(IllegalArgumentException.class,
            () -> new SimpleMemoryPool(100, -1, false, null));
    }

    @Test
    public void testMaxAllocationLargerThanSize() {
        assertThrows(IllegalArgumentException.class,
            () -> new SimpleMemoryPool(100, 101, true, null));
    }

    @Test
    public void testAllocationOverMaxAllocation() {
        var pool = new SimpleMemoryPool(1000, 10, false, null);
        assertThrows(IllegalArgumentException.class, () -> pool.tryAllocate(11));
    }

    @Test
    public void testAllocationZero() {
        var pool = new SimpleMemoryPool(1000, 10, true, null);
        assertThrows(IllegalArgumentException.class, () -> pool.tryAllocate(0));
    }

    @Test
    public void testAllocationNegative() {
        var pool = new SimpleMemoryPool(1000, 10, false, null);
        assertThrows(IllegalArgumentException.class, () -> pool.tryAllocate(-1));
    }

    @Test
    public void testReleaseNull() {
        var pool = new SimpleMemoryPool(1000, 10, true, null);
        assertThrows(IllegalArgumentException.class, () -> pool.release(null));
    }

    @Test
    public void testAllocationBound() {
        var pool = new SimpleMemoryPool(21, 10, false, null);
        ByteBuffer buf1 = pool.tryAllocate(10);
        assertNotNull(buf1);
        assertEquals(10, buf1.capacity());
        ByteBuffer buf2 = pool.tryAllocate(10);
        assertNotNull(buf2);
        assertEquals(10, buf2.capacity());
        ByteBuffer buf3 = pool.tryAllocate(10);
        assertNotNull(buf3);
        assertEquals(10, buf3.capacity());
        assertNull(pool.tryAllocate(1));
        pool.release(buf3);
        ByteBuffer buf4 = pool.tryAllocate(10);
        assertNotNull(buf4);
        assertEquals(10, buf4.capacity());
        assertNull(pool.tryAllocate(1));
    }
}
