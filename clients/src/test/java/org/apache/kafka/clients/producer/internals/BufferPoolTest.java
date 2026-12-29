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

import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class BufferPoolTest {
    private final MockTime time = new MockTime();
    private final Metrics metrics = new Metrics(time);
    private final long maxBlockTimeMs = 10;
    private final String metricGroup = "TestMetrics";

    @AfterEach
    public void teardown() {
        this.metrics.close();
    }

    /**
     * Test the simple non-blocking allocation paths
     */
    @Test
    public void testSimple() throws Exception {
        long totalMemory = 64 * 1024;
        int size = 1024;
        BufferPool pool = new BufferPool(totalMemory, size, metrics, time, metricGroup);
        ByteBuffer buffer = pool.allocate(size, maxBlockTimeMs);
        assertEquals(size, buffer.limit(), "Buffer size should equal requested size.");
        assertEquals(totalMemory - size, pool.unallocatedMemory(), "Unallocated memory should have shrunk");
        assertEquals(totalMemory - size, pool.availableMemory(), "Available memory should have shrunk");
        buffer.putInt(1);
        buffer.flip();
        pool.deallocate(buffer);
        assertEquals(totalMemory, pool.availableMemory(), "All memory should be available");
        assertEquals(totalMemory - size, pool.unallocatedMemory(), "But now some is on the free list");
        buffer = pool.allocate(size, maxBlockTimeMs);
        assertEquals(0, buffer.position(), "Recycled buffer should be cleared.");
        assertEquals(buffer.capacity(), buffer.limit(), "Recycled buffer should be cleared.");
        pool.deallocate(buffer);
        assertEquals(totalMemory, pool.availableMemory(), "All memory should be available");
        assertEquals(totalMemory - size, pool.unallocatedMemory(), "Still a single buffer on the free list");
        buffer = pool.allocate(2 * size, maxBlockTimeMs);
        pool.deallocate(buffer);
        assertEquals(totalMemory, pool.availableMemory(), "All memory should be available");
        assertEquals(totalMemory - size, pool.unallocatedMemory(), "Non-standard size didn't go to the free list.");
    }

    /**
     * Test that we cannot try to allocate more memory than we have in the whole pool
     */
    @Test
    public void testCantAllocateMoreMemoryThanWeHave() throws Exception {
        BufferPool pool = new BufferPool(1024, 512, metrics, time, metricGroup);
        ByteBuffer buffer = pool.allocate(1024, maxBlockTimeMs);
        assertEquals(1024, buffer.limit());
        pool.deallocate(buffer);
        assertThrows(IllegalArgumentException.class, () -> pool.allocate(1025, maxBlockTimeMs));
    }

    /**
     * Test that delayed allocation blocks
     */
    @Test
    public void testDelayedAllocation() throws Exception {
        BufferPool pool = new BufferPool(5 * 1024, 1024, metrics, time, metricGroup);
        ByteBuffer buffer = pool.allocate(1024, maxBlockTimeMs);
        CountDownLatch doDealloc = asyncDeallocate(pool, buffer);
        CountDownLatch allocation = asyncAllocate(pool, 5 * 1024);
        assertEquals(1L, allocation.getCount(), "Allocation shouldn't have happened yet, waiting on memory.");
        doDealloc.countDown(); // return the memory
        assertTrue(allocation.await(1, TimeUnit.SECONDS), "Allocation should succeed soon after de-allocation");
    }

    private CountDownLatch asyncDeallocate(final BufferPool pool, final ByteBuffer buffer) {
        final CountDownLatch latch = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            try {
                latch.await();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            pool.deallocate(buffer);
        });
        thread.start();
        return latch;
    }

    private CountDownLatch asyncAllocate(final BufferPool pool, final int size) {
        final CountDownLatch completed = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            try {
                pool.allocate(size, maxBlockTimeMs);
            } catch (InterruptedException e) {
                e.printStackTrace();
            } finally {
                completed.countDown();
            }
        });
        thread.start();
        return completed;
    }

    /**
     * Test if BufferExhausted exception is thrown when there is not enough memory to allocate and the elapsed
     * time is greater than the max specified block time.
     */
    @Test
    public void testBufferExhaustedExceptionIsThrown() throws Exception {
        BufferPool pool = new BufferPool(2, 1, metrics, time, metricGroup);
        pool.allocate(1, maxBlockTimeMs);
        assertThrows(BufferExhaustedException.class, () -> pool.allocate(2, maxBlockTimeMs));
    }

    /**
     * Verify that a failed allocation attempt due to not enough memory finishes soon after the maxBlockTimeMs.
     */
    @Test
    public void testBlockTimeout() throws Exception {
        BufferPool pool = new BufferPool(2, 1, metrics, Time.SYSTEM, metricGroup);
        pool.allocate(1, maxBlockTimeMs);

        long beginTimeMs = Time.SYSTEM.milliseconds();
        assertThrows(BufferExhaustedException.class, () -> pool.allocate(2, maxBlockTimeMs));
        long durationMs = Time.SYSTEM.milliseconds() - beginTimeMs;

        assertTrue(durationMs >= maxBlockTimeMs, "BufferExhaustedException should not throw before maxBlockTimeMs");
        assertTrue(durationMs < maxBlockTimeMs + 1000, "BufferExhaustedException should throw soon after maxBlockTimeMs");
    }

    /**
     * Test if the  waiter that is waiting on availability of more memory is cleaned up when a timeout occurs
     */
    @Test
    public void testCleanupMemoryAvailabilityWaiterOnBlockTimeout() throws Exception {
        BufferPool pool = new BufferPool(2, 1, metrics, time, metricGroup);
        pool.allocate(1, maxBlockTimeMs);
        assertThrows(BufferExhaustedException.class, () -> pool.allocate(2, maxBlockTimeMs), "The buffer allocated more memory than its maximum value 2");
        assertEquals(0, pool.queued());
        assertEquals(1, pool.availableMemory());
    }

    /**
     * Test if the  waiter that is waiting on availability of more memory is cleaned up when an interruption occurs
     */
    @Test
    public void testCleanupMemoryAvailabilityWaiterOnInterruption() throws Throwable {
        BufferPool pool = new BufferPool(2, 1, metrics, time, metricGroup);
        pool.allocate(1, maxBlockTimeMs);

        BufferPoolAllocator allocator1 = new BufferPoolAllocator(pool, Long.MAX_VALUE);
        BufferPoolAllocator allocator2 = new BufferPoolAllocator(pool, Long.MAX_VALUE);
        Thread t1 = new Thread(allocator1);
        Thread t2 = new Thread(allocator2);

        try {
            t1.start();
            TestUtils.waitForCondition(() -> pool.queued() == 1, "First allocator did not wait");
            t2.start();
            TestUtils.waitForCondition(() -> pool.queued() == 2, "Second allocator did not wait");

            t1.interrupt();
            t1.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(t1.isAlive(), "First allocator did not terminate after interruption");
            allocator1.assertSuccess();
            assertEquals(1, pool.queued(), "Only the second allocator should remain queued");
            assertTrue(t2.isAlive(), "Second allocator should still be waiting");

            t2.interrupt();
            t2.join(TimeUnit.SECONDS.toMillis(10));
            assertFalse(t2.isAlive(), "Second allocator did not terminate after interruption");
            allocator2.assertSuccess();
            assertEquals(0, pool.queued());
        } finally {
            t1.interrupt();
            t2.interrupt();
            t1.join(TimeUnit.SECONDS.toMillis(10));
            t2.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    @Test
    public void testCleanupMemoryAvailabilityOnMetricsException() throws Exception {
        BufferPool bufferPool = spy(new BufferPool(2, 1, new Metrics(), time, metricGroup));
        doThrow(new OutOfMemoryError()).when(bufferPool).recordWaitTime(anyLong());

        bufferPool.allocate(1, 0);
        assertThrows(OutOfMemoryError.class, () -> bufferPool.allocate(2, 1000));
        assertEquals(1, bufferPool.availableMemory());
        assertEquals(0, bufferPool.queued());
        assertEquals(1, bufferPool.unallocatedMemory());
        //This shouldn't timeout
        bufferPool.allocate(1, 0);

        verify(bufferPool).recordWaitTime(anyLong());
    }

    private static class BufferPoolAllocator implements Runnable {
        private final BufferPool pool;
        private final long maxBlockTimeMs;
        private volatile Throwable failure = null;

        BufferPoolAllocator(BufferPool pool, long maxBlockTimeMs) {
            this.pool = pool;
            this.maxBlockTimeMs = maxBlockTimeMs;
        }

        @Override
        public void run() {
            try {
                assertThrows(InterruptedException.class, () -> pool.allocate(2, maxBlockTimeMs));
            } catch (Throwable t) {
                // Capture JUnit assertion errors or unexpected exceptions
                this.failure = t;
            }
        }

        public void assertSuccess() throws Throwable {
            if (failure != null) {
                throw failure;
            }
        }
    }

    /**
     * This test creates lots of threads that hammer on the pool
     */
    @Test
    public void testStressfulSituation() throws Exception {
        int numThreads = 10;
        final int iterations = 50000;
        final int poolableSize = 1024;
        final long totalMemory = numThreads / 2 * poolableSize;
        final BufferPool pool = new BufferPool(totalMemory, poolableSize, metrics, time, metricGroup);
        List<StressTestThread> threads = new ArrayList<>();
        for (int i = 0; i < numThreads; i++)
            threads.add(new StressTestThread(pool, iterations));
        for (StressTestThread thread : threads)
            thread.start();
        for (StressTestThread thread : threads)
            thread.join();
        for (StressTestThread thread : threads)
            assertTrue(thread.success.get(), "Thread should have completed all iterations successfully.");
        assertEquals(totalMemory, pool.availableMemory());
    }

    @Test
    public void testLargeAvailableMemory() throws Exception {
        long memory = 20_000_000_000L;
        int poolableSize = 2_000_000_000;
        final AtomicInteger freeSize = new AtomicInteger(0);
        BufferPool pool = new BufferPool(memory, poolableSize, metrics, time, metricGroup) {
            @Override
            protected ByteBuffer allocateByteBuffer(int size) {
                // Ignore size to avoid OOM due to large buffers
                return ByteBuffer.allocate(0);
            }

            @Override
            protected int freeSize() {
                return freeSize.get();
            }
        };
        pool.allocate(poolableSize, 0);
        assertEquals(18_000_000_000L, pool.availableMemory());
        pool.allocate(poolableSize, 0);
        assertEquals(16_000_000_000L, pool.availableMemory());

        // Emulate `deallocate` by increasing `freeSize`
        freeSize.incrementAndGet();
        assertEquals(18_000_000_000L, pool.availableMemory());
        freeSize.incrementAndGet();
        assertEquals(20_000_000_000L, pool.availableMemory());
    }

    @Test
    public void outOfMemoryOnAllocation() {
        BufferPool bufferPool = new BufferPool(1024, 1024, metrics, time, metricGroup) {
            @Override
            protected ByteBuffer allocateByteBuffer(int size) {
                throw new OutOfMemoryError();
            }
        };
        assertThrows(OutOfMemoryError.class, () -> bufferPool.allocateByteBuffer(1024));

        assertEquals(1024, bufferPool.availableMemory());
    }

    public static class StressTestThread extends Thread {
        private final int iterations;
        private final BufferPool pool;
        private final long maxBlockTimeMs =  20_000;
        public final AtomicBoolean success = new AtomicBoolean(false);

        public StressTestThread(BufferPool pool, int iterations) {
            this.iterations = iterations;
            this.pool = pool;
        }

        @Override
        public void run() {
            try {
                for (int i = 0; i < iterations; i++) {
                    int size;
                    if (TestUtils.RANDOM.nextBoolean())
                        // allocate poolable size
                        size = pool.poolableSize();
                    else
                        // allocate a random size
                        size = TestUtils.RANDOM.nextInt((int) pool.totalMemory());
                    ByteBuffer buffer = pool.allocate(size, maxBlockTimeMs);
                    pool.deallocate(buffer);
                }
                success.set(true);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    @Test
    public void testCloseAllocations() throws Exception {
        BufferPool pool = new BufferPool(10, 1, metrics, Time.SYSTEM, metricGroup);
        ByteBuffer buffer = pool.allocate(1, maxBlockTimeMs);

        // Close the buffer pool. This should prevent any further allocations.
        pool.close();

        assertThrows(KafkaException.class, () -> pool.allocate(1, maxBlockTimeMs));

        // Ensure deallocation still works.
        pool.deallocate(buffer);
    }

    @Test
    public void testCloseNotifyWaiters() throws Exception {
        final int numWorkers = 2;

        BufferPool pool = new BufferPool(1, 1, metrics, Time.SYSTEM, metricGroup);
        ByteBuffer buffer = pool.allocate(1, Long.MAX_VALUE);

        ExecutorService executor = Executors.newFixedThreadPool(numWorkers);
        Callable<Void> work = () -> {
            assertThrows(KafkaException.class, () -> pool.allocate(1, Long.MAX_VALUE));
            return null;
        };
        for (int i = 0; i < numWorkers; ++i) {
            executor.submit(work);
        }

        TestUtils.waitForCondition(() -> pool.queued() == numWorkers, "Awaiting " + numWorkers + " workers to be blocked on allocation");

        // Close the buffer pool. This should notify all waiters.
        pool.close();

        TestUtils.waitForCondition(() -> pool.queued() == 0, "Awaiting " + numWorkers + " workers to be interrupted from allocation");

        pool.deallocate(buffer);
    }

}
