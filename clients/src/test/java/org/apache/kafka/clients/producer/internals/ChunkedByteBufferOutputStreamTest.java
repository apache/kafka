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

import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.utils.MockTime;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ChunkedByteBufferOutputStreamTest {

    private final MockTime time = new MockTime();
    private final Metrics metrics = new Metrics(time);

    @AfterEach
    public void teardown() {
        metrics.close();
    }

    private BufferPool pool(long total, int chunkSize) {
        String metricGroup = "test";
        return new BufferPool(total, chunkSize, metrics, time, metricGroup, BufferPool.AllocationMode.INCREMENTAL);
    }

    private List<ByteBuffer> chunks(BufferPool pool, int chunkSize, int count) throws InterruptedException {
        return pool.allocateChunks(chunkSize * count, 100);
    }

    @Test
    @SuppressWarnings({"try", "resource"}) // Each constructor call throws, so no stream is ever created
    public void testConstructorRejectsInvalidChunks() {
        int chunkSize = 16;
        BufferPool p = pool(64, chunkSize);

        assertThrows(IllegalArgumentException.class,
            () -> new ChunkedByteBufferOutputStream(null, p, false));
        assertThrows(IllegalArgumentException.class,
            () -> new ChunkedByteBufferOutputStream(Collections.emptyList(), p, false));

        // A chunk whose capacity doesn't match chunkSize violates the contract.
        List<ByteBuffer> wrongSize = Collections.singletonList(ByteBuffer.allocate(chunkSize + 1));
        assertThrows(IllegalArgumentException.class,
            () -> new ChunkedByteBufferOutputStream(wrongSize, p, false));
    }

    @Test
    public void testOperationsRejectedAfterDeallocate() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {
            stream.write(new byte[]{1, 2, 3}, 0, 3);

            stream.deallocate();

            // Every query/write operation must reject use after deallocation.
            assertThrows(IllegalStateException.class, stream::remaining);
            assertThrows(IllegalStateException.class, stream::position);
            assertThrows(IllegalStateException.class, stream::buffer);
            assertThrows(IllegalStateException.class, stream::attachedCapacity);
            assertThrows(IllegalStateException.class, stream::initialCapacity);
            assertThrows(IllegalStateException.class, () -> stream.position(1));
            assertThrows(IllegalStateException.class, () -> stream.write(1));
            assertThrows(IllegalStateException.class, () -> stream.write(new byte[]{4}, 0, 1));
            assertThrows(IllegalStateException.class, () -> stream.write(ByteBuffer.wrap(new byte[]{5})));
            assertThrows(IllegalStateException.class, () -> stream.addBuffers(Collections.singletonList(ByteBuffer.allocate(chunkSize))));

            // Lifecycle calls stay idempotent no-ops: a second close()/deallocate() must not throw.
            assertDoesNotThrow(() -> {
                stream.close();
                stream.deallocate();
            });
        }
    }

    @Test
    public void testWritesDisallowedAfterClose() throws Exception {
        int chunkSize = 16;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {
            stream.write(new byte[]{1, 2, 3}, 0, 3);

            // close() closes the stream for appends; any subsequent write must fail.
            stream.close();

            assertThrows(IllegalStateException.class, () -> stream.write(1));
            assertThrows(IllegalStateException.class, () -> stream.write(new byte[]{4}, 0, 1));
            assertThrows(IllegalStateException.class, () -> stream.write(ByteBuffer.wrap(new byte[]{5})));
            // Attaching more chunks is a write-preparation step, so it is disallowed once closed too.
            assertThrows(IllegalStateException.class,
                () -> stream.addBuffers(Collections.singletonList(ByteBuffer.allocate(chunkSize))));

            // buffer() still works after close and returns the same cached instance on repeat calls.
            ByteBuffer first = stream.buffer();
            assertSame(first, stream.buffer(), "buffer() must return the same cached instance once built");

            stream.deallocate();
        }
    }

    @Test
    public void testSingleChunkWriteRoundtrip() throws Exception {
        int chunkSize = 16;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, false)) {

            byte[] payload = new byte[]{1, 2, 3, 4, 5};
            stream.write(payload, 0, payload.length);

            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
    }

    @Test
    public void testWriteAcrossMultipleChunks() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 3), p, false)) {

            byte[] payload = new byte[20];
            for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
            stream.write(payload, 0, payload.length);

            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
    }

    @Test
    public void testRemainingSumsFreeBytesAcrossChunks() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {

            assertEquals(2 * chunkSize, stream.remaining());
            stream.write(new byte[3], 0, 3);
            assertEquals(2 * chunkSize - 3, stream.remaining());
            // position equals bytes written: querying remaining() never skips the tail of the current chunk
            assertEquals(3, stream.position());
            stream.write(new byte[chunkSize], 0, chunkSize); // crosses into chunk 2
            assertEquals(chunkSize - 3, stream.remaining());
            assertEquals(3 + chunkSize, stream.position());

            stream.deallocate();
        }
    }

    @Test
    public void testRemainingCountsEveryQueuedChunk() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 3), p, false)) {

            stream.write(new byte[3], 0, 3); // chunk 0 partially written, chunks 1 and 2 queued
            assertEquals(3 * chunkSize - 3, stream.remaining());
            stream.write(new byte[chunkSize], 0, chunkSize); // crosses into chunk 1
            assertEquals(2 * chunkSize - 3, stream.remaining());
            stream.write(new byte[chunkSize - 3], 0, chunkSize - 3); // fills chunk 1 exactly, chunk 2 still queued
            assertEquals(chunkSize, stream.remaining());
            stream.write(1); // moves into chunk 2
            assertEquals(chunkSize - 1, stream.remaining());

            stream.deallocate();
        }
    }

    @Test
    public void testAddBuffersExtendsStream() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, false)) {

            // Fill the initial chunk.
            stream.write(new byte[chunkSize], 0, chunkSize);
            assertEquals(0, stream.remaining());

            // Extend and write more — must land in the new chunk.
            stream.addBuffers(Collections.singletonList(p.allocateChunks(chunkSize, 100).get(0)));
            assertEquals(chunkSize, stream.remaining());

            byte[] more = new byte[]{9, 9, 9};
            stream.write(more, 0, more.length);
            assertEquals(chunkSize - 3, stream.remaining());

            stream.deallocate();
        }
    }

    @Test
    public void testAddBuffersRejectsWrongSizeChunks() throws Exception {
        int chunkSize = 8;
        BufferPool p = pool(64, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, false)) {
            // A chunk whose capacity doesn't match chunkSize violates the contract, same as the constructor.
            List<ByteBuffer> wrongSize = Collections.singletonList(ByteBuffer.allocate(chunkSize + 1));
            assertThrows(IllegalArgumentException.class, () -> stream.addBuffers(wrongSize));

            stream.deallocate();
        }
    }

    @Test
    public void testPositionWalksAcrossChunks() throws Exception {
        int chunkSize = 4;
        BufferPool p = pool(32, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 3), p, false)) {

            stream.position(6); // straddles chunk 0 (4 bytes) and chunk 1 (2 bytes)
            assertEquals(6, stream.position());
            assertEquals(6, stream.remaining());

            stream.deallocate();
        }
    }

    @Test
    public void testPositionRejectsNegativePosition() throws Exception {
        int chunkSize = 4;
        BufferPool p = pool(32, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {
            assertThrows(IllegalArgumentException.class, () -> stream.position(-1));
            assertEquals(0, stream.position());
            assertEquals(2 * chunkSize, stream.remaining());

            stream.deallocate();
        }
    }

    @Test
    public void testPositionOutOfBoundsLeavesStreamUnchanged() throws Exception {
        int chunkSize = 4;
        BufferPool p = pool(32, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {
            assertThrows(IllegalArgumentException.class, () -> stream.position(2 * chunkSize + 1));
            assertEquals(0, stream.position(), "failed position() must not mutate chunk positions");
            assertEquals(2 * chunkSize, stream.remaining());

            // Stream must remain usable for a valid position() call after a rejected one.
            stream.position(6);
            assertEquals(6, stream.position());
            assertEquals(2, stream.remaining());

            stream.deallocate();
        }
    }

    @Test
    public void testPositionRejectedAfterClose() throws Exception {
        int chunkSize = 4;
        BufferPool p = pool(32, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, false)) {
            stream.close();
            assertThrows(IllegalStateException.class, () -> stream.position(1));
            assertEquals(0, stream.position());

            stream.deallocate();
        }
    }

    /**
     * Pins the invariant {@link ChunkedByteBufferOutputStream#position()} relies on, that every chunk before
     * the current one is full, for a growable stream growing from the pool.
     * See {@link #writeAndAssertPositionTracksBytesWritten}.
     */
    @Test
    public void testPositionTracksBytesWrittenWhenGrowingFromPool() throws Exception {
        int chunkSize = 8;
        int chunksNeeded = chunksFor(positionTestTotalBytes(chunkSize), chunkSize);
        long total = (long) chunksNeeded * chunkSize;
        BufferPool p = pool(total, chunkSize);
        for (int firstPath = 0; firstPath < 3; firstPath++) {
            try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
                writeAndAssertPositionTracksBytesWritten(stream, chunkSize, firstPath);
                assertEquals(0, stream.heapAllocatedChunks(), "growth should come from the pool, not the heap");
                assertEquals(chunksNeeded * chunkSize, stream.attachedCapacity());

                stream.deallocate();
            }
            assertEquals(total, p.availableMemory());
        }
    }

    /**
     * Same as {@link #testPositionTracksBytesWrittenWhenGrowingFromPool}, for a non-growable stream pre-sized to
     * exactly the chunks the writes need.
     */
    @Test
    public void testPositionTracksBytesWrittenWhenPreSized() throws Exception {
        int chunkSize = 8;
        int chunksNeeded = chunksFor(positionTestTotalBytes(chunkSize), chunkSize);
        long total = (long) chunksNeeded * chunkSize;
        BufferPool p = pool(total, chunkSize);
        for (int firstPath = 0; firstPath < 3; firstPath++) {
            try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, chunksNeeded), p, false)) {
                writeAndAssertPositionTracksBytesWritten(stream, chunkSize, firstPath);
                assertEquals(0, stream.heapAllocatedChunks());
                assertEquals(chunksNeeded * chunkSize, stream.attachedCapacity());

                stream.deallocate();
            }
            assertEquals(total, p.availableMemory());
        }
    }

    /**
     * Same as {@link #testPositionTracksBytesWrittenWhenGrowingFromPool}, for a growable stream whose pool holds
     * only its initial chunk, so all growth falls back to the heap.
     */
    @Test
    public void testPositionTracksBytesWrittenWhenGrowingFromHeap() throws Exception {
        int chunkSize = 8;
        int chunksNeeded = chunksFor(positionTestTotalBytes(chunkSize), chunkSize);
        BufferPool p = pool(chunkSize, chunkSize);
        for (int firstPath = 0; firstPath < 3; firstPath++) {
            try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
                writeAndAssertPositionTracksBytesWritten(stream, chunkSize, firstPath);
                assertEquals(chunksNeeded - 1, stream.heapAllocatedChunks(), "every grown chunk should come from the heap");
                assertEquals(chunksNeeded * chunkSize, stream.attachedCapacity());

                stream.deallocate();
            }
            assertEquals(chunkSize, p.availableMemory());
        }
    }

    /**
     * Write lengths for {@link #writeAndAssertPositionTracksBytesWritten}: starting from a full chunk, they land
     * on exact chunk boundaries (after the 2nd, 3rd and 5th writes), cross several chunks in one write, and
     * include an empty write at a boundary.
     */
    private static int[] positionTestWriteLengths(int chunkSize) {
        return new int[]{1, chunkSize - 1, chunkSize, 3, 3 * chunkSize - 3, 0, 1};
    }

    private static int positionTestTotalBytes(int chunkSize) {
        return chunkSize + Arrays.stream(positionTestWriteLengths(chunkSize)).sum();
    }

    private static int chunksFor(int bytes, int chunkSize) {
        return (bytes + chunkSize - 1) / chunkSize;
    }

    /**
     * Sets the position to {@code chunkSize} (chunk 0 full but still current, an exact boundary), then writes
     * {@link #positionTestWriteLengths}, rotating through {@code write(int)}, {@code write(byte[], int, int)} and
     * {@code write(ByteBuffer)} starting at {@code firstPath}, and checks {@code position()} against a running
     * count of the bytes written after each write, across {@code close()} and on the flattened buffer.
     */
    private static void writeAndAssertPositionTracksBytesWritten(ChunkedByteBufferOutputStream stream, int chunkSize, int firstPath) {
        stream.position(chunkSize);
        int written = chunkSize;
        assertEquals(written, stream.position());

        int[] lengths = positionTestWriteLengths(chunkSize);
        for (int i = 0; i < lengths.length; i++) {
            int len = lengths[i];
            int path = (firstPath + i) % 3;
            if (path == 0) {
                for (int b = 0; b < len; b++) {
                    stream.write(b);
                    written++;
                    assertEquals(written, stream.position(), "after write(int), write " + i);
                }
            } else if (path == 1) {
                stream.write(new byte[len + 1], 1, len);
                written += len;
            } else {
                stream.write(ByteBuffer.wrap(new byte[len]));
                written += len;
            }
            assertEquals(written, stream.position(), "after write " + i + " of " + len + " bytes on path " + path);
        }

        stream.close();
        assertEquals(written, stream.position(), "close() must not change position()");
        assertEquals(written, stream.buffer().position(), "the flattened buffer should hold every byte written");
        assertEquals(written, stream.position(), "buffer() must not change position()");
    }

    @Test
    public void testDeallocateReturnsAllChunks() throws Exception {
        int chunkSize = 8;
        long total = 64;
        BufferPool p = pool(total, chunkSize);
        List<ByteBuffer> initial = chunks(p, chunkSize, 3);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(initial, p, false)) {
            // Also attach one extra chunk so deallocate must handle the added-buffer case too.
            stream.addBuffers(Collections.singletonList(p.allocateChunks(chunkSize, 100).get(0)));
            assertEquals(total - 4L * chunkSize, p.availableMemory());

            stream.deallocate();
        }
        assertEquals(total, p.availableMemory());
    }

    /**
     * The fully-unused chunks are returned to the pool on {@link ChunkedByteBufferOutputStream#close()}
     * (the stream is closed for appends). Reading {@link ChunkedByteBufferOutputStream#buffer()}
     * afterwards has no chunk-releasing side effect; the data-bearing chunks stay reserved until
     * {@link ChunkedByteBufferOutputStream#deallocate()}, which must not return the already-released
     * chunks a second time.
     */
    @Test
    public void testUnusedChunksReleasedOnCloseNotOnBuffer() throws Exception {
        int chunkSize = 8;
        long total = 64;
        BufferPool p = pool(total, chunkSize);
        ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 3), p, false);
        // Write into the first chunk only; chunks 2 and 3 stay unused.
        byte[] payload = new byte[]{1, 2, 3};
        stream.write(payload, 0, payload.length);
        assertEquals(total - 3L * chunkSize, p.availableMemory());

        // buffer() is only valid once the stream is closed for appends.
        assertThrows(IllegalStateException.class, stream::buffer,
            "buffer() must not be called before the stream is closed");

        // close() (appends done) releases the two unused chunks; a second close() is a no-op.
        stream.close();
        assertEquals(total - chunkSize, p.availableMemory(),
            "the two unused chunks should return to the pool on close");
        stream.close();
        assertEquals(total - chunkSize, p.availableMemory());

        // Reading buffer() after close must not release the remaining data-bearing chunk.
        ByteBuffer built = stream.buffer();
        assertEquals(total - chunkSize, p.availableMemory(),
            "buffer() must not release chunks");
        built.flip();
        byte[] out = new byte[built.remaining()];
        built.get(out);
        assertArrayEquals(payload, out);

        // Completion-time deallocate returns only the remaining data-bearing chunk (no double free).
        stream.deallocate();
        assertEquals(total, p.availableMemory(),
            "pool must be exactly restored; released chunks must not be returned twice on completion");
    }

    /**
     * A write that runs past the attached chunks grows the stream by pulling more chunks from the
     * pool (no heap fallback while the pool has room), all of them in a single best-effort pool call
     * rather than one call per chunk. The extra chunks return to the pool on deallocate.
     */
    @Test
    public void testWriteGrowsFromPoolBeyondInitialChunks() throws Exception {
        int chunkSize = 8;
        long total = 64; // room for 8 chunks
        AtomicInteger poolCalls = new AtomicInteger();
        BufferPool p = new BufferPool(total, chunkSize, metrics, time, "test", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunksUpTo(int totalSize) {
                poolCalls.incrementAndGet();
                return super.tryAllocateChunksUpTo(totalSize);
            }
        };
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
            // Start with 1 chunk but write 3 chunks' worth: the stream must attach 2 more from the pool.
            byte[] payload = new byte[3 * chunkSize];
            for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
            stream.write(payload, 0, payload.length);

            assertEquals(0, stream.heapAllocatedChunks(), "growth should come from the pool, not the heap");
            assertEquals(total - 3L * chunkSize, p.availableMemory(), "two extra chunks pulled from the pool");
            assertEquals(1, poolCalls.get(), "both extra chunks should come from a single pool call");

            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
        assertEquals(total, p.availableMemory(), "pool fully restored after deallocate");
    }

    /**
     * When the pool has only part of what a write needs, growth takes what the pool has and covers only the
     * rest from the heap. The pool holds 3 chunks: 1 goes to the stream up front and the test holds 1, so of
     * the 3 more chunks a 4-chunk write needs, 1 comes from the pool and 2 from the heap.
     */
    @Test
    public void testGrowthTakesWhatThePoolHasThenHeap() throws Exception {
        int chunkSize = 8;
        long total = 3L * chunkSize;
        BufferPool p = pool(total, chunkSize);
        byte[] payload = new byte[4 * chunkSize];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
        ByteBuffer held;
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
            held = p.allocateChunks(chunkSize, 100).get(0);
            assertEquals(chunkSize, p.availableMemory(), "one chunk left in the pool");

            stream.write(payload, 0, payload.length);

            assertEquals(0, p.availableMemory(), "the pool's last chunk should be taken");
            assertEquals(2, stream.heapAllocatedChunks(), "only the chunks the pool was short of come from the heap");
            assertEquals(4 * chunkSize, stream.attachedCapacity());

            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
        assertEquals(total - chunkSize, p.availableMemory(),
            "the stream's two pool chunks should be returned, but not its two heap chunks");
        p.deallocate(held);
        assertEquals(total, p.availableMemory());
    }

    /**
     * When the pool is exhausted mid-record, growth falls back to a heap-allocated chunk so the
     * write still completes. The heap chunk is off the pool's books: {@code heapAllocatedChunks()}
     * counts it, and {@code deallocate()} must return only the pool-owned chunks so the pool is
     * restored to exactly its size and never over-credited.
     */
    @Test
    public void testGrowthFallsBackToHeapWhenPoolExhausted() throws Exception {
        int chunkSize = 8;
        long total = 2L * chunkSize; // pool holds exactly 2 chunks
        BufferPool p = pool(total, chunkSize);
        // Take both chunks as the stream's initial chunks: the pool is now empty.
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, true)) {
            assertEquals(0, p.availableMemory(), "pool drained by the initial allocation");

            // Write a third chunk's worth. The pool is empty, so the non-blocking grow must fall
            // back to the heap rather than throw or block.
            byte[] payload = new byte[3 * chunkSize];
            for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
            stream.write(payload, 0, payload.length);

            assertEquals(1, stream.heapAllocatedChunks(), "one heap chunk allocated when the pool was empty");

            // Data still round-trips across the pool and heap chunks.
            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
        // Returning the heap chunk here would push availableMemory to 3 chunks and break the bound.
        assertEquals(total, p.availableMemory(),
            "pool must be restored to exactly its capacity; the heap chunk must not be returned to the pool");
    }

    /**
     * While a thread is queued for memory, growth falls back to the heap even with pool memory free, rather than
     * take memory ahead of the waiter. A dummy waiter stands in for the queued thread.
     */
    @Test
    public void testGrowthFallsBackToHeapWhileWaitersQueued() throws Exception {
        int chunkSize = 8;
        long total = 4L * chunkSize;
        BufferPool p = pool(total, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
            p.waiters().addLast(new ReentrantLock().newCondition());
            stream.write(new byte[2 * chunkSize], 0, 2 * chunkSize);
            assertEquals(1, stream.heapAllocatedChunks(), "the second chunk should come from the heap");
            assertEquals(total - chunkSize, p.availableMemory(), "growth must not take pool memory");

            // Cleared before close or deallocate, which would signal the dummy without holding its lock.
            p.waiters().clear();
            stream.deallocate();
        }
        assertEquals(total, p.availableMemory());
    }

    /**
     * Growth can alternate between the pool and the heap as memory comes and goes: a chunk returned
     * to the pool by another batch after this stream fell back to the heap is taken by the next growth.
     * Ownership must be tracked per chunk, so {@code deallocate()} returns the initial pool chunks and the
     * re-taken pool chunk but never the heap chunk between them, restoring the pool to exactly its size.
     * <p>
     * The pool holds exactly 3 chunks: 2 go to the stream up front and the test holds the third, standing in
     * for another batch, so the stream's third chunk must come from the heap. Releasing the held chunk then
     * lets the fourth chunk come from the pool.
     */
    @Test
    public void testGrowthAlternatesBetweenPoolAndHeapChunks() throws Exception {
        int chunkSize = 8;
        long total = 3L * chunkSize;
        BufferPool p = pool(total, chunkSize);
        byte[] payload = new byte[4 * chunkSize];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 2), p, true)) {
            ByteBuffer held = p.allocateChunks(chunkSize, 100).get(0);
            assertEquals(0, p.availableMemory(), "pool drained by the stream and the held chunk");

            // Three chunks' worth: the third chunk must fall back to the heap.
            stream.write(payload, 0, 3 * chunkSize);
            assertEquals(1, stream.heapAllocatedChunks(), "the third chunk should come from the heap");

            // Another batch completes and returns its chunk; growth is lazy, so the next write takes it.
            p.deallocate(held);
            assertEquals(chunkSize, p.availableMemory());
            stream.write(payload, 3 * chunkSize, chunkSize);
            assertEquals(1, stream.heapAllocatedChunks(), "the fourth chunk should come from the pool, not the heap");
            assertEquals(0, p.availableMemory(), "the released chunk should be taken back by the stream");
            // The pool hands out its free chunks by instance, so the stream's fourth chunk is the very chunk
            // released above: the fourth chunk's bytes were written into it.
            assertEquals(chunkSize, held.position(), "the re-taken chunk should hold the fourth chunk's bytes");
            byte[] heldBytes = new byte[chunkSize];
            held.duplicate().flip().get(heldBytes);
            assertArrayEquals(Arrays.copyOfRange(payload, 3 * chunkSize, 4 * chunkSize), heldBytes);

            // Data round-trips across the pool, heap and pool chunks.
            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
            assertEquals(0, held.position(), "the re-taken chunk should have gone back to the pool, which clears it");
        }
        // Returning the heap chunk too would credit 4 chunks to a 3-chunk pool.
        assertEquals(total, p.availableMemory(),
            "pool must be restored to exactly its capacity: the two initial and the re-taken pool chunks, not the heap chunk");
    }

    /**
     * On {@link ChunkedByteBufferOutputStream#close()}, a trailing unused pool chunk attached after a written
     * heap fallback chunk goes back to the pool, while the heap chunk, which holds data, stays with the stream
     * and is never credited to the pool, not even on {@code deallocate()}.
     * <p>
     * The pool holds exactly 2 chunks: 1 goes to the stream up front and the test holds the other, so the
     * stream's second chunk must come from the heap. The held chunk is then attached as the unused third chunk.
     */
    @Test
    public void testCloseReleasesUnusedPoolChunkAfterHeapChunk() throws Exception {
        int chunkSize = 8;
        long total = 2L * chunkSize;
        BufferPool p = pool(total, chunkSize);
        byte[] payload = new byte[2 * chunkSize - 3];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, true)) {
            ByteBuffer held = p.allocateChunks(chunkSize, 100).get(0);
            assertEquals(0, p.availableMemory());

            // Spill into a second chunk: the pool is empty, so it comes from the heap.
            stream.write(payload, 0, payload.length);
            assertEquals(1, stream.heapAllocatedChunks());

            // Attach the held pool chunk behind the heap chunk; it is never written to.
            stream.addBuffers(Collections.singletonList(held));
            assertEquals(3 * chunkSize, stream.attachedCapacity());

            // close() releases only the trailing unused pool chunk, not the written heap chunk.
            stream.close();
            assertEquals(chunkSize, p.availableMemory(),
                "only the unused pool chunk should be returned on close");
            assertEquals(2 * chunkSize, stream.attachedCapacity(), "the released chunk should be detached");

            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            // deallocate() returns the initial pool chunk, but neither the heap chunk nor the already-released chunk.
            stream.deallocate();
        }
        assertEquals(total, p.availableMemory(),
            "pool must be restored to exactly its capacity; the heap chunk must not be returned to the pool");
    }

    /**
     * A non-growable stream (the uncompressed case, whose pre-sizing is an upper bound) must not grow
     * on its own: a write past the attached chunks throws instead, so a sizing bug fails loudly rather than
     * silently taking memory from the pool or the heap. The pool has spare chunks, so a growable stream
     * would have grown from it here.
     */
    @Test
    public void testNonGrowableWritePastAttachedChunksThrows() throws Exception {
        int chunkSize = 8;
        long total = 64; // room for 8 chunks
        BufferPool p = pool(total, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, false)) {
            assertEquals(total - chunkSize, p.availableMemory());

            IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> stream.write(new byte[chunkSize + 1], 0, chunkSize + 1));
            assertTrue(e.getMessage().contains("non-growable"), "unexpected message: " + e.getMessage());
            assertTrue(e.getMessage().contains("pre-sizing bug"), "unexpected message: " + e.getMessage());

            assertEquals(0, stream.heapAllocatedChunks(), "a non-growable stream must never fall back to the heap");
            assertEquals(total - chunkSize, p.availableMemory(), "a non-growable stream must not allocate from the pool");
            assertEquals(chunkSize, stream.attachedCapacity(), "no chunk should have been attached");
            assertEquals(0, stream.position(), "the refused write should be rejected before writing any byte");

            // The single-byte write path is guarded too, once the attached chunk is full.
            stream.write(new byte[chunkSize], 0, chunkSize);
            assertThrows(IllegalStateException.class, () -> stream.write(1));
            assertEquals(chunkSize, stream.attachedCapacity());

            stream.deallocate();
        }
        assertEquals(total, p.availableMemory());
    }

    /**
     * A non-growable stream still grows through its caller: chunks attached via
     * {@link ChunkedByteBufferOutputStream#addBuffers(List)} are written across like the initial ones, without
     * the stream allocating anything itself.
     */
    @Test
    public void testNonGrowableStreamWritesAcrossAddedBuffers() throws Exception {
        int chunkSize = 8;
        long total = 64;
        BufferPool p = pool(total, chunkSize);
        try (ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(chunks(p, chunkSize, 1), p, false)) {
            stream.addBuffers(chunks(p, chunkSize, 1));
            assertEquals(total - 2L * chunkSize, p.availableMemory());

            // A single write straddling the initial and the added chunk.
            byte[] payload = new byte[2 * chunkSize - 3];
            for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
            stream.write(payload, 0, payload.length);

            assertEquals(0, stream.heapAllocatedChunks());
            assertEquals(total - 2L * chunkSize, p.availableMemory(), "the stream must not allocate on its own");
            assertEquals(3, stream.remaining());

            stream.close();
            ByteBuffer flat = stream.buffer();
            flat.flip();
            byte[] out = new byte[flat.remaining()];
            flat.get(out);
            assertArrayEquals(payload, out);

            stream.deallocate();
        }
        assertEquals(total, p.availableMemory(), "pool fully restored after deallocate");
    }
}
