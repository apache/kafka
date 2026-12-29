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
import org.apache.kafka.clients.MetadataSnapshot;
import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.AbstractRecordsBuilder;
import org.apache.kafka.common.record.internal.BaseRecords;
import org.apache.kafka.common.record.internal.CompressionRatioEstimator;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.DefaultRecordBatch;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.requests.ByteBufferChannel;
import org.apache.kafka.common.requests.MetadataResponse.PartitionMetadata;
import org.apache.kafka.common.requests.ProduceRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ChunkedRecordAccumulatorTest {

    private final String topic = "test";
    private final int partition1 = 0;
    private final Node node1 = new Node(0, "localhost", 1111);
    private final TopicPartition tp1 = new TopicPartition(topic, partition1);

    private final PartitionMetadata partMetadata1 =
            new PartitionMetadata(Errors.NONE, tp1, Optional.of(node1.id()), Optional.empty(), null, null, null);
    private final List<PartitionMetadata> partMetadatas = new ArrayList<>(List.of(partMetadata1));
    private final Map<Integer, Node> nodes =
            Stream.of(node1).collect(Collectors.toMap(Node::id, java.util.function.Function.identity()));
    private final MetadataSnapshot metadataCache = new MetadataSnapshot(null, nodes, partMetadatas,
            Collections.emptySet(), Collections.emptySet(), Collections.emptySet(), null, Collections.emptyMap());
    private final Cluster cluster = metadataCache.cluster();

    private final MockTime time = new MockTime();
    private final Metrics metrics = new Metrics(time);
    private final LogContext logContext = new LogContext();
    private final long maxBlockTimeMs = 1000;
    private final byte[] key = "k".getBytes();

    @AfterEach
    public void teardown() {
        metrics.close();
        // Closing any compressed batch updates the static per-topic estimate, not only setEstimation.
        CompressionRatioEstimator.resetEstimation(topic);
    }

    private ChunkedRecordAccumulator newAccumulator(int batchSize, int chunkSize, long totalMemory, Compression compression) {
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        return newAccumulator(batchSize, compression, pool);
    }

    private ChunkedRecordAccumulator newAccumulator(int batchSize, Compression compression, BufferPool pool) {
        return new ChunkedRecordAccumulator(logContext, batchSize, compression,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);
    }

    @Test
    public void testFirstRecordCreatesChunkedBatch() throws Exception {
        int chunkSize = 256;
        ChunkedRecordAccumulator accum = newAccumulator(1024, chunkSize, 16L * chunkSize, Compression.NONE);

        byte[] value = new byte[64];
        accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size());
        ProducerBatch batch = dq.peekFirst();
        assertNotNull(batch);
        assertEquals(1, batch.recordCount);
        accum.close();
    }

    @Test
    public void testSmallFollowupRecordFitsWithoutExtension() throws Exception {
        int chunkSize = 256;
        ChunkedRecordAccumulator accum = newAccumulator(1024, chunkSize, 16L * chunkSize, Compression.NONE);

        accum.append(topic, partition1, 0L, key, new byte[16], Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);
        accum.append(topic, partition1, 0L, key, new byte[16], Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size(), "Both records should land in the same batch");
        assertNotNull(dq.peekFirst());
        assertEquals(2, dq.peekFirst().recordCount);
        accum.close();
    }

    /**
     * A follow-up record that would overflow the existing chunks triggers mid-batch extension:
     * additional chunks are attached and the record lands in the same batch.
     */
    @Test
    public void testMidBatchExtensionGrowsExistingBatch() throws Exception {
        int chunkSize = 128;
        ChunkedRecordAccumulator accum = newAccumulator(8192, chunkSize, 16L * chunkSize, Compression.NONE);

        // First record fits in 1 chunk (~64+overhead).
        accum.append(topic, partition1, 0L, key, new byte[32], Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size());
        assertNotNull(dq.peekFirst());
        int initialRecordCount = dq.peekFirst().recordCount;
        assertEquals(1, initialRecordCount);

        // Second record big enough to require an extra chunk.
        accum.append(topic, partition1, 0L, key, new byte[200], Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        // Same batch, now with the second record.
        assertEquals(1, dq.size(), "Should still be the same batch — extension should not roll");
        assertNotNull(dq.peekFirst());
        assertEquals(2, dq.peekFirst().recordCount,
                "Second record should land in the extended batch");
        accum.close();
    }

    /**
     * End-to-end compression on the incremental path: records appended with each codec build a valid
     * compressed batch (closing writes the header and the CRC over the compressed chunks) that
     * declares the codec on the wire and decodes back to exactly the bytes appended.
     */
    @ParameterizedTest
    @ValueSource(strings = {"none", "gzip", "snappy", "lz4", "zstd"})
    public void testCompressedRecordsRoundTripThroughChunkedBatch(String codec) throws Exception {
        int chunkSize = 256;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        ChunkedRecordAccumulator accum = newAccumulator(8192, chunkSize, 64L * chunkSize, compression);

        // Enough sizeable records that the batch spans several chunks, so the compressor writes
        // across chunk boundaries rather than fitting in the first chunk.
        int recordCount = 20;
        List<byte[]> values = new ArrayList<>();
        for (int i = 0; i < recordCount; i++) {
            byte[] value = new byte[300];
            Arrays.fill(value, (byte) i);
            values.add(value);
            accum.append(topic, partition1, i, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
        }

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size());
        ProducerBatch batch = dq.peekFirst();
        assertNotNull(batch);
        assertEquals(recordCount, batch.recordCount);

        // Finalize the batch: closing writes the header + CRC over the (compressed) chunks.
        batch.close();
        MemoryRecords records = ProducerTestUtils.memoryRecords(batch);

        // The built batch must declare the configured codec on the wire.
        for (RecordBatch rb : records.batches())
            assertEquals(compression.type(), rb.compressionType());

        // Every record must decode back to exactly the bytes appended, in order.
        int i = 0;
        for (Record r : TestUtils.records(records)) {
            assertArrayEquals(key, readBytes(r.key()));
            assertArrayEquals(values.get(i), readBytes(r.value()));
            i++;
        }
        assertEquals(recordCount, i, "all appended records must be present");

        accum.deallocate(batch);
        accum.close();
    }

    /**
     * A topic whose data doesn't compress drives its compression ratio estimate above 1.0 (from the
     * initial 1.0, a single such batch, whose observed ratio is just above 1.0 once the batch header is
     * counted, raises it by at least COMPRESSION_RATIO_DETERIORATE_STEP). The first record of a new batch
     * must still append: its chunks are pre-sized by the compression ratio estimate (here 1.3 times the
     * uncompressed upper bound, padded by the 1.05 estimation factor). That pre-size exceeds what the
     * compressor writes, so the stream is asserted not to grow. The estimate here is
     * set straight to 1.3, above the ~1.0 this batch then observes, so closing the batch lowers it by
     * COMPRESSION_RATIO_IMPROVING_STEP to exactly 1.295 rather than raising it.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testLargeFirstRecordAppendsWhenCompressionRatioEstimateAboveOne(String codec) throws Exception {
        int chunkSize = 256;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        ChunkedRecordAccumulator accum = newAccumulator(8192, chunkSize, 1024L * chunkSize, compression);
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 1.3f);
        try {
            // Random bytes don't compress, and the record spans many chunks so the estimate's
            // inflation isn't absorbed by rounding up to a whole chunk.
            byte[] value = new byte[20_000];
            new Random(42).nextBytes(value);
            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch batch = dq.peekFirst();
            assertNotNull(batch);
            assertEquals(1, batch.recordCount);
            // Checked before close(), which releases the unused chunks.
            int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                    compression.type(), key, value, Record.EMPTY_HEADERS);
            int expected = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                    upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, 1.3f);
            int expectedChunkAligned = (expected + chunkSize - 1) / chunkSize * chunkSize;
            ChunkedByteBufferOutputStream stream = builderOf(batch).bufferStream();
            assertEquals(0, stream.heapAllocatedChunks());
            assertEquals(expectedChunkAligned, stream.attachedCapacity());

            batch.close();
            // Compressors flush on close, so only now is the whole compressed output known to fit the pre-size.
            assertTrue(batch.records().sizeInBytes() <= expectedChunkAligned);
            Record record = TestUtils.records(ProducerTestUtils.memoryRecords(batch)).iterator().next();
            assertArrayEquals(value, readBytes(record.value()));

            // The observed ratio (about 1.0) is well below the 1.3 estimate, so the estimator lowers the
            // estimate by one COMPRESSION_RATIO_IMPROVING_STEP (0.005) to 1.295.
            float observed = (float) batch.compressionRatio();
            assertTrue(observed < 1.295f, "random data should not inflate by 29.5%, but the observed ratio was " + observed);
            assertEquals(1.295f, CompressionRatioEstimator.estimation(topic, compression.type()), 1e-6f);

            accum.deallocate(batch);
        } finally {
            accum.close();
        }
    }

    /**
     * A record that fits in the chunks the batch already holds must be appended without asking the pool
     * for anything. With {@code batch.size} equal to the chunk size, a second chunk could never be written
     * to, so acquiring one would only waste memory, or fail the append when the pool has none to give.
     */
    @Test
    public void testRecordFittingInAttachedChunksNeedsNoExtension() throws Exception {
        int chunkSize = 256;
        // The pool holds exactly one chunk, so any extension acquire would be refused.
        ChunkedRecordAccumulator accum = newAccumulator(chunkSize, chunkSize, chunkSize, Compression.NONE);
        try {
            // 61 bytes of batch header and a 74 byte record.
            accum.append(topic, partition1, 0L, key, new byte[64], Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);
            // A 120 byte record, taking the batch to 255 bytes: within the chunk, though the record's
            // worst-case size estimate (136 bytes) would not be.
            accum.append(topic, partition1, 0L, key, new byte[110], Record.EMPTY_HEADERS, null,
                /* maxTimeToBlock */ 0L, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "both records belong in the one batch");
            assertEquals(2, dq.peekLast().recordCount);
            assertEquals(255, dq.peekLast().estimatedSizeInBytes());
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));
            assertEquals(0.0, (double) exhausted.metricValue());
        } finally {
            accum.close();
        }
    }

    /**
     * Per KIP-1332, a compressed batch's first record is sized by the topic's compression ratio estimate
     * times the 1.05 estimation factor, not by its uncompressed upper bound (a rejected alternative, because
     * it over-reserves pool memory for data that compresses). An estimate of 0.5 reserves about half the
     * upper bound, and one of 1.3 (an incompressible topic) reserves more than it. The record spans many
     * chunks so the difference is not absorbed by rounding up to a whole chunk.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testCompressedFirstRecordIsSizedByCompressionRatioEstimate(String codec) throws Exception {
        int chunkSize = 256;
        long totalMemory = 1024L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(8192, compression, pool);
        byte[] value = new byte[20_000];
        int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                compression.type(), key, value, Record.EMPTY_HEADERS);
        long upperBoundChunkAligned = ((long) upperBound + chunkSize - 1) / chunkSize * chunkSize;
        try {
            for (float estimate : new float[] {0.5f, 1.3f}) {
                // Read when the first record is sized, so it must be set before the append.
                CompressionRatioEstimator.setEstimation(topic, compression.type(), estimate);
                int expected = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                        upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, estimate);
                long expectedChunkAligned = ((long) expected + chunkSize - 1) / chunkSize * chunkSize;
                if (estimate < 1.0f)
                    assertTrue(expectedChunkAligned < upperBoundChunkAligned, "an estimate of " + estimate + " must reserve "
                            + expectedChunkAligned + " bytes, less than the upper bound's " + upperBoundChunkAligned);
                else
                    assertTrue(expectedChunkAligned > upperBoundChunkAligned, "an estimate of " + estimate + " must reserve "
                            + expectedChunkAligned + " bytes, more than the upper bound's " + upperBoundChunkAligned);

                accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                        maxBlockTimeMs, time.milliseconds(), cluster);
                Deque<ProducerBatch> dq = batchesFor(accum, tp1);
                assertEquals(1, dq.size());
                ProducerBatch batch = dq.peekFirst();
                assertNotNull(batch);
                assertEquals(1, batch.recordCount);
                // Zero-filled data compresses well, so the write stays within the reserved chunks.
                assertEquals(totalMemory - expectedChunkAligned, pool.availableMemory(),
                        "an estimate of " + estimate + " must reserve " + expectedChunkAligned + " bytes");

                // Drain, so the next estimate starts a new batch from an untouched pool.
                Map<Integer, List<ProducerBatch>> drained =
                        accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());
                assertEquals(List.of(batch), drained.get(node1.id()));
                assertArrayEquals(value, readBytes(TestUtils.records(ProducerTestUtils.memoryRecords(batch)).iterator().next().value()));
                accum.deallocate(batch);
                assertEquals(totalMemory, pool.availableMemory());
            }
        } finally {
            accum.close();
        }
    }

    /**
     * A compressed batch whose first record is larger than batch.size gets a write limit of that record's
     * compressed estimate, not its uncompressed upper bound, so a record that compresses well does not make
     * the batch grow far past batch.size.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testCompressedLargeFirstRecordWriteLimitIsItsCompressedEstimate(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 1024;
        float estimate = 0.5f;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, chunkSize, 1024L * chunkSize, compression);
        // Read when the first record is sized, so it must be set before the append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), estimate);
        try {
            byte[] value = new byte[20_000];
            int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                    compression.type(), key, value, Record.EMPTY_HEADERS);
            int expected = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                    upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, estimate);
            // Preconditions: batch.size < the compressed estimate < the uncompressed upper bound.
            assertTrue(batchSize < expected, "the estimate of " + expected + " bytes must exceed batch.size");
            assertTrue(expected < upperBound, "the estimate of " + expected + " bytes must be below the upper bound of "
                    + upperBound + " bytes");

            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch batch = dq.peekFirst();
            assertNotNull(batch);
            assertEquals(1, batch.recordCount);
            assertEquals(expected, builderOf(batch).writeLimit());
        } finally {
            accum.close();
        }
    }

    /**
     * {@code KafkaProducer.ensureValidRecordSize} bounds only a record's uncompressed upper bound by
     * buffer.memory, so a compression ratio estimate above about 0.95 can size a valid record past the
     * whole pool. Its first-record allocation must be capped at the pool's total memory rather than be
     * rejected by {@link BufferPool#allocateChunks}.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testCompressedFirstRecordSizeIsCappedAtPoolSize(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 16384;
        long totalMemory = batchSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 1.3f);
        try {
            // Preconditions: the record passes ensureValidRecordSize, but its ratio-based size exceeds the pool.
            byte[] value = new byte[16000];
            int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                    compression.type(), key, value, Record.EMPTY_HEADERS);
            assertTrue(upperBound <= totalMemory);
            int estimated = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                    upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, 1.3f);
            assertTrue(estimated > totalMemory, "the estimate of " + estimated + " bytes must exceed the pool");

            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // The whole pool backs the batch.
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch batch = dq.peekFirst();
            assertNotNull(batch);
            assertEquals(1, batch.recordCount);
            assertEquals(0, pool.availableMemory());

            batch.close();
            assertArrayEquals(value, readBytes(TestUtils.records(ProducerTestUtils.memoryRecords(batch)).iterator().next().value()));
            accum.deallocate(batch);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * {@link BufferPool#allocateChunks} rounds a request up to whole chunks, and buffer.memory need not be a
     * multiple of the chunk size. So a compressed first record whose estimate fits the pool's total memory
     * can still need more whole chunks than the pool holds. Its allocation must be capped at the pool's whole
     * chunks rather than be rejected, and the incompressible data past them must grow onto the heap.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testCompressedFirstRecordSizeIsCappedAtPoolWholeChunks(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 16384;
        long totalMemory = 64L * chunkSize + 200;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.95f);
        try {
            // Preconditions: the record passes ensureValidRecordSize and its estimate fits the pool, but the
            // estimate rounded up to whole chunks exceeds the pool.
            byte[] value = new byte[16496];
            new Random(42).nextBytes(value);
            int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                    compression.type(), key, value, Record.EMPTY_HEADERS);
            assertTrue(upperBound <= totalMemory, "the upper bound of " + upperBound + " bytes must fit the pool");
            int estimated = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                    upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, 0.95f);
            assertTrue(estimated <= totalMemory, "the estimate of " + estimated + " bytes must fit the pool");
            long estimatedInChunks = (estimated + chunkSize - 1L) / chunkSize * chunkSize;
            assertTrue(estimatedInChunks > totalMemory,
                    "the estimate of " + estimatedInChunks + " bytes in whole chunks must exceed the pool");

            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // All of the pool's whole chunks back the batch, leaving only the remainder.
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch batch = dq.peekFirst();
            assertNotNull(batch);
            assertEquals(1, batch.recordCount);
            assertEquals(totalMemory - 64L * chunkSize, pool.availableMemory());

            batch.close();
            ChunkedByteBufferOutputStream stream = builderOf(batch).bufferStream();
            assertTrue(stream.heapAllocatedChunks() > 0, "the output past the pool's chunks should grow onto the heap");
            assertArrayEquals(value, readBytes(TestUtils.records(ProducerTestUtils.memoryRecords(batch)).iterator().next().value()));
            accum.deallocate(batch);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * The opposite of an estimate above 1.0: a topic whose compression ratio estimate is far below 1.0
     * but whose data doesn't compress. The batch's fullness checks trust the estimate, so they would admit
     * many times batch.size of uncompressed data, while the compressor writes roughly all of it. With ample
     * pool memory that overshoot is absorbed by mid-write growth from the pool, never the heap, so the batch
     * must instead be closed for appends once the bytes the compressor has written reach batch.size, even
     * though the estimate still says it has room. The next record must go to a new batch, every record must
     * decode across both batches, and every chunk must go back to the pool. Closing the batch must also feed
     * its observed ratio (about 1.0) back to the estimator, which is far more than one
     * COMPRESSION_RATIO_DETERIORATE_STEP above 0.05, so the estimate jumps straight to it.
     * {@link #testMidRecordHeapFallbackClosesBatchForAppends} covers the same growth past an exhausted pool.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testIncompressibleDataWithLowCompressionRatioEstimateClosesBatchAtBatchSize(String codec) throws Exception {
        int chunkSize = 256;
        // As in testMidRecordHeapFallbackClosesBatchForAppends: large enough that the estimate admits zstd's
        // buffered input before its first output, so every codec flushes before the estimate fills the batch.
        int batchSize = 16384;
        long totalMemory = 1024L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        // Read by the batch on construction, so it must be set before the first append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.05f);
        try {
            // Random bytes don't compress. Append until the batch reports full, bounded generously.
            int maxRecords = 2000;
            Random random = new Random(42);
            List<byte[]> values = new ArrayList<>();
            ProducerBatch batch = null;
            RecordAccumulator.RecordAppendResult result = null;
            while (values.size() < maxRecords) {
                byte[] value = new byte[500];
                random.nextBytes(value);
                values.add(value);
                result = accum.append(topic, partition1, values.size() - 1, key, value, Record.EMPTY_HEADERS,
                        null, maxBlockTimeMs, time.milliseconds(), cluster);
                Deque<ProducerBatch> dq = batchesFor(accum, tp1);
                assertEquals(1, dq.size(), "every record up to the close belongs in the first batch");
                batch = dq.peekFirst();
                if (result.batchIsFull)
                    break;
            }
            assertNotNull(batch);
            assertTrue(result.batchIsFull, "the batch was not closed within " + maxRecords + " records");
            assertEquals(values.size(), batch.recordCount);

            // The written bytes reached batch.size, all from the pool, while the estimate alone still had room.
            ChunkedByteBufferOutputStream stream = builderOf(batch).bufferStream();
            assertEquals(0, stream.heapAllocatedChunks());
            assertTrue(stream.position() >= batchSize,
                    "the stream should have reached batch.size, but holds " + stream.position() + " bytes");
            assertTrue(batch.estimatedSizeInBytes() < batchSize,
                    "the estimate alone should not have filled the batch");
            assertTrue(batch.isFull());
            assertNull(batch.tryAppend(time.milliseconds(), key, new byte[1], Record.EMPTY_HEADERS, null,
                    time.milliseconds()), "the batch should be closed for appends");

            // Drain it as the woken sender would, which closes it and feeds the observed ratio back.
            Map<Integer, List<ProducerBatch>> drained =
                    accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());
            assertEquals(List.of(batch), drained.get(node1.id()));
            // The observed ratio (about 1.0) is far above 0.05 + COMPRESSION_RATIO_DETERIORATE_STEP (0.1),
            // so the estimate becomes exactly the observed ratio.
            float observed = (float) batch.compressionRatio();
            assertTrue(observed > 0.9f, "random data should not compress, but the observed ratio was " + observed);
            assertEquals(observed, CompressionRatioEstimator.estimation(topic, compression.type()));
            List<byte[]> decoded = new ArrayList<>();
            TestUtils.records(ProducerTestUtils.memoryRecords(batch)).forEach(r -> decoded.add(readBytes(r.value())));
            accum.deallocate(batch);

            // The next record starts a new batch.
            byte[] next = new byte[500];
            random.nextBytes(next);
            values.add(next);
            accum.append(topic, partition1, values.size() - 1, key, next, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch second = dq.peekFirst();
            assertNotSame(batch, second);
            assertEquals(1, second.recordCount);
            second.close();
            TestUtils.records(ProducerTestUtils.memoryRecords(second)).forEach(r -> decoded.add(readBytes(r.value())));

            assertEquals(values.size(), decoded.size(), "all appended records must be present");
            for (int i = 0; i < values.size(); i++)
                assertArrayEquals(values.get(i), decoded.get(i));

            accum.deallocate(second);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * KIP-1332's compressed mid-record growth path: when the compressor grows the stream mid-record and
     * the pool is exhausted, the stream falls back to the heap and the batch is closed for early send.
     * Setup as in {@link #testIncompressibleDataWithLowCompressionRatioEstimateClosesBatchAtBatchSize}, but the
     * pool covers the chunks the appends reserve from the (far too low) estimate and not the compressor's
     * actual output, so its first large flush during an append exhausts the pool. That append must still
     * succeed, but must close the batch and report it full so the sender is woken, rather than leaving it
     * open to keep growing on the heap. The next record must go to a new batch, every record must decode
     * across both batches, and only pool chunks (no heap fallback chunk) must go back to the pool.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testMidRecordHeapFallbackClosesBatchForAppends(String codec) throws Exception {
        int chunkSize = 256;
        // zstd buffers the most before its first output, a full 128KB block plus its 16KB input buffer. The
        // batch size and pool are sized so the estimate admits that much input (about 8KB estimated) without
        // the extension path exhausting the pool first, while the first flush of any codec exceeds the pool.
        int batchSize = 16384;
        long totalMemory = 64L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        // Read by the batch on construction, so it must be set before the first append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.05f);
        try {
            Random random = new Random(42);
            List<byte[]> values = new ArrayList<>();
            // Append incompressible records until one falls back to the heap mid-record. How much input
            // that takes depends on how much each codec buffers before flushing, so bound it generously.
            // Every codec falls back mid-append here; none defers all its output to close.
            int maxRecords = 2000;
            ProducerBatch batch = null;
            ChunkedByteBufferOutputStream stream = null;
            RecordAccumulator.RecordAppendResult result = null;
            while (values.size() < maxRecords) {
                byte[] value = new byte[500];
                random.nextBytes(value);
                values.add(value);
                result = accum.append(topic, partition1, values.size() - 1, key, value, Record.EMPTY_HEADERS,
                        null, maxBlockTimeMs, time.milliseconds(), cluster);
                Deque<ProducerBatch> dq = batchesFor(accum, tp1);
                assertEquals(1, dq.size(), "every record up to the heap fallback belongs in the first batch");
                batch = dq.peekFirst();
                stream = builderOf(batch).bufferStream();
                if (stream.heapAllocatedChunks() > 0)
                    break;
                assertFalse(result.batchIsFull, "the batch should stay open until an append falls back to the heap");
            }
            assertNotNull(batch);
            assertTrue(stream.heapAllocatedChunks() > 0,
                    "no append fell back to the heap within " + maxRecords + " records");

            // The append that fell back was accepted, then closed the batch for appends and reported it full.
            assertTrue(result.appended());
            assertEquals(values.size(), batch.recordCount);
            assertTrue(result.batchIsFull, "the append that fell back should report the batch full for early send");
            assertTrue(batch.isFull());
            assertNull(batch.tryAppend(time.milliseconds(), key, new byte[1], Record.EMPTY_HEADERS, null,
                    time.milliseconds()), "the batch should be closed for appends");

            // Drain it as the woken sender would, then complete it, returning its pool chunks.
            Map<Integer, List<ProducerBatch>> drained =
                    accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());
            assertEquals(List.of(batch), drained.get(node1.id()));
            List<byte[]> decoded = new ArrayList<>();
            TestUtils.records(ProducerTestUtils.memoryRecords(batch)).forEach(r -> decoded.add(readBytes(r.value())));
            accum.deallocate(batch);

            // The next record starts a new batch.
            byte[] next = new byte[500];
            random.nextBytes(next);
            values.add(next);
            accum.append(topic, partition1, values.size() - 1, key, next, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch second = dq.peekFirst();
            assertNotSame(batch, second);
            assertEquals(1, second.recordCount);
            second.close();
            TestUtils.records(ProducerTestUtils.memoryRecords(second)).forEach(r -> decoded.add(readBytes(r.value())));

            assertEquals(values.size(), decoded.size(), "all appended records must be present");
            for (int i = 0; i < values.size(); i++)
                assertArrayEquals(values.get(i), decoded.get(i));

            // Every pool chunk returns to the pool, and no heap fallback chunk is added to it.
            accum.deallocate(second);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * A compressed batch can need an extension larger than the whole pool. {@code hasRoomFor} admits the next
     * record by its exact uncompressed size, while the extension scales that size by the compression ratio
     * estimate and the 1.05 estimation factor. With batch.size equal to buffer.memory, a
     * tiny first record followed by a record just under batch.size is admitted, but its extension rounds up to
     * more whole chunks than the pool holds. That must close the batch, so the record becomes a new batch's
     * first record, rather than let {@link BufferPool#tryAllocateChunks} throw
     * {@link IllegalArgumentException} out of {@code append}.
     * <p>
     * batch.size and the pool are 16384 so the 5% factor (~800 bytes) is more than one 256-byte chunk;
     * at 4096 it would be absorbed by rounding and the extension would fit the pool exactly.
     * <p>
     * The new batch is sized by the compression ratio estimate too, so at the first batch's 1.0 it would
     * also need more than the pool. The topic's estimate is therefore lowered to 0.9 before the second
     * record is appended: the first batch keeps the 1.0 it read on construction, so only the new batch shrinks.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testExtensionLargerThanPoolClosesBatchAndStartsNewBatch(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 16384;
        long totalMemory = batchSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        // Read by the batch on construction, so it must be set before the first append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 1.0f);
        try {
            byte[] tiny = new byte[1];
            accum.append(topic, partition1, 0L, key, tiny, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            ProducerBatch first = dq.peekFirst();
            assertInstanceOf(ChunkedProducerBatch.class, first);

            // Preconditions, so the test cannot pass for the wrong reason.
            byte[] large = new byte[16000];
            new Random(42).nextBytes(large);
            // The open batch admits the record...
            assertTrue(builderOf(first).hasRoomFor(0L, key, large, Record.EMPTY_HEADERS),
                    "the open batch must admit the second record");
            // ...but its extension, rounded up to whole chunks, exceeds the whole pool.
            int ext = ((ChunkedProducerBatch) first).extensionBytesNeeded(0L, key, large, Record.EMPTY_HEADERS);
            long extChunkAligned = ((long) ext + chunkSize - 1) / chunkSize * chunkSize;
            assertTrue(extChunkAligned > totalMemory, "the extension of " + ext + " bytes rounds to "
                    + extChunkAligned + ", which must exceed the pool's " + totalMemory);
            // The record passes KafkaProducer.ensureValidRecordSize, and the new batch it starts, sized
            // by the lowered estimate, fits in the pool alongside the first batch's chunks.
            int upperBound = AbstractRecords.estimateSizeInBytesUpperBound(RecordBatch.CURRENT_MAGIC_VALUE,
                    compression.type(), key, large, Record.EMPTY_HEADERS);
            assertTrue(upperBound <= totalMemory);
            CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.9f);
            int newBatchSize = AbstractRecordsBuilder.estimatedCompressedSizeInBytes(DefaultRecordBatch.RECORD_BATCH_OVERHEAD,
                    upperBound - DefaultRecordBatch.RECORD_BATCH_OVERHEAD, 0.9f);
            long newBatchChunkAligned = ((long) newBatchSize + chunkSize - 1) / chunkSize * chunkSize;
            assertTrue(newBatchChunkAligned <= pool.availableMemory(),
                    "the new batch needs " + newBatchChunkAligned + " bytes but only "
                            + pool.availableMemory() + " are free");

            RecordAccumulator.RecordAppendResult result = accum.append(topic, partition1, 0L, key, large,
                    Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster);

            // The first batch was closed for appends and the record went to a new batch.
            assertTrue(result.appended());
            assertTrue(result.newBatchCreated, "the record must land in a new batch");
            assertEquals(2, dq.size());
            assertEquals(1, first.recordCount);
            assertNull(first.tryAppend(time.milliseconds(), key, new byte[1], Record.EMPTY_HEADERS, null,
                    time.milliseconds()), "the first batch should be closed for appends");
            ProducerBatch second = dq.peekLast();
            assertNotSame(first, second);
            assertEquals(1, second.recordCount);

            // The closed first batch is the one drained.
            Map<Integer, List<ProducerBatch>> drained =
                    accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());
            assertEquals(List.of(first), drained.get(node1.id()));

            List<byte[]> decoded = new ArrayList<>();
            TestUtils.records(ProducerTestUtils.memoryRecords(first)).forEach(r -> decoded.add(readBytes(r.value())));
            second.close();
            TestUtils.records(ProducerTestUtils.memoryRecords(second)).forEach(r -> decoded.add(readBytes(r.value())));
            assertEquals(2, decoded.size());
            assertArrayEquals(tiny, decoded.get(0));
            assertArrayEquals(large, decoded.get(1));

            accum.deallocate(first);
            accum.deallocate(second);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * As {@link #testExtensionLargerThanPoolClosesBatchAndStartsNewBatch}, but with max.block.ms 0. An
     * extension that can never fit only needs a new batch, so it must not fail the append as buffer exhausted.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testExtensionLargerThanPoolStartsNewBatchWithZeroMaxBlockTime(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 16384;
        long totalMemory = batchSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        // Read by the batch on construction, so it must be set before the first append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 1.0f);
        try {
            accum.append(topic, partition1, 0L, key, new byte[1], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            ProducerBatch first = dq.peekFirst();
            assertInstanceOf(ChunkedProducerBatch.class, first);

            // Precondition: the extension, rounded up to whole chunks, exceeds the whole pool.
            byte[] large = new byte[16000];
            new Random(42).nextBytes(large);
            int ext = ((ChunkedProducerBatch) first).extensionBytesNeeded(0L, key, large, Record.EMPTY_HEADERS);
            long extChunkAligned = ((long) ext + chunkSize - 1) / chunkSize * chunkSize;
            assertTrue(extChunkAligned > totalMemory, "the extension of " + ext + " bytes rounds to "
                    + extChunkAligned + ", which must exceed the pool's " + totalMemory);
            // Lowered so the new batch fits beside the first batch's chunk without waiting. The first batch
            // keeps the 1.0 it read on construction.
            CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.9f);

            RecordAccumulator.RecordAppendResult result = accum.append(topic, partition1, 0L, key, large,
                    Record.EMPTY_HEADERS, null, /* maxTimeToBlock */ 0L, time.milliseconds(), cluster);

            assertTrue(result.appended());
            assertTrue(result.newBatchCreated, "the record must land in a new batch");
            assertEquals(2, dq.size());
            assertEquals(1, first.recordCount);
            assertNull(first.tryAppend(time.milliseconds(), key, new byte[1], Record.EMPTY_HEADERS, null,
                    time.milliseconds()), "the first batch should be closed for appends");
            assertEquals(1, dq.peekLast().recordCount);
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));
            assertEquals(0.0, (double) exhausted.metricValue());
        } finally {
            accum.close();
        }
    }

    /**
     * A compressed chunked batch rejected with MESSAGE_TOO_LARGE is split and re-enqueued. The split
     * batches are plain heap-backed {@link ProducerBatch}es, so they must carry every record exactly once
     * and in order, the original batch's chunks must all go back to the pool while deallocating the split
     * batches leaves the pool untouched, and a later append must start a new chunked batch behind them
     * rather than try to chunk-extend a split batch.
     * <p>
     * A 0.05 estimate lets 30 incompressible 500-byte records (~15KB) into a single batch of a 4096-byte
     * batch.size, spanning many 256-byte chunks. The split resets the estimate to about 1.0 and splits at
     * that same batch.size, so each split batch takes about 7 records, giving several split batches.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testSplitAndReenqueueCompressedChunkedBatch(String codec) throws Exception {
        int chunkSize = 256;
        int batchSize = 4096;
        long totalMemory = 1024L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, compression, pool);
        // Read by the batch on construction, so it must be set before the first append. splitAndReenqueue
        // also sets the estimate, so the reset in the finally block is needed regardless.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.05f);
        try {
            int recordCount = 30;
            Random random = new Random(42);
            List<byte[]> keys = new ArrayList<>();
            List<byte[]> values = new ArrayList<>();
            List<FutureRecordMetadata> futures = new ArrayList<>();
            for (int i = 0; i < recordCount; i++) {
                byte[] recordKey = ("key-" + i).getBytes();
                byte[] value = new byte[500];
                random.nextBytes(value);
                keys.add(recordKey);
                values.add(value);
                RecordAccumulator.RecordAppendResult result = accum.append(topic, partition1, i, recordKey, value,
                        Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster);
                assertTrue(result.appended());
                futures.add(result.future);
            }
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "the low estimate should let every record into one batch");
            ProducerBatch bigBatch = dq.peekFirst();
            assertInstanceOf(ChunkedProducerBatch.class, bigBatch);
            assertEquals(recordCount, bigBatch.recordCount);

            // Drain it as the sender would: off the deque, and closed.
            Map<Integer, List<ProducerBatch>> drained =
                    accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());
            assertEquals(List.of(bigBatch), drained.get(node1.id()));
            assertTrue(dq.isEmpty());
            assertTrue(bigBatch.records().sizeInBytes() > 4 * chunkSize,
                    "the batch should span many chunks, but was " + bigBatch.records().sizeInBytes() + " bytes");

            // What the sender does on MESSAGE_TOO_LARGE for a compressed batch.
            int numSplit = accum.splitAndReenqueue(bigBatch);
            assertTrue(numSplit >= 2, "the split should produce at least two batches, but produced " + numSplit);
            assertEquals(numSplit, dq.size());
            List<ProducerBatch> splitBatches = new ArrayList<>(dq);
            for (ProducerBatch split : splitBatches) {
                assertEquals(ProducerBatch.class, split.getClass(), "split batches must be plain, heap-backed batches");
                assertTrue(split.isSplitBatch());
            }

            // The original batch's result fails with RecordBatchTooLargeException, while the record futures
            // are chained to the split batches and stay pending until those complete.
            assertTrue(bigBatch.produceFuture.completed());
            assertInstanceOf(RecordBatchTooLargeException.class, bigBatch.produceFuture.error(0));
            for (FutureRecordMetadata future : futures)
                assertFalse(future.isDone(), "record futures should follow the split batches");

            // The original batch returns every chunk it held, and deallocating a split batch is a no-op for the pool.
            accum.deallocate(bigBatch);
            assertEquals(totalMemory, pool.availableMemory());
            for (ProducerBatch split : splitBatches) {
                accum.deallocate(split);
                assertEquals(totalMemory, pool.availableMemory(), "split batches are allocated outside the pool");
            }

            // A later append sees a closed split batch at the tail and must start a new chunked batch behind it.
            byte[] nextKey = "key-next".getBytes();
            byte[] next = new byte[500];
            random.nextBytes(next);
            RecordAccumulator.RecordAppendResult nextResult = accum.append(topic, partition1, recordCount, nextKey,
                    next, Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster);
            assertTrue(nextResult.appended());
            assertTrue(nextResult.newBatchCreated);
            assertEquals(numSplit + 1, dq.size());
            ProducerBatch newBatch = dq.peekLast();
            assertInstanceOf(ChunkedProducerBatch.class, newBatch);
            assertEquals(1, newBatch.recordCount);
            assertTrue(pool.availableMemory() < totalMemory, "the new batch should take its chunks from the pool");

            // Every original record is present exactly once, in order, across the split batches.
            List<Record> splitRecords = new ArrayList<>();
            for (ProducerBatch split : splitBatches) {
                split.close();
                TestUtils.records(ProducerTestUtils.memoryRecords(split)).forEach(splitRecords::add);
            }
            assertEquals(recordCount, splitRecords.size(), "all original records must be present exactly once");
            for (int i = 0; i < recordCount; i++) {
                assertArrayEquals(keys.get(i), readBytes(splitRecords.get(i).key()));
                assertArrayEquals(values.get(i), readBytes(splitRecords.get(i).value()));
            }
            int splitRecordCount = splitBatches.stream().mapToInt(b -> b.recordCount).sum();
            assertEquals(recordCount, splitRecordCount);

            newBatch.close();
            Record nextRecord = TestUtils.records(ProducerTestUtils.memoryRecords(newBatch)).iterator().next();
            assertArrayEquals(nextKey, readBytes(nextRecord.key()));
            assertArrayEquals(next, readBytes(nextRecord.value()));
            accum.deallocate(newBatch);
            assertEquals(totalMemory, pool.availableMemory());
        } finally {
            accum.close();
        }
    }

    /**
     * Appends a single batch of incompressible data that a compression ratio estimate far below 1.0
     * lets grow past its attached chunks, so the compressor still has to grow the stream when it
     * flushes on close. About 15KB of input stays below every codec's internal buffer (gzip's 16KB is the
     * smallest), so nothing is flushed before close and the batch is not closed for reaching batch.size.
     * Returns the append result of the last record.
     */
    private RecordAccumulator.RecordAppendResult appendIncompressibleBatch(ChunkedRecordAccumulator accum,
                                                                           List<byte[]> values) throws Exception {
        Random random = new Random(42);
        RecordAccumulator.RecordAppendResult result = null;
        for (int i = 0; i < 30; i++) {
            byte[] value = new byte[500];
            random.nextBytes(value);
            values.add(value);
            result = accum.append(topic, partition1, i, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
        }
        assertEquals(1, batchesFor(accum, tp1).size());
        return result;
    }

    /**
     * A graceful producer close closes the pool before the sender drains the remaining batches. Draining
     * a compressed batch closes it, and the compressor's flush can still grow the stream at that point. That
     * growth must not fail on the closed pool: the batch would already be off its deque, so it would be
     * neither sent nor re-enqueued and its callbacks would never fire. It must instead fall back to the
     * heap, as growth past an exhausted pool does, so the drained batch decodes to every record appended.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testDrainAfterCloseGrowsCompressedBatchOnHeap(String codec) throws Exception {
        int chunkSize = 256;
        // Ample memory, so any growth before close is served by the pool.
        long totalMemory = 1024L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(8192, compression, pool);
        // Read by the batch on construction, so it must be set before the first append.
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.05f);
        List<byte[]> values = new ArrayList<>();
        appendIncompressibleBatch(accum, values);

        // What Sender.initiateClose does, followed by the sender's shutdown drain.
        accum.close();
        Map<Integer, List<ProducerBatch>> drained =
                accum.drain(metadataCache, Set.of(node1), Integer.MAX_VALUE, time.milliseconds());

        List<ProducerBatch> batches = drained.get(node1.id());
        assertEquals(1, batches.size());
        assertFalse(accum.hasUndrained());
        ProducerBatch batch = batches.get(0);
        int i = 0;
        for (Record r : TestUtils.records(ProducerTestUtils.memoryRecords(batch))) {
            assertArrayEquals(values.get(i), readBytes(r.value()));
            i++;
        }
        assertEquals(values.size(), i, "all appended records must be present");

        // The pool had room for all growth before close, so a heap chunk can only come from growth after close.
        ChunkedByteBufferOutputStream stream = builderOf(batch).bufferStream();
        assertTrue(stream.heapAllocatedChunks() > 0, "growth after close should have fallen back to the heap");

        // Every pool chunk returns to the closed pool, and no heap fallback chunk is added to it.
        accum.deallocate(batch);
        assertEquals(totalMemory, pool.availableMemory());
    }

    /**
     * The forced-close counterpart of {@link #testDrainAfterCloseGrowsCompressedBatchOnHeap}: aborting a
     * compressed batch after the pool is closed also flushes the compressor, which can still grow the stream.
     * The abort must still complete the batch's futures and return its chunks to the pool.
     */
    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testAbortAfterCloseCompletesCompressedBatchThatGrows(String codec) throws Exception {
        int chunkSize = 256;
        long totalMemory = 1024L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = newAccumulator(8192, compression, pool);
        CompressionRatioEstimator.setEstimation(topic, compression.type(), 0.05f);
        RecordAccumulator.RecordAppendResult result = appendIncompressibleBatch(accum, new ArrayList<>());

        // What Sender.forceClose does, followed by the sender's forced-shutdown abort.
        accum.close();
        accum.abortIncompleteBatches();

        assertTrue(result.future.isDone(), "the aborted batch's futures must complete");
        assertThrows(ExecutionException.class, result.future::get);
        assertFalse(accum.hasIncomplete());
        assertEquals(totalMemory, pool.availableMemory());
    }

    /**
     * The first-record capacity check in {@link ChunkedProducerBatch#tryAppend} still guards
     * uncompressed batches, where the pre-size is an upper bound, but not compressed ones,
     * whose pre-size is only a heuristic and which instead grow mid-write.
     */
    @ParameterizedTest
    @ValueSource(strings = {"none", "gzip", "snappy", "lz4", "zstd"})
    public void testFirstRecordCapacityCheckOnlyAppliesToUncompressedBatches(String codec) {
        int chunkSize = 256;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(64L * chunkSize, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        // Deliberately under-sized: a single chunk for a record that needs several.
        ChunkedByteBufferOutputStream stream = new ChunkedByteBufferOutputStream(
                List.of(ByteBuffer.allocate(chunkSize)), pool, compression.type() != CompressionType.NONE);
        CompositeMemoryRecordsBuilder builder = new CompositeMemoryRecordsBuilder(stream, RecordBatch.CURRENT_MAGIC_VALUE,
                compression, TimestampType.CREATE_TIME, 0L, RecordBatch.NO_TIMESTAMP, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, 8192);
        ChunkedProducerBatch batch = new ChunkedProducerBatch(tp1, builder, time.milliseconds());
        byte[] value = new byte[4 * chunkSize];

        if (compression.type() == CompressionType.NONE) {
            // Thrown by the first-record capacity check, before the non-growable stream's own guard is reached.
            IllegalStateException e = assertThrows(IllegalStateException.class, () ->
                    batch.tryAppend(0L, key, value, Record.EMPTY_HEADERS, null, time.milliseconds()));
            assertTrue(e.getMessage().contains("pre-sized for the batch's first record"), e.getMessage());
        } else {
            assertNotNull(batch.tryAppend(0L, key, value, Record.EMPTY_HEADERS, null, time.milliseconds()));
            assertEquals(1, batch.recordCount);
        }
    }

    private static CompositeMemoryRecordsBuilder builderOf(ProducerBatch batch) {
        return ((ChunkedProducerBatch) batch).recordsBuilder();
    }

    private static byte[] readBytes(ByteBuffer buf) {
        byte[] out = new byte[buf.remaining()];
        buf.duplicate().get(out);
        return out;
    }

    /**
     * Pool that adds one append right after a non-blocking (extension) chunk allocation returns, mocking a
     * concurrent appender racing the same batch.
     */
    private BufferPool poolMockingConcurrentChunkAllocation(int chunkSize, long totalMemory,
                                                            AtomicReference<ChunkedRecordAccumulator> injectAppendOnce,
                                                            byte[] injectedValue) {
        return new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                List<ByteBuffer> chunks = super.tryAllocateChunks(totalSize);
                ChunkedRecordAccumulator toInject = injectAppendOnce.getAndSet(null);
                if (toInject != null)
                    appendFromPoolOverride(toInject, injectedValue);
                return chunks;
            }
        };
    }

    /**
     * Appends to {@code partition1} from inside a {@link BufferPool#tryAllocateChunks} override, standing in
     * for a concurrent appender. The override cannot throw the checked {@link InterruptedException} that
     * {@code append} declares, so it is rethrown unchecked.
     */
    private void appendFromPoolOverride(ChunkedRecordAccumulator accum, byte[] value) {
        try {
            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * Two concurrent appenders race to extend the same open batch, each sizing its extension
     * against the same remaining capacity off-lock. Whichever attaches and appends first consumes
     * that capacity, leaving the other appender's extension too small for its record. Verifies
     * that the post-attach {@code tryAppend} — which attempts the write based on the batch's
     * actual capacity — makes that appender extend again and land its record in the same batch,
     * rather than write past the stream's chunk capacity (which would surface here as an
     * {@link IllegalStateException} thrown by the append).
     */
    @Test
    public void testConcurrentExtensionRaceLoserExtendsAgain() throws Exception {
        final int chunkSize = 256;
        final byte[] value = new byte[350];  // needs 2 chunks
        final AtomicReference<ChunkedRecordAccumulator> injectAppendOnce = new AtomicReference<>();

        BufferPool pool = poolMockingConcurrentChunkAllocation(chunkSize, 64L * chunkSize, injectAppendOnce, value);
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        try {
            // Tiny first record opens the batch, both racing records extend.
            accum.append(topic, partition1, 0L, key, new byte[1], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // This append sizes its gap, then the injected append wins the race while the gap
            // chunks are held off-lock, shrinking the remaining capacity the gap was sized
            // against. Even with the over-allocation, this append shouldn't write past the stream's
            // chunk capacity.
            injectAppendOnce.set(accum);
            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "Expecting a single batch");
            assertNotNull(dq.peekFirst());
            assertEquals(3, dq.peekFirst().recordCount, "Expecting 3 records in the batch: the initial one plus the 2 racing ones.");
        } finally {
            accum.close();
        }
    }

    /**
     * Concurrent extensions can over-reserve: each appender sizes its own gap against the same
     * remaining capacity, so a batch can end up with more chunk capacity than its batch-size limit
     * admits. The limit must still be enforced on append: a record that no longer fits after the
     * race winner's append rolls to a new batch even though the over-reserved chunks could
     * physically hold it, and the unused surplus returns to the pool as soon as the batch is closed
     * for appends during that roll (before completion).
     */
    @Test
    public void testConcurrentExtensionRaceLoserStartsNewBatch() throws Exception {
        final int chunkSize = 256;
        final int batchSize = 1024;
        // Sized so each record fits the batch-size limit individually, but not both together.
        final byte[] value = new byte[500];
        final AtomicReference<ChunkedRecordAccumulator> injectAppendOnce = new AtomicReference<>();
        final AtomicInteger chunkDeallocations = new AtomicInteger();

        BufferPool pool = new BufferPool(64L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                List<ByteBuffer> chunks = super.tryAllocateChunks(totalSize);
                ChunkedRecordAccumulator toInject = injectAppendOnce.getAndSet(null);
                if (toInject != null)
                    appendFromPoolOverride(toInject, value);
                return chunks;
            }

            @Override
            public void deallocate(ByteBuffer buffer) {
                chunkDeallocations.incrementAndGet();
                super.deallocate(buffer);
            }
        };
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, batchSize, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);
        try {
            // Open the batch with a tiny record; both racing records will extend it.
            accum.append(topic, partition1, 0L, key, new byte[1], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            int deallocsAfterOpen = chunkDeallocations.get();

            // This append sizes its gap, then the injected append wins the race while the gap
            // chunks are held off-lock. The retry finds the batch over its batch-size limit, so
            // the record must roll to a new batch despite the attached (over-reserved) capacity.
            injectAppendOnce.set(accum);
            accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(2, dq.size(), "The losing record must roll to a new batch, not exceed batch.size");
            assertNotNull(dq.peekFirst());
            assertEquals(2, dq.peekFirst().recordCount, "First batch should have the initial record plus the race winner");
            assertNotNull(dq.peekLast());
            assertEquals(1, dq.peekLast().recordCount, "Second batch should have the loser record");

            // The loser's extension chunks were attached to the first batch but never used (the
            // over-reservation). They are freed as soon as the first batch is closed for appends
            // (during the roll to the new batch) — before completion, not held until deallocate.
            assertTrue(chunkDeallocations.get() > deallocsAfterOpen,
                    "the over-reserved unused chunks are freed when the first batch is closed for appends");
        } finally {
            accum.close();
        }
    }

    /**
     * When the sticky partition switches while extension chunks are held off-lock, those
     * chunks (sized against the previous partition's open batch) must be refunded to the pool on the
     * retry (not carried over and attached to a different partition's open batch)
     */
    @Test
    public void testPartitionSwitchRefundsHeldExtensionChunks() throws Exception {
        int chunkSize = 128;
        long totalMemory = 32L * chunkSize;

        AtomicBoolean extensionAllocated = new AtomicBoolean(false);
        AtomicInteger chunkDeallocations = new AtomicInteger(0);

        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                List<ByteBuffer> chunks = super.tryAllocateChunks(totalSize);
                // Uncompressed, the mid-batch extension is the only caller of tryAllocateChunks: the
                // stream is pre-sized for every record, so it never grows itself mid-write.
                if (!chunks.isEmpty())
                    extensionAllocated.set(true);
                return chunks;
            }

            @Override
            public void deallocate(ByteBuffer buffer) {
                chunkDeallocations.incrementAndGet();
                super.deallocate(buffer);
            }
        };

        AtomicBoolean switchFired = new AtomicBoolean(false);
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool) {
            @Override
            protected boolean partitionChanged(String topic, TopicInfo topicInfo,
                                               BuiltInPartitioner.StickyPartitionInfo partitionInfo,
                                               Deque<ProducerBatch> deque, long nowMs, Cluster cluster) {
                // Inject one spurious switch, but only once an extension allocation has happened —
                // i.e. on the second-sync-block check, while extension chunks are held.
                if (extensionAllocated.get() && switchFired.compareAndSet(false, true))
                    return true;
                return super.partitionChanged(topic, topicInfo, partitionInfo, deque, nowMs, cluster);
            }
        };
        try {
            // Warmup: tiny first record establishes an open batch (first-record path, blocking
            // allocate — does not flag extensionAllocated).
            accum.append(topic, partition1, 0L, key, new byte[1], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            int deallocBeforeExtend = chunkDeallocations.get();

            // Second record overflows the chunk → extension allocated off-lock → injected switch
            // fires in the second sync block with those chunks held.
            accum.append(topic, partition1, 0L, key, new byte[200], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            assertTrue(switchFired.get(), "the injected partition switch should have fired");
            assertTrue(chunkDeallocations.get() > deallocBeforeExtend,
                    "extension chunks held at the partition switch must be refunded to the pool; "
                            + "without the fix they are carried and attached instead");

            // The record still appends correctly after the switch-retry.
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            assertNotNull(dq.peekFirst());
            assertEquals(2, dq.peekFirst().recordCount,
                    "second record should still land in the batch after the switch-retry");
        } finally {
            accum.close();
        }
    }

    @Test
    public void testInflightExpirationReturnsAllChunksToPool() throws Exception {
        int chunkSize = 128;
        long totalMemory = 32L * chunkSize;
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);

        // A record large enough that allocateChunks reserves multiple chunks (K > 1).
        byte[] value = new byte[400];
        accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size());
        ProducerBatch batch = dq.peekFirst();

        // Confirm the batch actually consumed multiple chunks. estimateSizeInBytesUpperBound for
        // a 400-byte value with v2 framing is well over chunkSize, so K should be >= 2.
        long heldBeforeDeallocate = totalMemory - pool.availableMemory();
        assertTrue(heldBeforeDeallocate >= 2L * chunkSize,
                "test setup expects K >= 2; pool held " + heldBeforeDeallocate + " bytes");

        // Mark the batch as if the Sender had drained it.
        batch.setInflight(true);

        // The inflight branch throws after deallocating. The chunked override must return
        // all K chunks (not just initialCapacity) before propagating the exception.
        assertThrows(IllegalStateException.class, () -> accum.deallocate(batch));

        assertEquals(totalMemory, pool.availableMemory(),
                "pool should be fully restored after inflight-expiration deallocate; "
                        + "any K-1 unsurrendered chunks indicate the chunked-leak regression");

        accum.close();
    }

    @Test
    public void testInflightDeallocateDoesNotReturnChunksToPool() throws Exception {
        int chunkSize = 128;
        long totalMemory = 3L * chunkSize;
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        // Take all of the pool's memory as the batch's chunks.
        List<ByteBuffer> chunks = pool.allocateChunks((int) totalMemory, 0);
        CompositeMemoryRecordsBuilder builder = new CompositeMemoryRecordsBuilder(
                new ChunkedByteBufferOutputStream(chunks, pool, false), RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE, TimestampType.CREATE_TIME, 0L, RecordBatch.NO_TIMESTAMP, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, (int) totalMemory);
        ChunkedProducerBatch batch = new ChunkedProducerBatch(tp1, builder, time.milliseconds());
        assertNotNull(batch.tryAppend(time.milliseconds(), key, new byte[200], Record.EMPTY_HEADERS, null, time.milliseconds()));

        batch.deallocateInflightBuffer(pool);

        // The pool's budget is restored...
        assertEquals(totalMemory, pool.availableMemory());
        // ...but with fresh buffers: the chunks the network may still be sending are not handed out.
        for (ByteBuffer chunk : pool.allocateChunks((int) totalMemory, 0)) {
            for (ByteBuffer live : chunks) {
                assertNotSame(live, chunk, "an inflight batch's chunk was returned to the pool");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gzip", "snappy", "lz4", "zstd"})
    public void testInflightDeallocateDoesNotCreditPoolForHeapChunks(String codec) throws Exception {
        int chunkSize = 128;
        long totalMemory = 2L * chunkSize;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        // Take all of the pool's memory as the batch's chunks, so any growth falls back to the heap.
        List<ByteBuffer> chunks = pool.allocateChunks((int) totalMemory, 0);
        CompositeMemoryRecordsBuilder builder = new CompositeMemoryRecordsBuilder(
                new ChunkedByteBufferOutputStream(chunks, pool, true), RecordBatch.CURRENT_MAGIC_VALUE,
                compression, TimestampType.CREATE_TIME, 0L, RecordBatch.NO_TIMESTAMP, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, 8192);
        ChunkedProducerBatch batch = new ChunkedProducerBatch(tp1, builder, time.milliseconds());
        // Random bytes don't compress, so the output is far larger than the pool's two chunks.
        byte[] value = new byte[1000];
        new Random(42).nextBytes(value);
        assertNotNull(batch.tryAppend(time.milliseconds(), key, value, Record.EMPTY_HEADERS, null, time.milliseconds()));
        batch.close();
        assertTrue(builder.bufferStream().heapAllocatedChunks() > 0, "test setup expects growth onto the heap");
        assertArrayEquals(value, readBytes(TestUtils.records(ProducerTestUtils.memoryRecords(batch)).iterator().next().value()));

        batch.deallocateInflightBuffer(pool);

        assertEquals(totalMemory, pool.availableMemory());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "gzip", "snappy", "lz4", "zstd"})
    public void testChunkedBatchProduceRequestRoundTrip(String codec) throws Exception {
        // Small chunks so the batch's records span several of them. As in the producer, the stream can
        // grow on its own only when the batch is compressed.
        int chunkSize = 128;
        Compression compression = Compression.of(CompressionType.forName(codec)).build();
        CompositeMemoryRecordsBuilder builder = new CompositeMemoryRecordsBuilder(
                ProducerTestUtils.chunkedStream(chunkSize, 8, compression.type() != CompressionType.NONE),
                RecordBatch.CURRENT_MAGIC_VALUE, compression, TimestampType.CREATE_TIME, 0L, RecordBatch.NO_TIMESTAMP,
                RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, 8 * chunkSize);
        ChunkedProducerBatch batch = new ChunkedProducerBatch(tp1, builder, time.milliseconds());
        // Random bytes don't compress, so a compressed batch spans several chunks too.
        Random random = new Random(42);
        List<byte[]> values = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            byte[] value = new byte[100];
            random.nextBytes(value);
            values.add(value);
            assertNotNull(batch.tryAppend(time.milliseconds(), key, value, Record.EMPTY_HEADERS, null, time.milliseconds()));
        }
        batch.close();
        CompositeMemoryRecords records = (CompositeMemoryRecords) batch.records();
        assertTrue(records.buffers().length > 1, "test setup expects the batch to span several chunks");

        // Build the request the way Sender does, encode it the way NetworkClient does, then parse it
        // back the way the broker does.
        ProduceRequestData.TopicProduceDataCollection topicData = new ProduceRequestData.TopicProduceDataCollection();
        topicData.add(new ProduceRequestData.TopicProduceData()
                .setName(tp1.topic())
                .setTopicId(Uuid.randomUuid())
                .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                        .setIndex(tp1.partition())
                        .setRecords(records))));
        short version = ApiKeys.PRODUCE.latestVersion();
        ProduceRequest request = ProduceRequest.builder(new ProduceRequestData()
                .setAcks((short) -1)
                .setTimeoutMs(1000)
                .setTopicData(topicData), false).build(version);
        ByteBuffer wire = ByteBufferChannel.toBuffer(request.toSend(new RequestHeader(ApiKeys.PRODUCE, version, "client", 1)));

        assertEquals(wire.remaining() - 4, wire.getInt(), "size prefix must match the encoded request");
        RequestHeader.parse(wire);
        ProduceRequest parsed = ProduceRequest.parse(new ByteBufferAccessor(wire), version);
        MemoryRecords parsedRecords = (MemoryRecords) parsed.data().topicData().iterator().next()
                .partitionData().get(0).records();

        assertEquals(records.flatten(), parsedRecords);
        ProduceRequest.validateRecords(version, parsedRecords);
        for (RecordBatch parsedBatch : parsedRecords.batches()) {
            parsedBatch.ensureValid();
            assertEquals(compression.type(), parsedBatch.compressionType());
        }
        // What the broker parses decodes back to exactly the values appended.
        List<byte[]> decoded = new ArrayList<>();
        TestUtils.records(parsedRecords).forEach(r -> decoded.add(readBytes(r.value())));
        assertEquals(values.size(), decoded.size());
        for (int i = 0; i < values.size(); i++) {
            assertArrayEquals(values.get(i), decoded.get(i));
        }

        // Serializing through a ByteBufferAccessor instead of a Send must produce the same records.
        ProduceRequest reparsed = ProduceRequest.parse(request.serialize(), version);
        assertEquals(parsedRecords, reparsed.data().topicData().iterator().next().partitionData().get(0).records());
    }

    private Deque<ProducerBatch> batchesFor(RecordAccumulator accum, TopicPartition tp) {
        return accum.getDeque(tp);
    }

    /**
     * When the pool is exhausted during a mid-batch extension, the append must not busy-loop
     * retrying the non-blocking acquire: after a single failed extension acquire
     * ({@link BufferPool#tryAllocateChunks}), the open batch is closed and the very next pool call is the
     * blocking new-batch acquire ({@link BufferPool#allocateChunks}), where the record lands in a new batch.
     */
    @Test
    public void testExhaustedExtensionFallsBackToBlockingNewBatchPath() throws Exception {
        int chunkSize = 256;
        // Every pool acquire in call order: "blocking:<maxTimeToBlockMs>" or "non-blocking".
        List<String> acquires = new ArrayList<>();
        AtomicInteger closeForAppendsCalls = new AtomicInteger();
        List<Integer> closeCallsAtAlloc = new ArrayList<>();

        BufferPool pool = new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> allocateChunks(int totalSize, long maxTimeToBlockMs) throws InterruptedException {
                acquires.add("blocking:" + maxTimeToBlockMs);
                closeCallsAtAlloc.add(closeForAppendsCalls.get());
                return super.allocateChunks(totalSize, maxTimeToBlockMs);
            }

            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                acquires.add("non-blocking");
                closeCallsAtAlloc.add(closeForAppendsCalls.get());
                // Simulate an exhausted pool for the non-blocking extension acquire only.
                return List.of();
            }
        };
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool) {
            @Override
            protected ChunkedProducerBatch createChunkedProducerBatch(TopicPartition tp, CompositeMemoryRecordsBuilder recordsBuilder,
                                                                      long nowMs) {
                // Count closeForRecordAppends calls on the batches this accumulator creates.
                return new ChunkedProducerBatch(tp, recordsBuilder, nowMs) {
                    @Override
                    public void closeForRecordAppends() {
                        closeForAppendsCalls.incrementAndGet();
                        super.closeForRecordAppends();
                    }
                };
            }
        };
        try {
            // First record establishes an open batch (blocking first-record acquire).
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // Second record overflows the batch's chunk so it needs extension; the injected
            // exhaustion fails the non-blocking acquire, the batch is closed, and the record
            // must go straight to the blocking new-batch path.
            RecordAccumulator.RecordAppendResult result = accum.append(topic, partition1, 0L, key,
                    new byte[100], Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster);

            // Validate the expected call sequence: blocking (first batch), non-blocking (failed extension), blocking (new batch).
            assertEquals(List.of("blocking:" + maxBlockTimeMs, "non-blocking", "blocking:" + maxBlockTimeMs), acquires,
                    "expected a single failed extension acquire followed directly by the blocking new-batch acquire");
            assertEquals(0, closeCallsAtAlloc.get(0), "no close before the first-record acquire");
            assertEquals(0, closeCallsAtAlloc.get(1), "no close before the extension acquire");
            assertTrue(closeCallsAtAlloc.get(2) >= 1,
                    "the failed extension must close the batch before the blocking new-batch acquire");
            assertTrue(result.newBatchCreated, "record must land in a new batch");

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(2, dq.size(), "closed batch + new batch expected");
            // The original batch is far below its writeLimit, so isFull() can only be true via
            // the closed append stream — i.e., it was closed for appends on the failed extension.
            assertNotNull(dq.peekFirst());
            assertTrue(dq.peekFirst().isFull(), "original batch must be closed for appends");
            assertEquals(1, dq.peekFirst().recordCount);
            assertNotNull(dq.peekLast());
            assertEquals(1, dq.peekLast().recordCount);
        } finally {
            accum.close();
        }
    }

    /**
     * The extension acquire runs off the deque lock, so the open batch can be replaced while it is in
     * flight: the sender drains the batch the gap was sized against and a concurrent appender creates a
     * new one with the memory that drain just freed. On exhaustion the append must then leave that new
     * batch open.
     */
    @Test
    public void testExhaustedExtensionLeavesAReplacementBatchOpen() throws Exception {
        int chunkSize = 256;
        AtomicBoolean injected = new AtomicBoolean();
        AtomicInteger closeForAppendsCalls = new AtomicInteger();
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();
        AtomicReference<ProducerBatch> drainedRef = new AtomicReference<>();

        BufferPool pool = new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                // Only the first non-blocking (extension) acquire is intercepted; the deque lock is not
                // held here, which is exactly what lets the open batch change under the appender.
                if (injected.compareAndSet(false, true)) {
                    // From here on dq.peekLast() is no longer the batch the gap was sized against.
                    drainedRef.set(simulateConcurrentDrainAndReplace(accumRef.get()));
                    // Simulate an exhausted pool.
                    return List.of();
                }
                return super.tryAllocateChunks(totalSize);
            }
        };
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool) {
            @Override
            protected ChunkedProducerBatch createChunkedProducerBatch(TopicPartition tp, CompositeMemoryRecordsBuilder recordsBuilder,
                                                                      long nowMs) {
                return new ChunkedProducerBatch(tp, recordsBuilder, nowMs) {
                    @Override
                    public void closeForRecordAppends() {
                        closeForAppendsCalls.incrementAndGet();
                        super.closeForRecordAppends();
                    }
                };
            }
        };
        accumRef.set(accum);
        try {
            // First record establishes the open batch the extension gap will be sized against.
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // Second record overflows that batch's chunk, so it needs an extension. The injected
            // exhaustion fires after the batch has been replaced by the nested append's batch.
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            assertTrue(injected.get(), "the extension acquire must have been intercepted");
            assertNotNull(drainedRef.get(), "the sized batch must have been drained by the injection");
            assertEquals(0, closeForAppendsCalls.get(),
                    "the failed extension must not close a batch it did not size the gap against");

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "only the replacement batch is expected");
            ProducerBatch replacement = dq.peekLast();
            assertNotNull(replacement);
            // Far below its writeLimit, so isFull() can only be true via a closed append stream.
            assertFalse(replacement.isFull(), "the replacement batch must stay open for appends");
            assertEquals(2, replacement.recordCount,
                    "the retried record must land in the replacement batch, extending it");
        } finally {
            accum.close();
        }
    }

    /**
     * Simulates the concurrent activity that can move the deque while an extension acquire runs off
     * the deque lock: the sender drains the open batch, returning its chunks to the pool, and another
     * appender claims that memory for a fresh batch in its place. Called from a
     * {@link BufferPool#tryAllocateChunks} override, so it appends via {@link #appendFromPoolOverride}.
     *
     * @return the batch that was drained
     */
    private ProducerBatch simulateConcurrentDrainAndReplace(ChunkedRecordAccumulator accum) {
        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        ProducerBatch drained;
        synchronized (dq) {
            drained = dq.pollFirst();
        }
        assertNotNull(drained, "there must be an open batch to drain");
        accum.deallocate(drained);
        appendFromPoolOverride(accum, new byte[100]);
        return drained;
    }

    /**
     * Pool that refuses the non-blocking extension acquire after replacing the batch that acquire was sized
     * against. The refusal therefore closes nothing, since the batch it would close is no longer the open one.
     * <p>
     * The replacement batch is pre-sized for its own single record, so {@code chunkSize} decides whether
     * it has room to spare for the retried one.
     *
     * @param refusals counts the refusals: gates the safety limit below, and is what callers assert on
     * @param sleepOnRefusalMs mock-clock time the refusal spends, standing in for time gone earlier in the
     *                         append (a prior blocking acquire, or the metadata wait). Pass 0 to leave the
     *                         append time on the clock for another pass.
     */
    private BufferPool poolRefusingExtensionAfterBatchReplaced(int chunkSize,
                                                               AtomicReference<ChunkedRecordAccumulator> accumRef,
                                                               AtomicInteger refusals,
                                                               long sleepOnRefusalMs) {
        // Used to prevent the test from retrying forever if the logic fails.
        final int retrySafetyLimit = 5;
        return new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                // Only the extension acquire is non-blocking; new-batch acquires go through allocateChunks.
                if (refusals.get() < retrySafetyLimit) {
                    refusals.incrementAndGet();
                    simulateConcurrentDrainAndReplace(accumRef.get());
                    if (sleepOnRefusalMs > 0)
                        time.sleep(sleepOnRefusalMs);
                    // Simulate an exhausted pool.
                    return List.of();
                }
                return super.tryAllocateChunks(totalSize);
            }
        };
    }

    /**
     * Accumulator whose {@code partitionChanged} reports that the sticky partition moved, so the append
     * retries its pass having asked the pool for nothing. It stands in for a concurrent appender crossing the
     * switch threshold; only the append under test is affected, since {@code partitionInfo} is null for the
     * appends that name their partition (as the concurrent ones the pool overrides inject all do).
     *
     * @param activeWhile when to report the move, so the retry lands on the pass the test needs — it is
     *                    re-evaluated on every call, and reports nothing until it first holds
     * @param retries    counts the retries: gates the cap, and is what callers assert on
     * @param maxRetries caps the retries, so a bound that regressed fails an assertion rather than spinning
     */
    private ChunkedRecordAccumulator accumulatorWithPartitionChange(BufferPool pool,
                                                                    BooleanSupplier activeWhile,
                                                                    AtomicInteger retries, int maxRetries) {
        return new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool) {
            @Override
            protected boolean partitionChanged(String topic, TopicInfo topicInfo,
                                               BuiltInPartitioner.StickyPartitionInfo partitionInfo,
                                               Deque<ProducerBatch> deque, long nowMs, Cluster cluster) {
                if (partitionInfo != null && activeWhile.getAsBoolean() && retries.get() < maxRetries) {
                    retries.incrementAndGet();
                    return true;
                }
                return super.partitionChanged(topic, topicInfo, partitionInfo, deque, nowMs, cluster);
            }
        };
    }

    /**
     * The extension acquire is refused with the batch it was sized against already replaced, so nothing is
     * closed, the append's {@code max.block.ms} is spent, and the replacement needs memory too. The retry
     * finds the deadline gone and gives up, reporting the exhausted pool that refused the pass before it.
     */
    @Test
    public void testExtensionRetriesBoundedByMaxBlockTimeWhenAcquireFails() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();
        BufferPool pool = poolRefusingExtensionAfterBatchReplaced(256, accumRef, refusals,
                /* sleepOnRefusalMs */ maxBlockTimeMs + 1);
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        accumRef.set(accum);
        try {
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));

            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // Needs an extension it never gets, on a batch that keeps being replaced: the first pass is
            // refused and spends the budget, so the retry gives up. The pass before it was denied memory, so
            // the failure carries the type, the metric and the diagnosis of an exhausted pool.
            BufferExhaustedException e = assertThrows(BufferExhaustedException.class,
                    () -> accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                            maxBlockTimeMs, time.milliseconds(), cluster));
            // BufferPool's own exhaustion message also reports "Available memory", so match the wording only
            // the retry bound uses: the failure must come from it, not from the blocking new-batch acquire.
            assertTrue(e.getMessage().contains("Failed to allocate memory for a record"),
                    "the drop must be reported by throwIfNoMoreRetriesAllowed (not by the "
                            + "blocking new-batch acquire in BufferPool), but was: " + e.getMessage());
            assertEquals(1.0, (double) exhausted.metricValue(),
                    "a record dropped because the pool had no memory must be counted as one");
            assertEquals(1, refusals.get(),
                    "the extension acquire must be refused exactly once: the first pass must run, and the retry "
                            + "after it must give up on the spent deadline rather than acquire again");

            // Giving up must leave the open batch untouched.
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "only the replacement batch is expected");
            ProducerBatch replacement = dq.peekLast();
            assertNotNull(replacement);
            // Far below its writeLimit, so isFull() can only be true via a closed append stream.
            assertFalse(replacement.isFull(), "the replacement batch must stay open for appends");
            assertEquals(1, replacement.recordCount, "the dropped record must not have landed anywhere");
        } finally {
            accum.close();
        }
    }

    /**
     * A successful extension acquire whose chunks fall short, because a concurrent appender took the capacity
     * first, so the append comes back for more with the deadline already gone. Every acquire this append made
     * was granted, so it gives up with a plain timeout and charges the pool no buffer-exhausted drop.
     */
    @Test
    public void testExtensionRetryPastDeadlineFailsAfterInsufficientAttach() throws Exception {
        int chunkSize = 256;
        byte[] value = new byte[350];  // needs 2 chunks, so the open batch always needs an extension for it
        AtomicBoolean injecting = new AtomicBoolean();
        AtomicInteger extensionAcquires = new AtomicInteger();
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();

        BufferPool pool = new BufferPool(64L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                List<ByteBuffer> chunks = super.tryAllocateChunks(totalSize);
                if (injecting.compareAndSet(false, true)) {
                    try {
                        extensionAcquires.incrementAndGet();
                        // Takes the capacity this acquire was sized against, so the attach that follows is
                        // too small and the append has to come back for more.
                        appendFromPoolOverride(accumRef.get(), value);
                        // Leave the append with no max.block.ms left, so its retry is refused.
                        time.sleep(maxBlockTimeMs + 1);
                    } finally {
                        injecting.set(false);
                    }
                }
                return chunks;
            }
        };
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        accumRef.set(accum);
        try {
            // Tiny first record opens the batch.
            accum.append(topic, partition1, 0L, key, new byte[1], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));

            TimeoutException e = assertThrows(TimeoutException.class,
                    () -> accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                            maxBlockTimeMs, time.milliseconds(), cluster));
            // BufferExhaustedException extends TimeoutException, so assertThrows above would accept it too.
            assertEquals(TimeoutException.class, e.getClass(),
                    "the pass that gave up was not denied memory, so it must fail with TimeoutException");
            assertTrue(e.getMessage().contains("kept retrying"),
                    "the failure must be the TimeoutException throwIfNoMoreRetriesAllowed "
                            + "raises when a retry finds the deadline gone, but was: " + e.getMessage());
            assertEquals(0.0, (double) exhausted.metricValue(),
                    "every acquire this append made was granted, so no drop may be charged to the pool");

            assertEquals(1, extensionAcquires.get(),
                    "the retry must be refused at the top of the loop, before it can acquire again");
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "only the one open batch is expected");
            // The opening record and the injected concurrent append; the record under test never landed.
            assertEquals(2, dq.peekLast().recordCount, "the refused record must not have landed");
        } finally {
            accum.close();
        }
    }

    /**
     * A failed extension acquire spends part of the append's {@code max.block.ms} before closing the batch
     * and falling through to the blocking new-batch acquire. That acquire is given what is left of it.
     */
    @Test
    public void testBlockingAcquireGetsOnlyWhatIsLeftOfMaxBlockTimeAfterFailedExtension() throws Exception {
        int chunkSize = 256;
        long spentInExtensionMs = 600;
        AtomicBoolean injected = new AtomicBoolean();
        AtomicLong blockingAcquireTimeout = new AtomicLong(-1);

        BufferPool pool = new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                // The extension is the only acquire that does not block.
                if (injected.compareAndSet(false, true)) {
                    // The open batch is left in place, so this failure closes it and the retry falls
                    // through to the blocking new-batch acquire below.
                    time.sleep(spentInExtensionMs);
                    // Simulate an exhausted pool.
                    return List.of();
                }
                return super.tryAllocateChunks(totalSize);
            }

            @Override
            public List<ByteBuffer> allocateChunks(int totalSize, long maxTimeToBlockMs) throws InterruptedException {
                // The first blocking acquire after that failure is the new-batch one under test.
                if (injected.get())
                    blockingAcquireTimeout.compareAndSet(-1, maxTimeToBlockMs);
                return super.allocateChunks(totalSize, maxTimeToBlockMs);
            }
        };
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        try {
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // Needs an extension; the failed acquire burns part of max.block.ms before the batch is
            // closed and the record retries on the blocking path.
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            assertEquals(maxBlockTimeMs - spentInExtensionMs, blockingAcquireTimeout.get(),
                    "the blocking acquire must only get the remaining max.block.ms");
        } finally {
            accum.close();
        }
    }

    /**
     * Appends 100-byte records until one needs an extension, which the pool refuses after replacing the batch
     * it was sized against and spending the whole of the append's budget. The deadline is enforced strictly on
     * that append: the retry gives up even though the roomier replacement batch would take the record with no
     * allocation at all, so the deadline bounds the loop as well as the waiting inside it. The pool refused
     * this append, so the failure carries the type, metric and diagnosis of an exhausted pool.
     * <p>
     * Parameterized over the two ways an append arrives at its retry with no time left:
     * <ul>
     * <li>{@code zeroMaxBlockTime=false}: a normal {@code max.block.ms}, spent by an acquire that
     *     succeeded.</li>
     * <li>{@code zeroMaxBlockTime=true}: {@code max.block.ms} of 0, which is legal and whose deadline is
     *     behind the append before it starts, so such a producer gets a single pass and cannot survive a
     *     concurrent change to the batch it was sized against.</li>
     * </ul>
     */
    @ParameterizedTest(name = "{displayName} zeroMaxBlockTime={0}")
    @ValueSource(booleans = {false, true})
    public void testRetryPastDeadlineIsRefusedEvenWhenTheRecordNeedsNoMemory(boolean zeroMaxBlockTime) throws Exception {
        long maxTimeToBlock = zeroMaxBlockTime ? 0L : maxBlockTimeMs;
        AtomicInteger refusals = new AtomicInteger();
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();
        // A chunk many times a record's size, so the replacement batch has room to spare and the
        // retried record needs no memory at all.
        BufferPool pool = poolRefusingExtensionAfterBatchReplaced(1024, accumRef, refusals,
                /* sleepOnRefusalMs */ maxBlockTimeMs + 1);
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        accumRef.set(accum);
        try {
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));

            BufferExhaustedException e = null;
            for (int i = 0; i < 50 && refusals.get() == 0; i++) {
                try {
                    accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                            maxTimeToBlock, time.milliseconds(), cluster);
                } catch (BufferExhaustedException thrown) {
                    e = thrown;
                    break;
                }
            }
            assertEquals(1, refusals.get(), "the extension acquire was never reached");
            assertNotNull(e, "the append past its deadline must be refused, not recovered");
            assertTrue(e.getMessage().contains("Failed to allocate memory for a record"),
                    "the drop must be reported by throwIfNoMoreRetriesAllowed (not by the "
                            + "blocking new-batch acquire in BufferPool), but was: " + e.getMessage());

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "only the replacement batch is expected");
            assertEquals(1, dq.peekLast().recordCount,
                    "the refused record must not have landed, even though the batch had room for it");
            assertEquals(1.0, (double) exhausted.metricValue(),
                    "the pool refused this append, so the drop is counted against it");
        } finally {
            accum.close();
        }
    }

    /**
     * A single dropped record is counted exactly once even when it first fails the extension attempt
     * (recovered) and then fails the new-batch acquire.
     * Uses a real (non-overridden) pool so the actual tryAllocateChunks and allocateChunks paths run.
     */
    @Test
    public void testBufferExhaustedNotDoubleCountedAcrossExtensionAndNewBatch() throws Exception {
        int chunkSize = 256;
        // Pool holds exactly one chunk: the first record consumes it, leaving the pool empty so both
        // the second record's extension attempt and its new-batch acquire fail.
        ChunkedRecordAccumulator accum = newAccumulator(8192, chunkSize, chunkSize, Compression.NONE);
        try {
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));

            // First record fills the one available chunk (pool now empty), opening the batch.
            accum.append(topic, partition1, 0L, key, new byte[150], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            assertEquals(0.0, (double) exhausted.metricValue());

            // Second record overflows the batch's chunk. The extension attempt (always non-blocking)
            // fails first — pool empty, recovered by closing the batch — then the new-batch acquire
            // blocks up to max.block.ms and also fails since the pool stays empty. A small block time
            // keeps the test fast (nothing frees memory during the wait). Both failed acquires must
            // count as a single dropped record.
            long newBatchBlockMs = 50L;
            assertThrows(BufferExhaustedException.class, () -> accum.append(topic, partition1, 0L, key,
                    new byte[150], Record.EMPTY_HEADERS, null, newBatchBlockMs, time.milliseconds(), cluster));
            assertEquals(1.0, (double) exhausted.metricValue(),
                    "the dropped record must be counted once, not once per failed acquire");
        } finally {
            accum.close();
        }
    }

    /**
     * A non-blocking extension refused because the producer (and so the pool) closed must fail the send with
     * the producer-closed {@link KafkaException}, even once max.block.ms is spent, rather than let the retry
     * bound report it as exhausted memory with {@link BufferExhaustedException}.
     */
    @Test
    public void testClosedPoolDuringExtensionThrowsProducerClosedNotBufferExhausted() throws Exception {
        int chunkSize = 256;
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();
        BufferPool pool = new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                // The producer closes (accumulator, then pool) and max.block.ms runs out during the acquire.
                accumRef.get().close();
                time.sleep(maxBlockTimeMs + 1);
                return super.tryAllocateChunks(totalSize);
            }
        };
        ChunkedRecordAccumulator accum = newAccumulator(8192, Compression.NONE, pool);
        accumRef.set(accum);
        try {
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);

            // The second record overflows the batch's chunk, so it needs an extension, which the closed pool refuses.
            KafkaException e = assertThrows(KafkaException.class, () -> accum.append(topic, partition1, 0L, key,
                    new byte[100], Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster));
            assertFalse(e instanceof BufferExhaustedException);
            assertTrue(e.getMessage().contains("Producer closed"), e.getMessage());
            assertEquals(0.0, (double) exhausted.metricValue());
        } finally {
            accum.close();
        }
    }

    /**
     * Test that chunks are returned to the pool only at batch completion (deallocate), never at close.
     */
    @Test
    public void testBatchCloseDoesNotDeallocateChunksPrematurely() throws Exception {
        int chunkSize = 256;
        long totalMemory = 32L * chunkSize;
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);

        // A small record fits in a single chunk, so exactly one (data-bearing) chunk is reserved.
        byte[] value = new byte[64];
        accum.append(topic, partition1, 0L, key, value, Record.EMPTY_HEADERS, null,
                maxBlockTimeMs, time.milliseconds(), cluster);

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        ProducerBatch batch = dq.peekFirst();
        assertNotNull(batch);
        assertEquals(totalMemory - chunkSize, pool.availableMemory(), "append must reserve exactly one chunk");

        // Matches the call sites in RecordAccumulator.drain and Sender.
        batch.close();
        // close() must not return the chunk to the pool: available memory is unchanged, and the
        // built record set is still readable because its bytes still live in the batch's chunk.
        assertEquals(totalMemory - chunkSize, pool.availableMemory(), "close() must not return chunks to the pool");
        BaseRecords records = batch.records();
        assertTrue(records.sizeInBytes() > 0,
                "batch must produce a non-empty record set after close; chunks were deallocated prematurely");

        int count = 0;
        for (Record r : TestUtils.records(((CompositeMemoryRecords) records).flatten())) {
            count++;
            assertNotNull(r.value());
        }
        assertEquals(1, count, "expected exactly 1 record after close");

        // Completion (deallocate) is what returns the chunk to the pool.
        accum.deallocate(batch);
        assertEquals(totalMemory, pool.availableMemory(), "deallocate must return the chunk to the pool");

        accum.close();
    }

    /**
     * As small records accumulate in a batch, the attached chunks grow with the batch's cumulative
     * projected output (not per-record).
     */
    @Test
    public void testExtensionTracksCumulativeBatchSize() throws Exception {
        int chunkSize = 64;
        int batchSize = 512;
        ChunkedRecordAccumulator accum = newAccumulator(batchSize, chunkSize, 64L * chunkSize, Compression.NONE);

        byte[] smallValue = new byte[24];
        for (int i = 0; i < 6; i++) {
            accum.append(topic, partition1, 0L, key, smallValue, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
        }

        Deque<ProducerBatch> dq = batchesFor(accum, tp1);
        assertEquals(1, dq.size());
        ProducerBatch batch = dq.peekFirst();
        assertNotNull(batch);
        assertEquals(6, batch.recordCount);

        // Finalize the batch: close() writes the record-batch header and builds the record set.
        // Chunk capacity for every record is ensured at append time (the accumulator attaches
        // extension chunks before appending, and an append without capacity would throw), so the
        // chunks already hold the whole batch by the time it is built.
        batch.close();
        BaseRecords records = batch.records();
        int actualSize = records.sizeInBytes();
        // Under NONE compression, estimatedBytesWritten is exact: physical bytes = header + sum
        // of per-record bytes. The chunks attached must cover that, so actualSize must be >
        // chunkSize for a multi-record batch with non-trivial content.
        assertTrue(actualSize > chunkSize,
                "batch should have grown beyond a single chunk; got " + actualSize);

        accum.close();
    }

    @Test
    public void testCumulativeAccountsForBatchHeaderOnce() throws Exception {
        int chunkSize = 256;
        int batchSize = 8192;
        long totalMemory = 64L * chunkSize;
        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, batchSize, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);

        long beforeAlloc = pool.availableMemory();
        // First record establishes the batch. Each subsequent small record contributes its
        // uncompressed bytes to the cumulative target; the batch header is NOT re-counted.
        byte[] smallValue = new byte[8];
        for (int i = 0; i < 4; i++) {
            accum.append(topic, partition1, 0L, key, smallValue, Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
        }

        // Each per-record append adds ~10-30 bytes (key + value + record overhead, V2). Cumulative
        // total for 4 records is well below chunkSize=256, so only 1 chunk should ever be attached.
        // The per-record formula (header counted once per record) would have allocated more.
        long held = beforeAlloc - pool.availableMemory();
        assertEquals(chunkSize, held,
                "cumulative formula should hold exactly one chunk for a small-record batch; "
                        + "header double-counting (per-record formula) would inflate this");

        accum.close();
    }

    /**
     * A batch closed for appends while the extension chunks were acquired off-lock must not be
     * attached to: the chunks go back to the pool and the record goes to a new batch.
     */
    @Test
    public void testBatchClosedForAppendsDuringAllocationIsNotExtended() throws Exception {
        final int chunkSize = 256;
        final AtomicBoolean closeOnce = new AtomicBoolean(true);
        final AtomicReference<Deque<ProducerBatch>> dqRef = new AtomicReference<>();
        // Chunks handed to the extension path, and every chunk handed back to the pool. Tracked by
        // identity so the assertions can name the exact buffers rather than infer from a total.
        final List<ByteBuffer> extensionChunks = new ArrayList<>();
        final Set<ByteBuffer> returnedToPool = Collections.newSetFromMap(new IdentityHashMap<>());

        BufferPool pool = new BufferPool(64L * chunkSize, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> tryAllocateChunks(int totalSize) {
                List<ByteBuffer> chunks = super.tryAllocateChunks(totalSize);
                // The extension acquire is the only non-blocking one (see allocateExtensionChunks).
                if (!chunks.isEmpty())
                    extensionChunks.addAll(chunks);
                Deque<ProducerBatch> dq = dqRef.get();
                // Mock a concurrent appender that found the batch full: RecordAccumulator.tryAppend
                // calls closeForRecordAppends() whenever last.tryAppend returns null.
                if (dq != null && closeOnce.getAndSet(false)) {
                    synchronized (dq) {
                        ProducerBatch last = dq.peekLast();
                        if (last != null)
                            last.closeForRecordAppends();
                    }
                }
                return chunks;
            }

            @Override
            public void deallocate(ByteBuffer buffer, int size) {
                returnedToPool.add(buffer);
                super.deallocate(buffer, size);
            }
        };
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, 8192, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool);
        try {
            // First record opens the batch with a single chunk.
            accum.append(topic, partition1, 0L, key, new byte[32], Record.EMPTY_HEADERS, null,
                    maxBlockTimeMs, time.milliseconds(), cluster);
            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size());
            dqRef.set(dq);

            // Second record needs an extension; the batch is closed for appends mid-window.
            RecordAccumulator.RecordAppendResult result = accum.append(topic, partition1, 0L, key,
                    new byte[300], Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster);

            assertTrue(result.newBatchCreated, "record must land in a new batch, not the closed one");
            assertEquals(2, dq.size(), "closed batch + new batch expected");
            assertNotNull(dq.peekFirst());
            assertTrue(dq.peekFirst().isFull(), "the original batch must still be closed for appends");
            assertEquals(1, dq.peekFirst().recordCount, "no record may have been added to the closed batch");
            assertNotNull(dq.peekLast());
            assertEquals(1, dq.peekLast().recordCount);

            // Every chunk the extension path acquired for the now-closed batch must have gone back to
            // the pool, rather than being attached to it or dropped.
            assertFalse(extensionChunks.isEmpty(), "the extension path should have acquired chunks");
            assertTrue(returnedToPool.containsAll(extensionChunks),
                    "every chunk acquired to extend the closed batch must be returned to the pool");
        } finally {
            accum.close();
        }
    }

    /**
     * When the sticky partition keeps changing between the peek and the check under the deque lock,
     * the append abandons every pass without acquiring anything, so only this bound stops it.
     * The override stands in for the concurrent appender that moves the partition.
     */
    @Test
    public void testPartitionChangeRetriesBoundedByMaxBlockTime() {
        int chunkSize = 256;
        int batchSize = 1024;
        AtomicInteger forcedSwitches = new AtomicInteger();
        BufferPool pool = new BufferPool(16L * chunkSize, chunkSize, metrics, time, "producer-metrics",
                BufferPool.AllocationMode.INCREMENTAL);
        ChunkedRecordAccumulator accum = new ChunkedRecordAccumulator(logContext, batchSize, Compression.NONE,
                /* lingerMs */ 0, /* retryBackoffMs */ 0L, /* retryBackoffMaxMs */ 0L,
                /* deliveryTimeoutMs */ 3200, metrics, "producer-metrics", time,
                /* transactionManager */ null, pool) {
            @Override
            protected boolean partitionChanged(String topic, TopicInfo topicInfo,
                                               BuiltInPartitioner.StickyPartitionInfo partitionInfo,
                                               Deque<ProducerBatch> deque, long nowMs, Cluster cluster) {
                // Capped so a regressed bound fails an assertion rather than spinning forever.
                if (partitionInfo != null && forcedSwitches.get() < 5) {
                    forcedSwitches.incrementAndGet();
                    // A concurrent appender to the sticky partition crossing the switch threshold, so the
                    // check below always sees a partition that moved and the caller always retries.
                    topicInfo.builtInPartitioner.updatePartitionInfo(partitionInfo, batchSize, cluster, true);
                    // Leave no time, so the append gets its first pass and the retry after it gives up.
                    time.sleep(maxBlockTimeMs + 1);
                }
                return super.partitionChanged(topic, topicInfo, partitionInfo, deque, nowMs, cluster);
            }
        };
        try {
            TimeoutException e = assertThrows(TimeoutException.class,
                    () -> accum.append(topic, RecordMetadata.UNKNOWN_PARTITION, 0L, key, new byte[100],
                            Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster));
            // BufferExhaustedException extends TimeoutException, so assertThrows above would accept it too.
            assertEquals(TimeoutException.class, e.getClass(),
                    "the pass that gave up was not denied memory, so it must fail with TimeoutException");
            assertTrue(e.getMessage().contains("kept retrying"),
                    "the failure must be the TimeoutException throwIfNoMoreRetriesAllowed "
                            + "raises when a retry finds the deadline gone, but was: " + e.getMessage());
            assertEquals(1, forcedSwitches.get(),
                    "the partition must be moved exactly once: the first pass must run, and the retry after it "
                            + "must give up on the spent deadline rather than re-read the partition");
        } finally {
            accum.close();
        }
    }

    /**
     * An append that needs no waiting still lands its record, on the first pass,
     * which always runs whatever the time left.
     */
    @Test
    public void testZeroMaxBlockTimeStillAppendsWhenNothingHasToBeWaitedFor() throws Exception {
        int chunkSize = 256;
        ChunkedRecordAccumulator accum = newAccumulator(8192, chunkSize, 16L * chunkSize, Compression.NONE);
        try {
            // First record creates the batch; the acquire has no time to wait, but the memory is there.
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    /* maxTimeToBlock */ 0L, time.milliseconds(), cluster);
            // Second record overflows the batch's chunk, so it needs an extension — also non-blocking, also
            // satisfiable right away.
            accum.append(topic, partition1, 0L, key, new byte[100], Record.EMPTY_HEADERS, null,
                    /* maxTimeToBlock */ 0L, time.milliseconds(), cluster);

            Deque<ProducerBatch> dq = batchesFor(accum, tp1);
            assertEquals(1, dq.size(), "both records belong in the one extended batch");
            assertEquals(2, dq.peekLast().recordCount, "no record may be dropped for lack of time alone");
        } finally {
            accum.close();
        }
    }

    /**
     * An append that gives up still holding the stream it allocated for a new batch refunds it to the pool.
     * The stream is allocated on one pass and carried unattached across a partition switch, so the pass that
     * finds nothing left to spend leaves it for the {@code finally} to return.
     */
    @Test
    public void testGivingUpRefundsAnUnattachedNewBatchStream() {
        int chunkSize = 256;
        long totalMemory = 16L * chunkSize;
        AtomicBoolean streamAllocated = new AtomicBoolean();
        AtomicInteger retries = new AtomicInteger();

        BufferPool pool = new BufferPool(totalMemory, chunkSize, metrics, time, "producer-metrics", BufferPool.AllocationMode.INCREMENTAL) {
            @Override
            public List<ByteBuffer> allocateChunks(int totalSize, long maxTimeToBlockMs) throws InterruptedException {
                List<ByteBuffer> chunks = super.allocateChunks(totalSize, maxTimeToBlockMs);
                // Use up the time on the acquire that succeeded, standing in for a blocking acquire that
                // waited out the whole of max.block.ms before getting its memory.
                if (streamAllocated.compareAndSet(false, true))
                    time.sleep(maxBlockTimeMs + 1);
                return chunks;
            }
        };
        // The cap allows two retries so a regressed bound spins no further than an assertion failure; a
        // correct bound takes the single retry asserted below, holding the stream across it.
        ChunkedRecordAccumulator accum = accumulatorWithPartitionChange(pool, streamAllocated::get, retries,
                /* maxRetries */ 2);
        try {
            TimeoutException e = assertThrows(TimeoutException.class,
                    () -> accum.append(topic, RecordMetadata.UNKNOWN_PARTITION, 0L, key, new byte[100],
                            Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster));
            // BufferExhaustedException extends TimeoutException, so assertThrows above would accept it too.
            assertEquals(TimeoutException.class, e.getClass(),
                    "the pass that gave up was not denied memory, so it must fail with TimeoutException");
            assertEquals(1, retries.get(),
                    "the stream must have been held across the retry that gave up");
            assertEquals(totalMemory, pool.availableMemory(),
                    "the chunks reserved for a batch that was never created must go back to the pool");
        } finally {
            accum.close();
        }
    }

    /**
     * A refusal describes only the pass it happened on. The extension acquire is refused, then the pass after
     * it retries because the sticky partition moved, asking the pool for nothing at all, and it is that pass
     * which runs out of time. The append gives up with a plain timeout and charges the pool no
     * buffer-exhausted drop.
     */
    @Test
    public void testPartitionChangeTimeoutAfterExtensionFail() throws Exception {
        AtomicInteger refusals = new AtomicInteger();
        AtomicInteger retries = new AtomicInteger();
        AtomicReference<ChunkedRecordAccumulator> accumRef = new AtomicReference<>();

        // The refusal leaves time on the clock, so the pass after it runs rather than giving up.
        BufferPool pool = poolRefusingExtensionAfterBatchReplaced(256, accumRef, refusals,
                /* sleepOnRefusalMs */ 0);
        // Exactly one retry, on the pass right after the refusal — and it is that pass which spends the rest of
        // max.block.ms, so the pass after it gives up having asked the pool for nothing.
        ChunkedRecordAccumulator accum = accumulatorWithPartitionChange(pool, () -> {
            if (refusals.get() == 0)
                return false;
            time.sleep(maxBlockTimeMs + 1);
            return true;
        }, retries, /* maxRetries */ 1);
        accumRef.set(accum);
        try {
            KafkaMetric exhausted = metrics.metric(metrics.metricName("buffer-exhausted-total", "producer-metrics"));
            accum.append(topic, RecordMetadata.UNKNOWN_PARTITION, 0L, key, new byte[100], Record.EMPTY_HEADERS,
                    null, maxBlockTimeMs, time.milliseconds(), cluster);

            TimeoutException e = assertThrows(TimeoutException.class,
                    () -> accum.append(topic, RecordMetadata.UNKNOWN_PARTITION, 0L, key, new byte[100],
                            Record.EMPTY_HEADERS, null, maxBlockTimeMs, time.milliseconds(), cluster));

            assertEquals(1, refusals.get(), "the extension acquire must have been refused once");
            assertEquals(1, retries.get(), "the interleaving under test was never reached");
            // BufferExhaustedException extends TimeoutException, so assertThrows above would accept it too.
            assertEquals(TimeoutException.class, e.getClass(),
                    "the pass that gave up was not denied memory, so it must fail with TimeoutException");
            assertTrue(e.getMessage().contains("kept retrying"),
                    "the failure must be the TimeoutException throwIfNoMoreRetriesAllowed "
                            + "raises when a retry finds the deadline gone, but was: " + e.getMessage());
            assertEquals(0.0, (double) exhausted.metricValue(),
                    "the pass that gave up never asked the pool, so no drop may be attributed to it");
        } finally {
            accum.close();
        }
    }
}
