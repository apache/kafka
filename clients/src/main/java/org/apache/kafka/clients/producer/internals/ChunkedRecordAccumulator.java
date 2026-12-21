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

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.AbstractRecords;
import org.apache.kafka.common.record.internal.CompressionRatioEstimator;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.DefaultRecord;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * A {@link RecordAccumulator} variant that backs each batch with fixed-size chunks drawn from a
 * {@link BufferPool}, attaching more chunks on demand as records are appended instead of
 * reserving {@code batch.size} per batch up front. Buffered memory therefore scales with the data
 * actually written rather than with {@code active_partition_count × batch.size}.
 * <p>
 * See {@link #append} and {@link #tryAppend} for how batches are created and grown.
 */
public class ChunkedRecordAccumulator extends RecordAccumulator {

    /**
     * Fixed size of every chunk, independent of {@code batch.size}. The incremental strategy is
     * only used when {@code batch.size >= CHUNK_SIZE} and {@code buffer.memory >= CHUNK_SIZE} (see
     * {@code KafkaProducer}); below either, the producer uses the full strategy instead, or rejects the
     * configuration if {@code batch.size > buffer.memory}.
     */
    public static final int CHUNK_SIZE = 16 * 1024;

    private final BufferPool chunkedFree;

    public ChunkedRecordAccumulator(LogContext logContext,
                                    int batchSize,
                                    Compression compression,
                                    int lingerMs,
                                    long retryBackoffMs,
                                    long retryBackoffMaxMs,
                                    int deliveryTimeoutMs,
                                    PartitionerConfig partitionerConfig,
                                    Metrics metrics,
                                    String metricGrpName,
                                    Time time,
                                    TransactionManager transactionManager,
                                    BufferPool bufferPool) {
        super(logContext, batchSize, compression, lingerMs, retryBackoffMs, retryBackoffMaxMs,
                deliveryTimeoutMs, partitionerConfig, metrics, metricGrpName, time, transactionManager, bufferPool);
        if (bufferPool.allocationMode() != BufferPool.AllocationMode.INCREMENTAL)
            throw new IllegalArgumentException("bufferPool must serve "
                    + BufferPool.AllocationMode.INCREMENTAL + " allocation, but serves "
                    + bufferPool.allocationMode());
        this.chunkedFree = bufferPool;
    }

    public ChunkedRecordAccumulator(LogContext logContext,
                                    int batchSize,
                                    Compression compression,
                                    int lingerMs,
                                    long retryBackoffMs,
                                    long retryBackoffMaxMs,
                                    int deliveryTimeoutMs,
                                    Metrics metrics,
                                    String metricGrpName,
                                    Time time,
                                    TransactionManager transactionManager,
                                    BufferPool bufferPool) {
        this(logContext, batchSize, compression, lingerMs, retryBackoffMs, retryBackoffMaxMs,
                deliveryTimeoutMs, new PartitionerConfig(), metrics, metricGrpName, time, transactionManager,
                bufferPool);
    }

    @Override
    public RecordAppendResult append(String topic,
                                     int partition,
                                     long timestamp,
                                     byte[] key,
                                     byte[] value,
                                     Header[] headers,
                                     AppendCallbacks callbacks,
                                     long maxTimeToBlock,
                                     long nowMs,
                                     Cluster cluster) throws InterruptedException {
        TopicInfo topicInfo = topicInfoFor(topic);

        appendsInProgress.incrementAndGet();
        // The buffer stream allocated to back a new batch (sized for its first record), paired
        // with the batch's write limit. Set and cleared together across retries; null when none is held.
        NewBatchBuffer newBatch = null;
        List<ByteBuffer> extensionChunks = List.of();

        // This append's share of max.block.ms, as an absolute deadline. Blocking allocations bound themselves against it.
        // Retries that never block are bounded by it through throwIfNoMoreRetriesAllowed: they are allowed while
        // time is left. All retries bounded consistently (retry failed extension, retry on partition change).
        long deadlineMs = appendDeadlineMs(nowMs, maxTimeToBlock);

        // The first pass is always allowed; the deadline is enforced on every retry after it.
        boolean firstPass = true;

        // Whether the non-blocking extension was denied memory on the pass that just ended (only
        // memory exhaustion case a pass can survive because it's non-blocking, all others throw).
        // Cleared once the next pass has read it, so it can only ever describe the pass immediately before.
        boolean nonBlockingMemoryAllocationDenied = false;

        if (headers == null) headers = Record.EMPTY_HEADERS;
        try {
            while (true) {
                throwIfNoMoreRetriesAllowed(firstPass, deadlineMs, nonBlockingMemoryAllocationDenied, topic);
                firstPass = false;
                nonBlockingMemoryAllocationDenied = false;
                final BuiltInPartitioner.StickyPartitionInfo partitionInfo;
                final int effectivePartition;
                if (partition == RecordMetadata.UNKNOWN_PARTITION) {
                    partitionInfo = topicInfo.builtInPartitioner.peekCurrentPartitionInfo(cluster);
                    effectivePartition = partitionInfo.partition();
                } else {
                    partitionInfo = null;
                    effectivePartition = partition;
                }
                setPartition(callbacks, effectivePartition);
                TopicPartition tp = new TopicPartition(topic, effectivePartition);
                Deque<ProducerBatch> dq = topicInfo.batches.computeIfAbsent(tp, k -> new ArrayDeque<>());
                RecordAppendResult appendResult;
                // The batch the extension gap was sized against, non-null exactly when the result is
                // needsBufferExtension. The acquire below runs off the deque lock, so this is used
                // to check if that batch is still the open one once the acquire fails, so it can be closed.
                ProducerBatch batchToExtend = null;
                synchronized (dq) {
                    if (partitionChanged(topic, topicInfo, partitionInfo, dq, nowMs, cluster))
                        continue;

                    // The tryAppend checks the open batch (dq.peekLast()) for chunk capacity:
                    // a needsBufferExtension result means it is within its batch-size limit
                    // but its chunks lack capacity for this record, so it will allocate the gap
                    // outside the deque lock. A needsNewBatch result means there is no open batch
                    // (full or absent), so it will fall through to the first-record (new batch) path.
                    appendResult = tryAppend(timestamp, key, value, headers, callbacks, dq, nowMs);
                    if (appendResult.appended())
                        return updatePartitionInfoOnAppend(appendResult, topicInfo, partitionInfo, dq, cluster);
                    if (appendResult.needsBufferExtension())
                        batchToExtend = dq.peekLast();
                }

                if (appendResult.needsBufferExtension()) {
                    extensionChunks = allocateExtensionChunks(appendResult.extensionBytesNeeded(), batchToExtend, dq,
                            topic, effectivePartition);
                    if (extensionChunks.isEmpty()) {
                        // Pool exhausted. Retry, bounded by the deadline.
                        nonBlockingMemoryAllocationDenied = true;
                        continue;
                    }
                    nowMs = time.milliseconds();
                } else if (appendResult.needsNewBatch() && newBatch == null) {
                    // The open batch is done (e.g., full, closed) so start a new one, with chunks for this first
                    // record only (not a whole batch.size).
                    int estimatedSingleRecordBatchSize = estimateSingleRecordBatchSize(topic, key, value, headers);
                    int newBatchAllocationSize = newBatchAllocationSize(estimatedSingleRecordBatchSize);
                    long remainingTimeToBlock = remainingTimeToBlockMs(deadlineMs);
                    log.trace("Allocating {} byte chunked buffer ({} byte chunks, first record size {} bytes) for topic {} partition {} with remaining timeout {}ms",
                            newBatchAllocationSize, chunkedFree.poolableSize(), estimatedSingleRecordBatchSize, topic, effectivePartition, remainingTimeToBlock);
                    List<ByteBuffer> initialChunks;
                    try {
                        initialChunks = chunkedFree.allocateChunks(newBatchAllocationSize, remainingTimeToBlock);
                    } finally {
                        nowMs = time.milliseconds();
                    }
                    newBatch = new NewBatchBuffer(new ChunkedByteBufferOutputStream(initialChunks,
                            chunkedFree, compression.type() != CompressionType.NONE),
                            Math.max(batchSize, estimatedSingleRecordBatchSize));
                }

                synchronized (dq) {
                    if (partitionChanged(topic, topicInfo, partitionInfo, dq, nowMs, cluster)) {
                        // The partition switched while we allocated extension chunks off-lock. They
                        // were sized against the previous partition's open batch, so they must not be
                        // attached to a different partition's open batch — refund them and let the next
                        // iteration re-check the new partition from scratch.
                        deallocateExtensionChunks(extensionChunks);
                        extensionChunks = List.of();
                        continue;
                    }
                    if (!extensionChunks.isEmpty()) {
                        ProducerBatch last = dq.peekLast();
                        // The batch may have changed while tryAllocateChunks was off-lock: drained and
                        // replaced, closed for appends, filled to its limit, or already grown by a
                        // concurrent appender. extensionBytesNeeded is 0 whenever attaching would be
                        // wrong, so it serves as both tests at once: the batch still needs chunks for
                        // this record, and it is still open (attaching to a stream closed for appends
                        // would throw). The instanceof covers the one case it cannot: a replacement
                        // that is a plain ProducerBatch (a split batch), which takes no chunks at all.
                        if (last instanceof ChunkedProducerBatch
                                && ((ChunkedProducerBatch) last).extensionBytesNeeded(timestamp, key, value, headers) > 0) {
                            ((ChunkedProducerBatch) last).addBuffers(extensionChunks);
                            extensionChunks = List.of();
                            RecordAppendResult retryResult = tryAppend(timestamp, key, value, headers, callbacks, dq, nowMs);
                            if (retryResult.appended())
                                return updatePartitionInfoOnAppend(retryResult, topicInfo, partitionInfo, dq, cluster);
                            // Still not appended: concurrent appenders filled the batch,
                            // so the extension we attached is no longer enough.
                            // Loop so the next iteration routes the record
                            // right: needsBufferExtension with a fresh gap, or needsNewBatch
                            continue;
                        }
                        // The batch no longer needs these chunks, or cannot take them. Return them to the pool.
                        deallocateExtensionChunks(extensionChunks);
                        extensionChunks = List.of();
                        continue;
                    }

                    // needsNewBatch path: extensionChunks is empty here, which implies needsNewBatch,
                    // so bufferStream was allocated (this iteration or carried from a prior one).
                    if (newBatch == null)
                        throw new IllegalStateException("needsNewBatch path reached without an allocated buffer stream");
                    final NewBatchBuffer pendingNewBatch = newBatch;
                    appendResult = appendNewBatch(tp, dq, timestamp, key, value, headers, callbacks,
                            () -> chunkedRecordsBuilder(pendingNewBatch.stream, pendingNewBatch.writeLimit), nowMs);
                    if (appendResult.needsNewBatch())
                        throw new IllegalStateException("appendNewBatch must not return a needsNewBatch result");
                    if (appendResult.needsBufferExtension()) {
                        // A concurrent appender created an open batch we should extend rather
                        // than start a new one (detected by appendNewBatch's in-lock tryAppend).
                        // Our bufferStream was sized for a fresh batch — release it and loop so
                        // the extension path allocates exactly the gap-sized chunks.
                        newBatch.stream.deallocate();
                        newBatch = null;
                        continue;
                    }
                    if (appendResult.newBatchCreated)
                        newBatch = null;
                    return updatePartitionInfoOnAppend(appendResult, topicInfo, partitionInfo, dq, cluster);
                }
            }
        } finally {
            if (newBatch != null)
                newBatch.stream.deallocate();
            deallocateExtensionChunks(extensionChunks);
            appendsInProgress.decrementAndGet();
        }
    }

    /**
     * Estimated size in bytes of a new batch holding only the given record. For uncompressed batch, this is a
     * true upper bound. For compressed batch, this is an estimate based on the observed compression ratio, and
     * if the estimate is too low, the underlying buffer will grow automatically.
     */
    private int estimateSingleRecordBatchSize(String topic, byte[] key, byte[] value, Header[] headers) {
        int batchHeaderSize = AbstractRecords.recordBatchHeaderSizeInBytes(RecordBatch.CURRENT_MAGIC_VALUE, compression.type());
        int recordUpperBound = DefaultRecord.recordSizeUpperBound(Utils.wrapNullable(key), Utils.wrapNullable(value), headers);
        if (compression.type() == CompressionType.NONE)
            return batchHeaderSize + recordUpperBound;
        return MemoryRecordsBuilder.estimatedCompressedSizeInBytes(batchHeaderSize, recordUpperBound,
                CompressionRatioEstimator.estimation(topic, compression.type()));
    }

    /**
     * Bytes of chunks to allocate for a new batch, given the estimated size of a batch holding only its first record
     * (see {@link #estimateSingleRecordBatchSize}).
     * <p>
     * Uncompressed, this is that size, an upper bound on the bytes written. It is used as is: an uncompressed
     * batch's stream can't grow (see {@link NewBatchBuffer}), so its chunks must hold the whole record.
     * <p>
     * Compressed, it is that size capped at the most {@link BufferPool#allocateChunks} can grant: the pool's total
     * memory rounded down to whole chunks. The size scales the record's uncompressed upper bound by the compression
     * ratio estimate plus a 5% margin. When the estimate is near or above 1.0 (its starting value, or for data that
     * doesn't compress), the size can therefore exceed that bound, which is all
     * {@code KafkaProducer.ensureValidRecordSize} checked against {@code buffer.memory}, and the pool would reject a
     * record that passed that check. The cap is safe because a compressed batch's stream grows if the compressor writes
     * more than its chunks hold.
     *
     * @param estimatedSingleRecordBatchSize the estimated size of a batch holding only the first record
     */
    private int newBatchAllocationSize(int estimatedSingleRecordBatchSize) {
        if (compression.type() == CompressionType.NONE)
            return estimatedSingleRecordBatchSize;
        return (int) Math.min(estimatedSingleRecordBatchSize, chunkedFree.chunkAlignedTotalMemory());
    }

    /**
     * Mid-batch extension: allocates the chunks the open batch needs for this record, without blocking.
     * If the pool cannot supply them, {@code batchToExtend} is closed for appends so the record retries
     * on a new batch. The acquire runs off the deque lock, so the batch is closed only if it is still the
     * open one.
     *
     * @param batchToExtend the batch the gap was sized against; must not be null
     * @return the chunks, or an empty list if the pool could not supply them
     */
    private List<ByteBuffer> allocateExtensionChunks(int extensionBytesNeeded, ProducerBatch batchToExtend,
                                                     Deque<ProducerBatch> dq, String topic, int partition) {
        List<ByteBuffer> chunks = chunkedFree.tryAllocateChunks(extensionBytesNeeded);
        if (!chunks.isEmpty())
            return chunks;
        closeBatchToExtendIfStillOpen(batchToExtend, dq, topic, partition);
        return List.of();
    }

    /**
     * Close {@code batchToExtend} for appends if it is still the open batch, after its extension was denied.
     */
    private void closeBatchToExtendIfStillOpen(ProducerBatch batchToExtend, Deque<ProducerBatch> dq,
                                               String topic, int partition) {
        synchronized (dq) {
            if (dq.peekLast() == batchToExtend) {
                log.trace("Pool exhausted while extending batch for topic {} partition {}; closing existing batch",
                        topic, partition);
                // No need to check whether it is still open: closeForRecordAppends is idempotent.
                batchToExtend.closeForRecordAppends();
            } else {
                log.trace("Pool exhausted while extending batch for topic {} partition {}; the batch it "
                        + "was sized against is no longer the open one, so closing nothing and retrying",
                        topic, partition);
            }
        }
    }

    /**
     * Return any held extension chunks to the pool. No-op when none are held.
     */
    private void deallocateExtensionChunks(List<ByteBuffer> extensionChunks) {
        for (ByteBuffer chunk : extensionChunks)
            chunkedFree.deallocate(chunk);
    }

    /**
     * Try to append to a ProducerBatch, with mid-batch chunk extension support.
     * <p>
     * If the open batch is within its batch-size limit but its chunked stream lacks chunk
     * capacity, returns {@link RecordAppendResult#needsExtension(int)} without
     * attempting the append; the caller allocates chunks outside the deque lock, attaches
     * them, and retries. Otherwise defers to the parent, which appends or returns
     * {@link RecordAppendResult#NEEDS_NEW_BATCH}. An extension that can never fit in the pool closes the open
     * batch instead, so the parent returns {@link RecordAppendResult#NEEDS_NEW_BATCH}.
     *
     * @return a {@link RecordAppendResult#needsExtension(int) needsBufferExtension} result when the open batch is
     * within its batch-size limit but its chunks lack capacity (the append is not attempted); otherwise the
     * parent implementation's outcome: an {@code appended} result ({@link RecordAppendResult#appended()}) or
     * {@link RecordAppendResult#NEEDS_NEW_BATCH}.
     */
    @Override
    protected RecordAppendResult tryAppend(long timestamp, byte[] key, byte[] value, Header[] headers,
                                           Callback callback, Deque<ProducerBatch> deque, long nowMs) {
        if (closed)
            throw new KafkaException("Producer closed while send in progress");
        ProducerBatch last = deque.peekLast();
        // Split batches in an incremental deque are plain ProducerBatch (heap-backed, grow-on-demand)
        // and never need chunk extension, so the check only applies to chunked batches.
        if (last instanceof ChunkedProducerBatch) {
            int extensionBytes = ((ChunkedProducerBatch) last).extensionBytesNeeded(timestamp, key, value, headers);
            if (extensionBytes > 0) {
                // The pool can never grant more than its total memory in whole chunks, and a record can need more when
                // batch.size is close to buffer.memory: hasRoomFor admits it by its uncompressed size, but a compressed
                // batch's extension scales it by the compression ratio estimate plus a 5% margin, which is larger when
                // the estimate is near or above 1.0. Treat the batch as full instead: close it, so the parent returns
                // NEEDS_NEW_BATCH and the record starts a new batch, where it is sized on its own.
                int chunkSize = chunkedFree.poolableSize();
                long chunkAlignedSize = (long) BufferPool.numWholeChunks(extensionBytes, chunkSize) * chunkSize;
                if (chunkAlignedSize <= chunkedFree.totalMemory())
                    return RecordAppendResult.needsExtension(extensionBytes);
                log.trace("Extension of {} bytes exceeds the pool's {} bytes for {}; closing the open batch",
                        extensionBytes, chunkedFree.totalMemory(), last.topicPartition);
                last.closeForRecordAppends();
            }
        }
        return super.tryAppend(timestamp, key, value, headers, callback, deque, nowMs);
    }

    @Override
    protected ProducerBatch createProducerBatch(TopicPartition tp, MemoryRecordsBuilder recordsBuilder, long nowMs) {
        return new ChunkedProducerBatch(tp, recordsBuilder, nowMs);
    }

    /**
     * Build a {@link MemoryRecordsBuilder} backed by the chunked stream.
     *
     * @param bufferStream the chunked stream backing the batch
     * @param writeLimit   the builder's write limit, used by {@code hasRoomFor}/{@code isFull}
     */
    private MemoryRecordsBuilder chunkedRecordsBuilder(ChunkedByteBufferOutputStream bufferStream, int writeLimit) {
        return new MemoryRecordsBuilder(bufferStream, RecordBatch.CURRENT_MAGIC_VALUE, compression,
                TimestampType.CREATE_TIME, 0L, RecordBatch.NO_TIMESTAMP, RecordBatch.NO_PRODUCER_ID,
                RecordBatch.NO_PRODUCER_EPOCH, RecordBatch.NO_SEQUENCE, false, false,
                RecordBatch.NO_PARTITION_LEADER_EPOCH, writeLimit);
    }

    /**
     * A buffer stream allocated to back a new batch, with chunks sized for the batch's first record (see
     * {@link #newBatchAllocationSize}), paired with the batch's write limit. The two are always set and cleared
     * together in {@link #append}, including across retries.
     * <p>
     * The stream is growable only for a compressed batch, whose chunk sizing is a ratio-based estimate the
     * compressor may overshoot. An uncompressed batch's sizing (the first record's upper bound, then
     * {@link ChunkedProducerBatch#extensionBytesNeeded}) always covers the bytes written, so its stream is
     * non-growable: running past its chunks is a sizing bug and throws instead of silently allocating on the heap.
     */
    private static final class NewBatchBuffer {
        final ChunkedByteBufferOutputStream stream;
        // The write limit of the batch the stream will back: batch.size, or the size of a batch holding only its
        // first record if that is larger.
        final int writeLimit;

        NewBatchBuffer(ChunkedByteBufferOutputStream stream, int writeLimit) {
            this.stream = stream;
            this.writeLimit = writeLimit;
        }
    }
}
