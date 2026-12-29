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
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.internal.AbstractRecordsBuilder;
import org.apache.kafka.common.record.internal.CompressionRatioEstimator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * A {@link ProducerBatch} for the incremental buffer.memory allocation strategy, backed
 * by a {@link CompositeMemoryRecordsBuilder} whose stream is a {@link ChunkedByteBufferOutputStream}.
 * It adds mid-batch chunk extension support ({@link #extensionBytesNeeded} /
 * {@link #addBuffers}) and overrides the pool deallocation hooks so all chunks are returned to
 * the pool rather than a single buffer.
 * <p>
 * This class is not thread safe and external synchronization must be used when modifying it.
 */
public class ChunkedProducerBatch extends ProducerBatch {

    private static final Logger log = LoggerFactory.getLogger(ChunkedProducerBatch.class);

    private final CompositeMemoryRecordsBuilder recordsBuilder;

    public ChunkedProducerBatch(TopicPartition tp, CompositeMemoryRecordsBuilder recordsBuilder, long createdMs) {
        super(tp, recordsBuilder, createdMs);
        this.recordsBuilder = recordsBuilder;
    }

    // Visible for testing
    CompositeMemoryRecordsBuilder recordsBuilder() {
        return recordsBuilder;
    }

    /**
     * Bytes of chunk capacity this batch needs before {@code tryAppend} could accept the given
     * record. Returns 0 when no extension is needed: the batch is at its batch-size limit, or the
     * attached chunk capacity already has room (always the case for an empty uncompressed batch,
     * whose stream is pre-sized for the first record's upper bound). Positive when the record is within
     * the batch-size limit but the attached chunks lack capacity.
     * <p>
     * The need is the batch's projected size after this record minus the capacity of the chunks already attached. The
     * projection ({@link AbstractRecordsBuilder#estimatedBytesWrittenAfter}) is the batch header plus all of its records,
     * this one included: exact when uncompressed, and an estimate scaled by the compression ratio when compressed. It
     * sizes this record by the exact uncompressed size it will be written at as the batch's next record
     * ({@link AbstractRecordsBuilder#nextRecordSizeInBytes}), not by its uncompressed upper bound, which assumes the
     * largest varints for the length and the offset and timestamp deltas. That is also the size {@code hasRoomFor}
     * admits it by, so an uncompressed batch never asks for capacity beyond its write limit.
     */
    int extensionBytesNeeded(long timestamp, byte[] key, byte[] value, Header[] headers) {
        if (!recordsBuilder.hasRoomFor(timestamp, key, value, headers))
            return 0;
        int target = recordsBuilder.estimatedBytesWrittenAfter(timestamp, key, value, headers);
        return Math.max(0, target - recordsBuilder.bufferStream().attachedCapacity());
    }

    /**
     * Appends the record. The accumulator sizes the batch's chunks before this call. A compressed batch's
     * sizing is only an estimate. So its backing {@link ChunkedByteBufferOutputStream} may still grow during
     * the write.
     * <p>
     * The capacity is verified here only for an uncompressed batch's first record, the one append no caller
     * checks: {@code RecordAccumulator.appendNewBatch} appends straight into the new batch. Every later append
     * comes through {@code ChunkedRecordAccumulator.tryAppend}, which has already evaluated
     * {@link #extensionBytesNeeded}.
     * <p>
     * If a compressed batch's growth fell back to the heap, or the bytes written to its stream have reached the
     * batch's write limit (batch.size), the record is still appended but the batch is then closed for record
     * appends. So it is sent early rather than growing further on the heap past buffer.memory or from the pool
     * past batch.size. Only bytes the compressor has already flushed are visible here, so a codec that buffers
     * its input until close can still overshoot batch.size, as it can with a single-buffer batch.
     *
     * @return the record's future, or null if the batch is at its batch-size limit
     * @throws IllegalStateException if the uncompressed stream was not pre-sized to hold the batch's first record
     */
    @Override
    public FutureRecordMetadata tryAppend(long timestamp, byte[] key, byte[] value, Header[] headers, Callback callback, long now) {
        // Only an uncompressed batch's first record is checked. appendNewBatch appends it straight into the new
        // batch, while every later append comes through ChunkedRecordAccumulator.tryAppend, which has already
        // evaluated extensionBytesNeeded. A compressed batch is not checked: its sizing is an estimate, which can
        // also change between sizing and batch creation, and its stream grows as needed.
        if (recordCount == 0 && !isCompressed() && extensionBytesNeeded(timestamp, key, value, headers) != 0)
            throw new IllegalStateException(
                    "Unexpected append to a chunked batch whose chunks lack capacity for the record; " +
                            "the stream should have been pre-sized for the batch's first record");
        FutureRecordMetadata future = super.tryAppend(timestamp, key, value, headers, callback, now);
        ChunkedByteBufferOutputStream stream = recordsBuilder.bufferStream();
        if (future != null && isCompressed()
                && (stream.heapAllocatedChunks() > 0 || stream.position() >= recordsBuilder.writeLimit())) {
            // The builder's fullness checks trust a compression ratio estimate that has proven too low: either
            // the stream grew on the heap mid-record because the pool did not supply enough memory, or the bytes the
            // compressor has written already reach the write limit even though the estimate says the batch has room.
            // Close for appends so later records go to a new batch (which blocks for pool memory) instead of
            // growing this one further, on the heap past buffer.memory or from the pool past batch.size.
            // The caller's append result reads isFull(), now true, so the sender is woken to send it early, and
            // the drain's ProducerBatch.close() then feeds the observed ratio back to the estimator sooner. The
            // compressor flush in closeForRecordAppends may grow the stream once more, which is bounded since
            // nothing is appended after it. Closing is idempotent, and matches how the extension path closes a
            // batch on pool exhaustion.
            if (log.isDebugEnabled()) {
                log.debug("Closing batch for {} to record appends so it is sent early: {}. recordCount={}, "
                        + "position={}, writeLimit={}, attachedCapacity={}, estimatedSizeInBytes={}, compressionRatioEstimate={}",
                        topicPartition, stream.heapAllocatedChunks() > 0
                                ? "the buffer pool did not supply enough memory and the batch's stream fell back to "
                                        + stream.heapAllocatedChunks() + " heap-allocated chunk(s) beyond buffer.memory"
                                : "the bytes written to the batch's stream reached its write limit",
                        recordCount, stream.position(), recordsBuilder.writeLimit(), stream.attachedCapacity(),
                        recordsBuilder.estimatedSizeInBytes(),
                        CompressionRatioEstimator.estimation(topicPartition.topic(), recordsBuilder.compression().type()));
            }
            closeForRecordAppends();
        }
        return future;
    }

    /**
     * Attach pre-allocated chunks to this batch's stream so the next {@code tryAppend} can
     * spill into them. Ownership of the chunks transfers to the stream.
     * <p>
     * The accumulator calls this only while {@link #extensionBytesNeeded} is positive, under the same
     * deque lock, so the chunks are still needed when attached. Any never written to are returned to
     * the pool when the batch closes for appends.
     */
    void addBuffers(List<ByteBuffer> chunks) {
        recordsBuilder.bufferStream().addBuffers(chunks);
    }

    @Override
    protected void deallocateBuffer(BufferPool pool) {
        recordsBuilder.bufferStream().deallocate(pool);
    }

    /**
     * Credit the pool back for a batch that is unexpectedly still inflight (KAFKA-19012). With
     * scatter-gather send (KAFKA-20580) the inflight bytes now live in the chunks themselves — not
     * in a detached flattened copy — so the network layer may still be reading them and the chunks
     * must not be returned to the pool here. Instead, like the single-buffer batch, donate fresh
     * same-sized buffers so pool accounting is restored; the live chunks become garbage once the
     * network layer releases them. Only the chunks taken from the pool are replaced: a chunk the
     * stream allocated on the heap was never counted against the pool.
     */
    @Override
    protected void deallocateInflightBuffer(BufferPool pool) {
        ChunkedByteBufferOutputStream stream = recordsBuilder.bufferStream();
        for (int i = 0; i < stream.poolAllocatedChunkCount(); i++) {
            pool.deallocate(ByteBuffer.allocate(stream.initialCapacity()));
        }
    }

}
