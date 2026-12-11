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
package org.apache.kafka.streams.state.internals;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.StateStoreContext;
import org.apache.kafka.streams.processor.internals.ProcessorContextUtils;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.internals.metrics.RocksDBMetricsRecorder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A {@link Segments} implementation which uses a single underlying RocksDB instance.
 * Regular segments with {@code segmentId >= 0} expire according to the specified
 * retention period. "Reserved" segments with {@code segmentId < 0} do not expire
 * and are completely separate from regular segments in that methods such as
 * {@link #segmentForTimestamp(long)}, {@link #getOrCreateSegment(long, StateStoreContext)},
 * {@link #getOrCreateSegmentIfLive(long, StateStoreContext, long)},
 * {@link #segments(long, long, boolean)}, and {@link #allSegments(boolean)}
 * only return regular segments and not reserved segments. The methods {@link #commit(Map)}
 * and {@link #close()} flush and close both regular and reserved segments, due to
 * the fact that both types of segments share the same physical RocksDB instance.
 * To create a reserved segment, use {@link #createReservedSegment(long, String)} instead.
 */
public class LogicalKeyValueSegments extends AbstractSegments<LogicalKeyValueSegment> {

    private final RocksDBMetricsRecorder metricsRecorder;
    private final RocksDBStore physicalStore;

    // reserved segments do not expire, and are tracked here separately from regular segments
    private final Map<Long, LogicalKeyValueSegment> reservedSegments = new HashMap<>();

    LogicalKeyValueSegments(final String name,
                            final String parentDir,
                            final long retentionPeriod,
                            final long segmentInterval,
                            final RocksDBMetricsRecorder metricsRecorder) {
        super(name, retentionPeriod, segmentInterval);
        this.metricsRecorder = metricsRecorder;
        this.physicalStore = new RocksDBStore(name, parentDir, metricsRecorder, false);
    }

    RocksDBStore physicalStore() {
        return physicalStore;
    }

    @Override
    protected LogicalKeyValueSegment createSegment(final long segmentId, final String segmentName) {
        if (segmentId < 0) {
            throw new IllegalArgumentException(
                "Negative segment IDs are reserved for reserved segments, "
                    + "and should be created through createReservedSegment() instead");
        }
        return new LogicalKeyValueSegment(segmentId, segmentName, physicalStore);
    }

    @Override
    protected void openSegmentDB(final LogicalKeyValueSegment segment, final StateStoreContext context) {
        // no-op -- a logical segment is just a view on an underlying physical store
    }

    LogicalKeyValueSegment createReservedSegment(final long segmentId,
                                                 final String segmentName) {
        if (segmentId >= 0) {
            throw new IllegalArgumentException("segmentId for a reserved segment must be negative");
        }

        final LogicalKeyValueSegment newSegment = new LogicalKeyValueSegment(segmentId, segmentName, physicalStore);

        if (reservedSegments.put(segmentId, newSegment) != null) {
            throw new IllegalStateException("LogicalKeyValueSegment already exists.");
        }

        return newSegment;
    }

    // VisibleForTesting
    LogicalKeyValueSegment getReservedSegment() {
        return reservedSegments.get(-1L);
    }

    @Override
    public void openExisting(final StateStoreContext context, final long streamTime) {
        metricsRecorder.init(ProcessorContextUtils.metricsImpl(context), context.taskId());
        physicalStore.setTaskId(context.taskId());
        physicalStore.openDB(context.appConfigs(), context.stateDir());
        position.merge(physicalStore.getPosition());

        for (final long segmentId : existingSegmentIds()) {
            getOrCreateSegment(segmentId, context);
        }

        cleanupExpiredSegments(streamTime);
    }

    private List<Long> existingSegmentIds() {
        final List<Long> existingIds = new ArrayList<>();
        final Set<KeyValueIterator<Bytes, byte[]>> openIterators = new HashSet<>();
        long nextSegmentId = 0L;

        while (true) {
            final Bytes from = LogicalKeyValueSegment.segmentPrefix(nextSegmentId);

            try (final KeyValueIterator<Bytes, byte[]> iterator = physicalStore.range(from, null, openIterators)) {
                if (!iterator.hasNext()) {
                    break;
                }

                final long segmentId = LogicalKeyValueSegment.extractSegmentId(iterator.next().key.get());
                if (segmentId < 0) {
                    break;
                }

                existingIds.add(segmentId);
                if (segmentId == Long.MAX_VALUE) {
                    break;
                }

                nextSegmentId = segmentId + 1;
            }
        }
        return existingIds;
    }

    @Override
    public void cleanupExpiredSegments(final long streamTime) {
        super.cleanupExpiredSegments(streamTime);
    }

    @Override
    public void commit(final Map<TopicPartition, Long> changelogOffsets) {
        physicalStore.commit(changelogOffsets);
    }

    @SuppressWarnings("deprecation")
    @Deprecated
    @Override
    public boolean managesOffsets() {
        return physicalStore.managesOffsets();
    }

    @Override
    public Long committedOffset(final TopicPartition partition) {
        return physicalStore.committedOffset(partition);
    }

    @Override
    public void close() {
        // close the logical segments first to close any open iterators
        super.close();

        // same for reserved segments
        for (final LogicalKeyValueSegment segment : reservedSegments.values()) {
            segment.close();
        }
        reservedSegments.clear();

        physicalStore.close();
    }

    @Override
    public String segmentName(final long segmentId) {
        if (segmentId < 0) {
            throw new IllegalArgumentException(
                "Negative segment IDs are reserved for reserved segments, "
                    + "which have custom names that should not be accessed from this method");
        }

        return super.segmentName(segmentId);
    }
}
