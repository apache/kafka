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
package org.apache.kafka.coordinator.common.runtime;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.timeline.SnapshotRegistry;
import org.apache.kafka.timeline.TimelineHashMap;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SnapshottableCoordinatorTest {

    @Test
    public void testUpdateLastWrittenOffset() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        assertTrue(coordinator.snapshotRegistry().hasSnapshot(0L));
        coordinator.updateLastWrittenOffset(100L);
        assertEquals(100L, coordinator.lastWrittenOffset());
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(100L));
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(0L));
    }

    @Test
    public void testUpdateLastWrittenOffsetFailed() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        assertEquals(0L, coordinator.lastWrittenOffset());
        assertThrows(IllegalStateException.class, () -> coordinator.updateLastWrittenOffset(0L));
        assertEquals(0L, coordinator.lastWrittenOffset());
    }

    @Test
    public void testRevertWrittenOffset() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        coordinator.updateLastWrittenOffset(100L);
        coordinator.updateLastWrittenOffset(200L);
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(0L));
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(100L));
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(200L));

        coordinator.revertLastWrittenOffset(100L);
        assertEquals(100L, coordinator.lastWrittenOffset());
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(100L));
        assertFalse(coordinator.snapshotRegistry().hasSnapshot(200L));
    }

    @Test
    public void testRevertLastWrittenOffsetFailed() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        assertEquals(0, coordinator.lastWrittenOffset());
        assertThrows(IllegalStateException.class, () -> coordinator.revertLastWrittenOffset(1L));
        assertEquals(0, coordinator.lastWrittenOffset());
    }

    @Test
    public void testUpdateLastCommittedOffset() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        coordinator.updateLastWrittenOffset(100L);
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(0L));
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(100L));

        coordinator.updateLastCommittedOffset(100L);
        assertEquals(100L, coordinator.lastCommittedOffset());
        assertFalse(coordinator.snapshotRegistry().hasSnapshot(0L));
        assertTrue(coordinator.snapshotRegistry().hasSnapshot(100L));
    }

    @Test
    public void testUpdateLastCommittedOffsetFailed() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );

        coordinator.updateLastWrittenOffset(100L);
        coordinator.updateLastCommittedOffset(100L);
        assertEquals(100L, coordinator.lastCommittedOffset());
        assertThrows(IllegalStateException.class, () -> coordinator.updateLastCommittedOffset(99L));
        assertEquals(100L, coordinator.lastCommittedOffset());
        assertThrows(IllegalStateException.class, () -> coordinator.updateLastCommittedOffset(101L));
    }

    private static SnapshottableCoordinator<MockCoordinatorShard, String> newCoordinator() {
        LogContext logContext = new LogContext();
        SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        return new SnapshottableCoordinator<>(
            logContext,
            snapshotRegistry,
            new MockCoordinatorShard(snapshotRegistry, new MockCoordinatorTimer<>(new MockTime())),
            new TopicPartition("test-topic", 0)
        );
    }

    private static void apply(SnapshottableCoordinator<MockCoordinatorShard, String> coordinator, long offset, String record) {
        coordinator.replay(offset, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, record);
    }

    private static List<MockCoordinatorShard.RecordAndMetadata> records(String... records) {
        List<MockCoordinatorShard.RecordAndMetadata> result = new ArrayList<>();
        for (int i = 0; i < records.length; i++) {
            result.add(new MockCoordinatorShard.RecordAndMetadata(i, records[i]));
        }
        return result;
    }

    @Test
    public void testSavepointOfWriteWithoutPendingBatchIsTheSnapshotAtTheLastWrittenOffset() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();

        // Without a pending batch, the savepoint is the snapshot at the last written offset.
        coordinator.beginWrite(0L);
        assertEquals(List.of(0L), coordinator.snapshotRegistry().epochsList());

        // The record of the operation opens a batch, which starts at the savepoint, so it is kept.
        apply(coordinator, 0L, "record0");
        coordinator.endWrite(0L, 1L);
        assertEquals(List.of(0L), coordinator.snapshotRegistry().epochsList());

        // A failure of the batch reverts the change.
        coordinator.revertLastWrittenOffset(0L);
        assertEquals(List.of(), coordinator.coordinator().fullRecords());
    }

    @Test
    public void testEndWriteMergesTheSavepointIntoThePendingBatch() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();

        // record0 is pending in the batch starting at offset 0. The next write operation gets a
        // savepoint at the next offset of the batch.
        apply(coordinator, 0L, "record0");
        coordinator.beginWrite(1L);
        assertEquals(List.of(0L, 1L), coordinator.snapshotRegistry().epochsList());
        apply(coordinator, 1L, "record1");

        // The change of the operation now belongs to the pending batch.
        coordinator.endWrite(1L, 2L);
        assertEquals(List.of(0L), coordinator.snapshotRegistry().epochsList());
        assertEquals(records("record0", "record1"), coordinator.coordinator().fullRecords());

        // A failure of the batch reverts both changes.
        coordinator.revertLastWrittenOffset(0L);
        assertEquals(List.of(), coordinator.coordinator().fullRecords());
    }

    @Test
    public void testSavepointBecomesTheEndOfThePendingBatchWhenItIsWrittenFirst() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();
        TimelineHashMap<String, String> map = new TimelineHashMap<>(coordinator.snapshotRegistry(), 0);
        // record0 is pending in the batch starting at offset 0.
        apply(coordinator, 0L, "record0");

        // A write operation changes the state machine directly.
        coordinator.beginWrite(1L);
        map.put("key", "value");

        // The pending batch is written before the records of the operation are appended. Its end
        // is the savepoint, so the state as of its end does not have the change.
        coordinator.updateLastWrittenOffset(1L);
        assertEquals(List.of(0L, 1L), coordinator.snapshotRegistry().epochsList());
        assertNull(map.get("key", 1L));

        // The records of the operation are appended to a new batch, which starts at the savepoint.
        apply(coordinator, 1L, "record1");
        coordinator.endWrite(1L, 2L);
        assertEquals(List.of(0L, 1L), coordinator.snapshotRegistry().epochsList());

        // A failure of the new batch reverts the change too.
        coordinator.revertLastWrittenOffset(1L);
        assertNull(map.get("key"));
        assertEquals(records("record0"), coordinator.coordinator().fullRecords());
    }

    @Test
    public void testSavepointWithinAWrittenBatchIsDeletedOnceCommitted() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();

        // record0 is pending in the batch starting at offset 0.
        apply(coordinator, 0L, "record0");
        coordinator.beginWrite(1L);
        apply(coordinator, 1L, "record1");

        // The pending batch is written after the record of the operation is appended. The
        // savepoint is kept within the written batch.
        coordinator.updateLastWrittenOffset(2L);
        coordinator.endWrite(1L, 2L);
        assertEquals(List.of(0L, 1L, 2L), coordinator.snapshotRegistry().epochsList());
        assertEquals(records("record0", "record1"), coordinator.coordinator().fullRecords(2L));

        // It is deleted once the batch is committed.
        coordinator.updateLastCommittedOffset(2L);
        assertEquals(List.of(2L), coordinator.snapshotRegistry().epochsList());
    }

    @Test
    public void testSavepointOfWriteWithoutRecordsIsKeptForTheNextWrite() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();
        TimelineHashMap<String, String> map = new TimelineHashMap<>(coordinator.snapshotRegistry(), 0);
        map.put("key", "old");
        coordinator.updateLastWrittenOffset(1L);
        // record1 is pending in the batch starting at offset 1.
        apply(coordinator, 1L, "record1");

        // A write operation replaces the value directly and appends no records. Its change comes
        // after its savepoint, which is kept.
        coordinator.beginWrite(2L);
        map.put("key", "new");
        coordinator.endWrite(2L, 2L);
        assertEquals(List.of(0L, 1L, 2L), coordinator.snapshotRegistry().epochsList());

        // The next write operation reuses the savepoint. Once its record is appended, the
        // savepoint is merged into the pending batch.
        coordinator.beginWrite(2L);
        assertEquals(List.of(0L, 1L, 2L), coordinator.snapshotRegistry().epochsList());
        apply(coordinator, 2L, "record2");
        coordinator.endWrite(2L, 3L);
        assertEquals(List.of(0L, 1L), coordinator.snapshotRegistry().epochsList());

        // A failure of the batch reverts all the changes applied since it started.
        coordinator.revertLastWrittenOffset(1L);
        assertEquals("old", map.get("key"));
        assertEquals(List.of(), coordinator.coordinator().fullRecords());
    }

    @Test
    public void testSavepointOfWriteWithoutRecordsBecomesTheEndOfThePendingBatch() {
        SnapshottableCoordinator<MockCoordinatorShard, String> coordinator = newCoordinator();
        TimelineHashMap<String, String> map = new TimelineHashMap<>(coordinator.snapshotRegistry(), 0);
        map.put("key", "old");
        coordinator.updateLastWrittenOffset(1L);
        // record1 is pending in the batch starting at offset 1.
        apply(coordinator, 1L, "record1");

        // A write operation replaces the value directly and appends no records.
        coordinator.beginWrite(2L);
        map.put("key", "new");
        coordinator.endWrite(2L, 2L);

        // The pending batch is written and committed. Its end is the savepoint, so reads at the
        // committed offset do not see the change, which is not in the batch.
        coordinator.updateLastWrittenOffset(2L);
        coordinator.updateLastCommittedOffset(2L);
        assertEquals(List.of(2L), coordinator.snapshotRegistry().epochsList());
        assertEquals("old", map.get("key", 2L));
        assertEquals("new", map.get("key"));

        // The next batch fails, which reverts the change too.
        map.put("other", "value");
        coordinator.revertLastWrittenOffset(2L);
        assertEquals("old", map.get("key"));
        assertNull(map.get("other"));
    }
}
