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
package org.apache.kafka.streams.processor.internals;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Value;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.apache.kafka.streams.processor.internals.AbstractPartitionGroup.RecordInfo;
import org.apache.kafka.test.InternalMockProcessorContext;
import org.apache.kafka.test.MockSourceNode;
import org.apache.kafka.test.MockTimestampExtractor;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.streams.processor.internals.ClientUtils.consumerRecordSizeInBytes;
import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.TOPIC_LEVEL_GROUP;
import static org.apache.kafka.streams.processor.internals.metrics.StreamsMetricsImpl.TOPIC_NAME_TAG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class PartitionGroupTest {

    private final long maxTaskIdleMs = StreamsConfig.MAX_TASK_IDLE_MS_DISABLED;
    private final LogContext logContext = new LogContext("[test] ");
    private final Time time = new MockTime();
    private final Serializer<Integer> intSerializer = new IntegerSerializer();
    private final Deserializer<Integer> intDeserializer = new IntegerDeserializer();
    private final TimestampExtractor timestampExtractor = new MockTimestampExtractor();
    private final TopicPartition unknownPartition = new TopicPartition("unknown-partition", 0);
    private final String errMessage = "Partition " + unknownPartition + " not found.";
    private final String[] topics = {"topic"};
    private final TopicPartition partition1 = createPartition1();
    private final TopicPartition partition2 = createPartition2();
    private final RecordQueue queue1 = createQueue1();
    private final RecordQueue queue2 = createQueue2();

    private final byte[] recordValue = intSerializer.serialize(null, 10);
    private final byte[] recordKey = intSerializer.serialize(null, 1);

    private final Metrics metrics = new Metrics();
    private final Sensor enforcedProcessingSensor = metrics.sensor(UUID.randomUUID().toString());
    private final MetricName lastLatenessValue = new MetricName("record-lateness-last-value", "", "", mkMap());
    private final MetricName totalBytesValue = new MetricName("input-buffer-bytes-total", "", "", mkMap());


    private static Sensor getValueSensor(final Metrics metrics, final MetricName metricName) {
        final Sensor lastRecordedValue = metrics.sensor(metricName.name());
        lastRecordedValue.add(metricName, new Value());
        return lastRecordedValue;
    }

    /**
     * Checks the byte counter and the {@code input-buffer-bytes-total} metric together. The metric only changes when
     * its sensor is recorded, so asserting on {@link PartitionGroup#totalBytesBuffered()} alone would not notice a
     * sensor that is never recorded, or recorded with a stale value (KAFKA-14040).
     */
    private void assertTotalBytesBuffered(final long expected, final PartitionGroup group) {
        assertEquals(expected, group.totalBytesBuffered());
        assertEquals((double) expected, metrics.metric(totalBytesValue).metricValue());
    }

    private static long sizeInBytes(final List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().mapToLong(ClientUtils::consumerRecordSizeInBytes).sum();
    }

    @Test
    public void testTimeTracking() {
        final PartitionGroup group = getBasicGroup();

        testFirstBatch(group);
        testSecondBatch(group);
    }

    private RecordQueue createQueue1() {
        return new RecordQueue(
                partition1,
                new MockSourceNode<>(intDeserializer, intDeserializer),
                timestampExtractor,
                new LogAndContinueExceptionHandler(),
                new InternalMockProcessorContext(),
                logContext
        );
    }

    private RecordQueue createQueue2() {
        return new RecordQueue(
                partition2,
                new MockSourceNode<>(intDeserializer, intDeserializer),
                timestampExtractor,
                new LogAndContinueExceptionHandler(),
                new InternalMockProcessorContext(),
                logContext
        );
    }

    private TopicPartition createPartition1() {
        return new TopicPartition(topics[0], 1);
    }

    private TopicPartition createPartition2() {
        return new TopicPartition(topics[0], 2);
    }

    private ConsumerRecord<byte[], byte[]> createConsumerRecord(
            final int partition,
            final long offset,
            final byte[] key,
            final byte[] value,
            final int leaderEpoch
    ) {
        return new ConsumerRecord<>(topics[0], partition, offset, ConsumerRecord.NO_TIMESTAMP,
                TimestampType.NO_TIMESTAMP_TYPE, ConsumerRecord.NULL_SIZE, ConsumerRecord.NULL_SIZE,
                key, value, new RecordHeaders(), Optional.of(leaderEpoch));
    }

    private void testFirstBatch(final PartitionGroup group) {
        StampedRecord record;
        final PartitionGroup.RecordInfo info = new RecordInfo();
        assertEquals(0, group.numBuffered());
        assertNull(group.headRecordLeaderEpoch(partition1));
        assertNull(group.headRecordLeaderEpoch(partition2));

        // add three 3 records with timestamp 1, 3, 5 to partition-1
        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
                createConsumerRecord(1, 1L, recordKey, recordValue, 0),
                createConsumerRecord(1, 3L, recordKey, recordValue, 0),
                createConsumerRecord(1, 5L, recordKey, recordValue, 2));

        group.addRawRecords(partition1, list1);

        // add three 3 records with timestamp 2, 4, 6 to partition-2
        final List<ConsumerRecord<byte[], byte[]>> list2 = Arrays.asList(
                createConsumerRecord(2, 2L, recordKey, recordValue, 1),
                createConsumerRecord(2, 4L, recordKey, recordValue, 4),
                createConsumerRecord(2, 6L, recordKey, recordValue, 4));

        group.addRawRecords(partition2, list2);
        // 1:[1, 3, 5]
        // 2:[2, 4, 6]
        // st: -1 since no records was being processed yet

        verifyBuffered(6, 3, 3, group);
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition1));
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition2));
        assertEquals(1L, group.headRecordOffset(partition1));
        assertEquals(2L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(0), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(1), group.headRecordLeaderEpoch(partition2));
        assertEquals(RecordQueue.UNKNOWN, group.streamTime());
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one record, now the time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[3, 5]
        // 2:[2, 4, 6]
        // st: 1
        assertEquals(partition1, info.partition());
        assertEquals(1L, group.partitionTimestamp(partition1));
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition2));
        assertEquals(3L, group.headRecordOffset(partition1));
        assertEquals(2L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(0), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(1), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 1L, 1L, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one record, now the time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[3, 5]
        // 2:[4, 6]
        // st: 2
        assertEquals(partition2, info.partition());
        assertEquals(1L, group.partitionTimestamp(partition1));
        assertEquals(2L, group.partitionTimestamp(partition2));
        assertEquals(3L, group.headRecordOffset(partition1));
        assertEquals(4L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(0), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 2L, 2L, group);
        verifyBuffered(4, 2, 2, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());
    }

    private void testSecondBatch(final PartitionGroup group) {
        StampedRecord record;
        final PartitionGroup.RecordInfo info = new RecordInfo();

        // add 2 more records with timestamp 2, 4 to partition-1
        final List<ConsumerRecord<byte[], byte[]>> list3 = Arrays.asList(
                createConsumerRecord(1, 2L, recordKey, recordValue, 5),
                createConsumerRecord(1, 4L, recordKey, recordValue, 6));

        group.addRawRecords(partition1, list3);
        // 1:[3, 5, 2, 4]
        // 2:[4, 6]
        // st: 2 (just adding records shouldn't change it)
        verifyBuffered(6, 4, 2, group);
        assertEquals(1L, group.partitionTimestamp(partition1));
        assertEquals(2L, group.partitionTimestamp(partition2));
        assertEquals(3L, group.headRecordOffset(partition1));
        assertEquals(4L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(0), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        assertEquals(2L, group.streamTime());
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one record, time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[5, 2, 4]
        // 2:[4, 6]
        // st: 3
        assertEquals(partition1, info.partition());
        assertEquals(3L, group.partitionTimestamp(partition1));
        assertEquals(2L, group.partitionTimestamp(partition2));
        assertEquals(5L, group.headRecordOffset(partition1));
        assertEquals(4L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(2), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 3L, 3L, group);
        verifyBuffered(5, 3, 2, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one record, time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[5, 2, 4]
        // 2:[6]
        // st: 4
        assertEquals(partition2, info.partition());
        assertEquals(3L, group.partitionTimestamp(partition1));
        assertEquals(4L, group.partitionTimestamp(partition2));
        assertEquals(5L, group.headRecordOffset(partition1));
        assertEquals(6L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(2), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 4L, 4L, group);
        verifyBuffered(4, 3, 1, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one more record, time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[2, 4]
        // 2:[6]
        // st: 5
        assertEquals(partition1, info.partition());
        assertEquals(5L, group.partitionTimestamp(partition1));
        assertEquals(4L, group.partitionTimestamp(partition2));
        assertEquals(2L, group.headRecordOffset(partition1));
        assertEquals(6L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(5), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 5L, 5L, group);
        verifyBuffered(3, 2, 1, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        // get one more record, time should not be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[4]
        // 2:[6]
        // st: 5
        assertEquals(partition1, info.partition());
        assertEquals(5L, group.partitionTimestamp(partition1));
        assertEquals(4L, group.partitionTimestamp(partition2));
        assertEquals(4L, group.headRecordOffset(partition1));
        assertEquals(6L, group.headRecordOffset(partition2));
        assertEquals(Optional.of(6), group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 2L, 5L, group);
        verifyBuffered(2, 1, 1, group);
        assertEquals(3.0, metrics.metric(lastLatenessValue).metricValue());

        // get one more record, time should not be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[]
        // 2:[6]
        // st: 5
        assertEquals(partition1, info.partition());
        assertEquals(5L, group.partitionTimestamp(partition1));
        assertEquals(4L, group.partitionTimestamp(partition2));
        assertNull(group.headRecordOffset(partition1));
        assertEquals(6L, group.headRecordOffset(partition2));
        assertNull(group.headRecordLeaderEpoch(partition1));
        assertEquals(Optional.of(4), group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 4L, 5L, group);
        verifyBuffered(1, 0, 1, group);
        assertEquals(1.0, metrics.metric(lastLatenessValue).metricValue());

        // get one more record, time should be advanced
        record = group.nextRecord(info, time.milliseconds());
        // 1:[]
        // 2:[]
        // st: 6
        assertEquals(partition2, info.partition());
        assertEquals(5L, group.partitionTimestamp(partition1));
        assertEquals(6L, group.partitionTimestamp(partition2));
        assertNull(group.headRecordOffset(partition1));
        assertNull(group.headRecordOffset(partition2));
        assertNull(group.headRecordLeaderEpoch(partition1));
        assertNull(group.headRecordLeaderEpoch(partition2));
        verifyTimes(record, 6L, 6L, group);
        verifyBuffered(0, 0, 0, group);
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());
    }

    @Test
    public void shouldChooseNextRecordBasedOnHeadTimestamp() {
        final PartitionGroup group = getBasicGroup();

        assertEquals(0, group.numBuffered());

        // add three 3 records with timestamp 1, 5, 3 to partition-1
        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
                new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 3L, recordKey, recordValue));

        group.addRawRecords(partition1, list1);

        verifyBuffered(3, 3, 0, group);
        assertEquals(-1L, group.streamTime());
        assertEquals(0.0, metrics.metric(lastLatenessValue).metricValue());

        StampedRecord record;
        final PartitionGroup.RecordInfo info = new RecordInfo();

        // get first two records from partition 1
        record = group.nextRecord(info, time.milliseconds());
        assertEquals(1L, record.timestamp);
        record = group.nextRecord(info, time.milliseconds());
        assertEquals(5L, record.timestamp);

        // add three 3 records with timestamp 2, 4, 6 to partition-2
        final List<ConsumerRecord<byte[], byte[]>> list2 = Arrays.asList(
                new ConsumerRecord<>("topic", 2, 2L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 2, 4L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 2, 6L, recordKey, recordValue));

        group.addRawRecords(partition2, list2);
        // 1:[3]
        // 2:[2, 4, 6]

        // get one record, next record should be ts=2 from partition 2
        record = group.nextRecord(info, time.milliseconds());
        // 1:[3]
        // 2:[4, 6]
        assertEquals(2L, record.timestamp);

        // get one record, next up should have ts=3 from partition 1 (even though it has seen a larger max timestamp =5)
        record = group.nextRecord(info, time.milliseconds());
        // 1:[]
        // 2:[4, 6]
        assertEquals(3L, record.timestamp);
    }

    private void verifyTimes(final StampedRecord record,
                             final long recordTime,
                             final long streamTime,
                             final PartitionGroup group) {
        assertEquals(recordTime, record.timestamp);
        assertEquals(streamTime, group.streamTime());
    }

    private void verifyBuffered(final int totalBuffered,
                                final int partitionOneBuffered,
                                final int partitionTwoBuffered,
                                final PartitionGroup group) {
        assertEquals(totalBuffered, group.numBuffered());
        assertEquals(partitionOneBuffered, group.numBuffered(partition1));
        assertEquals(partitionTwoBuffered, group.numBuffered(partition2));
    }

    @Test
    public void shouldSetPartitionTimestampAndStreamTime() {
        final PartitionGroup group = getBasicGroup();

        group.setPartitionTime(partition1, 100L);
        assertEquals(100L, group.partitionTimestamp(partition1));
        assertEquals(100L, group.streamTime());
        group.setPartitionTime(partition2, 50L);
        assertEquals(50L, group.partitionTimestamp(partition2));
        assertEquals(100L, group.streamTime());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponAddRecordsIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> group.addRawRecords(unknownPartition, null));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponNumBufferedIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> group.numBuffered(unknownPartition));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponSetPartitionTimestampIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> group.setPartitionTime(unknownPartition, 0L));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponGetPartitionTimestampIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> group.partitionTimestamp(unknownPartition));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponGetHeadRecordOffsetIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class,
            () -> group.headRecordOffset(unknownPartition));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldThrowIllegalStateExceptionUponHeadRecordLeaderEpochIfPartitionUnknown() {
        final PartitionGroup group = getBasicGroup();

        final IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> group.headRecordLeaderEpoch(unknownPartition));
        assertEquals(errMessage, exception.getMessage());
    }

    @Test
    public void shouldEmptyPartitionsOnClear() {
        final PartitionGroup group =
            new PartitionGroup(
                logContext,
                mkMap(
                    mkEntry(partition1, queue1)
                ),
                tp -> OptionalLong.of(0L),
                getValueSensor(metrics, lastLatenessValue),
                enforcedProcessingSensor,
                getValueSensor(metrics, totalBytesValue),
                10
            );

        final List<ConsumerRecord<byte[], byte[]>> list = Arrays.asList(
                new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 3L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list);
        group.nextRecord(new RecordInfo(), time.milliseconds());
        group.nextRecord(new RecordInfo(), time.milliseconds());
        group.updateLags();
        assertTotalBytesBuffered(consumerRecordSizeInBytes(list.get(2)), group);

        group.clear();

        assertEquals(0, group.numBuffered());
        assertTotalBytesBuffered(0L, group);
        assertEquals(RecordQueue.UNKNOWN, group.streamTime());
        assertNull(group.nextRecord(new RecordInfo(), time.milliseconds()));
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition1));
        hasNoFetchedLag(group, partition1);

        group.addRawRecords(partition1, list);
    }

    @Test
    public void shouldUpdatePartitionQueuesShrink() {
        final PartitionGroup group = getBasicGroup();

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
                new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);
        final List<ConsumerRecord<byte[], byte[]>> list2 = Arrays.asList(
                new ConsumerRecord<>("topic", 2, 2L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 2, 4L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 2, 6L, recordKey, recordValue));
        group.addRawRecords(partition2, list2);
        assertEquals(list1.size() + list2.size(), group.numBuffered());
        assertTrue(group.allPartitionsBufferedLocally());
        group.nextRecord(new RecordInfo(), time.milliseconds());
        assertTotalBytesBuffered(consumerRecordSizeInBytes(list1.get(1)) + sizeInBytes(list2), group);

        // shrink list of queues
        group.updatePartitions(Set.of(createPartition2()), p -> {
            fail("should not create any queues");
            return null;
        });

        assertTrue(group.allPartitionsBufferedLocally());  // because didn't add any new partitions
        assertEquals(list2.size(), group.numBuffered());
        assertTotalBytesBuffered(sizeInBytes(list2), group);
        assertEquals(1, group.streamTime());
        assertThrows(IllegalStateException.class, () -> group.partitionTimestamp(partition1));
        assertNotNull(group.nextRecord(new RecordInfo(), time.milliseconds()));  // can access buffered records
        assertEquals(2L, group.partitionTimestamp(partition2));
    }

    @Test
    public void shouldRemoveConsumedMetricsOfRemovedPartition() {
        final var context = new InternalMockProcessorContext<>();
        final var removedPartition = new TopicPartition("removed-topic", 0);
        final var keptPartition = new TopicPartition("kept-topic", 0);
        final var group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(removedPartition, createQueue(removedPartition, context)),
                mkEntry(keptPartition, createQueue(keptPartition, context))
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
        assertEquals(Set.of("removed-topic", "kept-topic"), topicsWithMetrics(context));

        group.updatePartitions(Set.of(keptPartition), p -> {
            fail("should not create any queues");
            return null;
        });

        assertEquals(Set.of("kept-topic"), topicsWithMetrics(context));
    }

    private RecordQueue createQueue(final TopicPartition partition, final InternalMockProcessorContext<?, ?> context) {
        return new RecordQueue(
            partition,
            new MockSourceNode<>(intDeserializer, intDeserializer),
            timestampExtractor,
            new LogAndContinueExceptionHandler(),
            context,
            logContext
        );
    }

    private static Set<String> topicsWithMetrics(final InternalMockProcessorContext<?, ?> context) {
        return context.metrics().metrics().keySet().stream()
            .filter(name -> name.group().equals(TOPIC_LEVEL_GROUP))
            .map(name -> name.tags().get(TOPIC_NAME_TAG))
            .collect(Collectors.toSet());
    }

    @Test
    public void shouldUpdatePartitionQueuesExpand() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(mkEntry(partition1, queue1)),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
                new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        assertEquals(list1.size(), group.numBuffered());
        assertTrue(group.allPartitionsBufferedLocally());
        group.nextRecord(new RecordInfo(), time.milliseconds());

        // expand list of queues
        group.updatePartitions(Set.of(createPartition1(), createPartition2()), p -> {
            assertEquals(createPartition2(), p);
            return createQueue2();
        });

        assertFalse(group.allPartitionsBufferedLocally());  // because added new partition
        assertEquals(1, group.numBuffered());
        assertEquals(1, group.streamTime());
        assertEquals(1L, group.partitionTimestamp(partition1));
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition2));
        assertNotNull(group.nextRecord(new RecordInfo(), time.milliseconds()));  // can access buffered records
    }

    @Test
    public void shouldUpdatePartitionQueuesShrinkAndExpand() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(mkEntry(partition1, queue1)),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
                new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
                new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);
        assertEquals(list1.size(), group.numBuffered());
        assertTrue(group.allPartitionsBufferedLocally());
        group.nextRecord(new RecordInfo(), time.milliseconds());
        assertTotalBytesBuffered(consumerRecordSizeInBytes(list1.get(1)), group);

        // expand and shrink list of queues
        group.updatePartitions(Set.of(createPartition2()), p -> {
            assertEquals(createPartition2(), p);
            return createQueue2();
        });

        assertFalse(group.allPartitionsBufferedLocally());  // because added new partition
        assertEquals(0, group.numBuffered());
        assertTotalBytesBuffered(0L, group);
        assertEquals(1, group.streamTime());
        assertThrows(IllegalStateException.class, () -> group.partitionTimestamp(partition1));
        assertEquals(RecordQueue.UNKNOWN, group.partitionTimestamp(partition2));
        assertNull(group.nextRecord(new RecordInfo(), time.milliseconds()));  // all available records removed
    }

    @Test
    public void shouldUpdateBufferSizeCorrectlyForSkippedRecords() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(mkEntry(partition1, queue1)),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue),
            new ConsumerRecord<>(
                "topic",
                1,
                -1, // offset as invalid timestamp
                -1, // invalid timestamp
                TimestampType.CREATE_TIME,
                0,
                0,
                recordKey,
                recordValue,
                new RecordHeaders(),
                Optional.empty()
            ),
            new ConsumerRecord<>(
                "topic",
                1,
                11,
                0,
                TimestampType.CREATE_TIME,
                0,
                0,
                new byte[0], // corrupted key
                recordValue,
                new RecordHeaders(),
                Optional.empty()
            ),
            new ConsumerRecord<>(
                "topic",
                1,
                -1, // offset as invalid timestamp
                -1, // invalid timestamp
                TimestampType.CREATE_TIME,
                0,
                0,
                recordKey,
                recordValue,
                new RecordHeaders(),
                Optional.empty()
            ),
            new ConsumerRecord<>(
                "topic",
                1,
                13,
                0,
                TimestampType.CREATE_TIME,
                0,
                0,
                recordKey,
                new byte[0], // corrupted value
                new RecordHeaders(),
                Optional.empty()
            ),
            new ConsumerRecord<>("topic", 1, 20L, recordKey, recordValue)
        );

        group.addRawRecords(partition1, list1);
        assertEquals(7, group.numBuffered());
        assertTotalBytesBuffered(sizeInBytes(list1), group);

        group.nextRecord(new RecordInfo(), time.milliseconds());
        assertEquals(6, group.numBuffered());
        assertTotalBytesBuffered(sizeInBytes(list1.subList(1, 7)), group);

        // drain corrupted records: their bytes are released together with the record that is polled before them
        group.nextRecord(new RecordInfo(), time.milliseconds());
        assertEquals(1, group.numBuffered());
        assertTotalBytesBuffered(consumerRecordSizeInBytes(list1.get(6)), group);

        group.nextRecord(new RecordInfo(), time.milliseconds());
        assertEquals(0, group.numBuffered());
        assertTotalBytesBuffered(0L, group);
    }

    @Test
    public void shouldNeverWaitIfIdlingIsDisabled() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            StreamsConfig.MAX_TASK_IDLE_MS_DISABLED
        );

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        assertFalse(group.allPartitionsBufferedLocally());
        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(PartitionGroup.class)) {
            appender.setClassLogger(PartitionGroup.class, Level.TRACE);
            final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
            assertTrue(result.isReady());
            assertTrue(result.getLogMessage().isEmpty());
            assertTrue(appender.getMessages(Level.TRACE).contains(
                "[test] Ready for processing because max.task.idle.ms is disabled.\n" +
                    "\tThere may be out-of-order processing for this task as a result.\n" +
                    "\tBuffered partitions: [topic-1]\n" +
                    "\tNon-buffered partitions: [topic-2]"));
        }
    }

    @Test
    public void shouldBeReadyIfAllPartitionsAreBuffered() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            0L
        );

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        final List<ConsumerRecord<byte[], byte[]>> list2 = Arrays.asList(
            new ConsumerRecord<>("topic", 2, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 2, 5L, recordKey, recordValue));
        group.addRawRecords(partition2, list2);

        assertTrue(group.allPartitionsBufferedLocally());

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(PartitionGroup.class)) {
            appender.setClassLogger(PartitionGroup.class, Level.TRACE);
            final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
            assertTrue(result.isReady());
            assertTrue(result.getLogMessage().isEmpty());
            assertTrue(appender.getMessages(Level.TRACE).contains(
                "[test] All partitions were buffered locally, so this task is ready for processing."));
        }
    }

    @Test
    public void shouldWaitForFetchesWhenMetadataIsIncomplete() {
        final HashMap<TopicPartition, OptionalLong> lags = new HashMap<>();
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> lags.getOrDefault(tp, OptionalLong.empty()),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            0L
        );

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        assertFalse(group.allPartitionsBufferedLocally());
        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertTrue(result.getLogMessage().isPresent() &&
            result.getLogMessage().get().contains("Waiting to fetch data for topic-2"));
        lags.put(partition2, OptionalLong.of(0L));
        group.updateLags();
        assertTrue(group.readyToProcess(0L).isReady());
    }

    @Test
    public void shouldWaitForPollWhenLagIsNonzero() {
        final HashMap<TopicPartition, OptionalLong> lags = new HashMap<>();
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> lags.getOrDefault(tp, OptionalLong.empty()),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            0L
        );

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        lags.put(partition2, OptionalLong.of(1L));
        group.updateLags();

        assertFalse(group.allPartitionsBufferedLocally());

        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertTrue(result.getLogMessage().isPresent() &&
            result.getLogMessage().get().contains("Partition topic-2 has current lag 1, but no data is buffered locally. Waiting to buffer some records."));
    }

    @Test
    public void shouldReportEmptyPartitionsWhileOtherPartitionsHoldRecords() {
        final HashMap<TopicPartition, OptionalLong> lags = new HashMap<>();
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> lags.getOrDefault(tp, OptionalLong.empty()),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            0L
        );

        // nothing buffered: the task holds no bytes, so no partition is reported even with lag
        lags.put(partition1, OptionalLong.of(3L));
        lags.put(partition2, OptionalLong.of(3L));
        group.updateLags();
        assertEquals(Set.of(), group.emptyPartitionsBlockingProcessing());

        group.addRawRecords(partition1, List.of(new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue)));
        assertEquals(Set.of(partition2), group.emptyPartitionsBlockingProcessing());

        // a paused partition is not fetched, so a zero lag may be stale: it is reported as well
        lags.put(partition2, OptionalLong.of(0L));
        group.updateLags();
        assertEquals(Set.of(partition2), group.emptyPartitionsBlockingProcessing());

        lags.put(partition2, OptionalLong.empty());
        group.updateLags();
        assertEquals(Set.of(partition2), group.emptyPartitionsBlockingProcessing());

        // once every partition holds records, nothing is reported
        group.addRawRecords(partition2, List.of(new ConsumerRecord<>("topic", 2, 1L, recordKey, recordValue)));
        assertEquals(Set.of(), group.emptyPartitionsBlockingProcessing());
    }

    @Test
    public void shouldNotReportBlockingPartitionsWhenTaskIdlingIsDisabled() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> OptionalLong.of(3L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            StreamsConfig.MAX_TASK_IDLE_MS_DISABLED
        );
        group.updateLags();
        group.addRawRecords(partition1, List.of(new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue)));
        assertEquals(Set.of(), group.emptyPartitionsBlockingProcessing());
    }

    @Test
    public void shouldReportEveryEmptyPartitionBlockingProcessing() {
        final TopicPartition partition3 = new TopicPartition(topics[0], 3);
        final RecordQueue queue3 = new RecordQueue(
            partition3,
            new MockSourceNode<>(intDeserializer, intDeserializer),
            timestampExtractor,
            new LogAndContinueExceptionHandler(),
            new InternalMockProcessorContext(),
            logContext
        );
        final HashMap<TopicPartition, OptionalLong> lags = new HashMap<>();
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2),
                mkEntry(partition3, queue3)
            ),
            tp -> lags.getOrDefault(tp, OptionalLong.empty()),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            0L
        );

        lags.put(partition1, OptionalLong.of(3L));
        lags.put(partition2, OptionalLong.of(0L));
        group.updateLags();
        group.addRawRecords(partition3, List.of(new ConsumerRecord<>("topic", 3, 1L, recordKey, recordValue)));
        // readyToProcess() stops at the first blocking partition; both must be reported
        assertEquals(Set.of(partition1, partition2), group.emptyPartitionsBlockingProcessing());
    }

    @Test
    public void shouldIdleAsSpecifiedWhenLagIsZero() {
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            1L
        );
        group.updateLags();

        final List<ConsumerRecord<byte[], byte[]>> list1 = Arrays.asList(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 5L, recordKey, recordValue));
        group.addRawRecords(partition1, list1);

        assertFalse(group.allPartitionsBufferedLocally());

        final AbstractPartitionGroup.ReadyToProcessResult result1 = group.readyToProcess(0L);
        assertFalse(result1.isReady());
        assertTrue(result1.getLogMessage().isPresent() &&
            result1.getLogMessage().get().contains("Partition topic-2 has current lag 0 and current time is 0. Waiting for new data to be produced for configured idle time 1 (deadline is 1)."));

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(PartitionGroup.class)) {
            appender.setClassLogger(PartitionGroup.class, Level.TRACE);
            final AbstractPartitionGroup.ReadyToProcessResult result2 = group.readyToProcess(1L);
            assertTrue(result2.isReady());
            assertTrue(result2.getLogMessage().isEmpty());
            assertTrue(appender.getMessages(Level.TRACE).contains(
                "[test] Continuing to process although some partitions are empty on the broker.\n" +
                    "\tThere may be out-of-order processing for this task as a result.\n" +
                    "\tPartitions with local data: [topic-1].\n" +
                    "\tPartitions we gave up waiting for, with their corresponding deadlines: {topic-2=1}.\n" +
                    "\tConfigured max.task.idle.ms: 1.\n" +
                    "\tCurrent wall-clock time: 1."));
        }

        try (final LogCaptureAppender appender = LogCaptureAppender.createAndRegister(PartitionGroup.class)) {
            appender.setClassLogger(PartitionGroup.class, Level.TRACE);
            final AbstractPartitionGroup.ReadyToProcessResult result3 = group.readyToProcess(2L);
            assertTrue(result3.isReady());
            assertTrue(result3.getLogMessage().isEmpty());
            assertTrue(appender.getMessages(Level.TRACE).contains(
                "[test] Continuing to process although some partitions are empty on the broker.\n" +
                    "\tThere may be out-of-order processing for this task as a result.\n" +
                    "\tPartitions with local data: [topic-1].\n" +
                    "\tPartitions we gave up waiting for, with their corresponding deadlines: {topic-2=1}.\n" +
                    "\tConfigured max.task.idle.ms: 1.\n" +
                    "\tCurrent wall-clock time: 2."));
        }
    }

    @Test
    public void shouldNotFormatNotReadyLogMessageUntilRequested() {
        // KAFKA-21372: readyToProcess runs per record and the caller rarely logs the message
        final AtomicInteger formatted = new AtomicInteger();
        final TopicPartition idlePartition = spy(new TopicPartition(partition2.topic(), partition2.partition()));
        doAnswer(invocation -> {
            formatted.incrementAndGet();
            return invocation.callRealMethod();
        }).when(idlePartition).toString();

        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(idlePartition, queue2)
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            1L
        );
        group.updateLags();
        group.addRawRecords(partition1, List.of(new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue)));

        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertEquals(0, formatted.get());
        assertEquals(
            "Partition topic-2 has fetched lag of 0\n" +
                "Partition topic-2 has current lag 0 and current time is 0. " +
                "Waiting for new data to be produced for configured idle time 1 (deadline is 1).",
            result.getLogMessage().orElseThrow());
    }

    @Test
    public void shouldNotBuildTraceLogArgumentsInNextRecordWhenTraceIsDisabled() {
        // KAFKA-21372: nextRecord runs per record, so its trace calls must not build their arguments
        final RecordQueue queue = spy(queue1);
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(mkEntry(partition1, queue)),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
        group.addRawRecords(partition1, List.of(
            new ConsumerRecord<>("topic", 1, 1L, recordKey, recordValue),
            new ConsumerRecord<>("topic", 1, 2L, recordKey, recordValue)));
        clearInvocations(queue);

        assertNotNull(group.nextRecord(new RecordInfo(), time.milliseconds()));
        assertEquals(1L, group.streamTime());
        verify(queue, never()).partition();
    }

    private void hasNoFetchedLag(final PartitionGroup group, final TopicPartition partition) {
        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertTrue(result.getLogMessage().isPresent() &&
            result.getLogMessage().get().contains(String.format("Waiting to fetch data for %s", partition)));
    }

    private void hasZeroFetchedLag(final PartitionGroup group, final TopicPartition partition) {
        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertTrue(result.getLogMessage().isPresent() &&
            result.getLogMessage().get().contains(String.format("Partition %s has current lag 0 and current time is %d. "
            + "Waiting for new data to be produced for configured idle time", partition, 0L)));
    }

    @SuppressWarnings("SameParameterValue")
    private void hasNonZeroFetchedLag(final PartitionGroup group, final TopicPartition partition, final long lag) {
        final AbstractPartitionGroup.ReadyToProcessResult result = group.readyToProcess(0L);
        assertFalse(result.isReady());
        assertTrue(result.getLogMessage().isPresent() &&
            result.getLogMessage().get().contains(String.format("Partition %s has current lag %d, but no data is buffered locally. "
            + "Waiting to buffer some records.", partition, lag)));
    }


    @Test
    public void shouldUpdateLags() {
        final HashMap<TopicPartition, OptionalLong> lags = new HashMap<>();
        final PartitionGroup group = new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1)
            ),
            tp -> lags.getOrDefault(tp, OptionalLong.empty()),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            10L
        );

        hasNoFetchedLag(group, partition1);

        lags.put(partition1, OptionalLong.of(5));

        hasNoFetchedLag(group, partition1);

        group.updateLags();

        hasNonZeroFetchedLag(group, partition1, 5);

        lags.put(partition1, OptionalLong.of(0));
        group.updateLags();

        hasZeroFetchedLag(group, partition1);

        lags.remove(partition1);

        hasZeroFetchedLag(group, partition1);

        group.updateLags();

        hasNoFetchedLag(group, partition1);
    }

    @Test
    public void shouldUpdateTotalBytesBufferedOnRecordsAdditionAndConsumption() {
        final PartitionGroup group = getBasicGroup();
        final ConsumerRecord<byte[], byte[]> r1 = new ConsumerRecord<>("topic", 1, 1, 1L, TimestampType.CREATE_TIME, 0, 0, recordKey, recordValue, new RecordHeaders(), Optional.empty());
        final ConsumerRecord<byte[], byte[]> r2 = new ConsumerRecord<>("topic", 2, 1, 2L, TimestampType.CREATE_TIME, 0, 0, recordKey, recordValue, new RecordHeaders(), Optional.empty());

        assertTotalBytesBuffered(0L, group);

        group.addRawRecords(partition1, List.of(r1));
        assertTotalBytesBuffered(consumerRecordSizeInBytes(r1), group);
        group.addRawRecords(partition2, List.of(r2));
        assertTotalBytesBuffered(consumerRecordSizeInBytes(r1) + consumerRecordSizeInBytes(r2), group);

        final RecordInfo info = new RecordInfo();
        group.nextRecord(info, 0L);
        // one record drained — total should drop by that record's size
        assertTotalBytesBuffered(consumerRecordSizeInBytes(r2), group);

        group.nextRecord(info, 0L);
        assertTotalBytesBuffered(0L, group);
    }

    @Test
    public void shouldReportNonEmptyTopicPartitions() {
        final PartitionGroup group = getBasicGroup();
        assertEquals(0, group.getNonEmptyTopicPartitions().size());

        final ConsumerRecord<byte[], byte[]> r1 = new ConsumerRecord<>("topic", 1, 1, 1L, TimestampType.CREATE_TIME, 0, 0, recordKey, recordValue, new RecordHeaders(), Optional.empty());
        group.addRawRecords(partition1, List.of(r1));

        assertEquals(1, group.getNonEmptyTopicPartitions().size());
        assertTrue(group.getNonEmptyTopicPartitions().contains(partition1));

        final ConsumerRecord<byte[], byte[]> r2 = new ConsumerRecord<>("topic", 2, 1, 2L, TimestampType.CREATE_TIME, 0, 0, recordKey, recordValue, new RecordHeaders(), Optional.empty());
        group.addRawRecords(partition2, List.of(r2));
        assertEquals(2, group.getNonEmptyTopicPartitions().size());
    }

    private PartitionGroup getBasicGroup() {
        return new PartitionGroup(
            logContext,
            mkMap(
                mkEntry(partition1, queue1),
                mkEntry(partition2, queue2)
            ),
            tp -> OptionalLong.of(0L),
            getValueSensor(metrics, lastLatenessValue),
            enforcedProcessingSensor,
            getValueSensor(metrics, totalBytesValue),
            maxTaskIdleMs
        );
    }
}
