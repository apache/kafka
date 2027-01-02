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
package org.apache.kafka.clients.consumer;

import org.apache.kafka.clients.ClientsTestUtils;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.test.TestUtils;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static org.apache.kafka.clients.ClientsTestUtils.consumeAndVerifyRecords;
import static org.apache.kafka.clients.ClientsTestUtils.sendRecords;
import static org.apache.kafka.clients.consumer.ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG;
import static org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_PROTOCOL_CONFIG;
import static org.apache.kafka.clients.consumer.GroupProtocol.CLASSIC;
import static org.apache.kafka.clients.consumer.GroupProtocol.CONSUMER;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(
    types = {Type.KRAFT},
    brokers = 3
)
public class PlaintextConsumerCallbackTest {

    private static final String SUBSCRIBE_WITHOUT_LISTENER_TOPIC = "subscribe-without-listener";

    private final ClusterInstance cluster;
    private final String topic = "topic";
    private final TopicPartition tp = new TopicPartition(topic, 0);

    public PlaintextConsumerCallbackTest(ClusterInstance clusterInstance) {
        this.cluster = clusterInstance;
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerAssignOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerAssignOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerAssignOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerAssignOnPartitionsAssigned(CONSUMER);
    }

    private void testRebalanceListenerAssignOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssigned(tp, consumer, (executeConsumer, partitions) -> {
                var e = assertThrows(IllegalStateException.class, () -> executeConsumer.assign(List.of(tp)));
                assertEquals("Subscription to topics, partitions and pattern are mutually exclusive", e.getMessage());
            });
        }
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerAssignmentOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerAssignmentOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerAssignmentOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerAssignmentOnPartitionsAssigned(CONSUMER);
    }

    private void testRebalanceListenerAssignmentOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssigned(tp, consumer,
                (executeConsumer, partitions) -> assertTrue(executeConsumer.assignment().contains(tp))
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerBeginningOffsetsOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerBeginningOffsetsOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerBeginningOffsetsOnPartitionsAssigned() throws InterruptedException {
        testRebalanceListenerBeginningOffsetsOnPartitionsAssigned(CONSUMER);
    }

    private void testRebalanceListenerBeginningOffsetsOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssigned(tp, consumer, (executeConsumer, partitions) -> {
                var map = executeConsumer.beginningOffsets(List.of(tp));
                assertTrue(map.containsKey(tp));
                assertEquals(0L, map.get(tp));
            });
        }
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerAssignOnPartitionsRevoked() throws InterruptedException {
        testRebalanceListenerAssignOnPartitionsRevoked(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerAssignOnPartitionsRevoked() throws InterruptedException {
        testRebalanceListenerAssignOnPartitionsRevoked(CONSUMER);
    }

    private void testRebalanceListenerAssignOnPartitionsRevoked(GroupProtocol groupProtocol) throws InterruptedException {
        triggerOnPartitionsRevoked(tp, groupProtocol, (consumer, partitions) -> {
            var e = assertThrows(IllegalStateException.class, () -> consumer.assign(List.of(tp)));
            assertEquals("Subscription to topics, partitions and pattern are mutually exclusive", e.getMessage());
        });
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerAssignmentOnPartitionsRevoked() throws InterruptedException {
        triggerOnPartitionsRevoked(tp, CLASSIC,
            (consumer, partitions) -> assertTrue(consumer.assignment().contains(tp))
        );
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerAssignmentOnPartitionsRevoked() throws InterruptedException {
        triggerOnPartitionsRevoked(tp, CONSUMER,
            (consumer, partitions) -> assertTrue(consumer.assignment().contains(tp))
        );
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerBeginningOffsetsOnPartitionsRevoked() throws InterruptedException {
        testRebalanceListenerBeginningOffsetsOnPartitionsRevoked(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerBeginningOffsetsOnPartitionsRevoked() throws InterruptedException {
        testRebalanceListenerBeginningOffsetsOnPartitionsRevoked(CONSUMER);
    }

    private void testRebalanceListenerBeginningOffsetsOnPartitionsRevoked(GroupProtocol groupProtocol) throws InterruptedException {
        triggerOnPartitionsRevoked(tp, groupProtocol, (consumer, partitions) -> {
            var map = consumer.beginningOffsets(List.of(tp));
            assertTrue(map.containsKey(tp));
            assertEquals(0L, map.get(tp));
        });
    }

    @ClusterTest
    public void testClassicConsumerGetPositionOfNewlyAssignedPartitionOnPartitionsAssignedCallback() throws InterruptedException {
        testGetPositionOfNewlyAssignedPartitionOnPartitionsAssignedCallback(CLASSIC);
    }

    @ClusterTest
    public void testOnPartitionsAssignedCalledWithNewPartitionsOnlyForClassicCooperative() throws InterruptedException {
        try (var consumer = createClassicConsumerCooperativeProtocol()) {
            testOnPartitionsAssignedCalledWithExpectedPartitions(consumer, true);
        }
    }

    @ClusterTest
    public void testOnPartitionsAssignedCalledWithNewPartitionsOnlyForAsyncConsumer() throws InterruptedException {
        try (var consumer = createConsumer(CONSUMER)) {
            testOnPartitionsAssignedCalledWithExpectedPartitions(consumer, true);
        }
    }

    @ClusterTest
    public void testOnPartitionsAssignedCalledWithNewPartitionsOnlyForClassicEager() throws InterruptedException {
        try (var consumer = createConsumer(CLASSIC)) {
            testOnPartitionsAssignedCalledWithExpectedPartitions(consumer, false);
        }
    }

    private void testOnPartitionsAssignedCalledWithExpectedPartitions(
            Consumer<byte[], byte[]> consumer,
            boolean expectNewPartitionsOnlyInCallback) throws InterruptedException {
        subscribeAndExpectOnPartitionsAssigned(consumer, List.of(topic), List.of(tp));
        assertEquals(Set.of(tp), consumer.assignment());

        // Add a new partition assignment while keeping the previous one
        String newTopic = "newTopic";
        TopicPartition addedPartition = new TopicPartition(newTopic, 0);
        List<TopicPartition> expectedPartitionsInCallback;
        if (expectNewPartitionsOnlyInCallback) {
            expectedPartitionsInCallback = List.of(addedPartition);
        } else {
            expectedPartitionsInCallback = List.of(tp, addedPartition);
        }

        // Change subscription to keep the previous one and add a new topic. Assignment should be updated
        // to contain partitions from both topics, but the onPartitionsAssigned parameters may containing
        // the full new assignment or just the newly added partitions depending on the case.
        subscribeAndExpectOnPartitionsAssigned(
                consumer,
                List.of(topic, newTopic),
                expectedPartitionsInCallback);
        assertEquals(Set.of(tp, addedPartition), consumer.assignment());
    }

    private void subscribeAndExpectOnPartitionsAssigned(Consumer<byte[], byte[]> consumer, List<String> topics, Collection<TopicPartition> expectedPartitionsInCallback) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        AtomicReference<Collection<TopicPartition>> partitionsFromCallback = new AtomicReference<>();
        consumer.subscribe(topics);
        consumer.setRebalanceListener(new RebalanceListener() {
            @Override
            public void onPartitionsAssigned(
                    Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                if (partitions.containsAll(expectedPartitionsInCallback)) {
                    partitionsFromCallback.set(partitions);
                    partitionsAssigned.set(true);
                }
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                // noop
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                onPartitionsRevoked(partitions, rc);
            }
        });
        ClientsTestUtils.pollUntilTrue(
                consumer,
                partitionsAssigned::get,
                "Timed out before expected rebalance completed"
        );
        // These are different types, so comparing values instead
        assertTrue(expectedPartitionsInCallback.containsAll(partitionsFromCallback.get()) && partitionsFromCallback.get().containsAll(expectedPartitionsInCallback),
                "Expected partitions " + expectedPartitionsInCallback + " as parameter for onPartitionsAssigned, but got " + partitionsFromCallback.get());
    }

    @ClusterTest
    public void testAsyncConsumerGetPositionOfNewlyAssignedPartitionOnPartitionsAssignedCallback() throws InterruptedException {
        testGetPositionOfNewlyAssignedPartitionOnPartitionsAssignedCallback(CONSUMER);
    }

    private void testGetPositionOfNewlyAssignedPartitionOnPartitionsAssignedCallback(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssigned(tp, consumer,
                (executeConsumer, partitions) -> assertDoesNotThrow(() -> executeConsumer.position(tp))
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerSeekPositionAndPauseNewlyAssignedPartitionOnPartitionsAssignedCallback() throws InterruptedException {
        testSeekPositionAndPauseNewlyAssignedPartitionOnPartitionsAssignedCallback(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerSeekPositionAndPauseNewlyAssignedPartitionOnPartitionsAssignedCallback() throws InterruptedException {
        testSeekPositionAndPauseNewlyAssignedPartitionOnPartitionsAssignedCallback(CONSUMER);
    }

    private void testSeekPositionAndPauseNewlyAssignedPartitionOnPartitionsAssignedCallback(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            var startingOffset = 100L;
            var totalRecords = 120;
            var startingTimestamp = 0L;

            sendRecords(cluster, tp, totalRecords, startingTimestamp);

            triggerOnPartitionsAssigned(tp, consumer, (executeConsumer, partitions) -> {
                executeConsumer.seek(tp, startingOffset);
                executeConsumer.pause(List.of(tp));
            });

            assertTrue(consumer.paused().contains(tp));
            consumer.resume(List.of(tp));
            consumeAndVerifyRecords(
                consumer,
                tp,
                (int) (totalRecords - startingOffset),
                (int) startingOffset,
                (int) startingOffset,
                startingOffset
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerAwareSeekAndCommitOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareSeekAndCommitOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareSeekAndCommitOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareSeekAndCommitOnPartitionsAssigned(CONSUMER);
    }

    private void testConsumerAwareSeekAndCommitOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        var startingOffset = 100L;
        var totalRecords = 120;
        var startingTimestamp = 0L;

        sendRecords(cluster, tp, totalRecords, startingTimestamp);

        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) -> {
                rebalanceConsumer.seek(tp, startingOffset);
                rebalanceConsumer.pause(List.of(tp));
            });

            assertTrue(consumer.paused().contains(tp));
            consumer.resume(List.of(tp));
            consumeAndVerifyRecords(
                    consumer,
                    tp,
                    (int) (totalRecords - startingOffset),
                    (int) startingOffset,
                    (int) startingOffset,
                    startingOffset
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerAwarePositionOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwarePositionOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwarePositionOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwarePositionOnPartitionsAssigned(CONSUMER);
    }

    private void testConsumerAwarePositionOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) ->
                    assertDoesNotThrow(() -> rebalanceConsumer.position(tp))
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerAwareAssignmentVisibleOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareAssignmentVisibleOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareAssignmentVisibleOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareAssignmentVisibleOnPartitionsAssigned(CONSUMER);
    }

    private void testConsumerAwareAssignmentVisibleOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) ->
                    assertTrue(rebalanceConsumer.assignment().contains(tp))
            );
        }
    }

    @ClusterTest
    public void testClassicConsumerAwarePauseStatePersistsAfterAssigned() throws InterruptedException {
        testConsumerAwarePauseStatePersistsAfterAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwarePauseStatePersistsAfterAssigned() throws InterruptedException {
        testConsumerAwarePauseStatePersistsAfterAssigned(CONSUMER);
    }

    private void testConsumerAwarePauseStatePersistsAfterAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) -> {
                rebalanceConsumer.pause(List.of(tp));
                assertTrue(rebalanceConsumer.paused().contains(tp));
            });

            // Verify pause state persists after callback completes
            assertTrue(consumer.paused().contains(tp));
            consumer.resume(List.of(tp));
        }
    }

    @ClusterTest
    public void testClassicConsumerAwareBeginningOffsetsOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareBeginningOffsetsOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareBeginningOffsetsOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareBeginningOffsetsOnPartitionsAssigned(CONSUMER);
    }

    private void testConsumerAwareBeginningOffsetsOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) -> {
                var offsets = rebalanceConsumer.beginningOffsets(List.of(tp));
                assertTrue(offsets.containsKey(tp));
                assertEquals(0L, offsets.get(tp));
            });
        }
    }

    @ClusterTest
    public void testClassicConsumerAwareCommitOnPartitionsRevoked() throws InterruptedException {
        testConsumerAwareCommitOnPartitionsRevoked(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareCommitOnPartitionsRevoked() throws InterruptedException {
        testConsumerAwareCommitOnPartitionsRevoked(CONSUMER);
    }

    private void testConsumerAwareCommitOnPartitionsRevoked(GroupProtocol groupProtocol) throws InterruptedException {
        triggerOnPartitionsRevokedConsumerAware(tp, groupProtocol, (rebalanceConsumer, partitions) ->
                assertDoesNotThrow(() -> rebalanceConsumer.commitSync())
        );
    }

    @ClusterTest
    public void testClassicConsumerAwareSeekAndPositionOnPartitionsLost() throws InterruptedException {
        testConsumerAwareSeekAndPositionOnPartitionsLost(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareSeekAndPositionOnPartitionsLost() throws InterruptedException {
        testConsumerAwareSeekAndPositionOnPartitionsLost(CONSUMER);
    }

    private void testConsumerAwareSeekAndPositionOnPartitionsLost(GroupProtocol groupProtocol) throws InterruptedException {
        sendRecords(cluster, tp, 10);
        triggerOnPartitionsLost(tp, groupProtocol, false, (rebalanceConsumer, partitions) -> {
            assertTrue(rebalanceConsumer.assignment().contains(tp));
            rebalanceConsumer.seek(tp, 3L);
            assertEquals(3L, rebalanceConsumer.position(tp));
        });
    }

    @ClusterTest
    public void testAsyncConsumerAwarePositionWithoutInitialPositionOnPartitionsLost() throws InterruptedException {
        sendRecords(cluster, tp, 10);
        triggerOnPartitionsLost(tp, CONSUMER, false, (rebalanceConsumer, partitions) ->
            assertThrows(TimeoutException.class, () -> rebalanceConsumer.position(tp, Duration.ofSeconds(1))));
    }

    @ClusterTest
    public void testClassicConsumerAwarePositionOnPartitionsLost() throws InterruptedException {
        testConsumerAwarePositionOnPartitionsLost(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwarePositionOnPartitionsLost() throws InterruptedException {
        testConsumerAwarePositionOnPartitionsLost(CONSUMER);
    }

    private void testConsumerAwarePositionOnPartitionsLost(GroupProtocol groupProtocol) throws InterruptedException {
        sendRecords(cluster, tp, 10);
        triggerOnPartitionsLost(tp, groupProtocol, true, (rebalanceConsumer, partitions) ->
            assertEquals(10L, rebalanceConsumer.position(tp, Duration.ofSeconds(5))));
    }

    @ClusterTest
    public void testClassicConsumerAwareCommitOnPartitionsLost() throws InterruptedException {
        triggerOnPartitionsLost(tp, CLASSIC, true, (rebalanceConsumer, partitions) -> {
            assertThrows(CommitFailedException.class, rebalanceConsumer::commitSync);
            assertThrows(CommitFailedException.class,
                () -> rebalanceConsumer.commitSync(Map.of(tp, new OffsetAndMetadata(3L))));
        });
    }

    @ClusterTest
    public void testAsyncConsumerAwareCommitOnPartitionsLostWithOtherMembers() throws InterruptedException {
        var groupId = "group-" + CONSUMER;
        try (Consumer<byte[], byte[]> otherMember = createOtherMember(groupId)) {
            triggerOnPartitionsLost(tp, CONSUMER, groupId, true, otherMember, () -> true,
                (rebalanceConsumer, partitions) -> {
                    assertThrows(CommitFailedException.class, rebalanceConsumer::commitSync);
                    assertThrows(CommitFailedException.class,
                        () -> rebalanceConsumer.commitSync(Map.of(tp, new OffsetAndMetadata(3L))));
                });
        }
    }

    @ClusterTest
    public void testClassicConsumerAwareCommitAsyncOnPartitionsLost() throws InterruptedException {
        testConsumerAwareCommitAsyncOnPartitionsLost(CLASSIC, "group-" + CLASSIC, null);
    }

    @ClusterTest
    public void testAsyncConsumerAwareCommitAsyncOnPartitionsLostWithOtherMembers() throws InterruptedException {
        var groupId = "group-" + CONSUMER;
        try (Consumer<byte[], byte[]> otherMember = createOtherMember(groupId)) {
            testConsumerAwareCommitAsyncOnPartitionsLost(CONSUMER, groupId, otherMember);
        }
    }

    private void testConsumerAwareCommitAsyncOnPartitionsLost(
            GroupProtocol groupProtocol,
            String groupId,
            Consumer<byte[], byte[]> otherMember
    ) throws InterruptedException {
        var commitErrors = new CopyOnWriteArrayList<Exception>();
        triggerOnPartitionsLost(tp, groupProtocol, groupId, true, otherMember, () -> commitErrors.size() == 2,
            (rebalanceConsumer, partitions) -> {
                rebalanceConsumer.commitAsync((offsets, exception) -> commitErrors.add(exception));
                rebalanceConsumer.commitAsync(Map.of(tp, new OffsetAndMetadata(3L)),
                    (offsets, exception) -> commitErrors.add(exception));
            });
        assertEquals(2, commitErrors.size());
        commitErrors.forEach(exception -> assertInstanceOf(CommitFailedException.class, exception));
    }

    @ClusterTest
    public void testAsyncConsumerAwareCommitOnPartitionsLostWithoutOtherMembers() throws Exception {
        var groupId = "group-" + CONSUMER;
        triggerOnPartitionsLost(tp, CONSUMER, groupId, true, null, () -> true, (rebalanceConsumer, partitions) ->
            rebalanceConsumer.commitSync(Map.of(tp, new OffsetAndMetadata(3L))));
        try (Admin admin = cluster.admin()) {
            var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
            assertEquals(3L, committed.get(tp).offset());
        }
    }

    @ClusterTest
    public void testClassicRebalanceConsumerExpiredAfterAssignedCallback() throws InterruptedException {
        testRebalanceConsumerExpiredAfterAssignedCallback(CLASSIC);
    }

    @ClusterTest
    public void testAsyncRebalanceConsumerExpiredAfterAssignedCallback() throws InterruptedException {
        testRebalanceConsumerExpiredAfterAssignedCallback(CONSUMER);
    }

    private void testRebalanceConsumerExpiredAfterAssignedCallback(GroupProtocol groupProtocol) throws InterruptedException {
        AtomicReference<RebalanceConsumer> captured = new AtomicReference<>();
        try (var consumer = createConsumer(groupProtocol)) {
            var partitionsAssigned = new AtomicBoolean(false);
            consumer.subscribe(List.of(topic));
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        captured.set(rc);
                        partitionsAssigned.set(true);
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                    onPartitionsRevoked(partitions, consumer);
                }
            });
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    partitionsAssigned::get,
                    "Timed out before expected rebalance completed"
            );
        }

        assertNotNull(captured.get());
        assertThrows(IllegalStateException.class, () -> captured.get().assignment());
    }

    @ClusterTest
    public void testClassicConsumerAwareGroupMetadataOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareGroupMetadataOnPartitionsAssigned(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerAwareGroupMetadataOnPartitionsAssigned() throws InterruptedException {
        testConsumerAwareGroupMetadataOnPartitionsAssigned(CONSUMER);
    }

    private void testConsumerAwareGroupMetadataOnPartitionsAssigned(GroupProtocol groupProtocol) throws InterruptedException {
        try (var consumer = createConsumer(groupProtocol)) {
            triggerOnPartitionsAssignedConsumerAware(tp, consumer, (rebalanceConsumer, partitions) -> {
                var metadata = rebalanceConsumer.groupMetadata();
                assertNotNull(metadata);
                assertNotNull(metadata.groupId());
            });
        }
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerRetainedAfterUnsubscribe() throws InterruptedException {
        testRebalanceListenerRetainedAfterUnsubscribe(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerRetainedAfterUnsubscribe() throws InterruptedException {
        testRebalanceListenerRetainedAfterUnsubscribe(CONSUMER);
    }

    private void testRebalanceListenerRetainedAfterUnsubscribe(GroupProtocol groupProtocol) throws InterruptedException {
        var assignedCount = new AtomicInteger(0);
        var revokedCount = new AtomicInteger(0);
        try (var consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        assignedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        revokedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    onPartitionsRevoked(partitions, rc);
                }
            });
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> assignedCount.get() == 1,
                    "Timed out before expected rebalance completed"
            );

            // unsubscribe() invokes onPartitionsRevoked (no poll)
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "unsubscribe() should invoke onPartitionsRevoked");

            // The listener registered before unsubscribe() should still be invoked after re-subscribing
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> assignedCount.get() == 2,
                    "Timed out waiting for the rebalance listener to be invoked after re-subscribing"
            );
        }
        // close() invokes onPartitionsRevoked
        assertEquals(2, revokedCount.get(), "close() should invoke onPartitionsRevoked");
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerOnlyInvokedWithGroupManagement() throws InterruptedException {
        testRebalanceListenerOnlyInvokedWithGroupManagement(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerOnlyInvokedWithGroupManagement() throws InterruptedException {
        testRebalanceListenerOnlyInvokedWithGroupManagement(CONSUMER);
    }

    private void testRebalanceListenerOnlyInvokedWithGroupManagement(GroupProtocol groupProtocol) throws InterruptedException {
        var assignedCount = new AtomicInteger(0);
        var revokedCount = new AtomicInteger(0);
        var totalRecords = 10;
        var startingTimestamp = 0L;
        sendRecords(cluster, tp, totalRecords, startingTimestamp);

        try (var consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        assignedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        revokedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    onPartitionsRevoked(partitions, rc);
                }
            });

            // Manual assignment does not use group management
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            consumeAndVerifyRecords(consumer, tp, totalRecords, 0, 0, startingTimestamp);
            assertEquals(0, assignedCount.get(), "manual assignment should not invoke onPartitionsAssigned");

            consumer.unsubscribe();
            assertEquals(0, revokedCount.get(), "unsubscribe() should not invoke onPartitionsRevoked for manual assignment");

            // The same listener is invoked once the consumer switches to group management through subscribe().
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> assignedCount.get() == 1,
                    "Timed out waiting for the rebalance listener to be invoked after subscribing"
            );
        }
        // close() invokes onPartitionsRevoked
        assertEquals(1, revokedCount.get(), "close() should invoke onPartitionsRevoked");
    }

    @ClusterTest
    public void testClassicConsumerRebalanceListenerRemovedByNull() throws InterruptedException {
        testRebalanceListenerRemovedByNull(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerRebalanceListenerRemovedByNull() throws InterruptedException {
        testRebalanceListenerRemovedByNull(CONSUMER);
    }

    private void testRebalanceListenerRemovedByNull(GroupProtocol groupProtocol) throws InterruptedException {
        var assignedCount = new AtomicInteger(0);
        var revokedCount = new AtomicInteger(0);
        var totalRecords = 10;
        var consumer = createConsumer(groupProtocol);
        try (consumer) {
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        assignedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        revokedCount.incrementAndGet();
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    onPartitionsRevoked(partitions, rc);
                }
            });
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> assignedCount.get() == 1,
                    "Timed out before expected rebalance completed"
            );

            // positive control: while the listener is set, unsubscribe() invokes onPartitionsRevoked
            // without a poll, so the silence asserted further down is a real change of behaviour
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "unsubscribe() should invoke the listener while it is set");

            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> assignedCount.get() == 2,
                    "Timed out before the listener was invoked again"
            );

            consumer.setRebalanceListener(null);

            // the very same call that invoked onPartitionsRevoked above is now silent
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "unsubscribe() should not invoke the removed listener");

            // consuming every record proves the new assignment is fully usable without the callback,
            // not merely present in assignment()
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> consumer.assignment().contains(tp),
                    "Timed out before the partition was assigned again"
            );
            sendRecords(cluster, tp, totalRecords, 0L);
            consumeAndVerifyRecords(consumer, tp, totalRecords, 0);
            assertEquals(2, assignedCount.get(), "re-subscribing should not invoke the removed listener");
            assertEquals(1, revokedCount.get());
        }
        // close() gives up the assignment, again without invoking the removed listener
        assertThrows(IllegalStateException.class, consumer::assignment, "close() should have closed the consumer");
        assertEquals(1, revokedCount.get(), "close() should not invoke the removed listener");
        assertEquals(2, assignedCount.get());
    }

    private void triggerOnPartitionsAssignedConsumerAware(
            TopicPartition tp,
            Consumer<byte[], byte[]> consumer,
            BiConsumer<RebalanceConsumer, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        consumer.subscribe(List.of(topic));
        consumer.setRebalanceListener(new RebalanceListener() {
            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                if (partitions.contains(tp)) {
                    execute.accept(rc, partitions);
                    partitionsAssigned.set(true);
                }
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                onPartitionsRevoked(partitions, rc);
            }
        });
        ClientsTestUtils.pollUntilTrue(
                consumer,
                partitionsAssigned::get,
                "Timed out before expected rebalance completed"
        );
    }

    private void triggerOnPartitionsRevokedConsumerAware(
            TopicPartition tp,
            GroupProtocol protocol,
            BiConsumer<RebalanceConsumer, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        var partitionsRevoked = new AtomicBoolean(false);
        try (var consumer = createConsumer(protocol)) {
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        partitionsAssigned.set(true);
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        execute.accept(rc, partitions);
                        partitionsRevoked.set(true);
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    onPartitionsRevoked(partitions, rc);
                }
            });
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    partitionsAssigned::get,
                    "Timed out before expected rebalance completed"
            );
        }
        assertTrue(partitionsRevoked.get());
    }

    private void triggerOnPartitionsLost(
            TopicPartition tp,
            GroupProtocol protocol,
            boolean initializePosition,
            BiConsumer<RebalanceConsumer, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        triggerOnPartitionsLost(tp, protocol, "group-" + protocol, initializePosition, null, () -> true, execute);
    }

    private Consumer<byte[], byte[]> createOtherMember(String groupId) {
        return cluster.consumer(Map.of(
                GROUP_PROTOCOL_CONFIG, CONSUMER.name().toLowerCase(Locale.ROOT),
                GROUP_ID_CONFIG, groupId,
                ENABLE_AUTO_COMMIT_CONFIG, "false"));
    }

    private void triggerOnPartitionsLost(
            TopicPartition tp,
            GroupProtocol protocol,
            String groupId,
            boolean initializePosition,
            Consumer<byte[], byte[]> otherMember,
            Supplier<Boolean> afterLostCondition,
            BiConsumer<RebalanceConsumer, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        var partitionsLost = new AtomicBoolean(false);
        try (Consumer<byte[], byte[]> consumer = cluster.consumer(Map.of(
                GROUP_PROTOCOL_CONFIG, protocol.name().toLowerCase(Locale.ROOT),
                GROUP_ID_CONFIG, groupId,
                ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "3000"))) {
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    if (partitions.contains(tp)) {
                        partitionsAssigned.set(true);
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                    // close() may call this again for the same partitions.
                    if (partitions.contains(tp) && !partitionsLost.get()) {
                        execute.accept(rc, partitions);
                        partitionsLost.set(true);
                    }
                }
            });
            consumer.subscribe(List.of(topic));
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    partitionsAssigned::get,
                    "Timed out before expected rebalance completed"
            );
            if (initializePosition) {
                consumer.seekToEnd(List.of(tp));
                consumer.position(tp);
            }
            if (otherMember != null) {
                otherMember.subscribe(List.of(topic));
                ClientsTestUtils.pollUntilTrue(
                        otherMember,
                        () -> otherMember.groupMetadata().generationId() > 0,
                        "Timed out before the other member joined the group"
                );
            }
            var memberId = consumer.groupMetadata().memberId();
            try (Admin admin = cluster.admin()) {
                TestUtils.waitForCondition(
                        () -> admin.describeConsumerGroups(List.of(groupId)).all().get().get(groupId).members().stream()
                                .noneMatch(member -> member.consumerId().equals(memberId)),
                        "Timed out before the consumer was removed from the group"
                );
            }
            ClientsTestUtils.pollUntilTrue(
                    consumer,
                    () -> partitionsLost.get() && afterLostCondition.get(),
                    "Timed out before onPartitionsLost was invoked"
            );
        }
    }

    private void triggerOnPartitionsAssigned(
        TopicPartition tp,
        Consumer<byte[], byte[]> consumer,
        BiConsumer<Consumer<byte[], byte[]>, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        consumer.setRebalanceListener(new RebalanceListener() {
            @Override
            public void onPartitionsAssigned(
                    Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                // Make sure the partition used in the test is actually assigned before continuing.
                if (partitions.contains(tp)) {
                    execute.accept(consumer, partitions);
                    partitionsAssigned.set(true);
                }
            }

            @Override
            public void onPartitionsRevoked(
                    Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                // noop
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                onPartitionsRevoked(partitions, consumer);
            }
        });
        consumer.subscribe(List.of(topic));

        ClientsTestUtils.pollUntilTrue(
            consumer, 
            partitionsAssigned::get, 
            "Timed out before expected rebalance completed"
        );
    }

    private void triggerOnPartitionsRevoked(
        TopicPartition tp,
        GroupProtocol protocol,
        BiConsumer<Consumer<byte[], byte[]>, Collection<TopicPartition>> execute
    ) throws InterruptedException {
        var partitionsAssigned = new AtomicBoolean(false);
        var partitionsRevoked = new AtomicBoolean(false);
        try (var consumer = createConsumer(protocol)) {
            consumer.subscribe(List.of(topic));
            consumer.setRebalanceListener(new RebalanceListener() {
                @Override
                public void onPartitionsAssigned(
                        Collection<TopicPartition> partitions, RebalanceConsumer rebalanceConsumer) {
                    // Make sure the partition used in the test is actually assigned before continuing.
                    if (partitions.contains(tp)) {
                        partitionsAssigned.set(true);
                    }
                }

                @Override
                public void onPartitionsRevoked(
                        Collection<TopicPartition> partitions, RebalanceConsumer rebalanceConsumer) {
                    // Make sure the partition used in the test is actually revoked before continuing.
                    if (partitions.contains(tp)) {
                        execute.accept(consumer, partitions);
                        partitionsRevoked.set(true);
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                    onPartitionsRevoked(partitions, consumer);
                }
            });
            ClientsTestUtils.pollUntilTrue(
                consumer,
                partitionsAssigned::get,
                "Timed out before expected rebalance completed"
            );
        }
        assertTrue(partitionsRevoked.get());
    }

    @ClusterTest
    public void testClassicConsumerCloseAfterUnsubscribeDoesNotInvokeCallbacks() throws InterruptedException {
        testCloseAfterUnsubscribeDoesNotInvokeCallbacks(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerCloseAfterUnsubscribeDoesNotInvokeCallbacks() throws InterruptedException {
        testCloseAfterUnsubscribeDoesNotInvokeCallbacks(CONSUMER);
    }

    /**
     * unsubscribe() releases the assignment (onPartitionsRevoked), so a following close() owns no partitions and
     * must not invoke any rebalance callback.
     */
    private void testCloseAfterUnsubscribeDoesNotInvokeCallbacks(GroupProtocol groupProtocol) throws InterruptedException {
        var topicName = "close-after-unsubscribe";
        cluster.createTopic(topicName, 2, (short) 1);
        var bothPartitions = Set.of(new TopicPartition(topicName, 0), new TopicPartition(topicName, 1));

        var revokedCount = new AtomicInteger();
        var lostCount = new AtomicInteger();
        var listener = new RebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                revokedCount.incrementAndGet();
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer consumer) {
                lostCount.incrementAndGet();
            }
        };

        try (Consumer<byte[], byte[]> consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(listener);
            consumer.subscribe(List.of(topicName));
            ClientsTestUtils.awaitAssignment(consumer, bothPartitions);
            assertEquals(0, revokedCount.get());
            assertEquals(0, lostCount.get());

            consumer.unsubscribe();
            assertEquals(Set.of(), consumer.assignment());
            assertEquals(1, revokedCount.get(), "unsubscribe() should invoke onPartitionsRevoked once");
            assertEquals(0, lostCount.get(), "unsubscribe() should not invoke onPartitionsLost");

            consumer.close();
            assertEquals(1, revokedCount.get(), "close() after unsubscribe() should not invoke onPartitionsRevoked");
            assertEquals(0, lostCount.get(), "close() after unsubscribe() should not invoke onPartitionsLost");
        }
    }

    @ClusterTest
    @SuppressWarnings("removal")
    public void testClassicConsumerSubscribeWithoutListenerRemovesListener() throws InterruptedException {
        var topics = List.of(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerRemovesListener(CLASSIC,
            (consumer, listener) -> consumer.subscribe(topics, listener),
            consumer -> consumer.subscribe(topics));
    }

    @ClusterTest
    @SuppressWarnings("removal")
    public void testAsyncConsumerSubscribeWithoutListenerRemovesListener() throws InterruptedException {
        var topics = List.of(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerRemovesListener(CONSUMER,
            (consumer, listener) -> consumer.subscribe(topics, listener),
            consumer -> consumer.subscribe(topics));
    }

    @ClusterTest
    @SuppressWarnings("removal")
    public void testClassicConsumerPatternSubscribeWithoutListenerRemovesListener() throws InterruptedException {
        var pattern = Pattern.compile(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerRemovesListener(CLASSIC,
            (consumer, listener) -> consumer.subscribe(pattern, listener),
            consumer -> consumer.subscribe(pattern));
    }

    @ClusterTest
    @SuppressWarnings("removal")
    public void testAsyncConsumerPatternSubscribeWithoutListenerRemovesListener() throws InterruptedException {
        var pattern = Pattern.compile(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerRemovesListener(CONSUMER,
            (consumer, listener) -> consumer.subscribe(pattern, listener),
            consumer -> consumer.subscribe(pattern));
    }

    @ClusterTest
    @SuppressWarnings("removal")
    public void testAsyncConsumerRe2JPatternSubscribeWithoutListenerRemovesListener() throws InterruptedException {
        var pattern = new SubscriptionPattern(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerRemovesListener(CONSUMER,
            (consumer, listener) -> consumer.subscribe(pattern, listener),
            consumer -> consumer.subscribe(pattern));
    }

    @SuppressWarnings("removal")
    private void testSubscribeWithoutListenerRemovesListener(
        GroupProtocol groupProtocol,
        BiConsumer<Consumer<byte[], byte[]>, ConsumerRebalanceListener> subscribeWithListener,
        java.util.function.Consumer<Consumer<byte[], byte[]>> subscribeWithoutListener
    ) throws InterruptedException {
        cluster.createTopic(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 1, (short) 1);
        var partition = new TopicPartition(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 0);

        var revokedCount = new AtomicInteger();
        var listener = deprecatedRevokeCounter(partition, revokedCount);

        try (var consumer = createConsumer(groupProtocol)) {
            subscribeWithListener.accept(consumer, listener);
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "unsubscribe() should invoke the listener while it is registered");

            subscribeWithListener.accept(consumer, listener);
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            subscribeWithoutListener.accept(consumer);
            assertEquals(Set.of(partition), consumer.assignment());
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "unsubscribe() should not invoke the listener removed by subscribe without a listener");
        }
    }

    @ClusterTest
    public void testClassicConsumerPatternSubscribeWithoutListenerKeepsListenerFromSetter() throws InterruptedException {
        var pattern = Pattern.compile(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerKeepsListenerFromSetter(CLASSIC, consumer -> consumer.subscribe(pattern));
    }

    @ClusterTest
    public void testAsyncConsumerPatternSubscribeWithoutListenerKeepsListenerFromSetter() throws InterruptedException {
        var pattern = Pattern.compile(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerKeepsListenerFromSetter(CONSUMER, consumer -> consumer.subscribe(pattern));
    }

    @ClusterTest
    public void testAsyncConsumerRe2JPatternSubscribeWithoutListenerKeepsListenerFromSetter() throws InterruptedException {
        var pattern = new SubscriptionPattern(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        testSubscribeWithoutListenerKeepsListenerFromSetter(CONSUMER, consumer -> consumer.subscribe(pattern));
    }

    private void testSubscribeWithoutListenerKeepsListenerFromSetter(
        GroupProtocol groupProtocol,
        java.util.function.Consumer<Consumer<byte[], byte[]>> subscribeWithoutListener
    ) throws InterruptedException {
        cluster.createTopic(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 1, (short) 1);
        var partition = new TopicPartition(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 0);
        var revokedCount = new AtomicInteger();

        try (var consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(revokeCounter(partition, revokedCount));
            subscribeWithoutListener.accept(consumer);
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "subscribe without a listener should keep the listener set by setRebalanceListener()");
        }
    }

    @ClusterTest
    public void testClassicConsumerSubscribeWithoutListenerRemovesDeprecatedListenerThatOverrodeSetter() throws InterruptedException {
        testSubscribeWithoutListenerRemovesDeprecatedListenerThatOverrodeSetter(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerSubscribeWithoutListenerRemovesDeprecatedListenerThatOverrodeSetter() throws InterruptedException {
        testSubscribeWithoutListenerRemovesDeprecatedListenerThatOverrodeSetter(CONSUMER);
    }

    @SuppressWarnings("removal")
    private void testSubscribeWithoutListenerRemovesDeprecatedListenerThatOverrodeSetter(GroupProtocol groupProtocol) throws InterruptedException {
        cluster.createTopic(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 1, (short) 1);
        var partition = new TopicPartition(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 0);
        var topics = List.of(SUBSCRIBE_WITHOUT_LISTENER_TOPIC);
        var setterRevokedCount = new AtomicInteger();
        var subscribeRevokedCount = new AtomicInteger();

        try (var consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(revokeCounter(partition, setterRevokedCount));
            consumer.subscribe(topics, deprecatedRevokeCounter(partition, subscribeRevokedCount));
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.unsubscribe();
            assertEquals(0, setterRevokedCount.get(), "subscribe with a listener should replace the listener set by setRebalanceListener()");
            assertEquals(1, subscribeRevokedCount.get(), "unsubscribe() should invoke the listener registered by subscribe");

            consumer.subscribe(topics);
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.unsubscribe();
            assertEquals(0, setterRevokedCount.get(), "subscribe without a listener should not restore the listener set by setRebalanceListener()");
            assertEquals(1, subscribeRevokedCount.get(), "subscribe without a listener should remove the listener registered by subscribe");
        }
    }

    @ClusterTest
    public void testClassicConsumerSubscribeEmptyListKeepsListenerFromSetter() throws InterruptedException {
        testSubscribeEmptyListKeepsListenerFromSetter(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerSubscribeEmptyListKeepsListenerFromSetter() throws InterruptedException {
        testSubscribeEmptyListKeepsListenerFromSetter(CONSUMER);
    }

    private void testSubscribeEmptyListKeepsListenerFromSetter(GroupProtocol groupProtocol) throws InterruptedException {
        cluster.createTopic(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 1, (short) 1);
        var partition = new TopicPartition(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 0);
        var revokedCount = new AtomicInteger();

        try (var consumer = createConsumer(groupProtocol)) {
            consumer.setRebalanceListener(revokeCounter(partition, revokedCount));
            consumer.subscribe(List.of());
            consumer.subscribe(List.of(SUBSCRIBE_WITHOUT_LISTENER_TOPIC));
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.unsubscribe();
            assertEquals(1, revokedCount.get(), "subscribe with an empty list should keep the listener set by setRebalanceListener()");
        }
    }

    @ClusterTest
    public void testClassicConsumerSubscribeEmptyListInvokesDeprecatedListener() throws InterruptedException {
        testSubscribeEmptyListInvokesDeprecatedListener(CLASSIC);
    }

    @ClusterTest
    public void testAsyncConsumerSubscribeEmptyListInvokesDeprecatedListener() throws InterruptedException {
        testSubscribeEmptyListInvokesDeprecatedListener(CONSUMER);
    }

    @SuppressWarnings("removal")
    private void testSubscribeEmptyListInvokesDeprecatedListener(GroupProtocol groupProtocol) throws InterruptedException {
        cluster.createTopic(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 1, (short) 1);
        var partition = new TopicPartition(SUBSCRIBE_WITHOUT_LISTENER_TOPIC, 0);
        var revokedCount = new AtomicInteger();

        try (var consumer = createConsumer(groupProtocol)) {
            consumer.subscribe(List.of(SUBSCRIBE_WITHOUT_LISTENER_TOPIC), deprecatedRevokeCounter(partition, revokedCount));
            ClientsTestUtils.awaitAssignment(consumer, Set.of(partition));
            consumer.subscribe(List.of());
            assertEquals(1, revokedCount.get(), "subscribe with an empty list should invoke the listener while unsubscribing");
        }
    }

    private static RebalanceListener revokeCounter(TopicPartition partition, AtomicInteger revokedCount) {
        return new RebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                if (partitions.contains(partition)) {
                    revokedCount.incrementAndGet();
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions, RebalanceConsumer rc) {
                onPartitionsRevoked(partitions, rc);
            }
        };
    }

    @SuppressWarnings("removal")
    private static ConsumerRebalanceListener deprecatedRevokeCounter(TopicPartition partition, AtomicInteger revokedCount) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (partitions.contains(partition)) {
                    revokedCount.incrementAndGet();
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            }
        };
    }

    private Consumer<byte[], byte[]> createConsumer(GroupProtocol protocol) {
        return cluster.consumer(Map.of(
            GROUP_PROTOCOL_CONFIG, protocol.name().toLowerCase(Locale.ROOT),
            ENABLE_AUTO_COMMIT_CONFIG, "false"
        ));
    }

    private Consumer<byte[], byte[]> createClassicConsumerCooperativeProtocol() {
        return cluster.consumer(Map.of(
                GROUP_PROTOCOL_CONFIG, CLASSIC.name.toLowerCase(Locale.ROOT),
                ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
        ));
    }
}