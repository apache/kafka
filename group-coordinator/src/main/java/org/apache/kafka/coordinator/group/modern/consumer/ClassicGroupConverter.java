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
package org.apache.kafka.coordinator.group.modern.consumer;

import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ConsumerProtocolAssignment;
import org.apache.kafka.common.message.ConsumerProtocolSubscription;
import org.apache.kafka.common.protocol.types.SchemaException;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.group.Utils;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.ModernGroup;
import org.apache.kafka.timeline.SnapshotRegistry;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.kafka.coordinator.group.Utils.toOptional;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupMember.EMPTY_ASSIGNMENT;

/**
 * The ClassicGroupConverter class converts a classic group to a consumer group, when a member
 * that uses the consumer protocol joins it. The members and the target assignment of the consumer
 * group are built from the subscriptions and the last assignment of the classic group.
 */
public class ClassicGroupConverter {
    /**
     * The log context.
     */
    private final LogContext logContext;

    /**
     * The snapshot registry of the consumer group.
     */
    private final SnapshotRegistry snapshotRegistry;

    /**
     * The classic group to convert.
     */
    private ClassicGroup classicGroup;

    /**
     * The cache for topic hashes.
     */
    private Map<String, Long> topicHashCache;

    /**
     * The metadata image.
     */
    private CoordinatorMetadataImage metadataImage;

    /**
     * Constructs the ClassicGroupConverter.
     *
     * @param logContext        The log context.
     * @param snapshotRegistry  The snapshot registry of the consumer group.
     */
    public ClassicGroupConverter(
        LogContext logContext,
        SnapshotRegistry snapshotRegistry
    ) {
        this.logContext = Objects.requireNonNull(logContext);
        this.snapshotRegistry = Objects.requireNonNull(snapshotRegistry);
    }

    /**
     * Sets the classic group to convert.
     *
     * @param classicGroup  The classic group.
     * @return This object.
     */
    public ClassicGroupConverter withClassicGroup(
        ClassicGroup classicGroup
    ) {
        this.classicGroup = classicGroup;
        return this;
    }

    /**
     * Sets the cache for topic hashes.
     *
     * @param topicHashCache    The cache for topic hashes.
     * @return This object.
     */
    public ClassicGroupConverter withTopicHashCache(
        Map<String, Long> topicHashCache
    ) {
        this.topicHashCache = topicHashCache;
        return this;
    }

    /**
     * Sets the metadata image.
     *
     * @param metadataImage The current metadata image for the Kafka cluster.
     * @return This object.
     */
    public ClassicGroupConverter withMetadataImage(
        CoordinatorMetadataImage metadataImage
    ) {
        this.metadataImage = metadataImage;
        return this;
    }

    /**
     * Creates a new consumer group according to the classic group.
     *
     * @return The created ConsumerGroup.
     *
     * @throws SchemaException if any member's subscription or assignment cannot be deserialized.
     * @throws UnsupportedVersionException if userData from a custom assignor would be lost.
     */
    public ConsumerGroup build() {
        Objects.requireNonNull(classicGroup);
        Objects.requireNonNull(topicHashCache);
        Objects.requireNonNull(metadataImage);

        String groupId = classicGroup.groupId();
        ConsumerGroup consumerGroup = new ConsumerGroup(logContext, snapshotRegistry, groupId);

        // When the classic group is at generation 0, the target assignment epoch is bumped to 1, to keep
        // new members out of epoch 0 when the assignor is offloaded and the new target assignment is not
        // ready yet. Epoch 0 is reserved to signal a joining member in consumer group heartbeats and
        // cannot be given to a member.
        int targetAssignmentEpoch = Math.max(classicGroup.generationId(), 1);
        int groupEpoch = switch (classicGroup.currentState()) {
            case EMPTY, STABLE, DEAD -> targetAssignmentEpoch;
            case PREPARING_REBALANCE -> targetAssignmentEpoch + 1; // We are expecting a new assignment.
            case COMPLETING_REBALANCE -> {
                // We are expecting a new assignment. The generation was already bumped when the join
                // phase completed, but the members have not received its assignment yet. The members
                // may have already observed the bumped generation id in their JoinGroup responses and
                // will send it in their SyncGroup and Heartbeat requests. We must keep the generation id
                // as their member epoch and the target assignment epoch, and bump the group epoch
                // a second time to compute a new target assignment.
                yield targetAssignmentEpoch + 1;
            }
        };
        consumerGroup.setGroupEpoch(groupEpoch);
        consumerGroup.setTargetAssignmentMetadata(targetAssignmentEpoch, 0L);

        classicGroup.allMembers().forEach(classicGroupMember -> {
            // The assigned partition can be empty if the member just joined and has never synced.
            // We should accept the empty assignment.
            Map<Uuid, Set<Integer>> assignedPartitions;
            if (Arrays.equals(classicGroupMember.assignment(), EMPTY_ASSIGNMENT)) {
                assignedPartitions = Map.of();
            } else {
                ConsumerProtocolAssignment assignment = ConsumerProtocol.deserializeConsumerProtocolAssignment(
                    ByteBuffer.wrap(classicGroupMember.assignment())
                );
                if (assignment.userData() != null && assignment.userData().hasRemaining()) {
                    throw new UnsupportedVersionException("userData from a custom assignor would be lost");
                }
                assignedPartitions = toTopicPartitionMap(assignment, metadataImage);
            }

            // Every member is guaranteed to have metadata set when it joins, so we don't check for
            // empty subscription here. All the protocols of a member have the same subscription,
            // so the first one is used.
            ConsumerProtocolSubscription subscription = ConsumerProtocol.deserializeConsumerProtocolSubscription(
                ByteBuffer.wrap(classicGroupMember.supportedProtocols().iterator().next().metadata())
            );

            // The target assignment and the assigned partitions of each member are set based on the last
            // assignment of the classic group. All the members are put in the Stable state. If the classic
            // group was in Preparing Rebalance or Completing Rebalance states, the classic members are
            // asked to rejoin the group to re-trigger a rebalance or collect their assignments.
            ConsumerGroupMember newMember = new ConsumerGroupMember.Builder(classicGroupMember.memberId())
                .setMemberEpoch(targetAssignmentEpoch)
                .setState(MemberState.STABLE)
                .setPreviousMemberEpoch(targetAssignmentEpoch)
                .setInstanceId(classicGroupMember.groupInstanceId().orElse(null))
                .setRackId(toOptional(subscription.rackId()).orElse(null))
                .setRebalanceTimeoutMs(classicGroupMember.rebalanceTimeoutMs())
                .setClientId(classicGroupMember.clientId())
                .setClientHost(classicGroupMember.clientHost())
                .setSubscribedTopicNames(subscription.topics())
                .setAssignedPartitions(Utils.toAssignmentWithEpochs(assignedPartitions, targetAssignmentEpoch))
                .setClassicMemberMetadata(
                    new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                        .setSessionTimeoutMs(classicGroupMember.sessionTimeoutMs())
                        .setSupportedProtocols(ConsumerGroupMember.classicProtocolListFromJoinRequestProtocolCollection(
                            classicGroupMember.supportedProtocols()
                        ))
                )
                .build();
            consumerGroup.updateTargetAssignment(newMember.memberId(), new Assignment(assignedPartitions));
            consumerGroup.updateMember(newMember);
        });

        consumerGroup.setMetadataHash(ModernGroup.computeMetadataHash(
            consumerGroup.subscribedTopicNames(),
            topicHashCache,
            metadataImage
        ));

        return consumerGroup;
    }

    /**
     * Converts a ConsumerProtocolAssignment to a map of topic id and partition set. The topics and
     * the partitions that do not exist in the metadata image are dropped. The assignment refers to
     * topics by name, so it can have partitions of a topic that was re-created with fewer
     * partitions.
     *
     * @param consumerProtocolAssignment The ConsumerProtocolAssignment.
     * @param metadataImage              The Metadata image.
     * @return The converted map.
     */
    private static Map<Uuid, Set<Integer>> toTopicPartitionMap(
        ConsumerProtocolAssignment consumerProtocolAssignment,
        CoordinatorMetadataImage metadataImage
    ) {
        Map<Uuid, Set<Integer>> topicPartitionMap = new HashMap<>();
        consumerProtocolAssignment.assignedPartitions().forEach(topicPartition -> {
            metadataImage.topicMetadata(topicPartition.topic()).ifPresent(topicMetadata -> {
                Set<Integer> partitions = Utils.newHashSet(topicPartition.partitions().size());
                for (int partition : topicPartition.partitions()) {
                    if (partition >= 0 && partition < topicMetadata.partitionCount()) {
                        partitions.add(partition);
                    }
                }
                if (!partitions.isEmpty()) {
                    topicPartitionMap.put(topicMetadata.id(), partitions);
                }
            });
        });
        return topicPartitionMap;
    }
}
