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
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.coordinator.group.modern.ModernGroup;
import org.apache.kafka.timeline.SnapshotRegistry;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
     * A topic of the classic group, with the partitions that previously converted members own, as
     * assigned partitions or as partitions pending revocation.
     */
    private static final class ConvertedTopic {
        /**
         * The topic id.
         */
        private final Uuid id;

        /**
         * The number of partitions of the topic.
         */
        private final int partitionCount;

        /**
         * The partitions that previously converted members own, as assigned partitions or as
         * partitions pending revocation. A partition that is owned cannot get another owner.
         */
        private final BitSet ownedPartitions;

        /**
         * The number of partitions that are in the assignment of a previously converted member.
         */
        private int assignedPartitionCount = 0;

        private ConvertedTopic(Uuid id, int partitionCount) {
            this.id = id;
            this.partitionCount = partitionCount;
            this.ownedPartitions = new BitSet(partitionCount);
        }

        private Uuid id() {
            return id;
        }

        /**
         * @param partitionId The partition id.
         * @return Whether the partition exists in the topic.
         */
        private boolean hasPartition(int partitionId) {
            return partitionId >= 0 && partitionId < partitionCount;
        }

        /**
         * @param partitionId The partition id.
         * @return Whether a previously converted member owns the partition.
         */
        private boolean isOwned(int partitionId) {
            return ownedPartitions.get(partitionId);
        }

        /**
         * Adds a partition that is in the assignment of a member to the owned partitions. The
         * partition must exist and must not be owned yet.
         *
         * @param partitionId The partition id.
         */
        private void addAssignedPartition(int partitionId) {
            ownedPartitions.set(partitionId);
            assignedPartitionCount++;
        }

        /**
         * Adds a partition pending revocation to the owned partitions.
         *
         * @param partitionId The partition id.
         */
        private void addPartitionPendingRevocation(int partitionId) {
            ownedPartitions.set(partitionId);
        }

        /**
         * Checks whether a partition of the topic is not in the assignment of any previously
         * converted member, either because no member owns it or because it is pending revocation.
         *
         * @return Whether a partition of the topic is not in any assignment.
         */
        private boolean hasUnassignedPartitions() {
            return assignedPartitionCount < partitionCount;
        }
    }

    /**
     * The log context.
     */
    private final LogContext logContext;

    /**
     * The snapshot registry of the consumer group.
     */
    private final SnapshotRegistry snapshotRegistry;

    /**
     * The topics of the members, by name.
     */
    private final Map<String, ConvertedTopic> topics = new HashMap<>();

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
     * Whether a partition was dropped from the assignment of a member because it is already in an
     * assignment: the assignment of a previously converted member, or the same assignment when it
     * lists the partition twice.
     */
    private boolean hasPartitionsAssignedToMultipleMembers = false;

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
     * Creates a new consumer group according to the classic group. The target assignment epoch is
     * the generation of the classic group, or 1 at generation 0. The group epoch is bumped above it
     * when the consumer group needs a new target assignment: when the classic group is rebalancing,
     * or when its last assignment assigns a partition to several members or leaves a subscribed
     * partition unassigned. The converter keeps the partitions that the converted members own, so
     * this method must be called only once.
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
        consumerGroup.setTargetAssignmentMetadata(targetAssignmentEpoch, 0L);

        // The assignments of all the members are converted before the partitions that the members
        // report as owned, so that a partition in an assignment stays with its assigned member
        // whatever the order of the members.
        Map<String, Map<Uuid, Set<Integer>>> assignedPartitionsByMember = Utils.newHashMap(classicGroup.numMembers());
        for (ClassicGroupMember classicGroupMember : classicGroup.allMembers()) {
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
                assignedPartitions = convertAssignedPartitions(assignment);
            }

            assignedPartitionsByMember.put(classicGroupMember.memberId(), assignedPartitions);
        }

        // The classic group has no selected protocol before its first join phase completes.
        String selectedProtocol = classicGroup.protocolName().orElse(null);
        for (ClassicGroupMember classicGroupMember : classicGroup.allMembers()) {
            Map<Uuid, Set<Integer>> assignedPartitions = assignedPartitionsByMember.get(classicGroupMember.memberId());

            // The classic group names its selected protocol in its JoinGroup responses, and the
            // consumer group checks the SyncGroup request of a classic member against the first
            // protocol stored for the member. The selected protocol is therefore stored first when
            // the member lists it.
            List<ConsumerGroupMemberMetadataValue.ClassicProtocol> supportedProtocols = ConsumerGroupMember.classicProtocolListFromJoinRequestProtocolCollection(
                classicGroupMember.supportedProtocols()
            );
            for (int i = 0; i < supportedProtocols.size(); i++) {
                if (supportedProtocols.get(i).name().equals(selectedProtocol)) {
                    supportedProtocols.add(0, supportedProtocols.remove(i));
                    break;
                }
            }

            // Every member is guaranteed to have metadata set when it joins, so we don't check for
            // empty subscription here. The protocols of a member can have different subscriptions,
            // for instance when only some of them report the owned partitions. The subscription of
            // the selected protocol is used, as the leader of the classic group received it, or
            // the subscription of the first protocol when the member does not list the selected
            // protocol.
            ConsumerProtocolSubscription subscription = ConsumerProtocol.deserializeConsumerProtocolSubscription(
                ByteBuffer.wrap(supportedProtocols.get(0).metadata())
            );

            Map<Uuid, Set<Integer>> partitionsPendingRevocation = convertPartitionsPendingRevocation(
                subscription.ownedPartitions()
            );

            // The target assignment and the assigned partitions of each member are set based on the
            // last assignment of the classic group. All the members are put in the Stable state,
            // except those that still own partitions that are not in their assignment. If the
            // classic group was in Preparing Rebalance or Completing Rebalance states, the classic
            // members are asked to rejoin the group to re-trigger a rebalance or collect their
            // assignments.
            ConsumerGroupMember newMember = new ConsumerGroupMember.Builder(classicGroupMember.memberId())
                .setMemberEpoch(targetAssignmentEpoch)
                .setState(partitionsPendingRevocation.isEmpty() ? MemberState.STABLE : MemberState.UNREVOKED_PARTITIONS)
                .setPreviousMemberEpoch(targetAssignmentEpoch)
                .setInstanceId(classicGroupMember.groupInstanceId().orElse(null))
                .setRackId(toOptional(subscription.rackId()).orElse(null))
                .setRebalanceTimeoutMs(classicGroupMember.rebalanceTimeoutMs())
                .setClientId(classicGroupMember.clientId())
                .setClientHost(classicGroupMember.clientHost())
                .setSubscribedTopicNames(subscription.topics())
                .setAssignedPartitions(Utils.toAssignmentWithEpochs(assignedPartitions, targetAssignmentEpoch))
                .setPartitionsPendingRevocation(partitionsPendingRevocation.isEmpty() ? Map.of() :
                    Utils.toAssignmentWithEpochs(partitionsPendingRevocation, targetAssignmentEpoch))
                .setClassicMemberMetadata(
                    new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                        .setSessionTimeoutMs(classicGroupMember.sessionTimeoutMs())
                        .setSupportedProtocols(supportedProtocols)
                )
                .build();
            consumerGroup.updateTargetAssignment(newMember.memberId(), new Assignment(assignedPartitions));
            consumerGroup.updateMember(newMember);
        }

        consumerGroup.setMetadataHash(ModernGroup.computeMetadataHash(
            consumerGroup.subscribedTopicNames(),
            topicHashCache,
            metadataImage
        ));

        // The group epoch is set last, because whether the consumer group needs a new target
        // assignment depends on the partitions that the converted members own and on their
        // subscriptions.
        int groupEpoch = needsNewTargetAssignment(consumerGroup) ? targetAssignmentEpoch + 1 : targetAssignmentEpoch;
        consumerGroup.setGroupEpoch(groupEpoch);

        return consumerGroup;
    }

    /**
     * Checks whether the consumer group needs a new target assignment, in which case its group
     * epoch is bumped above the target assignment epoch and the classic members are asked to
     * rejoin. Otherwise, the last assignment of the classic group stays the target assignment.
     *
     * @param consumerGroup The consumer group that the members were converted into.
     * @return Whether the consumer group needs a new target assignment.
     */
    private boolean needsNewTargetAssignment(ConsumerGroup consumerGroup) {
        return switch (classicGroup.currentState()) {
            // A new assignment is expected. In Completing Rebalance, the generation was already
            // bumped when the join phase completed, but the members have not received its
            // assignment yet. The members may have already observed the bumped generation id in
            // their JoinGroup responses and will send it in their SyncGroup and Heartbeat requests,
            // so the generation id stays their member epoch and the target assignment epoch.
            case PREPARING_REBALANCE, COMPLETING_REBALANCE -> true;

            // A partition assigned to several members stays with the first converted member that
            // owns it, and the other members must revoke it. The last assignment can also leave
            // subscribed partitions unassigned, for instance while the cooperative protocol moves a
            // partition between members, or before the leader sees new partitions of a topic. The
            // previous owner of a moving partition keeps it as pending revocation.
            case STABLE -> hasPartitionsAssignedToMultipleMembers ||
                hasUnassignedPartitions(consumerGroup.subscribedTopicNames().keySet());

            // An Empty or Dead classic group has no members, so there is nothing to assign.
            case EMPTY, DEAD -> false;
        };
    }

    /**
     * Returns the topic with the given name, or null if it does not exist in the metadata image.
     * The topic is looked up in the metadata image the first time only.
     *
     * @param topicName The topic name.
     * @return The topic, or null if it does not exist.
     */
    private ConvertedTopic topic(String topicName) {
        ConvertedTopic topic = topics.get(topicName);
        if (topic == null) {
            Optional<CoordinatorMetadataImage.TopicMetadata> topicMetadata = metadataImage.topicMetadata(topicName);
            if (topicMetadata.isEmpty()) {
                return null;
            }
            topic = new ConvertedTopic(topicMetadata.get().id(), topicMetadata.get().partitionCount());
            topics.put(topicName, topic);
        }

        return topic;
    }

    /**
     * Checks whether a partition of one of the given topics is not in the assignment of any member.
     *
     * @param topicNames The topic names.
     * @return Whether a partition of one of the topics is not in any assignment.
     */
    private boolean hasUnassignedPartitions(Set<String> topicNames) {
        for (String topicName : topicNames) {
            ConvertedTopic topic = topic(topicName);
            if (topic != null && topic.hasUnassignedPartitions()) {
                return true;
            }
        }

        return false;
    }

    /**
     * Converts the assignment of a member of the classic group to a map of topic id and partition
     * set. The topics and the partitions that do not exist in the metadata image are dropped. The
     * assignment refers to topics by name, so it can have partitions of a topic that was re-created
     * with fewer partitions.
     *
     * A client-side assignor can assign a partition to more than one member, which a consumer
     * group does not allow. The partition stays with the first converted member that owns it and
     * is dropped from the assignment of the other members. The consumer group then needs a new
     * target assignment, and the classic members rejoin, which makes the other members revoke the
     * partition.
     *
     * @param assignment        The assignment of the member in the classic group.
     * @return The converted map.
     */
    private Map<Uuid, Set<Integer>> convertAssignedPartitions(
        ConsumerProtocolAssignment assignment
    ) {
        Map<Uuid, Set<Integer>> assignedPartitions = Utils.newHashMap(assignment.assignedPartitions().size());

        for (ConsumerProtocolAssignment.TopicPartition topicPartitions : assignment.assignedPartitions()) {
            ConvertedTopic topic = topic(topicPartitions.topic());
            if (topic == null) {
                continue;
            }
            Uuid topicId = topic.id();

            Set<Integer> partitions = assignedPartitions.get(topicId);
            boolean newTopic = partitions == null;
            if (newTopic) {
                partitions = Utils.newHashSet(topicPartitions.partitions().size());
            }

            for (int partitionId : topicPartitions.partitions()) {
                if (!topic.hasPartition(partitionId)) {
                    // The partition does not exist, so it is dropped from the assignment.
                } else if (!topic.isOwned(partitionId)) {
                    // No previously converted member owns the partition, so this member gets it.
                    topic.addAssignedPartition(partitionId);
                    partitions.add(partitionId);
                } else {
                    // This member or a previously converted member has the partition in its
                    // assignment and keeps it, so it is dropped from this assignment and the
                    // consumer group needs a new target assignment.
                    hasPartitionsAssignedToMultipleMembers = true;
                }
            }

            if (newTopic && !partitions.isEmpty()) {
                assignedPartitions.put(topicId, partitions);
            }
        }

        return assignedPartitions;
    }

    /**
     * Converts the partitions that a member of the classic group reports as owned in its last
     * JoinGroup to a map of topic id and partition set, leaving out those that are in the
     * assignment of any member or that a previously converted member reports. With the cooperative
     * protocol, the last assignment of the classic group leaves out the partitions that move to
     * another member. Their previous owner keeps them until it handles the SyncGroup response that
     * carries this assignment, which the Java consumer does in its next poll. If a new rebalance
     * starts before its SyncGroup, the member never gets this assignment and keeps them until a
     * later one. Such a partition stays with this member as pending revocation, so no other member
     * gets it before this member revokes it. A partition reported by several members stays with
     * the first converted member that reports it. The topics and the partitions that do not exist
     * in the metadata image are dropped.
     *
     * A partition that a member reports as owned can be in the assignment of another member, for
     * instance when the sticky assignors keep a partition that two members claim at different
     * generations with the member of the newest generation. The partition then stays with the
     * member that has it in its assignment, and the reporting member revokes it when it handles its
     * assignment, as in the classic group.
     *
     * @param ownedPartitions   The partitions that the member reports as owned.
     * @return The partitions pending revocation.
     */
    private Map<Uuid, Set<Integer>> convertPartitionsPendingRevocation(
        ConsumerProtocolSubscription.TopicPartitionCollection ownedPartitions
    ) {
        Map<Uuid, Set<Integer>> partitionsPendingRevocation = Map.of();

        for (ConsumerProtocolSubscription.TopicPartition topicPartitions : ownedPartitions) {
            ConvertedTopic topic = topic(topicPartitions.topic());
            if (topic == null) {
                continue;
            }
            Uuid topicId = topic.id();

            for (int partitionId : topicPartitions.partitions()) {
                if (!topic.hasPartition(partitionId) || topic.isOwned(partitionId)) {
                    continue;
                }
                topic.addPartitionPendingRevocation(partitionId);
                if (partitionsPendingRevocation.isEmpty()) {
                    partitionsPendingRevocation = new HashMap<>();
                }
                Set<Integer> partitions = partitionsPendingRevocation.get(topicId);
                if (partitions == null) {
                    partitions = new HashSet<>();
                    partitionsPendingRevocation.put(topicId, partitions);
                }
                partitions.add(partitionId);
            }
        }

        return partitionsPendingRevocation;
    }
}
