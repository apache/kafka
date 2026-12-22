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

import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor;
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.ConsumerProtocolAssignment;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.MetadataImageBuilder;
import org.apache.kafka.coordinator.group.classic.ClassicGroup;
import org.apache.kafka.coordinator.group.classic.ClassicGroupMember;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMemberMetadataValue;
import org.apache.kafka.coordinator.group.modern.Assignment;
import org.apache.kafka.coordinator.group.modern.MemberState;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkAssignment;
import static org.apache.kafka.coordinator.group.AssignmentTestUtil.mkTopicAssignment;
import static org.apache.kafka.coordinator.group.GroupMetadataManagerTestContext.toConsumerProtocol;
import static org.apache.kafka.coordinator.group.Utils.computeGroupHash;
import static org.apache.kafka.coordinator.group.Utils.computeTopicHash;
import static org.apache.kafka.coordinator.group.Utils.toAssignmentWithEpochs;
import static org.apache.kafka.coordinator.group.classic.ClassicGroupState.STABLE;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class ClassicGroupConverterTest {
    private static final String GROUP_ID = "group-id";
    private static final Uuid FOO_TOPIC_ID = Uuid.randomUuid();
    private static final String FOO_TOPIC_NAME = "foo";
    private static final Uuid BAR_TOPIC_ID = Uuid.randomUuid();
    private static final String BAR_TOPIC_NAME = "bar";
    private static final String UNKNOWN_TOPIC_NAME = "baz";
    private static final CoordinatorMetadataImage METADATA_IMAGE = new MetadataImageBuilder()
        .addTopic(FOO_TOPIC_ID, FOO_TOPIC_NAME, 2)
        .addTopic(BAR_TOPIC_ID, BAR_TOPIC_NAME, 1)
        .addRacks()
        .buildCoordinatorMetadataImage();

    @Test
    public void testBuild() {
        MockTime time = new MockTime();
        LogContext logContext = new LogContext();
        String groupId = "group-id";
        String memberId = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";
        Uuid barTopicId = Uuid.randomUuid();
        String barTopicName = "bar";

        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 1)
            .addTopic(barTopicId, barTopicName, 1)
            .addRacks()
            .buildCoordinatorMetadataImage();

        ClassicGroup classicGroup = new ClassicGroup(
            logContext,
            groupId,
            STABLE,
            time,
            10,
            Optional.of(ConsumerProtocol.PROTOCOL_TYPE),
            Optional.of("range"),
            Optional.empty(),
            Optional.of(time.milliseconds())
        );

        ClassicGroupMember member = new ClassicGroupMember(
            memberId,
            Optional.empty(),
            "client-id",
            "client-host",
            5000,
            500,
            ConsumerProtocol.PROTOCOL_TYPE,
            new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                new JoinGroupRequestData.JoinGroupRequestProtocol()
                    .setName("range")
                    .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
                            Arrays.asList(fooTopicName, barTopicName),
                            null,
                            Arrays.asList(
                                new TopicPartition(fooTopicName, 0),
                                new TopicPartition(barTopicName, 0))))))
            ).iterator()),
            Utils.toArray(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(Arrays.asList(
                new TopicPartition(fooTopicName, 0),
                new TopicPartition(barTopicName, 0)
            ))))
        );
        classicGroup.add(member);

        ConsumerGroup consumerGroup = new ClassicGroupConverter(logContext, new SnapshotRegistry(logContext))
            .withClassicGroup(classicGroup)
            .withTopicHashCache(new HashMap<>())
            .withMetadataImage(metadataImage)
            .build();

        ConsumerGroup expectedConsumerGroup = new ConsumerGroup(
            new LogContext(), 
            new SnapshotRegistry(logContext),
            groupId
        );
        expectedConsumerGroup.setGroupEpoch(10);
        expectedConsumerGroup.setTargetAssignmentMetadata(10, 0L);
        expectedConsumerGroup.updateTargetAssignment(memberId, new Assignment(mkAssignment(
            mkTopicAssignment(fooTopicId, 0)
        )));
        expectedConsumerGroup.setMetadataHash(computeGroupHash(Map.of(
            fooTopicName, computeTopicHash(fooTopicName, metadataImage),
            barTopicName, computeTopicHash(barTopicName, metadataImage)
        )));
        expectedConsumerGroup.updateMember(new ConsumerGroupMember.Builder(memberId)
            .setMemberEpoch(classicGroup.generationId())
            .setState(MemberState.STABLE)
            .setPreviousMemberEpoch(classicGroup.generationId())
            .setInstanceId(null)
            .setRackId(null)
            .setRebalanceTimeoutMs(member.rebalanceTimeoutMs())
            .setClientId(member.clientId())
            .setClientHost(member.clientHost())
            .setSubscribedTopicNames(Arrays.asList(fooTopicName, barTopicName))
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(
                mkTopicAssignment(fooTopicId, 0),
                mkTopicAssignment(barTopicId, 0)), classicGroup.generationId()))
            .setClassicMemberMetadata(
                new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                    .setSessionTimeoutMs(member.sessionTimeoutMs())
                    .setSupportedProtocols(List.of(
                        new ConsumerGroupMemberMetadataValue.ClassicProtocol()
                            .setName("range")
                            .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
                                Arrays.asList(fooTopicName, barTopicName),
                                null,
                                Arrays.asList(
                                    new TopicPartition(fooTopicName, 0),
                                    new TopicPartition(barTopicName, 0)))))))))
            .build());

        assertEquals(expectedConsumerGroup.groupId(), consumerGroup.groupId());
        assertEquals(expectedConsumerGroup.groupEpoch(), consumerGroup.groupEpoch());
        assertEquals(expectedConsumerGroup.assignmentEpoch(), consumerGroup.assignmentEpoch());
        assertEquals(expectedConsumerGroup.assignmentTimestamp(), consumerGroup.assignmentTimestamp());
        assertEquals(expectedConsumerGroup.state(), consumerGroup.state());
        assertEquals(
            expectedConsumerGroup.preferredServerAssignor(List.of("uniform", "range")),
            consumerGroup.preferredServerAssignor(List.of("uniform", "range"))
        );
        assertEquals(expectedConsumerGroup.members(), consumerGroup.members());
    }

    @Test
    public void testBuildAfterTopicRecreatedWithFewerPartitions() {
        MockTime time = new MockTime();
        LogContext logContext = new LogContext();
        String groupId = "group-id";
        String memberId1 = Uuid.randomUuid().toString();
        String memberId2 = Uuid.randomUuid().toString();

        Uuid fooTopicId = Uuid.randomUuid();
        String fooTopicName = "foo";

        // Topic foo was re-created with 2 partitions.
        CoordinatorMetadataImage metadataImage = new MetadataImageBuilder()
            .addTopic(fooTopicId, fooTopicName, 2)
            .buildCoordinatorMetadataImage();

        ClassicGroup classicGroup = new ClassicGroup(
            logContext,
            groupId,
            STABLE,
            time,
            10,
            Optional.of(ConsumerProtocol.PROTOCOL_TYPE),
            Optional.of("range"),
            Optional.empty(),
            Optional.of(time.milliseconds())
        );

        JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols = new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
            new JoinGroupRequestData.JoinGroupRequestProtocol()
                .setName("range")
                .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(new ConsumerPartitionAssignor.Subscription(
                    List.of(fooTopicName)
                ))))
        ).iterator());

        // The members were assigned the 4 partitions of foo before foo was re-created.
        ClassicGroupMember member1 = new ClassicGroupMember(
            memberId1,
            Optional.empty(),
            "client-id",
            "client-host",
            5000,
            500,
            ConsumerProtocol.PROTOCOL_TYPE,
            protocols,
            Utils.toArray(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(
                new TopicPartition(fooTopicName, 0),
                new TopicPartition(fooTopicName, 1)
            ))))
        );
        ClassicGroupMember member2 = new ClassicGroupMember(
            memberId2,
            Optional.empty(),
            "client-id",
            "client-host",
            5000,
            500,
            ConsumerProtocol.PROTOCOL_TYPE,
            protocols,
            Utils.toArray(ConsumerProtocol.serializeAssignment(new ConsumerPartitionAssignor.Assignment(List.of(
                new TopicPartition(fooTopicName, 2),
                new TopicPartition(fooTopicName, 3)
            ))))
        );
        classicGroup.add(member1);
        classicGroup.add(member2);

        ConsumerGroup consumerGroup = new ClassicGroupConverter(logContext, new SnapshotRegistry(logContext))
            .withClassicGroup(classicGroup)
            .withTopicHashCache(new HashMap<>())
            .withMetadataImage(metadataImage)
            .build();

        // The partitions that do not exist in foo are dropped from the assignments.
        ConsumerGroupMember expectedMember1 = new ConsumerGroupMember.Builder(memberId1)
            .setMemberEpoch(classicGroup.generationId())
            .setState(MemberState.STABLE)
            .setPreviousMemberEpoch(classicGroup.generationId())
            .setRebalanceTimeoutMs(5000)
            .setClientId("client-id")
            .setClientHost("client-host")
            .setSubscribedTopicNames(List.of(fooTopicName))
            .setAssignedPartitions(toAssignmentWithEpochs(mkAssignment(
                mkTopicAssignment(fooTopicId, 0, 1)), classicGroup.generationId()))
            .setClassicMemberMetadata(
                new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                    .setSessionTimeoutMs(500)
                    .setSupportedProtocols(ConsumerGroupMember.classicProtocolListFromJoinRequestProtocolCollection(protocols))
            )
            .build();
        ConsumerGroupMember expectedMember2 = new ConsumerGroupMember.Builder(expectedMember1, memberId2)
            .setAssignedPartitions(Map.of())
            .build();

        assertEquals(
            Map.of(
                memberId1, expectedMember1,
                memberId2, expectedMember2
            ),
            consumerGroup.members()
        );
        assertEquals(
            Map.of(
                memberId1, new Assignment(mkAssignment(mkTopicAssignment(fooTopicId, 0, 1))),
                memberId2, new Assignment(Map.of())
            ),
            consumerGroup.targetAssignment()
        );
    }

    @ParameterizedTest
    @CsvSource({
        // The state and the generation of the classic group. The member reported its partitions in
        // its last JoinGroup, and the last assignment left some of them out: the member never got
        // that assignment because a new rebalance started. The case of a Stable group, where the
        // member has not revoked them yet, is in testBuildWithSubscribedPartitionsInNoAssignment.
        "PREPARING_REBALANCE, 10",
        "COMPLETING_REBALANCE, 11"
    })
    public void testBuildWithOwnedPartitionsInNoAssignment(ClassicGroupState state, int generationId) {
        // The member owns foo-0 and foo-1. The assignment gives it bar-0 instead, because foo moves
        // to other members.
        ClassicGroupMember member = classicGroupMember(
            "member",
            List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
            List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
            serializeAssignment(new TopicPartition(BAR_TOPIC_NAME, 0))
        );

        // The member keeps foo-0 and foo-1 as partitions pending revocation.
        Map<Uuid, Set<Integer>> assignment = Map.of(BAR_TOPIC_ID, Set.of(0));
        assertGroup(
            generationId + 1,
            generationId,
            Map.of("member", expectedMember(
                member,
                null,
                List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
                assignment,
                Map.of(FOO_TOPIC_ID, Set.of(0, 1)),
                generationId
            )),
            Map.of("member", new Assignment(assignment)),
            metadataHash(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
            convert(classicGroup(state, generationId, member))
        );
    }

    @Test
    public void testBuildDropsReportedPartitionsThatDoNotExist() {
        // The member is assigned every partition and reports them as owned, with a negative
        // partition, a partition beyond the partition count of foo and a partition of a topic that
        // does not exist.
        ClassicGroupMember member = classicGroupMember(
            "member",
            List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
            List.of(
                new TopicPartition(FOO_TOPIC_NAME, -1),
                new TopicPartition(FOO_TOPIC_NAME, 0),
                new TopicPartition(FOO_TOPIC_NAME, 1),
                new TopicPartition(FOO_TOPIC_NAME, 5),
                new TopicPartition(BAR_TOPIC_NAME, 0),
                new TopicPartition(UNKNOWN_TOPIC_NAME, 0)
            ),
            serializeAssignment(
                new TopicPartition(FOO_TOPIC_NAME, 0),
                new TopicPartition(FOO_TOPIC_NAME, 1),
                new TopicPartition(BAR_TOPIC_NAME, 0)
            )
        );

        // The partitions that do not exist are dropped, so the member is Stable with no partitions
        // pending revocation, and the last assignment stays the target assignment.
        Map<Uuid, Set<Integer>> assignment = Map.of(FOO_TOPIC_ID, Set.of(0, 1), BAR_TOPIC_ID, Set.of(0));
        assertGroup(
            10,
            10,
            Map.of("member", expectedMember(
                member,
                null,
                List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
                assignment,
                Map.of(),
                10
            )),
            Map.of("member", new Assignment(assignment)),
            metadataHash(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
            convert(classicGroup(ClassicGroupState.STABLE, 10, member))
        );
    }

    @ParameterizedTest(name = "testBuildWithPartitionAssignedToTwoMembers[barMember={0}]")
    @ValueSource(strings = {"member-1", "member-2"})
    public void testBuildWithPartitionAssignedToTwoMembers(String barMemberId) {
        // A client-side assignor assigned foo-0 to both members, as the sticky assignors can after
        // a topic is re-created with fewer partitions. One member is also assigned bar-0, and the
        // other foo-1. Swapping the member ids swaps the conversion order.
        String fooMemberId = otherMemberId(barMemberId);
        ClassicGroup classicGroup = classicGroup(
            ClassicGroupState.STABLE,
            10,
            classicGroupMember(
                barMemberId,
                List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
                List.of(),
                serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(BAR_TOPIC_NAME, 0))
            ),
            classicGroupMember(
                fooMemberId,
                List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
                List.of(),
                serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1))
            )
        );

        ConsumerGroup consumerGroup = convert(classicGroup);

        // foo-0 stays with the first converted member and is dropped from the assignment of the
        // other one. The group epoch is bumped so that a new target assignment is computed and the
        // other member is asked to rejoin and revoke foo-0.
        boolean barMemberFirst = classicGroup.allMembers().iterator().next().memberId().equals(barMemberId);
        Map<String, Map<Uuid, Set<Integer>>> assignments = barMemberFirst
            ? Map.of(
                barMemberId, Map.of(FOO_TOPIC_ID, Set.of(0), BAR_TOPIC_ID, Set.of(0)),
                fooMemberId, Map.of(FOO_TOPIC_ID, Set.of(1)))
            : Map.of(
                barMemberId, Map.of(BAR_TOPIC_ID, Set.of(0)),
                fooMemberId, Map.of(FOO_TOPIC_ID, Set.of(0, 1)));

        assertGroup(
            11,
            10,
            expectedMembers(classicGroup, List.of(FOO_TOPIC_NAME, BAR_TOPIC_NAME), assignments, Map.of(), 10),
            targetAssignment(assignments),
            metadataHash(FOO_TOPIC_NAME, BAR_TOPIC_NAME),
            consumerGroup
        );
    }

    @Test
    public void testBuildWithTopicListedTwiceInAssignment() {
        // The assignment lists foo twice, and both entries have foo-1. Only a client or an
        // assignor that breaks the protocol sends a partition twice in one assignment.
        ConsumerProtocolAssignment assignment = new ConsumerProtocolAssignment();
        assignment.assignedPartitions().add(new ConsumerProtocolAssignment.TopicPartition()
            .setTopic(FOO_TOPIC_NAME)
            .setPartitions(List.of(0, 1)));
        assignment.assignedPartitions().add(new ConsumerProtocolAssignment.TopicPartition()
            .setTopic(FOO_TOPIC_NAME)
            .setPartitions(List.of(1)));
        ClassicGroupMember member = classicGroupMember(
            "member",
            List.of(FOO_TOPIC_NAME),
            List.of(),
            Utils.toArray(ConsumerProtocol.serializeAssignment(
                assignment,
                ConsumerProtocolAssignment.HIGHEST_SUPPORTED_VERSION
            ))
        );

        // The member is assigned the partitions of both entries. The second foo-1 is already owned,
        // so the consumer group needs a new target assignment.
        Map<Uuid, Set<Integer>> expectedAssignment = Map.of(FOO_TOPIC_ID, Set.of(0, 1));
        assertGroup(
            11,
            10,
            Map.of("member", expectedMember(
                member,
                null,
                List.of(FOO_TOPIC_NAME),
                expectedAssignment,
                Map.of(),
                10
            )),
            Map.of("member", new Assignment(expectedAssignment)),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup(ClassicGroupState.STABLE, 10, member))
        );
    }

    @ParameterizedTest(name = "testBuildWithOwnedPartitionAssignedToAnotherMember[reportingMember={0}]")
    @ValueSource(strings = {"member-1", "member-2"})
    public void testBuildWithOwnedPartitionAssignedToAnotherMember(String reportingMemberId) {
        // The reporting member reports foo-0 and foo-1 as owned and is assigned foo-0. The other
        // member is assigned foo-1 and reports it too. The sticky assignors produce it when the two
        // members claim foo-1 at different generations: they keep it with the member of the newest
        // generation. Swapping the member ids swaps the conversion order.
        String assignedMemberId = otherMemberId(reportingMemberId);
        ClassicGroup classicGroup = classicGroup(
            ClassicGroupState.STABLE,
            10,
            classicGroupMember(
                reportingMemberId,
                List.of(FOO_TOPIC_NAME),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
                serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 0))
            ),
            classicGroupMember(
                assignedMemberId,
                List.of(FOO_TOPIC_NAME),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 1)),
                serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 1))
            )
        );

        // foo-1 stays with the member that has it in its assignment, whatever the order, and the
        // last assignment stays the target assignment. The reporting member revokes foo-1 when it
        // handles its assignment.
        Map<String, Map<Uuid, Set<Integer>>> assignments = Map.of(
            reportingMemberId, Map.of(FOO_TOPIC_ID, Set.of(0)),
            assignedMemberId, Map.of(FOO_TOPIC_ID, Set.of(1))
        );
        assertGroup(
            10,
            10,
            expectedMembers(classicGroup, List.of(FOO_TOPIC_NAME), assignments, Map.of(), 10),
            targetAssignment(assignments),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup)
        );
    }

    @ParameterizedTest(name = "testBuildWithOwnedPartitionReportedByTwoMembers[assignedMember={0}]")
    @ValueSource(strings = {"member-1", "member-2"})
    public void testBuildWithOwnedPartitionReportedByTwoMembers(String assignedMemberId) {
        // Both members report foo-0 as owned, and no assignment has it. It happens after foo-0 was
        // assigned to both members, as in KAFKA-21674: both claim it at the same generation, so the
        // sticky assignors take it from both and the cooperative sticky assignor leaves it out of
        // the next assignment. Swapping the member ids swaps the conversion order.
        String otherMemberId = otherMemberId(assignedMemberId);
        ClassicGroup classicGroup = classicGroup(
            ClassicGroupState.PREPARING_REBALANCE,
            10,
            classicGroupMember(
                assignedMemberId,
                List.of(FOO_TOPIC_NAME),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
                serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 1))
            ),
            classicGroupMember(
                otherMemberId,
                List.of(FOO_TOPIC_NAME),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0)),
                serializeAssignment()
            )
        );

        ConsumerGroup consumerGroup = convert(classicGroup);

        // foo-0 stays with the first converted member that reports it, as a partition pending
        // revocation.
        String first = classicGroup.allMembers().iterator().next().memberId();
        Map<String, Map<Uuid, Set<Integer>>> assignments = Map.of(
            assignedMemberId, Map.of(FOO_TOPIC_ID, Set.of(1)),
            otherMemberId, Map.of()
        );
        Map<String, Map<Uuid, Set<Integer>>> partitionsPendingRevocation = Map.of(
            first, Map.of(FOO_TOPIC_ID, Set.of(0))
        );
        assertGroup(
            11,
            10,
            expectedMembers(classicGroup, List.of(FOO_TOPIC_NAME), assignments, partitionsPendingRevocation, 10),
            targetAssignment(assignments),
            metadataHash(FOO_TOPIC_NAME),
            consumerGroup
        );
    }

    @ParameterizedTest(name = "testBuildWithSubscribedPartitionsInNoAssignment[{0}]")
    @MethodSource("partitionsInNoAssignment")
    public void testBuildWithSubscribedPartitionsInNoAssignment(
        String description,
        List<TopicPartition> ownedPartitions,
        List<TopicPartition> assignedPartitions,
        Map<Uuid, Set<Integer>> expectedPartitionsPendingRevocation,
        int expectedGroupEpoch
    ) {
        ClassicGroupMember member = classicGroupMember(
            "member",
            List.of(FOO_TOPIC_NAME),
            ownedPartitions,
            serializeAssignment(assignedPartitions.toArray(new TopicPartition[0]))
        );

        Map<Uuid, Set<Integer>> assignment = toAssignment(assignedPartitions);
        assertGroup(
            expectedGroupEpoch,
            10,
            Map.of("member", expectedMember(
                member,
                null,
                List.of(FOO_TOPIC_NAME),
                assignment,
                expectedPartitionsPendingRevocation,
                10
            )),
            Map.of("member", new Assignment(assignment)),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup(ClassicGroupState.STABLE, 10, member))
        );
    }

    private static Stream<Arguments> partitionsInNoAssignment() {
        return Stream.of(
            // The group epoch is bumped so that a new target assignment gives foo-1 to a member,
            // for instance after foo grew and before the classic leader rebalanced.
            Arguments.of(
                "a subscribed partition that no member owns",
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0)),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0)),
                Map.of(),
                11
            ),
            // The cooperative protocol moves foo-1 to another member and the member has not revoked
            // it yet. The member keeps it as a partition pending revocation, and the group epoch is
            // bumped so that a new target assignment gives it to another member.
            Arguments.of(
                "a subscribed partition pending revocation",
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0)),
                Map.of(FOO_TOPIC_ID, Set.of(1)),
                11
            ),
            // The member no longer subscribes to bar. bar-0 is not in any assignment, but no member
            // subscribes to bar, so the group epoch is not bumped.
            Arguments.of(
                "a partition pending revocation of a topic that no member subscribes to",
                List.of(
                    new TopicPartition(FOO_TOPIC_NAME, 0),
                    new TopicPartition(FOO_TOPIC_NAME, 1),
                    new TopicPartition(BAR_TOPIC_NAME, 0)
                ),
                List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
                Map.of(BAR_TOPIC_ID, Set.of(0)),
                10
            )
        );
    }

    @Test
    public void testBuildStoresSelectedProtocolFirst() {
        // The classic group selected cooperative-sticky and is rebalancing. member-1 lists it
        // second, member-2 lists it first and member-3, which rejoined with other protocols, does
        // not list it.
        ClassicGroupMember member1 = classicGroupMember(
            "member-1",
            Optional.empty(),
            protocols("range", "cooperative-sticky"),
            serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 0))
        );
        ClassicGroupMember member2 = classicGroupMember(
            "member-2",
            Optional.empty(),
            protocols("cooperative-sticky", "range"),
            serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 1))
        );
        ClassicGroupMember member3 = classicGroupMember(
            "member-3",
            Optional.empty(),
            protocols("range", "roundrobin"),
            serializeAssignment()
        );

        // The selected protocol is stored first for member-1 and member-2. member-3 keeps the
        // order of its protocols.
        Map<Uuid, Set<Integer>> assignment1 = Map.of(FOO_TOPIC_ID, Set.of(0));
        Map<Uuid, Set<Integer>> assignment2 = Map.of(FOO_TOPIC_ID, Set.of(1));
        assertGroup(
            11,
            10,
            Map.of(
                "member-1", withProtocols(
                    expectedMember(member1, null, List.of(FOO_TOPIC_NAME), assignment1, Map.of(), 10),
                    member1,
                    List.of("cooperative-sticky", "range")
                ),
                "member-2", withProtocols(
                    expectedMember(member2, null, List.of(FOO_TOPIC_NAME), assignment2, Map.of(), 10),
                    member2,
                    List.of("cooperative-sticky", "range")
                ),
                "member-3", withProtocols(
                    expectedMember(member3, null, List.of(FOO_TOPIC_NAME), Map.of(), Map.of(), 10),
                    member3,
                    List.of("range", "roundrobin")
                )
            ),
            Map.of(
                "member-1", new Assignment(assignment1),
                "member-2", new Assignment(assignment2),
                "member-3", new Assignment(Map.of())
            ),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup(
                ClassicGroupState.PREPARING_REBALANCE,
                10,
                "cooperative-sticky",
                member1,
                member2,
                member3
            ))
        );
    }

    @Test
    public void testBuildWithoutSelectedProtocol() {
        // The classic group has not completed its first join phase, so it has no selected protocol
        // and the member has no assignment yet. The member keeps the order of its protocols.
        ClassicGroupMember member = classicGroupMember(
            "member",
            Optional.empty(),
            protocols("range", "cooperative-sticky"),
            ClassicGroupMember.EMPTY_ASSIGNMENT
        );

        assertGroup(
            2,
            1,
            Map.of("member", withProtocols(
                expectedMember(member, null, List.of(FOO_TOPIC_NAME), Map.of(), Map.of(), 1),
                member,
                List.of("range", "cooperative-sticky")
            )),
            Map.of("member", new Assignment(Map.of())),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup(ClassicGroupState.PREPARING_REBALANCE, 0, (String) null, member))
        );
    }

    @ParameterizedTest(name = "testBuildWithProtocolsWithDifferentSubscriptions[selectedProtocol={0}]")
    @MethodSource("protocolsWithDifferentSubscriptions")
    public void testBuildWithProtocolsWithDifferentSubscriptions(
        String selectedProtocol,
        String expectedRackId,
        Map<Uuid, Set<Integer>> expectedPartitionsPendingRevocation,
        List<String> expectedProtocolNames
    ) {
        // The member lists range first, without owned partitions or rack, and cooperative-sticky
        // second, with foo-0 and foo-1 as owned partitions and a rack. Its last assignment gives it
        // foo-0.
        ClassicGroupMember member = classicGroupMember(
            "member",
            Optional.empty(),
            new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                protocol("range", List.of(), Optional.empty()),
                protocol(
                    "cooperative-sticky",
                    List.of(new TopicPartition(FOO_TOPIC_NAME, 0), new TopicPartition(FOO_TOPIC_NAME, 1)),
                    Optional.of("rack-1")
                )
            ).iterator()),
            serializeAssignment(new TopicPartition(FOO_TOPIC_NAME, 0))
        );

        Map<Uuid, Set<Integer>> assignment = Map.of(FOO_TOPIC_ID, Set.of(0));
        ConsumerGroupMember expectedMember = withProtocols(
            expectedMember(
                member,
                expectedRackId,
                List.of(FOO_TOPIC_NAME),
                assignment,
                expectedPartitionsPendingRevocation,
                10
            ),
            member,
            expectedProtocolNames
        );
        assertGroup(
            11,
            10,
            Map.of("member", expectedMember),
            Map.of("member", new Assignment(assignment)),
            metadataHash(FOO_TOPIC_NAME),
            convert(classicGroup(ClassicGroupState.PREPARING_REBALANCE, 10, selectedProtocol, member))
        );
    }

    private static Stream<Arguments> protocolsWithDifferentSubscriptions() {
        return Stream.of(
            // The classic group selected cooperative-sticky. The member gets the owned partitions
            // and the rack of cooperative-sticky, which is stored first, and keeps foo-1 as a
            // partition pending revocation.
            Arguments.of(
                "cooperative-sticky",
                "rack-1",
                Map.of(FOO_TOPIC_ID, Set.of(1)),
                List.of("cooperative-sticky", "range")
            ),
            // The classic group selected roundrobin, which the member does not list: the member
            // rejoined with other protocols and the group has not completed its join phase yet. The
            // member gets the subscription of range, its first protocol.
            Arguments.of(
                "roundrobin",
                null,
                Map.of(),
                List.of("range", "cooperative-sticky")
            )
        );
    }

    private static ClassicGroup classicGroup(
        ClassicGroupState state,
        int generationId,
        ClassicGroupMember... members
    ) {
        return classicGroup(state, generationId, "range", members);
    }

    /**
     * A classic group with the given selected protocol, or without one when it is null.
     */
    private static ClassicGroup classicGroup(
        ClassicGroupState state,
        int generationId,
        String protocolName,
        ClassicGroupMember... members
    ) {
        MockTime time = new MockTime();
        ClassicGroup classicGroup = new ClassicGroup(
            new LogContext(),
            GROUP_ID,
            state,
            time,
            generationId,
            Optional.of(ConsumerProtocol.PROTOCOL_TYPE),
            Optional.ofNullable(protocolName),
            Optional.empty(),
            Optional.of(time.milliseconds())
        );
        for (ClassicGroupMember member : members) {
            classicGroup.add(member);
        }
        return classicGroup;
    }

    /**
     * A dynamic member that subscribes to the given topics without a rack, reports the given
     * partitions as owned in its last JoinGroup and has the given last assignment.
     */
    private static ClassicGroupMember classicGroupMember(
        String memberId,
        List<String> topicNames,
        List<TopicPartition> ownedPartitions,
        byte[] assignment
    ) {
        return classicGroupMember(
            memberId,
            Optional.empty(),
            toConsumerProtocol(topicNames, ownedPartitions),
            assignment
        );
    }

    private static ClassicGroupMember classicGroupMember(
        String memberId,
        Optional<String> instanceId,
        JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols,
        byte[] assignment
    ) {
        return new ClassicGroupMember(
            memberId,
            instanceId,
            "client-id",
            "client-host",
            5000,
            500,
            ConsumerProtocol.PROTOCOL_TYPE,
            protocols,
            assignment
        );
    }

    /**
     * The protocols with the given names, in this order, of a member that subscribes to foo
     * without a rack and owns no partitions.
     */
    private static JoinGroupRequestData.JoinGroupRequestProtocolCollection protocols(String... names) {
        return new JoinGroupRequestData.JoinGroupRequestProtocolCollection(Arrays.stream(names)
            .map(name -> protocol(name, List.of(), Optional.empty()))
            .iterator());
    }

    /**
     * A protocol of a member that subscribes to foo, with the given owned partitions and rack.
     */
    private static JoinGroupRequestData.JoinGroupRequestProtocol protocol(
        String name,
        List<TopicPartition> ownedPartitions,
        Optional<String> rackId
    ) {
        return new JoinGroupRequestData.JoinGroupRequestProtocol()
            .setName(name)
            .setMetadata(Utils.toArray(ConsumerProtocol.serializeSubscription(
                new ConsumerPartitionAssignor.Subscription(
                    List.of(FOO_TOPIC_NAME),
                    null,
                    ownedPartitions,
                    -1,
                    rackId
                )
            )));
    }

    /**
     * The id of the other member of the tests with member-1 and member-2.
     */
    private static String otherMemberId(String memberId) {
        return memberId.equals("member-1") ? "member-2" : "member-1";
    }

    private static byte[] serializeAssignment(TopicPartition... partitions) {
        return Utils.toArray(ConsumerProtocol.serializeAssignment(
            new ConsumerPartitionAssignor.Assignment(List.of(partitions))
        ));
    }

    private static Map<Uuid, Set<Integer>> toAssignment(List<TopicPartition> partitions) {
        return partitions.stream().collect(Collectors.groupingBy(
            partition -> METADATA_IMAGE.topicMetadata(partition.topic()).orElseThrow().id(),
            Collectors.mapping(TopicPartition::partition, Collectors.toSet())
        ));
    }

    private static long metadataHash(String... topicNames) {
        Map<String, Long> topicHashes = new HashMap<>();
        for (String topicName : topicNames) {
            topicHashes.put(topicName, computeTopicHash(topicName, METADATA_IMAGE));
        }
        return computeGroupHash(topicHashes);
    }

    /**
     * Converts the classic group with {@link ClassicGroupConverter#build()}.
     */
    private static ConsumerGroup convert(ClassicGroup classicGroup) {
        LogContext logContext = new LogContext();
        return new ClassicGroupConverter(logContext, new SnapshotRegistry(logContext))
            .withClassicGroup(classicGroup)
            .withTopicHashCache(new HashMap<>())
            .withMetadataImage(METADATA_IMAGE)
            .build();
    }

    /**
     * Asserts the epochs, the members, the target assignment and the metadata hash of a converted
     * group, and that its static members are the expected members that have an instance id.
     */
    private static void assertGroup(
        int expectedGroupEpoch,
        int expectedAssignmentEpoch,
        Map<String, ConsumerGroupMember> expectedMembers,
        Map<String, Assignment> expectedTargetAssignment,
        long expectedMetadataHash,
        ConsumerGroup consumerGroup
    ) {
        Map<String, String> expectedStaticMembers = expectedMembers.values().stream()
            .filter(member -> member.instanceId() != null)
            .collect(Collectors.toMap(ConsumerGroupMember::instanceId, ConsumerGroupMember::memberId));

        assertEquals(expectedGroupEpoch, consumerGroup.groupEpoch());
        assertEquals(expectedAssignmentEpoch, consumerGroup.assignmentEpoch());
        assertEquals(expectedMembers, Map.copyOf(consumerGroup.members()));
        assertEquals(expectedStaticMembers, Map.copyOf(consumerGroup.staticMembers()));
        assertEquals(expectedTargetAssignment, Map.copyOf(consumerGroup.targetAssignment()));
        assertEquals(expectedMetadataHash, consumerGroup.metadataHash());
    }

    /**
     * The expected consumer group member for a member of the classic group, at the given epoch.
     * The member is Stable, or has unrevoked partitions when it has partitions pending revocation.
     */
    private static ConsumerGroupMember expectedMember(
        ClassicGroupMember member,
        String rackId,
        List<String> subscribedTopicNames,
        Map<Uuid, Set<Integer>> assignment,
        Map<Uuid, Set<Integer>> partitionsPendingRevocation,
        int epoch
    ) {
        return new ConsumerGroupMember.Builder(member.memberId())
            .setMemberEpoch(epoch)
            .setState(partitionsPendingRevocation.isEmpty()
                ? MemberState.STABLE
                : MemberState.UNREVOKED_PARTITIONS)
            .setPreviousMemberEpoch(epoch)
            .setInstanceId(member.groupInstanceId().orElse(null))
            .setRackId(rackId)
            .setRebalanceTimeoutMs(member.rebalanceTimeoutMs())
            .setClientId(member.clientId())
            .setClientHost(member.clientHost())
            .setSubscribedTopicNames(subscribedTopicNames)
            .setAssignedPartitions(toAssignmentWithEpochs(assignment, epoch))
            .setPartitionsPendingRevocation(toAssignmentWithEpochs(partitionsPendingRevocation, epoch))
            .setClassicMemberMetadata(
                new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                    .setSessionTimeoutMs(member.sessionTimeoutMs())
                    .setSupportedProtocols(ConsumerGroupMember.classicProtocolListFromJoinRequestProtocolCollection(
                        member.supportedProtocols()
                    ))
            )
            .build();
    }

    /**
     * The expected member with the protocols of the classic member stored in the given order.
     */
    private static ConsumerGroupMember withProtocols(
        ConsumerGroupMember expectedMember,
        ClassicGroupMember member,
        List<String> protocolNames
    ) {
        return new ConsumerGroupMember.Builder(expectedMember)
            .setClassicMemberMetadata(
                new ConsumerGroupMemberMetadataValue.ClassicMemberMetadata()
                    .setSessionTimeoutMs(member.sessionTimeoutMs())
                    .setSupportedProtocols(protocolNames.stream()
                        .map(name -> new ConsumerGroupMemberMetadataValue.ClassicProtocol()
                            .setName(name)
                            .setMetadata(member.metadata(name)))
                        .toList())
            )
            .build();
    }

    /**
     * The expected members of a classic group whose members subscribe to the same topics.
     */
    private static Map<String, ConsumerGroupMember> expectedMembers(
        ClassicGroup classicGroup,
        List<String> subscribedTopicNames,
        Map<String, Map<Uuid, Set<Integer>>> assignments,
        Map<String, Map<Uuid, Set<Integer>>> partitionsPendingRevocation,
        int epoch
    ) {
        return classicGroup.allMembers().stream().collect(Collectors.toMap(
            ClassicGroupMember::memberId,
            member -> expectedMember(
                member,
                null,
                subscribedTopicNames,
                assignments.get(member.memberId()),
                partitionsPendingRevocation.getOrDefault(member.memberId(), Map.of()),
                epoch
            )
        ));
    }

    private static Map<String, Assignment> targetAssignment(
        Map<String, Map<Uuid, Set<Integer>>> assignments
    ) {
        return assignments.entrySet().stream().collect(Collectors.toMap(
            Map.Entry::getKey,
            entry -> new Assignment(entry.getValue())
        ));
    }
}
