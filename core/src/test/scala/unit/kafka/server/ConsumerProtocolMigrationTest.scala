/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.server

import kafka.utils.TestUtils
import org.apache.kafka.clients.admin.NewPartitions
import org.apache.kafka.clients.consumer.ConsumerPartitionAssignor
import org.apache.kafka.clients.consumer.internals.ConsumerProtocol
import org.apache.kafka.common.{TopicPartition, Uuid}
import org.apache.kafka.common.message.{ConsumerGroupHeartbeatResponseData, HeartbeatRequestData, HeartbeatResponseData, JoinGroupResponseData, ListGroupsResponseData, OffsetFetchRequestData, OffsetFetchResponseData, SyncGroupRequestData, SyncGroupResponseData}
import org.apache.kafka.common.test.api.{ClusterConfigProperty, ClusterTest, ClusterTestDefaults, Type}
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.requests.{HeartbeatRequest, HeartbeatResponse}
import org.apache.kafka.common.test.ClusterInstance
import org.apache.kafka.coordinator.group.{Group, GroupCoordinatorConfig}
import org.apache.kafka.coordinator.group.classic.ClassicGroupState
import org.apache.kafka.coordinator.group.modern.consumer.ConsumerGroup.ConsumerGroupState
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}

import java.nio.ByteBuffer
import java.util.Collections
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters._


object ConsumerProtocolMigrationTest {
  @ClusterTestDefaults(
    types = Array(Type.KRAFT),
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, value = "0")
    )
  )
  class WithAssignmentBatchingDisabledTest(cluster: ClusterInstance) extends ConsumerProtocolMigrationTest(cluster) {
  }

  @ClusterTestDefaults(
    types = Array(Type.KRAFT),
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, value = "false")
    )
  )
  class WithAssignorOffloadDisabledTest(cluster: ClusterInstance) extends ConsumerProtocolMigrationTest(cluster) {
  }

  @ClusterTestDefaults(
    types = Array(Type.KRAFT),
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNMENT_INTERVAL_MS_CONFIG, value = "0"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_ASSIGNOR_OFFLOAD_ENABLE_CONFIG, value = "false")
    )
  )
  class WithAssignmentBatchingAndAssignorOffloadDisabledTest(cluster: ClusterInstance) extends ConsumerProtocolMigrationTest(cluster) {
  }
}

@ClusterTestDefaults(
  types = Array(Type.KRAFT),
  serverProperties = Array(
    new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
    new ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
  )
)
class ConsumerProtocolMigrationTest(cluster: ClusterInstance) extends GroupCoordinatorBaseRequestTest(cluster) {

  protected def isConsumerAssignmentBatchingEnabled: Boolean = {
    cluster.brokers.values.stream.allMatch(b => b.config.groupCoordinatorConfig.consumerGroupAssignmentIntervalMs > 0)
  }

  protected def isConsumerAssignorOffloadEnabled: Boolean = {
    cluster.brokers.values.stream.allMatch(b => b.config.groupCoordinatorConfig.consumerGroupAssignorOffloadEnable)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testUpgradeFromEmptyClassicToConsumerGroupWithBidirectionalPolicy(): Unit = {
    testUpgradeFromEmptyClassicToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromEmptyClassicToConsumerGroupWithUpgradePolicy(): Unit = {
    testUpgradeFromEmptyClassicToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "downgrade")
    )
  )
  def testUpgradeFromEmptyClassicToConsumerGroupWithDowngradePolicy(): Unit = {
    testUpgradeFromEmptyClassicToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "disabled")
    )
  )
  def testUpgradeFromEmptyClassicToConsumerGroupWithDisabledPolicy(): Unit = {
    testUpgradeFromEmptyClassicToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testDowngradeFromEmptyConsumerToClassicGroupWithBidirectionalPolicy(): Unit = {
    testDowngradeFromEmptyConsumerToClassicGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testDowngradeFromEmptyConsumerToClassicGroupWithUpgradePolicy(): Unit = {
    testDowngradeFromEmptyConsumerToClassicGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "downgrade")
    )
  )
  def testDowngradeFromEmptyConsumerToClassicGroupWithDowngradePolicy(): Unit = {
    testDowngradeFromEmptyConsumerToClassicGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "disabled")
    )
  )
  def testDowngradeFromEmptyConsumerToClassicGroupWithDisabledPolicy(): Unit = {
    testDowngradeFromEmptyConsumerToClassicGroup()
  }

  @ClusterTest
  def testClassicMemberJoinToEmptyConsumerGroupWithKnownMemberId(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    val topicName = "foo"
    val topicId = createTopic(
      topic = topicName,
      numPartitions = 3
    )

    // Create a consumer group by joining a member.
    val groupId = "grp"
    val (memberId, _) = joinConsumerGroupWithNewProtocol(groupId, Uuid.randomUuid.toString)

    // The member leaves the group.
    leaveGroup(
      groupId = groupId,
      memberId = memberId,
      useNewProtocol = true,
      version = ApiKeys.CONSUMER_GROUP_HEARTBEAT.latestVersion(isUnstableApiEnabled)
    )

    // A classic member joining with a member id that the group does not know is rejected.
    assertEquals(
      Errors.UNKNOWN_MEMBER_ID.code,
      sendJoinRequest(groupId = groupId, memberId = memberId).errorCode
    )

    // An offset commit of another group writes to the same __consumer_offsets partition.
    commitOffset(
      groupId = "other-grp",
      memberId = "",
      memberEpoch = -1,
      topic = topicName,
      topicId = topicId,
      partition = 0,
      offset = 1000L,
      expectedError = Errors.NONE
    )

    // The empty consumer group is still there once that write is committed.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.EMPTY.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
    assertEquals(
      List((groupId, Errors.NONE.code, ConsumerGroupState.EMPTY.toString)),
      consumerGroupDescribe(List(groupId)).map(group => (group.groupId, group.errorCode, group.groupState))
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testUpgradeFromSimpleGroupToConsumerGroupWithBidirectionalPolicy(): Unit = {
    testUpgradeFromSimpleGroupToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromSimpleGroupToConsumerGroupWithUpgradePolicy(): Unit = {
    testUpgradeFromSimpleGroupToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "downgrade")
    )
  )
  def testUpgradeFromSimpleGroupToConsumerGroupWithDowngradePolicy(): Unit = {
    testUpgradeFromSimpleGroupToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "disabled")
    )
  )
  def testUpgradeFromSimpleGroupToConsumerGroupWithDisabledPolicy(): Unit = {
    testUpgradeFromSimpleGroupToConsumerGroup()
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testOnlineMigrationWithEagerAssignmentStrategyAndDynamicMembers(): Unit = {
    testOnlineMigrationWithEagerAssignmentStrategy(useStaticMembers = false)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testOnlineMigrationWithEagerAssignmentStrategyAndStaticMembers(): Unit = {
    testOnlineMigrationWithEagerAssignmentStrategy(useStaticMembers = true)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testOnlineMigrationWithCooperativeAssignmentStrategyAndDynamicMembers(): Unit = {
    testOnlineMigrationWithCooperativeAssignmentStrategy(useStaticMembers = false)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testOnlineMigrationWithCooperativeAssignmentStrategyAndStaticMembers(): Unit = {
    testOnlineMigrationWithCooperativeAssignmentStrategy(useStaticMembers = true)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromClassicGroupRebalancingFromCompletingRebalance(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 joins the classic group and gets foo-0, foo-1 and foo-2 at generation 1.
    val groupId = "grp"
    val (memberId1, _) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // Member 1 rejoins with the partitions that it owns, which starts a rebalance. The group
    // waits for the assignment of member 1 at generation 2.
    assertEquals(
      2,
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(List(0, 1, 2))
      ).generationId
    )

    // Classic member 2 joins before member 1 sends its assignment, which starts a rebalance.
    val memberId2 = sendJoinRequest(
      groupId = groupId,
      metadata = metadata(List.empty)
    ).memberId

    // The JoinGroup of member 2 is answered only when the join phase completes. Member 1 does not
    // rejoin, so the request waits until the conversion below answers it. It is sent in a Future so
    // that the test can go on meanwhile.
    val joinFuture2 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId2,
        metadata = metadata(List.empty)
      )
    }

    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // The joining request with a consumer group member 3 is accepted and converts the group.
    val memberId3 = Uuid.randomUuid.toString
    consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId3,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // The pending join request of classic member 2 is asked to rejoin.
    assertEquals(
      new JoinGroupResponseData()
        .setMemberId(memberId2)
        .setErrorCode(Errors.REBALANCE_IN_PROGRESS.code)
        .setProtocolName(null),
      Await.result(joinFuture2, Duration.Inf)
    )

    // The group has become a consumer group. Member 1 keeps the partitions that it owns, and the
    // other members get none of them until member 1 revokes them.
    assertEquals(
      Map(memberId1 -> List(0, 1, 2), memberId2 -> List.empty, memberId3 -> List.empty),
      consumerGroupDescribe(List(groupId)).head.members.asScala.map { member =>
        member.memberId -> member.assignment.topicPartitions.asScala
          .flatMap(_.partitions.asScala.map(_.toInt))
          .toList
          .sorted
      }.toMap
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testClassicSyncWithSelectedProtocolAfterUpgrade(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 lists consumer-range first and consumer-cooperative-sticky second. It joins
    // the classic group and gets foo-0, foo-1 and foo-2 at generation 1.
    val groupId = "grp"
    val (memberId1, _) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      protocolNames = List("consumer-range", "consumer-cooperative-sticky"),
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // Classic member 2 only lists consumer-cooperative-sticky. Its JoinGroup starts a rebalance and
    // is answered only when member 1 rejoins, so it is sent in a Future.
    val memberId2 = sendJoinRequest(
      groupId = groupId,
      protocolNames = List("consumer-cooperative-sticky"),
      metadata = metadata(List.empty)
    ).memberId
    val joinFuture2 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId2,
        protocolNames = List("consumer-cooperative-sticky"),
        metadata = metadata(List.empty)
      )
    }

    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // Member 1 rejoins, which completes the join phase at generation 2 on
    // consumer-cooperative-sticky, the only protocol that both members list. Both JoinGroup
    // responses name it.
    val rejoinGroupResponseData1 = sendJoinRequest(
      groupId = groupId,
      memberId = memberId1,
      protocolNames = List("consumer-range", "consumer-cooperative-sticky"),
      metadata = metadata(List(0, 1, 2))
    )
    val joinGroupResponseData2 = Await.result(joinFuture2, Duration.Inf)
    assertEquals(
      List(
        (Errors.NONE.code, 2, "consumer-cooperative-sticky"),
        (Errors.NONE.code, 2, "consumer-cooperative-sticky")
      ),
      List(rejoinGroupResponseData1, joinGroupResponseData2).map { response =>
        (response.errorCode, response.generationId, response.protocolName)
      }
    )

    // Consumer member 3 joins with the consumer protocol and converts the group before member 1
    // sends its SyncGroup.
    consumerGroupHeartbeat(
      groupId = groupId,
      memberId = Uuid.randomUuid.toString,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // Member 1 sends its SyncGroup with the protocol named in its JoinGroup response.
    val syncGroupResponseData = syncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      protocolName = "consumer-cooperative-sticky"
    )
    if (isConsumerAssignorOffloadEnabled && syncGroupResponseData.errorCode == Errors.NONE.code) {
      // When assignor offload is enabled, the new target assignment may not be installed yet, so
      // member 1 gets its current assignment.
      assertEquals(
        new SyncGroupResponseData()
          .setErrorCode(Errors.NONE.code)
          .setProtocolType("consumer")
          .setProtocolName("consumer-cooperative-sticky")
          .setAssignment(assignment(List(0, 1, 2))),
        syncGroupResponseData
      )
    } else {
      // The new target assignment is installed, so member 1 is asked to rejoin.
      assertEquals(
        new SyncGroupResponseData()
          .setErrorCode(Errors.REBALANCE_IN_PROGRESS.code),
        syncGroupResponseData
      )
    }
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeMigrationPolicy(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Classic member 1 joins the classic group.
    val groupId = "grp"

    joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // The joining request with a consumer group member 2 is accepted.
    val memberId2 = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Downgrade the group by leaving member 2.
    leaveGroupWithNewProtocol(
      groupId = groupId,
      memberId = memberId2
    )

    // The group is still a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.ASSIGNING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testClassicHeartbeatTriggersRebalanceWithOnlyClassicMembers(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topics.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )
    createTopic(
      topic = "bar",
      numPartitions = 3
    )

    // Classic member 1 joins the classic group.
    val groupId = "grp"

    val (memberId1, _) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // The joining request with a consumer group member 2 is accepted. Member 2 subscribes to a
    // different topic so that member 1 keeps its partitions.
    val memberId2 = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("bar"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // Member 1 rejoins and syncs to catch up with the new target assignment.
    val rejoinGroupResponseData = sendJoinRequest(
      groupId = groupId,
      memberId = memberId1,
      metadata = metadata(List(0, 1, 2))
    )
    assertEquals(Errors.NONE.code, rejoinGroupResponseData.errorCode)
    assertEquals(2, rejoinGroupResponseData.generationId)

    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      expectedAssignment = assignment(List(0, 1, 2))
    )

    // Member 2 leaves the group. The group is not downgraded because the migration policy
    // does not allow it, so all the remaining members use the classic protocol. The new target
    // assignment has not been computed yet.
    leaveGroupWithNewProtocol(
      groupId = groupId,
      memberId = memberId2
    )

    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.ASSIGNING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Member 1 heartbeats until the new target assignment is computed and it is told to
    // rebalance. When assignment batching is enabled, this waits for the assignment interval.
    var heartbeatResponseData: HeartbeatResponseData = null
    TestUtils.waitUntilTrue(() => {
      heartbeatResponseData = connectAndReceive[HeartbeatResponse](
        new HeartbeatRequest.Builder(
          new HeartbeatRequestData()
            .setGroupId(groupId)
            .setGenerationId(2)
            .setMemberId(memberId1)
        ).build()
      ).data
      heartbeatResponseData.errorCode == Errors.REBALANCE_IN_PROGRESS.code
    }, msg = s"Member 1 was not told to rebalance. Last response $heartbeatResponseData.")

    // Member 1 rejoins and syncs. The group is stable again.
    val rejoinGroupResponseData2 = sendJoinRequest(
      groupId = groupId,
      memberId = memberId1,
      metadata = metadata(List(0, 1, 2))
    )
    assertEquals(Errors.NONE.code, rejoinGroupResponseData2.errorCode)
    assertEquals(3, rejoinGroupResponseData2.generationId)

    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 3,
      expectedAssignment = assignment(List(0, 1, 2))
    )

    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "downgrade")
    )
  )
  def testDowngradeMigrationPolicy(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    val groupId = "grp"

    // Consumer member 1 joins the group.
    val (memberId1, _) = joinConsumerGroupWithNewProtocol(groupId, Uuid.randomUuid.toString)

    // Classic member 2 joins the group.
    val joinGroupResponseData = sendJoinRequest(
      groupId = groupId
    )
    val joinGroupResponseData2 = sendJoinRequest(
      groupId = groupId,
      memberId = joinGroupResponseData.memberId,
      metadata = metadata(List.empty)
    )
    val memberId2 = joinGroupResponseData2.memberId
    val generationId2 = joinGroupResponseData2.generationId

    // Member 2 syncs. The assigned partition is empty.
    val syncGroupResponseData = syncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId2,
      generationId = generationId2
    )
    if (isConsumerAssignorOffloadEnabled &&
        syncGroupResponseData.errorCode == Errors.REBALANCE_IN_PROGRESS.code) {
      // When assignor offload is enabled, the target assignment may be updated any time after the
      // first consumer join. When the target assignment is updated before the classic sync, it
      // triggers a classic rebalance. Regardless of ordering, the group should downgrade to classic
      // once the consumer member leaves.
      assertEquals(
        new SyncGroupResponseData()
          .setErrorCode(Errors.REBALANCE_IN_PROGRESS.code),
        syncGroupResponseData
      )
    } else {
      assertEquals(
        new SyncGroupResponseData()
          .setErrorCode(Errors.NONE.code)
          .setProtocolType("consumer")
          .setProtocolName("consumer-range")
          .setAssignment(assignment(List.empty)),
        syncGroupResponseData
      )
    }

    // Downgrade the group by leaving member 1.
    leaveGroupWithNewProtocol(
      groupId = groupId,
      memberId = memberId1
    )

    // The group has become a classic group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.PREPARING_REBALANCE.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )

    // The consumerGroupHeartbeat request is rejected.
    consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId1,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.GROUP_ID_NOT_FOUND
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.GROUP_MAX_SIZE_CONFIG, value = "1")
    )
  )
  def testNoDowngradeWhenStaticMemberIsReplacedAndGroupSizeExceedsGroupMaxSize(): Unit = {
    testStaticMemberReplacementWithGroupMaxSize(expectDowngrade = false)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.GROUP_MAX_SIZE_CONFIG, value = "2")
    )
  )
  def testDowngradeWhenStaticMemberIsReplacedAndGroupSizeDoesNotExceedGroupMaxSize(): Unit = {
    testStaticMemberReplacementWithGroupMaxSize(expectDowngrade = true)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "disabled")
    )
  )
  def testUpgradeWithDisabledMigrationPolicy(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Classic member 1 joins and creates the classic group.
    val groupId = "grp"

    joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // The consumerGroupHeartbeat request is rejected.
    consumerGroupHeartbeat(
      groupId = groupId,
      memberId = Uuid.randomUuid.toString,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.GROUP_ID_NOT_FOUND
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade"),
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MAX_SIZE_CONFIG, value = "1")
    )
  )
  def testUpgradeBlockedWhenClassicGroupExceedsConsumerMaxSize(): Unit = {
    createOffsetsTopic()
    createTopic(topic = "foo", numPartitions = 2)

    val groupId = "grp"
    val (memberId1, _) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1))
    )

    val joinFuture2 = Future {
      joinDynamicConsumerGroupWithOldProtocol(
        groupId = groupId,
        metadata = metadata(List.empty),
        completeRebalance = false
      )
    }
    TestUtils.waitUntilTrue(() =>
      describeGroups(groupIds = List(groupId)).head.groupState == ClassicGroupState.PREPARING_REBALANCE.toString,
      msg = "The group is not in PREPARING_REBALANCE state.")

    val joinResponse1 = sendJoinRequest(groupId = groupId, memberId = memberId1, metadata = metadata(List.empty))
    assertEquals(Errors.NONE.code, joinResponse1.errorCode)
    val (memberId2, generationId) = Await.result(joinFuture2, Duration.Inf)
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = generationId,
      assignments = List(
        new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId(memberId1).setAssignment(assignment(List(0))),
        new SyncGroupRequestData.SyncGroupRequestAssignment().setMemberId(memberId2).setAssignment(assignment(List(1)))
      ),
      expectedAssignment = assignment(List(0))
    )

    val response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = Uuid.randomUuid.toString,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.GROUP_ID_NOT_FOUND
    )
    assertEquals(
      s"Cannot upgrade classic group $groupId to consumer group because the group size exceeds the consumer group maximum size.",
      response.errorMessage
    )

    val group = describeGroups(groupIds = List(groupId)).head
    assertEquals(ClassicGroupState.STABLE.toString, group.groupState)
    assertEquals(Set(memberId1, memberId2), group.members.asScala.map(_.memberId).toSet)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "disabled")
    )
  )
  def testClassicMemberJoinToConsumerGroupWithDisabledMigrationPolicy(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    val groupId = "grp"
    val instanceId = "instance-id"

    // A static member using the consumer protocol joins the group.
    val memberId = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId,
      instanceId = instanceId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          instanceId = instanceId,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    val rejectedResponse = new JoinGroupResponseData()
      .setProtocolName(null)
      .setErrorCode(Errors.INCONSISTENT_GROUP_PROTOCOL.code)

    // A new dynamic member is rejected.
    assertEquals(
      rejectedResponse,
      sendJoinRequest(
        groupId = groupId,
        metadata = metadata(List.empty)
      )
    )

    // A new static member with a different instance id is rejected.
    assertEquals(
      rejectedResponse,
      sendJoinRequest(
        groupId = groupId,
        groupInstanceId = "another-instance-id",
        metadata = metadata(List.empty)
      )
    )

    // A static member reusing the existing instance id is also rejected.
    assertEquals(
      rejectedResponse,
      sendJoinRequest(
        groupId = groupId,
        groupInstanceId = instanceId,
        metadata = metadata(List.empty)
      )
    )

    // The group is still a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  /**
   * The test method checks the following scenario:
   * 1. Creating a classic group with member 1, whose assignment has non-empty user data.
   * 2. Member 2 using consumer protocol joins. The group cannot be upgraded and the join is
   *    rejected.
   * 3. Member 1 leaves.
   * 4. Member 2 using consumer protocol joins. The group is upgraded.
   */
  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "bidirectional")
    )
  )
  def testOnlineMigrationWithNonEmptyUserDataInAssignment(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Classic member 1 joins the classic group.
    val groupId = "grp"

    val memberId1 = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2), ByteBuffer.allocate(1))
    )._1

    // The joining request with a consumer group member 2 is rejected.
    val errorMessage = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = Uuid.randomUuid.toString,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.GROUP_ID_NOT_FOUND
    ).errorMessage

    assertEquals(
      "Cannot upgrade classic group grp to consumer group because an unsupported custom assignor is in use. " +
      "Please refer to the documentation or switch to a default assignor before re-attempting the upgrade.",
      errorMessage
    )

    // The group is still a classic group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )

    // Classic member 1 leaves the group.
    leaveGroup(
      groupId = groupId,
      memberId = memberId1,
      useNewProtocol = false,
      version = ApiKeys.LEAVE_GROUP.latestVersion(isUnstableApiEnabled)
    )

    // Verify that the group is empty.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.EMPTY.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )

    // The joining request with a consumer group member is accepted.
    val memberId2 = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromPreparingRebalanceClassicGroup(): Unit = {
    testUpgradeFromClassicGroup(ClassicGroupState.PREPARING_REBALANCE)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromCompletingRebalanceClassicGroup(): Unit = {
    testUpgradeFromClassicGroup(ClassicGroupState.COMPLETING_REBALANCE)
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromStableClassicGroup(): Unit = {
    testUpgradeFromClassicGroup(ClassicGroupState.STABLE)
  }

  /**
   * Tests the upgrade of a classic group at generation 0 when a new member joins with the consumer
   * protocol.
   *
   * No generation has completed, so like a new group, the upgraded group starts with an empty target
   * assignment at epoch 1 and no member gets epoch 0, which is reserved for joining members. The
   * classic group is rebalancing, so the upgraded group epoch is bumped to 2 before the new member
   * bumps it to 3. No protocol has been selected yet, so the classic members take their subscriptions
   * from their first protocol.
   *
   * @see testUpgradeFromClassicGroupAtGenerationZeroFromExistingStaticMember
   * @see testUpgradeFromClassicGroupAtGenerationZeroFromNewMemberWithEmptyResolvedRegex
   * @see GroupMetadataManagerTest#testConsumerGroupHeartbeatWithClassicGroupAtGenerationZero()
   */
  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade"),
      // The initial rebalance of the classic group does not complete during the test.
      new ClusterConfigProperty(key = GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, value = "600000")
    )
  )
  def testUpgradeFromClassicGroupAtGenerationZero(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 joins the classic group.
    val groupId = "grp"
    val protocolNames = List("consumer-range", "consumer-cooperative-sticky")
    val memberId1 = sendJoinRequest(
      groupId = groupId,
      protocolNames = protocolNames,
      metadata = metadata(List.empty)
    ).memberId
    val joinFuture1 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        protocolNames = protocolNames,
        metadata = metadata(List.empty)
      )
    }

    // The group is in PreparingRebalance until the initial rebalance completes, and it has not
    // selected a protocol yet.
    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // The joining request with a consumer group member 2 is accepted.
    val memberId2 = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )
    assertEquals(if (isConsumerAssignorOffloadEnabled) 1 else 3, response.memberEpoch)

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = response.memberEpoch,
          expectedError = Errors.NONE
        )
        response.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $response.")
    }

    // The pending join request of the classic member is asked to rejoin.
    assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(joinFuture1, Duration.Inf).errorCode)

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // The classic member keeps its subscription.
    assertEquals(
      Map(memberId1 -> List("foo"), memberId2 -> List("foo")),
      consumerGroupDescribe(List(groupId)).head.members.asScala
        .map(member => member.memberId -> member.subscribedTopicNames.asScala.toList)
        .toMap
    )
  }

  /**
   * Tests the upgrade of a classic group at generation 0 by a static member that restarts with the
   * consumer protocol.
   *
   * No generation has completed, so like a new group, the upgraded group starts with an empty target
   * assignment at epoch 1 and no member gets epoch 0, which is reserved for joining members. The
   * classic group is rebalancing, so the upgraded group epoch is bumped to 2. The static member
   * replaces itself with the same subscription, so nothing else bumps the group epoch. No protocol
   * has been selected yet, so the classic members take their subscriptions from their first protocol.
   *
   * @see testUpgradeFromClassicGroupAtGenerationZero
   * @see GroupMetadataManagerTest#testConsumerGroupHeartbeatWithClassicGroupAtGenerationZeroFromExistingStaticMember()
   */
  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade"),
      // The initial rebalance of the classic group does not complete during the test.
      new ClusterConfigProperty(key = GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, value = "600000")
    )
  )
  def testUpgradeFromClassicGroupAtGenerationZeroFromExistingStaticMember(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Static classic member 1 joins the classic group.
    val groupId = "grp"
    val instanceId1 = "instance-id-1"
    val protocolNames = List("consumer-range", "consumer-cooperative-sticky")
    val joinFuture1 = Future {
      sendJoinRequest(
        groupId = groupId,
        groupInstanceId = instanceId1,
        protocolNames = protocolNames,
        metadata = metadata(List.empty)
      )
    }

    // The group is in PreparingRebalance until the initial rebalance completes, and it has not
    // selected a protocol yet.
    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // Static member 1 restarts with the consumer protocol and the same subscription.
    val newMemberId1 = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = newMemberId1,
      instanceId = instanceId1,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )
    assertEquals(if (isConsumerAssignorOffloadEnabled) 1 else 2, response.memberEpoch)

    // When assignor offload is enabled, the new assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = newMemberId1,
          memberEpoch = response.memberEpoch,
          instanceId = instanceId1,
          expectedError = Errors.NONE
        )
        response.memberEpoch > 1
      }, msg = s"Did not receive new assignment. Last response $response.")
    }

    // The pending join request of the replaced classic member is asked to rejoin.
    assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(joinFuture1, Duration.Inf).errorCode)

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // The static member keeps its subscription.
    assertEquals(
      Map(newMemberId1 -> List("foo")),
      consumerGroupDescribe(List(groupId)).head.members.asScala
        .map(member => member.memberId -> member.subscribedTopicNames.asScala.toList)
        .toMap
    )
  }

  /**
   * Tests the upgrade of a classic group at generation 0 by a new member that joins with a regex
   * that resolves to no topics.
   *
   * No generation has completed, so like a new group, the upgraded group starts with an empty target
   * assignment at epoch 1 and no member gets epoch 0, which is reserved for joining members. The
   * classic group is rebalancing, so the upgraded group epoch is bumped to 2. The join does not bump
   * the group epoch, but the first resolution of the regex does. No protocol has been selected yet,
   * so the classic members take their subscriptions from their first protocol.
   *
   * @see testUpgradeFromClassicGroupAtGenerationZero
   * @see GroupMetadataManagerTest#testConsumerGroupHeartbeatWithClassicGroupAtGenerationZeroFromNewMemberWithEmptyResolvedRegex()
   */
  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade"),
      // The initial rebalance of the classic group does not complete during the test.
      new ClusterConfigProperty(key = GroupCoordinatorConfig.GROUP_INITIAL_REBALANCE_DELAY_MS_CONFIG, value = "600000")
    )
  )
  def testUpgradeFromClassicGroupAtGenerationZeroFromNewMemberWithEmptyResolvedRegex(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 joins the classic group.
    val groupId = "grp"
    val protocolNames = List("consumer-range", "consumer-cooperative-sticky")
    val memberId1 = sendJoinRequest(
      groupId = groupId,
      protocolNames = protocolNames,
      metadata = metadata(List.empty)
    ).memberId
    val joinFuture1 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        protocolNames = protocolNames,
        metadata = metadata(List.empty)
      )
    }

    // The group is in PreparingRebalance until the initial rebalance completes, and it has not
    // selected a protocol yet.
    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // The joining request with a consumer group member 2 with a regex that resolves to no topics is
    // accepted.
    val memberId2 = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicRegex = "baz",
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )
    assertEquals(if (isConsumerAssignorOffloadEnabled) 1 else 2, response.memberEpoch)

    // Wait for the first regex resolution and reconcile to the new epoch, even when no topics match.
    TestUtils.waitUntilTrue(() => {
      response = consumerGroupHeartbeat(
        groupId = groupId,
        memberId = memberId2,
        memberEpoch = response.memberEpoch,
        topicPartitions = List.empty,
        expectedError = Errors.NONE
      )
      response.memberEpoch == 3
    }, msg = s"Could not reconcile after the initial regex resolution. Last response $response.")

    // The pending join request of the classic member is asked to rejoin.
    assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(joinFuture1, Duration.Inf).errorCode)

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // The classic member keeps its subscription.
    assertEquals(
      Map(memberId1 -> List("foo"), memberId2 -> List.empty),
      consumerGroupDescribe(List(groupId)).head.members.asScala
        .map(member => member.memberId -> member.subscribedTopicNames.asScala.toList)
        .toMap
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromClassicGroupWithMemberNotSupportingSelectedProtocol(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 joins the classic group, which becomes stable on "consumer-range".
    val groupId = "grp"
    val (memberId1, generationId1) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      protocolNames = List("consumer-range", "consumer-cooperative-sticky"),
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // Classic member 2, which only supports "consumer-cooperative-sticky", joins the group. The
    // group is in PreparingRebalance, and it still has "consumer-range" as its selected protocol.
    val protocolNames2 = List("consumer-cooperative-sticky")
    val memberId2 = sendJoinRequest(
      groupId = groupId,
      protocolNames = protocolNames2,
      metadata = metadata(List.empty)
    ).memberId
    val joinFuture2 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId2,
        protocolNames = protocolNames2,
        metadata = metadata(List.empty)
      )
    }

    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    // The joining request with a consumer group member 3 is accepted.
    val memberId3 = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId3,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )
    assertEquals(if (isConsumerAssignorOffloadEnabled) generationId1 else generationId1 + 2, response.memberEpoch)

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId3,
          memberEpoch = response.memberEpoch,
          expectedError = Errors.NONE
        )
        response.memberEpoch > generationId1
      }, msg = s"Did not receive initial assignment. Last response $response.")
    }

    // The pending join request of classic member 2 is asked to rejoin.
    assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(joinFuture2, Duration.Inf).errorCode)

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Both classic members keep their subscriptions.
    assertEquals(
      Map(memberId1 -> List("foo"), memberId2 -> List("foo"), memberId3 -> List("foo")),
      consumerGroupDescribe(List(groupId)).head.members.asScala
        .map(member => member.memberId -> member.subscribedTopicNames.asScala.toList)
        .toMap
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromStableClassicGroupWithUnassignedPartitionByStaticMember(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    val topicId = createTopic(
      topic = "foo",
      numPartitions = 2
    )

    // Static classic member 1 joins the classic group, which becomes stable with an assignment
    // that leaves foo-1 out.
    val groupId = "grp"
    val instanceId = "instance-id"
    joinStaticConsumerGroupWithOldProtocol(
      groupId = groupId,
      groupInstanceId = instanceId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0))
    )

    // Member 1 rejoins with the consumer protocol and the same subscription after a restart,
    // which upgrades the group.
    val memberId = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId,
      instanceId = instanceId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the new assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId,
          memberEpoch = response.memberEpoch,
          instanceId = instanceId,
          expectedError = Errors.NONE
        )
        response.memberEpoch > 1
      }, msg = s"Did not receive the new assignment. Last response $response.")
    }

    // Member 1 gets foo-1 too.
    assertEquals(
      new ConsumerGroupHeartbeatResponseData()
        .setErrorCode(Errors.NONE.code)
        .setMemberId(memberId)
        .setMemberEpoch(2)
        .setHeartbeatIntervalMs(5000)
        .setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment()
          .setTopicPartitions(List(
            new ConsumerGroupHeartbeatResponseData.TopicPartitions()
              .setTopicId(topicId)
              .setPartitions(List[Integer](0, 1).asJava)
          ).asJava)),
      response
    )
  }

  @ClusterTest(
    serverProperties = Array(
      new ClusterConfigProperty(key = GroupCoordinatorConfig.CONSUMER_GROUP_MIGRATION_POLICY_CONFIG, value = "upgrade")
    )
  )
  def testUpgradeFromStableClassicGroupAfterTopicGrewByStaticMember(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    val topicId = createTopic(
      topic = "foo",
      numPartitions = 1
    )

    // Static classic member 1 joins the classic group, which becomes stable with an assignment
    // of foo-0.
    val groupId = "grp"
    val instanceId = "instance-id"
    joinStaticConsumerGroupWithOldProtocol(
      groupId = groupId,
      groupInstanceId = instanceId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0))
    )

    // Add foo-1 and wait until the broker has it. The assignment of the classic group stays at
    // foo-0 because no classic member rejoins.
    val admin = cluster.admin()
    try {
      admin.createPartitions(Map("foo" -> NewPartitions.increaseTo(2)).asJava).all().get()
    } finally {
      admin.close()
    }
    cluster.waitTopicCreation("foo", 2)

    // Member 1 rejoins with the consumer protocol and the same subscription after a restart,
    // which upgrades the group.
    val memberId = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId,
      instanceId = instanceId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the new assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId,
          memberEpoch = response.memberEpoch,
          instanceId = instanceId,
          expectedError = Errors.NONE
        )
        response.memberEpoch > 1
      }, msg = s"Did not receive the new assignment. Last response $response.")
    }

    // Member 1 gets foo-1 too.
    assertEquals(
      new ConsumerGroupHeartbeatResponseData()
        .setErrorCode(Errors.NONE.code)
        .setMemberId(memberId)
        .setMemberEpoch(2)
        .setHeartbeatIntervalMs(5000)
        .setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment()
          .setTopicPartitions(List(
            new ConsumerGroupHeartbeatResponseData.TopicPartitions()
              .setTopicId(topicId)
              .setPartitions(List[Integer](0, 1).asJava)
          ).asJava)),
      response
    )
  }

  private def testUpgradeFromEmptyClassicToConsumerGroup(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Create a classic group by joining a member.
    val groupId = "grp"
    val (memberId, _) = joinDynamicConsumerGroupWithOldProtocol(groupId)

    // The member leaves the group.
    leaveGroup(
      groupId = groupId,
      memberId = memberId,
      useNewProtocol = false,
      version = ApiKeys.LEAVE_GROUP.latestVersion(isUnstableApiEnabled)
    )

    // Verify that the group is empty.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.EMPTY.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )

    // The joining request with a consumer group member is accepted.
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  private def testDowngradeFromEmptyConsumerToClassicGroup(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Create a consumer group by joining a member.
    val groupId = "grp"
    val (memberId, _) = joinConsumerGroupWithNewProtocol(groupId, Uuid.randomUuid.toString)

    // The member leaves the group.
    leaveGroup(
      groupId = groupId,
      memberId = memberId,
      useNewProtocol = true,
      version = ApiKeys.CONSUMER_GROUP_HEARTBEAT.latestVersion(isUnstableApiEnabled)
    )

    // Verify that the group is empty.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.EMPTY.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // The joining request with a classic group member is accepted.
    joinDynamicConsumerGroupWithOldProtocol(groupId = groupId)

    // The group has become a classic group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ClassicGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )
  }

  private def testUpgradeFromSimpleGroupToConsumerGroup(): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    val topicName = "foo"
    // Create the topic.
    val topicId = createTopic(
      topic = topicName,
      numPartitions = 3
    )

    // An admin client commits offsets and creates the simple group.
    val groupId = "group-id"
    commitOffset(
      groupId = groupId,
      memberId = "member-id",
      memberEpoch = -1,
      topic = topicName,
      topicId = topicId,
      partition = 0,
      offset = 1000L,
      expectedError = Errors.NONE,
      version = ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled)
    )

    // Verify that the simple group is created.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setGroupState(ClassicGroupState.EMPTY.toString)
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )

    // The joining request with a consumer group member is accepted.
    val memberId = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List(topicName),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )
  }

  /**
   * The test method checks the following scenario:
   * 1. Creating a classic group with member 1.
   * 2. Static member 2 using consumer protocol joins. The group is upgraded and has two members.
   * 3. A static member using classic protocol joins with the instance id of member 2 and replaces it.
   *    All the members use classic protocol. The group is downgraded unless it has more members
   *    than group.max.size.
   *
   * @param expectDowngrade A boolean indicating whether group.max.size allows the group to be downgraded.
   */
  private def testStaticMemberReplacementWithGroupMaxSize(expectDowngrade: Boolean): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(
      topic = "foo",
      numPartitions = 3
    )

    val groupId = "grp"
    val instanceId = "instance-id"

    // Classic member 1 joins the classic group.
    val (memberId1, _) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )

    // Static member 2 using the consumer protocol joins. The group is upgraded to a consumer group,
    // which is not limited by group.max.size, and has two members.
    val memberId2 = Uuid.randomUuid.toString
    var consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      instanceId = instanceId,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = consumerGroupHeartbeatResponse.memberEpoch,
          instanceId = instanceId,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive initial assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // Static member clients don't send explicit leave request when they are shutdown for
    // downgrade, so member 2 is replaced by a new static member joining with old protocol
    // and the same instance id.
    val joinGroupResponseData = sendJoinRequest(
      groupId = groupId,
      groupInstanceId = instanceId,
      metadata = metadata(List.empty)
    )
    assertEquals(Errors.NONE.code, joinGroupResponseData.errorCode)
    val memberId3 = joinGroupResponseData.memberId

    // The group is downgraded to a classic group unless it has more members than group.max.size.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(
            if (expectDowngrade)
              ClassicGroupState.STABLE.toString
            else
              ConsumerGroupState.RECONCILING.toString
          )
          .setGroupType(
            if (expectDowngrade)
              Group.GroupType.CLASSIC.toString
            else
              Group.GroupType.CONSUMER.toString
          )
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List.empty
      )
    )

    if (!expectDowngrade) {
      // Member 2 has been replaced by member 3, so all the members use the classic protocol,
      // i.e. their member type is 0.
      assertEquals(
        Map(memberId1 -> 0.toByte, memberId3 -> 0.toByte),
        consumerGroupDescribe(List(groupId)).head.members.asScala.map { member =>
          member.memberId -> member.memberType
        }.toMap
      )
    }
  }

  /**
   * The test method checks the following scenario:
   * 1. Creating a classic group with member 1.
   * 2. Member 2 using consumer protocol joins. The group is upgraded and a rebalance is triggered.
   * 3. Member 1 performs different operations. (Heartbeat, OffsetCommit, OffsetFetch)
   * 4. Member 1 reconciles with the cooperative strategy. It revokes all its partitions and rejoin.
   * 5. Member 2 rejoins. The groups is stabilized.
   * 6. Member 2 leaves. The group is downgraded.
   *
   * @param useStaticMembers A boolean indicating whether member 1 and member 2 are static members.
   */
  private def testOnlineMigrationWithEagerAssignmentStrategy(useStaticMembers: Boolean): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    val topicId = createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Classic member 1 joins the classic group.
    val groupId = "grp"
    val instanceId1 = "instance-id-1"
    val instanceId2 = "instance-id-2"

    var memberId1: String = null
    if (!useStaticMembers) {
      memberId1 = joinDynamicConsumerGroupWithOldProtocol(
        groupId = groupId,
        metadata = metadata(List.empty),
        assignment = assignment(List(0, 1, 2))
      )._1
    } else {
      memberId1 = joinStaticConsumerGroupWithOldProtocol(
        groupId = groupId,
        groupInstanceId = instanceId1,
        metadata = metadata(List.empty),
        assignment = assignment(List(0, 1, 2))
      )._1
    }

    // The joining request with a consumer group member 2 is accepted.
    val memberId2 = Uuid.randomUuid.toString
    assertEquals(
      new ConsumerGroupHeartbeatResponseData()
        .setErrorCode(Errors.NONE.code)
        .setMemberId(memberId2)
        .setMemberEpoch(if (isConsumerAssignorOffloadEnabled) 1 else 2)
        .setHeartbeatIntervalMs(5000)
        .setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment()
          .setTopicPartitions(List.empty.asJava)),
      consumerGroupHeartbeat(
        groupId = groupId,
        memberId = memberId2,
        instanceId = if (useStaticMembers) instanceId2 else null,
        rebalanceTimeoutMs = 5 * 60 * 1000,
        subscribedTopicNames = List("foo"),
        topicPartitions = List.empty,
        expectedError = Errors.NONE
      )
    )

    // When assignor offload is enabled, the assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      var consumerGroupHeartbeatResponse: ConsumerGroupHeartbeatResponseData = null
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = 1,
          instanceId = if (useStaticMembers) instanceId2 else null,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Member 1 heartbeats with illegal generation id.
    heartbeat(
      groupId = groupId,
      generationId = 2,
      memberId = memberId1,
      expectedError = Errors.ILLEGAL_GENERATION
    )

    // Heartbeat with unknown member id.
    heartbeat(
      groupId = groupId,
      generationId = 1,
      memberId = "unknown-member-id",
      expectedError = Errors.UNKNOWN_MEMBER_ID
    )

    // Member 1 heartbeats with unknown group id.
    heartbeat(
      groupId = "unknown-group-id",
      generationId = 1,
      memberId = memberId1,
      expectedError = Errors.UNKNOWN_MEMBER_ID
    )

    // Member 2 heartbeats with classic protocol.
    heartbeat(
      groupId = groupId,
      generationId = 1,
      memberId = memberId2,
      expectedError = Errors.UNKNOWN_MEMBER_ID
    )

    // Member 1 heartbeats and gets REBALANCE_IN_PROGRESS.
    heartbeat(
      groupId = groupId,
      generationId = 1,
      memberId = memberId1,
      expectedError = Errors.REBALANCE_IN_PROGRESS
    )

    // Member 1 commits offset. Start from version 1 because version 0 goes to ZK.
    for (version <- ApiKeys.OFFSET_COMMIT.oldestVersion to ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled)) {
      for (partitionId <- 0 to 2) {
        commitOffset(
          groupId = groupId,
          memberId = memberId1,
          memberEpoch = 1,
          topic = "foo",
          topicId = topicId,
          partition = partitionId,
          offset = 100L + 10 * version + partitionId,
          expectedError = Errors.NONE,
          version = version.toShort
        )
      }
    }
    val committedOffset = 100L + 10 * ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled)

    // Member 1 fetches offsets. Start from version 1 because version 0 goes to ZK.
    for (version <- 1 to ApiKeys.OFFSET_FETCH.latestVersion(isUnstableApiEnabled)) {
      assertEquals(
        new OffsetFetchResponseData.OffsetFetchResponseGroup()
          .setGroupId(groupId)
          .setTopics(List(
            new OffsetFetchResponseData.OffsetFetchResponseTopics()
              .setName(if (version < 10) "foo" else "")
              .setTopicId(if (version >= 10) topicId else Uuid.ZERO_UUID)
              .setPartitions(List(
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(0)
                  .setCommittedOffset(committedOffset),
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(1)
                  .setCommittedOffset(committedOffset + 1),
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(2)
                  .setCommittedOffset(committedOffset + 2)
              ).asJava)
          ).asJava),
        fetchOffsets(
          group = new OffsetFetchRequestData.OffsetFetchRequestGroup()
            .setGroupId(groupId)
            .setMemberId(memberId1)
            .setMemberEpoch(1)
            .setTopics(List(
              new OffsetFetchRequestData.OffsetFetchRequestTopics()
                .setName("foo")
                .setTopicId(topicId)
                .setPartitionIndexes(List[Integer](0, 1, 2).asJava)
            ).asJava),
          requireStable = false,
          version = version.toShort
        )
      )
    }

    // Member 1 rejoins with illegal protocol type.
    assertEquals(
      new JoinGroupResponseData()
        .setProtocolName(null)
        .setErrorCode(Errors.INCONSISTENT_GROUP_PROTOCOL.code),
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(List.empty),
        protocolType = "connect"
      )
    )

    // Member 1 rejoins with empty owned partitions.
    // We still get a response without error even if the generation id is illegal.
    assertEquals(
      new JoinGroupResponseData()
        .setGenerationId(2)
        .setProtocolType("consumer")
        .setProtocolName("consumer-range")
        .setMemberId(memberId1),
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(List.empty)
      )
    )

    // Try to join a new classic member with unsupported protocol name.
    assertEquals(
      new JoinGroupResponseData()
        .setProtocolName(null)
        .setErrorCode(Errors.INCONSISTENT_GROUP_PROTOCOL.code),
      sendJoinRequest(
        groupId = groupId,
        memberId = "new-member",
        metadata = metadata(List.empty),
        protocolNames = List("consumer-roundrobin")
      )
    )

    // Member 2 rejoins to retrieve partitions pending assignment.
    val partitionsOfMember2 = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      memberEpoch = 2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    ).assignment.topicPartitions.get(0).partitions
    assertTrue(partitionsOfMember2.size < 3)

    // The group has been stabilized.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Member 1 syncs with illegal generation.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 1,
      expectedProtocolType = null,
      expectedProtocolName = null,
      expectedError = Errors.ILLEGAL_GENERATION
    )

    // Member 1 syncs with unknown group id.
    verifySyncGroupWithOldProtocol(
      groupId = "unknown-group-id",
      memberId = memberId1,
      generationId = 2,
      expectedProtocolType = null,
      expectedProtocolName = null,
      expectedError = Errors.UNKNOWN_MEMBER_ID
    )

    // Sync with unknown member id.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = "unknown-member-id",
      generationId = 2,
      expectedProtocolType = null,
      expectedProtocolName = null,
      expectedError = Errors.UNKNOWN_MEMBER_ID
    )

    // Member 1 syncs with illegal protocol type.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      protocolType = "connect",
      expectedProtocolType = null,
      expectedProtocolName = null,
      expectedError = Errors.INCONSISTENT_GROUP_PROTOCOL
    )

    // Member 1 syncs with illegal protocol name.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      protocolName = "consumer-roundrobin",
      expectedProtocolType = null,
      expectedProtocolName = null,
      expectedError = Errors.INCONSISTENT_GROUP_PROTOCOL
    )

    // Member 1 syncs.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      expectedAssignment = assignment(List(0, 1, 2).filter(!partitionsOfMember2.contains(_)))
    )

    if (isConsumerAssignmentBatchingEnabled) {
      // Member 2 changes subscription and the assignment becomes out of date.
      val memberEpoch2 = consumerGroupHeartbeat(
        groupId = groupId,
        memberId = memberId2,
        memberEpoch = 2,
        subscribedTopicNames = List("foo", "bar"),
        expectedError = Errors.NONE
      ).memberEpoch
      assertEquals(2, memberEpoch2)
    }

    if (!useStaticMembers) {
      // Downgrade the group by leaving member 2.
      leaveGroupWithNewProtocol(
        groupId = groupId,
        memberId = memberId2
      )
    } else {
      // Static member clients don't send explicit leave request when they are
      // shutdown for downgrade, so the downgrade has to be triggered by a
      // new static member join with old protocol and the same instance id.
      joinStaticConsumerGroupWithOldProtocol(
        groupId = groupId,
        groupInstanceId = instanceId2,
        metadata = metadata(List.empty),
        completeRebalance = false
      )
    }

    // The group has become a classic group.
    // If the downgrade is triggered by the static member replacement and the
    // assignment is up to date, the group should remain STABLE, otherwise,
    // a rebalance is triggered.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(
            if (useStaticMembers && !isConsumerAssignmentBatchingEnabled)
              ClassicGroupState.STABLE.toString
            else
              ClassicGroupState.PREPARING_REBALANCE.toString
          )
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )
  }

  /**
   * The test method checks the following scenario:
   * 1. Creating a classic group with member 1.
   * 2. Member 2 using consumer protocol joins. The group is upgraded and a rebalance is triggered.
   * 3. Member 1 performs different operations. (Heartbeat, OffsetCommit, OffsetFetch)
   * 4. Member 1 reconciles with the cooperative strategy. It rejoins with its current owned
   *    partitions and syncs to get the newly assigned partitions. Then it rejoins again with
   *    the newly assigned partitions.
   * 6. Member 2 rejoins. The groups is stabilized.
   * 7. Member 2 leaves. The group is downgraded.
   *
   * @param useStaticMembers A boolean indicating whether member 1 and member 2 are static members.
   */
  private def testOnlineMigrationWithCooperativeAssignmentStrategy(useStaticMembers: Boolean): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    val topicId = createTopic(
      topic = "foo",
      numPartitions = 3
    )

    // Classic member 1 joins the classic group.
    val groupId = "grp"
    val instanceId1 = "instance-id-1"
    val instanceId2 = "instance-id-2"

    var memberId1: String = null
    if (!useStaticMembers) {
      memberId1 = joinDynamicConsumerGroupWithOldProtocol(
        groupId = groupId,
        metadata = metadata(List.empty),
        assignment = assignment(List(0, 1, 2))
      )._1
    } else {
      memberId1 = joinStaticConsumerGroupWithOldProtocol(
        groupId = groupId,
        groupInstanceId = instanceId1,
        metadata = metadata(List.empty),
        assignment = assignment(List(0, 1, 2))
      )._1
    }

    // The joining request with a consumer group member 2 is accepted.
    val memberId2 = Uuid.randomUuid.toString
    assertEquals(
      new ConsumerGroupHeartbeatResponseData()
        .setErrorCode(Errors.NONE.code)
        .setMemberId(memberId2)
        .setMemberEpoch(if (isConsumerAssignorOffloadEnabled) 1 else 2)
        .setHeartbeatIntervalMs(5000)
        .setAssignment(new ConsumerGroupHeartbeatResponseData.Assignment()
          .setTopicPartitions(List.empty.asJava)),
      consumerGroupHeartbeat(
        groupId = groupId,
        memberId = memberId2,
        instanceId = if (useStaticMembers) instanceId2 else null,
        rebalanceTimeoutMs = 5 * 60 * 1000,
        subscribedTopicNames = List("foo"),
        topicPartitions = List.empty,
        expectedError = Errors.NONE
      )
    )

    // When assignor offload is enabled, the assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      var consumerGroupHeartbeatResponse: ConsumerGroupHeartbeatResponseData = null
      TestUtils.waitUntilTrue(() => {
        consumerGroupHeartbeatResponse = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId2,
          memberEpoch = 1,
          instanceId = if (useStaticMembers) instanceId2 else null,
          expectedError = Errors.NONE
        )
        consumerGroupHeartbeatResponse.memberEpoch > 1
      }, msg = s"Did not receive assignment. Last response $consumerGroupHeartbeatResponse.")
    }

    // The group has become a consumer group.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.RECONCILING.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    // Member 1 heartbeats and gets REBALANCE_IN_PROGRESS.
    heartbeat(
      groupId = groupId,
      generationId = 1,
      memberId = memberId1,
      expectedError = Errors.REBALANCE_IN_PROGRESS
    )

    // Member 1 commits offset. Start from version 1 because version 0 goes to ZK.
    for (version <- ApiKeys.OFFSET_COMMIT.oldestVersion to ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled)) {
      for (partitionId <- 0 to 2) {
        commitOffset(
          groupId = groupId,
          memberId = memberId1,
          memberEpoch = 1,
          topic = "foo",
          topicId = topicId,
          partition = partitionId,
          offset = 100L + 10 * version + partitionId,
          expectedError = Errors.NONE,
          version = version.toShort
        )
      }
    }
    val committedOffset = 100L + 10 * ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled)

    // Member 1 fetches offsets. Start from version 1 because version 0 goes to ZK.
    for (version <- 1 to ApiKeys.OFFSET_FETCH.latestVersion(isUnstableApiEnabled)) {
      assertEquals(
        new OffsetFetchResponseData.OffsetFetchResponseGroup()
          .setGroupId(groupId)
          .setTopics(List(
            new OffsetFetchResponseData.OffsetFetchResponseTopics()
              .setName(if (version < 10) "foo" else "")
              .setTopicId(if (version >= 10) topicId else Uuid.ZERO_UUID)
              .setPartitions(List(
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(0)
                  .setCommittedOffset(committedOffset),
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(1)
                  .setCommittedOffset(committedOffset + 1),
                new OffsetFetchResponseData.OffsetFetchResponsePartitions()
                  .setPartitionIndex(2)
                  .setCommittedOffset(committedOffset + 2)
              ).asJava)
          ).asJava),
        fetchOffsets(
          group = new OffsetFetchRequestData.OffsetFetchRequestGroup()
            .setGroupId(groupId)
            .setMemberId(memberId1)
            .setMemberEpoch(1)
            .setTopics(List(
              new OffsetFetchRequestData.OffsetFetchRequestTopics()
                .setName("foo")
                .setTopicId(topicId)
                .setPartitionIndexes(List[Integer](0, 1, 2).asJava)
            ).asJava),
          requireStable = false,
          version = version.toShort
        )
      )
    }

    // Member 1 rejoins with current owned partitions.
    assertEquals(
      new JoinGroupResponseData()
        .setGenerationId(1)
        .setProtocolType("consumer")
        .setProtocolName("consumer-range")
        .setMemberId(memberId1),
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(List(0, 1, 2))
      )
    )

    // Member 1 syncs.
    val partitionsOfMember1 = ConsumerProtocol.deserializeAssignment(ByteBuffer.wrap(
      syncGroupWithOldProtocol(
        groupId = groupId,
        memberId = memberId1,
        generationId = 1
      ).assignment()
    )).partitions()
    assertTrue(partitionsOfMember1.size < 3)

    // Member 1 heartbeats and gets REBALANCE_IN_PROGRESS.
    heartbeat(
      groupId = groupId,
      generationId = 1,
      memberId = memberId1,
      expectedError = Errors.REBALANCE_IN_PROGRESS
    )

    // Member 1 rejoins with assigned partitions.
    assertEquals(
      new JoinGroupResponseData()
        .setGenerationId(2)
        .setProtocolType("consumer")
        .setProtocolName("consumer-range")
        .setMemberId(memberId1),
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(partitionsOfMember1.asScala.toList.map(_.partition))
      )
    )

    // Member 1 syncs.
    verifySyncGroupWithOldProtocol(
      groupId = groupId,
      memberId = memberId1,
      generationId = 2,
      expectedAssignment = assignment(partitionsOfMember1.asScala.toList.map(_.partition))
    )

    // Member 2 rejoins to retrieve partitions pending assignment.
    val partitionsOfMember2 = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId2,
      memberEpoch = 2,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    ).assignment.topicPartitions.get(0).partitions
    assertEquals(3, partitionsOfMember1.size + partitionsOfMember2.size)
    assertTrue(partitionsOfMember1.asScala.intersect(partitionsOfMember2.asScala).isEmpty)

    // The group has been stabilized.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(ConsumerGroupState.STABLE.toString)
          .setGroupType(Group.GroupType.CONSUMER.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CONSUMER.toString)
      )
    )

    if (isConsumerAssignmentBatchingEnabled) {
      // Member 2 changes subscription and the assignment becomes out of date.
      val memberEpoch2 = consumerGroupHeartbeat(
        groupId = groupId,
        memberId = memberId2,
        memberEpoch = 2,
        subscribedTopicNames = List("foo", "bar"),
        expectedError = Errors.NONE
      ).memberEpoch
      assertEquals(2, memberEpoch2)
    }

    if (!useStaticMembers) {
      // Downgrade the group by leaving member 2.
      leaveGroupWithNewProtocol(
        groupId = groupId,
        memberId = memberId2
      )
    } else {
      // Static member clients don't send explicit leave request when they are
      // shutdown for downgrade, so the downgrade has to be triggered by a
      // new static member join with old protocol and the same instance id.
      joinStaticConsumerGroupWithOldProtocol(
        groupId = groupId,
        groupInstanceId = instanceId2,
        metadata = metadata(List.empty),
        completeRebalance = false
      )
    }

    // The group has become a classic group.
    // If the downgrade is triggered by the static member replacement and the
    // assignment is up to date, the group should remain STABLE, otherwise,
    // a rebalance is triggered.
    assertEquals(
      List(
        new ListGroupsResponseData.ListedGroup()
          .setGroupId(groupId)
          .setProtocolType("consumer")
          .setGroupState(
            if (useStaticMembers && !isConsumerAssignmentBatchingEnabled)
              ClassicGroupState.STABLE.toString
            else
              ClassicGroupState.PREPARING_REBALANCE.toString
          )
          .setGroupType(Group.GroupType.CLASSIC.toString)
      ),
      listGroups(
        statesFilter = List.empty,
        typesFilter = List(Group.GroupType.CLASSIC.toString)
      )
    )
  }

  /**
   * Tests the upgrade of a classic group at different stages of a rebalance. The classic group is advanced
   * from Stable at generation 1 to the given state, then a new member joins with the consumer protocol.
   *
   * @param state The state of the classic group when it is upgraded.
   * @see GroupMetadataManagerTest#testConsumerGroupHeartbeatWithClassicGroup(ClassicGroupState)
   */
  private def testUpgradeFromClassicGroup(state: ClassicGroupState): Unit = {
    // Creates the __consumer_offsets topics because it won't be created automatically
    // in this test because it does not use FindCoordinator API.
    createOffsetsTopic()

    // Create the topic.
    createTopic(topic = "foo", numPartitions = 3)

    // Classic member 1 joins the classic group, which becomes stable at generation 1.
    val groupId = "grp"
    val (memberId1, generationId1) = joinDynamicConsumerGroupWithOldProtocol(
      groupId = groupId,
      metadata = metadata(List.empty),
      assignment = assignment(List(0, 1, 2))
    )
    assertEquals(1, generationId1)

    // The expected generation of the classic group in the target state.
    val generationId = state match {
      case ClassicGroupState.PREPARING_REBALANCE => 1
      case ClassicGroupState.COMPLETING_REBALANCE => 2 // The generation is bumped after all members rejoin, before they sync.
      case ClassicGroupState.STABLE => 2
      case _ => throw new IllegalArgumentException(s"Unexpected state $state")
    }
    // The expected group epoch of the upgraded group, before the new member joins and bumps it again.
    val groupEpoch = state match {
      case ClassicGroupState.PREPARING_REBALANCE => 2 // Bumped by the upgrade of a rebalancing group.
      case ClassicGroupState.COMPLETING_REBALANCE => 3 // Bumped by the new generation, then by the upgrade of a rebalancing group.
      case ClassicGroupState.STABLE => 2
      case _ => throw new IllegalArgumentException(s"Unexpected state $state")
    }

    // Advance the group to the target state. Classic member 2 joins, triggering a rebalance.
    val memberId2 = sendJoinRequest(
      groupId = groupId,
      metadata = metadata(List.empty)
    ).memberId
    val joinFuture2 = Future {
      sendJoinRequest(
        groupId = groupId,
        memberId = memberId2,
        metadata = metadata(List.empty)
      )
    }

    TestUtils.waitUntilTrue(() => {
      val described = describeGroups(groupIds = List(groupId))
      ClassicGroupState.PREPARING_REBALANCE.toString == described.head.groupState
    }, msg = s"The group is not in PREPARING_REBALANCE state.")

    var syncFuture2: Future[SyncGroupResponseData] = null
    if (state == ClassicGroupState.COMPLETING_REBALANCE || state == ClassicGroupState.STABLE) {
      // The leader rejoins. All members have rejoined so the group transitions to COMPLETING_REBALANCE state.
      val joinResponse1 = sendJoinRequest(
        groupId = groupId,
        memberId = memberId1,
        metadata = metadata(List.empty)
      )
      assertEquals(Errors.NONE.code, joinResponse1.errorCode)
      assertEquals(2, joinResponse1.generationId)
      assertEquals(Errors.NONE.code, Await.result(joinFuture2, Duration.Inf).errorCode)

      // The follower syncs and waits for the leader's assignment.
      syncFuture2 = Future {
        syncGroupWithOldProtocol(
          groupId = groupId,
          memberId = memberId2,
          generationId = 2
        )
      }
    }

    if (state == ClassicGroupState.STABLE) {
      // The leader syncs with the same assignment.
      verifySyncGroupWithOldProtocol(
        groupId = groupId,
        memberId = memberId1,
        generationId = 2,
        assignments = List(
          new SyncGroupRequestData.SyncGroupRequestAssignment()
            .setMemberId(memberId1)
            .setAssignment(assignment(List(0, 1, 2))),
          new SyncGroupRequestData.SyncGroupRequestAssignment()
            .setMemberId(memberId2)
            .setAssignment(assignment(List.empty))
        ),
        expectedAssignment = assignment(List(0, 1, 2))
      )
      assertEquals(Errors.NONE.code, Await.result(syncFuture2, Duration.Inf).errorCode)
    }

    assertEquals(state.toString, describeGroups(groupIds = List(groupId)).head.groupState)

    // The joining request with a consumer group member 3 is accepted.
    val memberId3 = Uuid.randomUuid.toString
    var response = consumerGroupHeartbeat(
      groupId = groupId,
      memberId = memberId3,
      rebalanceTimeoutMs = 5 * 60 * 1000,
      subscribedTopicNames = List("foo"),
      topicPartitions = List.empty,
      expectedError = Errors.NONE
    )
    assertEquals(if (isConsumerAssignorOffloadEnabled) generationId else groupEpoch + 1, response.memberEpoch)

    // When assignor offload is enabled, the initial assignment is available in a later heartbeat.
    if (isConsumerAssignorOffloadEnabled) {
      TestUtils.waitUntilTrue(() => {
        response = consumerGroupHeartbeat(
          groupId = groupId,
          memberId = memberId3,
          memberEpoch = response.memberEpoch,
          expectedError = Errors.NONE
        )
        response.memberEpoch > generationId
      }, msg = s"Did not receive initial assignment. Last response $response.")
    }

    // The classic members with pending requests are asked to rejoin.
    if (state == ClassicGroupState.PREPARING_REBALANCE) {
      assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(joinFuture2, Duration.Inf).errorCode)
    }
    if (state == ClassicGroupState.COMPLETING_REBALANCE) {
      assertEquals(Errors.REBALANCE_IN_PROGRESS.code, Await.result(syncFuture2, Duration.Inf).errorCode)

      // The leader received generation 2 in its join response. It syncs after the upgrade and is
      // asked to rejoin.
      assertEquals(
        Errors.REBALANCE_IN_PROGRESS.code,
        syncGroupWithOldProtocol(
          groupId = groupId,
          memberId = memberId1,
          generationId = 2
        ).errorCode
      )
    }
  }

  private def metadata(ownedPartitions: List[Int]): Array[Byte] = {
    ConsumerProtocol.serializeSubscription(
      new ConsumerPartitionAssignor.Subscription(
        Collections.singletonList("foo"),
        null,
        ownedPartitions.map(new TopicPartition("foo", _)).asJava
      )
    ).array
  }

  private def assignment(assignedPartitions: List[Int], userData: ByteBuffer = null): Array[Byte] = {
    ConsumerProtocol.serializeAssignment(
      new ConsumerPartitionAssignor.Assignment(
        assignedPartitions.map(new TopicPartition("foo", _)).asJava,
        userData
      )
    ).array
  }
}
