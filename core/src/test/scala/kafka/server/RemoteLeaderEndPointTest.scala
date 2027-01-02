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

package kafka.server

import kafka.server.epoch.util.MockBlockingSender
import kafka.utils.TestUtils
import org.apache.kafka.clients.FetchSessionHandler
import org.apache.kafka.common.errors.{FencedLeaderEpochException, UnknownLeaderEpochException}
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.EpochEndOffset
import org.apache.kafka.common.utils.annotation.ApiKeyVersionsSource
import org.apache.kafka.common.utils.internals.LogContext
import org.apache.kafka.common.{TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsPartitionResponse
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.OffsetForLeaderPartition
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.requests.ListOffsetsRequest
import org.apache.kafka.server.common.{MetadataVersion, OffsetAndEpoch}
import org.apache.kafka.server.config.ServerConfigs
import org.apache.kafka.server.quota.QuotaFactory
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.util.MockTime
import org.apache.kafka.server.{LeaderEndPoint, PartitionFetchState, ReplicaState}
import org.apache.kafka.storage.internals.log.UnifiedLog
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{BeforeEach, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.mockito.Mockito.{mock, when}

import java.util
import java.util.Optional
import java.util.{Map => JMap}
import scala.collection.Map
import scala.jdk.CollectionConverters._

class RemoteLeaderEndPointTest {

    val topicPartition = new TopicPartition("test", 0)
    val currentLeaderEpoch = 10
    val logStartOffset = 20
    val localLogStartOffset = 100
    val logEndOffset = 300
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    var blockingSend: MockBlockingSender = _
    var endPoint: LeaderEndPoint = _
    var currentBrokerEpoch = 1L

    @BeforeEach
    def setUp(): Unit = {
        val time = new MockTime
        val logPrefix = "remote-leader-endpoint"
        val sourceBroker: BrokerEndPoint = new BrokerEndPoint(0, "localhost", 9092)
        val props = TestUtils.createBrokerConfig(sourceBroker.id, port = sourceBroker.port)
        val fetchSessionHandler = new FetchSessionHandler(new LogContext(logPrefix), sourceBroker.id)
        val config = KafkaConfig.fromProps(props)
        when(replicaManager.localLogOrException(topicPartition)).thenReturn(log)
        when(log.topicId).thenReturn(Optional.empty[Uuid])
        blockingSend = new MockBlockingSender(offsets = new util.HashMap[TopicPartition, EpochEndOffset](),
            sourceBroker = sourceBroker, time = time)
        endPoint = new RemoteLeaderEndPoint(logPrefix, blockingSend, fetchSessionHandler,
            config, replicaManager, QuotaFactory.UNBOUNDED_QUOTA, () => MetadataVersion.MINIMUM_VERSION, () => currentBrokerEpoch)
    }

    @Test
    def testFetchLatestOffset(): Unit = {
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(7).setOffset(logEndOffset)))
        assertEquals(new OffsetAndEpoch(logEndOffset, 7), endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch))
    }

    @Test
    def testFetchOffsetWithoutTopicIdUsesTopicNameVersion(): Unit = {
        val props = TestUtils.createBrokerConfig(0, port = 9092)
        props.put(ServerConfigs.UNSTABLE_API_VERSIONS_ENABLE_CONFIG, "true")
        val config = KafkaConfig.fromProps(props)
        assertTrue(MetadataVersion.latestTesting.listOffsetRequestVersion(config.unstableApiVersionsEnabled) >
          ListOffsetsRequest.LATEST_VERSION_WITH_TOPIC_NAMES)
        endPoint = new RemoteLeaderEndPoint("remote-leader-endpoint", blockingSend,
            new FetchSessionHandler(new LogContext(), 0), config, replicaManager, QuotaFactory.UNBOUNDED_QUOTA,
            () => MetadataVersion.latestTesting, () => currentBrokerEpoch)
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(7).setOffset(logEndOffset)))

        assertEquals(new OffsetAndEpoch(logEndOffset, 7), endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch))
        assertEquals(ListOffsetsRequest.LATEST_VERSION_WITH_TOPIC_NAMES, blockingSend.lastUsedListOffsetsVersion)
    }

    @Test
    def testFetchOffsetWithTopicIdUsesTopicIdVersion(): Unit = {
        val props = TestUtils.createBrokerConfig(0, port = 9092)
        props.put(ServerConfigs.UNSTABLE_API_VERSIONS_ENABLE_CONFIG, "true")
        val config = KafkaConfig.fromProps(props)
        val version = MetadataVersion.latestTesting.listOffsetRequestVersion(config.unstableApiVersionsEnabled)
        assertTrue(version > ListOffsetsRequest.LATEST_VERSION_WITH_TOPIC_NAMES)
        endPoint = new RemoteLeaderEndPoint("remote-leader-endpoint", blockingSend,
            new FetchSessionHandler(new LogContext(), 0), config, replicaManager, QuotaFactory.UNBOUNDED_QUOTA,
            () => MetadataVersion.latestTesting, () => currentBrokerEpoch)
        val topicId = Uuid.randomUuid()
        when(log.topicId).thenReturn(Optional.of(topicId))
        blockingSend.setIdsForNextResponse(Map(topicPartition.topic -> topicId))
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(7).setOffset(logEndOffset)))

        assertEquals(new OffsetAndEpoch(logEndOffset, 7), endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch))
        assertEquals(version, blockingSend.lastUsedListOffsetsVersion)
    }

    @Test
    def testFetchOffsetUsesTopicIdOfLocalLog(): Unit = {
        val props = TestUtils.createBrokerConfig(0, port = 9092)
        props.put(ServerConfigs.UNSTABLE_API_VERSIONS_ENABLE_CONFIG, "true")
        endPoint = new RemoteLeaderEndPoint("remote-leader-endpoint", blockingSend,
            new FetchSessionHandler(new LogContext(), 0), KafkaConfig.fromProps(props), replicaManager,
            QuotaFactory.UNBOUNDED_QUOTA, () => MetadataVersion.latestTesting, () => currentBrokerEpoch)
        // The topic is recreated, and the metadata cache has the new topic ID before the local log does.
        val logTopicId = Uuid.randomUuid()
        when(replicaManager.topicIdPartition(topicPartition)).thenReturn(new TopicIdPartition(Uuid.randomUuid(), topicPartition))
        when(log.topicId).thenReturn(Optional.of(logTopicId))
        blockingSend.setIdsForNextResponse(Map(topicPartition.topic -> logTopicId))
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(7).setOffset(logEndOffset)))

        assertEquals(new OffsetAndEpoch(logEndOffset, 7), endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch))
        assertEquals(util.List.of(logTopicId), blockingSend.lastListOffsetsRequest.topics.asScala.map(_.topicId).asJava)
    }

    @Test
    def testFetchEarliestOffset(): Unit = {
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(5).setOffset(logStartOffset)))
        assertEquals(new OffsetAndEpoch(logStartOffset, 5), endPoint.fetchEarliestOffset(topicPartition, currentLeaderEpoch))
    }

    @Test
    def testFetchEarliestLocalOffset(): Unit = {
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setLeaderEpoch(6).setOffset(localLogStartOffset)))
        assertEquals(new OffsetAndEpoch(localLogStartOffset, 6), endPoint.fetchEarliestLocalOffset(topicPartition, currentLeaderEpoch))
    }

    @Test
    def testFetchEpochEndOffsets(): Unit = {
        val expected = util.Map.of(
            topicPartition, new EpochEndOffset()
              .setPartition(topicPartition.partition)
              .setErrorCode(Errors.NONE.code)
              .setLeaderEpoch(0)
              .setEndOffset(logEndOffset))
        blockingSend.setOffsetsForNextResponse(expected)
        val result = endPoint.fetchEpochEndOffsets(JMap.of(
            topicPartition, new OffsetForLeaderPartition()
              .setPartition(topicPartition.partition)
              .setLeaderEpoch(currentLeaderEpoch))).asScala

        assertEquals(expected, result.asJava)
    }

    @Test
    def testThrowsFencedLeaderEpochException(): Unit = {
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setErrorCode(Errors.FENCED_LEADER_EPOCH.code())))
        assertThrows(classOf[FencedLeaderEpochException], () => endPoint.fetchEarliestLocalOffset(topicPartition, currentLeaderEpoch - 1))
        assertThrows(classOf[FencedLeaderEpochException], () => endPoint.fetchEarliestOffset(topicPartition, currentLeaderEpoch - 1))
        assertThrows(classOf[FencedLeaderEpochException], () => endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch - 1))
    }

    @Test
    def testThrowsUnknownLeaderEpochException(): Unit = {
        blockingSend.setListOffsetsDataForNextResponse(Map(topicPartition ->
          new ListOffsetsPartitionResponse().setErrorCode(Errors.UNKNOWN_LEADER_EPOCH.code())))
        assertThrows(classOf[UnknownLeaderEpochException], () => endPoint.fetchEarliestLocalOffset(topicPartition, currentLeaderEpoch + 1))
        assertThrows(classOf[UnknownLeaderEpochException], () => endPoint.fetchEarliestOffset(topicPartition, currentLeaderEpoch + 1))
        assertThrows(classOf[UnknownLeaderEpochException], () => endPoint.fetchLatestOffset(topicPartition, currentLeaderEpoch + 1))
    }

    @ParameterizedTest
    @ApiKeyVersionsSource(apiKey = ApiKeys.FETCH)
    def testBrokerEpochSupplier(version: Short): Unit = {
        val tp = new TopicPartition("topic1", 0)
        val topicId1 = Uuid.randomUuid()
        val log = mock(classOf[UnifiedLog])
        val partitionMap = java.util.Map.of(
            tp, new PartitionFetchState(Optional.of(topicId1), 150, Optional.empty(), 0, Optional.empty(), ReplicaState.FETCHING, Optional.empty))
        when(replicaManager.localLogOrException(tp)).thenReturn(log)
        when(log.logStartOffset).thenReturn(1)

        val result1 = endPoint.buildFetch(partitionMap)
        assertTrue(result1.partitionsWithError.isEmpty)
        assertEquals(if (version < 15) -1L else 1L, result1.result.get.fetchRequest.build(version).replicaEpoch)

        currentBrokerEpoch = 2L
        val result2 = endPoint.buildFetch(partitionMap)
        assertTrue(result2.partitionsWithError.isEmpty)
        assertEquals(if (version < 15) -1L else 2L, result2.result.get.fetchRequest.build(version).replicaEpoch)
    }
}
