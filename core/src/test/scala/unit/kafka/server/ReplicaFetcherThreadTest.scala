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

import kafka.cluster.{DelayedOperations, Partition}
import org.apache.kafka.server.quota.QuotaFactory.UNBOUNDED_QUOTA
import kafka.server.epoch.util.MockBlockingSender
import kafka.utils.TestUtils
import org.apache.kafka.clients.FetchSessionHandler
import org.apache.kafka.common.compress.Compression
import org.apache.kafka.common.config.TopicConfig
import org.apache.kafka.common.{DirectoryId, TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.message.FetchResponseData
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsPartitionResponse
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData.OffsetForLeaderPartition
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.EpochEndOffset
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.record.internal.{CompressionType, MemoryRecords, RecordBatch, SimpleRecord}
import org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse.{UNDEFINED_EPOCH, UNDEFINED_EPOCH_OFFSET}
import org.apache.kafka.common.requests.{FetchRequest, FetchResponse}
import org.apache.kafka.common.utils.{Time, Utils}
import org.apache.kafka.common.utils.internals.LogContext
import org.apache.kafka.coordinator.transaction.TransactionLogConfig
import org.apache.kafka.metadata.{KRaftMetadataCache, LeaderRecoveryState, MetadataCache, PartitionRegistration}
import org.apache.kafka.server.common.{KRaftVersion, MetadataVersion, OffsetAndEpoch}
import org.apache.kafka.server.network.BrokerEndPoint
import org.apache.kafka.server.partition.AlterPartitionListener
import org.apache.kafka.server.ReplicaState
import org.apache.kafka.server.PartitionFetchState
import org.apache.kafka.server.config.ReplicationConfigs
import org.apache.kafka.server.storage.log.{FetchIsolation, UnexpectedAppendOffsetException}
import org.apache.kafka.server.util.{MockAlterPartitionManager, MockTime, ServerTestUtils}

import org.apache.kafka.server.quota.{ReplicaQuota, ReplicationQuotaManager}
import org.apache.kafka.storage.internals.checkpoint.{OffsetCheckpointFile, OffsetCheckpoints}
import org.apache.kafka.storage.internals.log.{AppendOrigin, CleanerConfig, LogAppendInfo, LogCleanerManager, LogConfig, LogDirFailureChannel, LogManager, ProducerStateManagerConfig, RecordValidationStats, UnifiedLog}

import org.apache.kafka.storage.log.metrics.BrokerTopicStats
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, Test}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers
import org.mockito.ArgumentMatchers.{any, anyBoolean, anyLong}
import org.mockito.Mockito.{inOrder, mock, never, times, verify, when}

import java.io.File
import java.lang.{Long => JLong}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util
import java.util.{Collections, Optional, Properties}
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._

class ReplicaFetcherThreadTest {

  private val t1p0 = new TopicPartition("topic1", 0)
  private val t1p1 = new TopicPartition("topic1", 1)
  private val t2p1 = new TopicPartition("topic2", 1)

  private val topicId1 = Uuid.randomUuid()
  private val topicId2 = Uuid.randomUuid()

  private val topicIds = Map("topic1" -> topicId1, "topic2" -> topicId2)

  private val brokerEndPoint = new BrokerEndPoint(0, "localhost", 1000)
  private val failedPartitions = new FailedPartitions

  private val metadataCache = new KRaftMetadataCache(0, () => KRaftVersion.LATEST_PRODUCTION)

  private def initialFetchState(topicId: Option[Uuid], fetchOffset: Long, leaderEpoch: Int = 1): InitialFetchState = {
    InitialFetchState(topicId = topicId, leader = new BrokerEndPoint(0, "localhost", 9092),
      initOffset = fetchOffset, currentLeaderEpoch = leaderEpoch)
  }

  @AfterEach
  def cleanup(): Unit = {
    ServerTestUtils.clearYammerMetrics()
  }

  private def createReplicaFetcherThread(
    name: String,
    fetcherId: Int,
    brokerConfig: KafkaConfig,
    failedPartitions: FailedPartitions,
    replicaMgr: ReplicaManager,
    quota: ReplicaQuota,
    leaderEndpointBlockingSend: BlockingSend,
    metadataVersion: MetadataVersion = MetadataVersion.latestTesting()
  ): ReplicaFetcherThread = {
    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${brokerConfig.brokerId}, leaderId=${leaderEndpointBlockingSend.brokerEndPoint().id}, fetcherId=$fetcherId] ")
    val fetchSessionHandler = new FetchSessionHandler(logContext, leaderEndpointBlockingSend.brokerEndPoint().id)
    val leader = new RemoteLeaderEndPoint(logContext.logPrefix, leaderEndpointBlockingSend, fetchSessionHandler,
      brokerConfig, replicaMgr, quota, () => MetadataVersion.MINIMUM_VERSION, () => 1)
    new ReplicaFetcherThread(name,
      leader,
      brokerConfig,
      failedPartitions,
      replicaMgr,
      quota,
      logContext.logPrefix)
  }

  @Test
  def shouldSendLatestRequestVersionsByDefault(): Unit = {
    // Check unstable versions
    val testingVersion = MetadataVersion.latestTesting
    assertEquals(
      ApiKeys.FETCH.latestVersion(true),
      testingVersion.fetchRequestVersion(true)
    )
    assertEquals(
      ApiKeys.LIST_OFFSETS.latestVersion(true),
      testingVersion.listOffsetRequestVersion(true)
    )
    assertEquals(
      ApiKeys.OFFSET_FOR_LEADER_EPOCH.latestVersion(true),
      testingVersion.offsetForLeaderEpochRequestVersion(true)
    )
  }

  /**
    * Assert that all partitions' states are as expected
    *
    */
  def assertPartitionStates(fetcher: AbstractFetcherThread,
                            shouldBeReadyForFetch: Boolean,
                            shouldBeTruncatingLog: Boolean,
                            shouldBeDelayed: Boolean): Unit = {
    for (tp <- List(t1p0, t1p1, t2p1)) {
      assertTrue(fetcher.fetchState(tp).isDefined)
      val fetchState = fetcher.fetchState(tp).get

      assertEquals(shouldBeReadyForFetch, fetchState.isReadyForFetch,
        s"Partition $tp should${if (!shouldBeReadyForFetch) " NOT" else ""} be ready for fetching")

      assertEquals(shouldBeTruncatingLog, fetchState.isTruncating,
        s"Partition $tp should${if (!shouldBeTruncatingLog) " NOT" else ""} be truncating its log")

      assertEquals(shouldBeDelayed, fetchState.isDelayed,
        s"Partition $tp should${if (!shouldBeDelayed) " NOT" else ""} be delayed")
    }
  }

  @Test
  def shouldHandleExceptionFromBlockingSend(): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)
    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)
    when(mockBlockingSend.sendRequest(any())).thenThrow(new NullPointerException)

    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))

    val thread = createReplicaFetcherThread(
      "bob",
      0,
      config,
      failedPartitions,
      replicaManager,
      null,
      mockBlockingSend
    )

    val result = thread.leader.fetchEpochEndOffsets(java.util.Map.of(
      t1p0, new OffsetForLeaderPartition()
        .setPartition(t1p0.partition)
        .setLeaderEpoch(0),
      t1p1, new OffsetForLeaderPartition()
        .setPartition(t1p1.partition)
        .setLeaderEpoch(0))).asScala

    val expected = Map(
      t1p0 -> newOffsetForLeaderPartitionResult(t1p0, Errors.UNKNOWN_SERVER_ERROR, UNDEFINED_EPOCH, UNDEFINED_EPOCH_OFFSET),
      t1p1 -> newOffsetForLeaderPartitionResult(t1p1, Errors.UNKNOWN_SERVER_ERROR, UNDEFINED_EPOCH, UNDEFINED_EPOCH_OFFSET)
    )

    assertEquals(expected, result, "results from leader epoch request should have undefined offset")
    verify(mockBlockingSend).sendRequest(any())
  }

  @Test
  def shouldNotFetchLeaderEpochOnFirstFetch(): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)

    //Setup all dependencies
    val logManager: LogManager = mock(classOf[LogManager])
    val replicaAlterLogDirsManager: ReplicaAlterLogDirsManager = mock(classOf[ReplicaAlterLogDirsManager])
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    val partition: Partition = mock(classOf[Partition])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])

    val leaderEpoch = 5

    //Stubs
    when(partition.localLogOrException).thenReturn(log)
    when(log.highWatermark).thenReturn(0)
    when(log.latestEpoch).thenReturn(Optional.of(leaderEpoch))
    when(log.endOffsetForEpoch(leaderEpoch)).thenReturn(
      Optional.of(new OffsetAndEpoch(0, leaderEpoch)))
    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.replicaAlterLogDirsManager).thenReturn(replicaAlterLogDirsManager)
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))
    stub(partition, replicaManager, log)

    //Define the offsets for the OffsetsForLeaderEpochResponse
    val offsets = java.util.Map.of(
      t1p0, newOffsetForLeaderPartitionResult(t1p0, leaderEpoch, 1),
      t1p1, newOffsetForLeaderPartitionResult(t1p1, leaderEpoch, 1))

    //Create the fetcher thread
    val mockNetwork = new MockBlockingSender(offsets, brokerEndPoint, Time.SYSTEM)
    val thread = createReplicaFetcherThread(
      "bob",
      0,
      config,
      failedPartitions,
      replicaManager,
      UNBOUNDED_QUOTA,
      mockNetwork,
      MetadataVersion.latestTesting
    )
    thread.addPartitions(Map(t1p0 -> initialFetchState(Some(topicId1), 0L), t1p1 -> initialFetchState(Some(topicId1), 0L)))

    //Loop 1
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(1, mockNetwork.fetchCount)

    //Loop 2 we should not fetch epochs
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(2, mockNetwork.fetchCount)

    //Loop 3 we should not fetch epochs
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(3, mockNetwork.fetchCount)
  }

  @Test
  def shouldTruncateIfLeaderRepliesWithDivergingEpochNotKnownToFollower(): Unit = {

    // Create a capture to track what partitions/offsets are truncated
    val truncateToCapture: ArgumentCaptor[Long] = ArgumentCaptor.forClass(classOf[Long])

    val config = KafkaConfig.fromProps(TestUtils.createBrokerConfig(1))

    // Setup all dependencies
    val quota: ReplicationQuotaManager = mock(classOf[ReplicationQuotaManager])
    val logManager: LogManager = mock(classOf[LogManager])
    val replicaAlterLogDirsManager: ReplicaAlterLogDirsManager = mock(classOf[ReplicaAlterLogDirsManager])
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    val partition: Partition = mock(classOf[Partition])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])

    val initialLEO = 200
    var latestLogEpoch: Optional[Int] = Optional.of(5)

    // Stubs
    when(partition.localLogOrException).thenReturn(log)
    when(log.highWatermark).thenReturn(115)
    when(log.latestEpoch).thenAnswer(_ => latestLogEpoch)
    when(log.endOffsetForEpoch(4)).thenReturn(Optional.of(new OffsetAndEpoch(149, 4)))
    when(log.endOffsetForEpoch(3)).thenReturn(Optional.of(new OffsetAndEpoch(129, 2)))
    when(log.endOffsetForEpoch(2)).thenReturn(Optional.of(new OffsetAndEpoch(119, 1)))
    when(log.logEndOffset).thenReturn(initialLEO)
    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(replicaManager.localLogOrException(any[TopicPartition])).thenReturn(log)
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.replicaAlterLogDirsManager).thenReturn(replicaAlterLogDirsManager)
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))
    stub(partition, replicaManager, log)

    // Create the fetcher thread
    val mockNetwork = new MockBlockingSender(Collections.emptyMap(), brokerEndPoint, Time.SYSTEM)
    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${config.brokerId}, leaderId=${brokerEndPoint.id}, fetcherId=0] ")
    val fetchSessionHandler = new FetchSessionHandler(logContext, brokerEndPoint.id)
    val leader = new RemoteLeaderEndPoint(logContext.logPrefix, mockNetwork, fetchSessionHandler, config,
      replicaManager, quota, () => MetadataVersion.MINIMUM_VERSION, () => 1)
    val thread = new ReplicaFetcherThread(
      "bob",
      leader,
      config,
      failedPartitions,
      replicaManager,
      quota,
      logContext.logPrefix
    ) {
      override def processPartitionData(
        topicPartition: TopicPartition,
        fetchOffset: Long,
        partitionLeaderEpoch: Int,
        partitionData: FetchData
      ): Option[LogAppendInfo] = None
    }
    thread.addPartitions(Map(t1p0 -> initialFetchState(Some(topicId1), initialLEO), t1p1 -> initialFetchState(Some(topicId1), initialLEO)))
    val partitions = Set(t1p0, t1p1)

    // Loop 1 -- both topic partitions skip epoch fetch and send fetch request since we can truncate
    // later based on diverging epochs in fetch response.
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(1, mockNetwork.fetchCount)
    partitions.foreach { tp => assertEquals(ReplicaState.FETCHING, thread.fetchState(tp).get.state) }

    def partitionData(partition: Int, divergingEpoch: FetchResponseData.EpochEndOffset): FetchResponseData.PartitionData = {
      new FetchResponseData.PartitionData()
        .setPartitionIndex(partition)
        .setLastStableOffset(0)
        .setLogStartOffset(0)
        .setDivergingEpoch(divergingEpoch)
    }

    // Loop 2 should truncate based on diverging epoch and continue to send fetch requests.
    mockNetwork.setFetchPartitionDataForNextResponse(Map(
      t1p0 -> partitionData(t1p0.partition, new FetchResponseData.EpochEndOffset().setEpoch(4).setEndOffset(140)),
      t1p1 -> partitionData(t1p1.partition, new FetchResponseData.EpochEndOffset().setEpoch(4).setEndOffset(141))
    ))
    mockNetwork.setIdsForNextResponse(topicIds)
    latestLogEpoch = Optional.of(4)
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(2, mockNetwork.fetchCount)
    verify(partition, times(2)).truncateTo(truncateToCapture.capture(), anyBoolean())
    assertTrue(truncateToCapture.getAllValues.asScala.contains(140),
      "Expected " + t1p0 + " to truncate to offset 140 (truncation offsets: " + truncateToCapture.getAllValues + ")")
    assertTrue(truncateToCapture.getAllValues.asScala.contains(141),
      "Expected " + t1p1 + " to truncate to offset 141 (truncation offsets: " + truncateToCapture.getAllValues + ")")
    partitions.foreach { tp => assertEquals(ReplicaState.FETCHING, thread.fetchState(tp).get.state) }

    // Loop 3 should truncate because of diverging epoch. Offset truncation is not complete
    // because divergent epoch is not known to follower. We truncate and stay in Fetching state.
    mockNetwork.setFetchPartitionDataForNextResponse(Map(
      t1p0 -> partitionData(t1p0.partition, new FetchResponseData.EpochEndOffset().setEpoch(3).setEndOffset(130)),
      t1p1 -> partitionData(t1p1.partition, new FetchResponseData.EpochEndOffset().setEpoch(3).setEndOffset(131))
    ))
    mockNetwork.setIdsForNextResponse(topicIds)
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(3, mockNetwork.fetchCount)
    verify(partition, times(4)).truncateTo(truncateToCapture.capture(), anyBoolean())
    assertTrue(truncateToCapture.getAllValues.asScala.contains(129),
      "Expected to truncate to offset 129 (truncation offsets: " + truncateToCapture.getAllValues + ")")
    partitions.foreach { tp => assertEquals(ReplicaState.FETCHING, thread.fetchState(tp).get.state) }

    // Loop 4 should truncate because of diverging epoch. Offset truncation is not complete
    // because divergent epoch is not known to follower. Last fetched epoch cannot be determined
    // from the log. We truncate and stay in Fetching state.
    mockNetwork.setFetchPartitionDataForNextResponse(Map(
      t1p0 -> partitionData(t1p0.partition, new FetchResponseData.EpochEndOffset().setEpoch(2).setEndOffset(120)),
      t1p1 -> partitionData(t1p1.partition, new FetchResponseData.EpochEndOffset().setEpoch(2).setEndOffset(121))
    ))
    mockNetwork.setIdsForNextResponse(topicIds)
    latestLogEpoch = Optional.empty
    thread.doWork()
    assertEquals(0, mockNetwork.epochFetchCount)
    assertEquals(4, mockNetwork.fetchCount)
    verify(partition, times(6)).truncateTo(truncateToCapture.capture(), anyBoolean())
    assertTrue(truncateToCapture.getAllValues.asScala.contains(119),
      "Expected to truncate to offset 119 (truncation offsets: " + truncateToCapture.getAllValues + ")")
    partitions.foreach { tp => assertEquals(ReplicaState.FETCHING, thread.fetchState(tp).get.state) }
  }

  @Test
  def testTruncateOnFetchDoesNotUpdateHighWatermark(): Unit = {
    val config = KafkaConfig.fromProps(TestUtils.createBrokerConfig(1))
    val quota: ReplicationQuotaManager = mock(classOf[ReplicationQuotaManager])
    val logManager: LogManager = mock(classOf[LogManager])
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    val partition: Partition = mock(classOf[Partition])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val replicaAlterLogDirsManager: ReplicaAlterLogDirsManager = mock(classOf[ReplicaAlterLogDirsManager])

    val logEndOffset = 150
    val highWatermark = 130

    when(log.highWatermark).thenReturn(highWatermark)
    when(log.latestEpoch).thenReturn(Optional.of(5))
    when(log.endOffsetForEpoch(4)).thenReturn(Optional.of(new OffsetAndEpoch(149, 4)))
    when(log.logEndOffset).thenReturn(logEndOffset)

    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.replicaAlterLogDirsManager).thenReturn(replicaAlterLogDirsManager)

    when(replicaManager.localLogOrException(t1p0)).thenReturn(log)
    when(replicaManager.getPartitionOrException(t1p0)).thenReturn(partition)

    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any(), any(), any())).thenReturn(None)

    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${config.brokerId}, leaderId=${brokerEndPoint.id}, fetcherId=0] ")

    val mockNetwork = new MockBlockingSender(
      Collections.emptyMap(),
      brokerEndPoint,
      Time.SYSTEM
    )

    val leader = new RemoteLeaderEndPoint(
      logContext.logPrefix,
      mockNetwork,
      new FetchSessionHandler(logContext, brokerEndPoint.id),
      config,
      replicaManager,
      quota,
      () => MetadataVersion.MINIMUM_VERSION,
      () => 1
    )

    val thread = new ReplicaFetcherThread(
      "fetcher-thread",
      leader,
      config,
      failedPartitions,
      replicaManager,
      quota,
      logContext.logPrefix
    )

    thread.addPartitions(Map(
      t1p0 -> initialFetchState(Some(topicId1), logEndOffset))
    )

    // Prepare the fetch response data.
    mockNetwork.setFetchPartitionDataForNextResponse(Map(
      t1p0 -> new FetchResponseData.PartitionData()
        .setPartitionIndex(t1p0.partition)
        .setLastStableOffset(0)
        .setLogStartOffset(0)
        .setHighWatermark(160) // HWM is higher on the leader.
        .setDivergingEpoch(new FetchResponseData.EpochEndOffset()
          .setEpoch(4)
          .setEndOffset(140))
    ))
    mockNetwork.setIdsForNextResponse(topicIds)

    // Sends the fetch request and processes the response. This should truncate the
    // log but it should not update the high watermark.
    thread.doWork()

    assertEquals(1, mockNetwork.fetchCount)
    verify(partition, times(1)).truncateTo(140, false)
    verify(log, times(0)).maybeUpdateHighWatermark(anyLong(), anyLong())
  }

  @Test
  def testLagIsUpdatedWhenNoRecords(): Unit = {
    val config = KafkaConfig.fromProps(TestUtils.createBrokerConfig(1))
    val quota: ReplicationQuotaManager = mock(classOf[ReplicationQuotaManager])
    val logManager: LogManager = mock(classOf[LogManager])
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    val partition: Partition = mock(classOf[Partition])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val lastFetchedEpoch = 2

    when(log.highWatermark).thenReturn(0)
    when(log.latestEpoch).thenReturn(Optional.of(lastFetchedEpoch))
    when(log.endOffsetForEpoch(0)).thenReturn(Optional.of(new OffsetAndEpoch(0, 0)))
    when(log.logEndOffset).thenReturn(0)
    when(log.maybeUpdateHighWatermark(0, 0)).thenReturn(Optional.empty)

    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.localLogOrException(t1p0)).thenReturn(log)
    when(replicaManager.getPartitionOrException(t1p0)).thenReturn(partition)
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))

    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any(), any(), any())).thenReturn(Some(new LogAppendInfo(
      -1,
      0,
      Optional.empty,
      RecordBatch.NO_TIMESTAMP,
      RecordBatch.NO_TIMESTAMP,
      -1L,
      RecordValidationStats.EMPTY,
      CompressionType.NONE,
      -1, // No records.
      -1L
    )))

    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${config.brokerId}, leaderId=${brokerEndPoint.id}, fetcherId=0] ")

    val mockNetwork = new MockBlockingSender(
      Collections.emptyMap(),
      brokerEndPoint,
      Time.SYSTEM
    )

    val leader = new RemoteLeaderEndPoint(
      logContext.logPrefix,
      mockNetwork,
      new FetchSessionHandler(logContext, brokerEndPoint.id),
      config,
      replicaManager,
      quota,
      () => MetadataVersion.MINIMUM_VERSION,
      () => 1
    )

    val thread = new ReplicaFetcherThread(
      "fetcher-thread",
      leader,
      config,
      failedPartitions,
      replicaManager,
      quota,
      logContext.logPrefix
    )

    thread.addPartitions(Map(
      t1p0 -> initialFetchState(Some(topicId1), 0))
    )

    // Lag is initialized to None when the partition fetch
    // state is created.
    assertEquals(None, thread.fetchState(t1p0).flatMap(_.lag.toScala))

    // Prepare the fetch response data.
    mockNetwork.setFetchPartitionDataForNextResponse(Map(
      t1p0 -> new FetchResponseData.PartitionData()
        .setPartitionIndex(t1p0.partition)
        .setLastStableOffset(0)
        .setLogStartOffset(0)
        .setHighWatermark(0)
        .setRecords(MemoryRecords.EMPTY) // No records.
    ))
    mockNetwork.setIdsForNextResponse(topicIds)

    // Sends the fetch request and processes the response.
    thread.doWork()
    assertEquals(1, mockNetwork.fetchCount)

    // Lag is set to Some(0).
    assertEquals(Some(0), thread.fetchState(t1p0).flatMap(_.lag.toScala))
    assertEquals(Optional.of(lastFetchedEpoch), thread.fetchState(t1p0).toJava.flatMap(_.lastFetchedEpoch))
  }

  @Test
  def shouldCatchExceptionFromBlockingSendWhenShuttingDownReplicaFetcherThread(): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)

    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)
    when(mockBlockingSend.initiateClose()).thenThrow(new IllegalArgumentException())
    when(mockBlockingSend.close()).thenThrow(new IllegalStateException())

    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))

    val thread = createReplicaFetcherThread(
      "bob",
      0,
      config,
      failedPartitions,
      replicaManager,
      null,
      mockBlockingSend
    )
    thread.start()

    // Verify that:
    //   1) IllegalArgumentException thrown by BlockingSend#initiateClose() during `initiateShutdown` is not propagated
    //   2) BlockingSend.close() is invoked even if BlockingSend#initiateClose() fails
    //   3) IllegalStateException thrown by BlockingSend.close() during `awaitShutdown` is not propagated
    thread.initiateShutdown()
    thread.awaitShutdown()
    verify(mockBlockingSend).initiateClose()
    verify(mockBlockingSend).close()
  }

  @Test
  def shouldUpdateReassignmentBytesInMetrics(): Unit = {
    assertProcessPartitionDataWhen(isReassigning = true)
  }

  @Test
  def shouldNotUpdateReassignmentBytesInMetricsWhenNoReassignmentsInProgress(): Unit = {
    assertProcessPartitionDataWhen(isReassigning = false)
  }

  @Test
  def testBuildFetch(): Unit = {
    val tid1p0 = new TopicIdPartition(topicId1, t1p0)
    val tid1p1 = new TopicIdPartition(topicId1, t1p1)
    val tid2p1 = new TopicIdPartition(topicId2, t2p1)

    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    val replicaQuota: ReplicaQuota = mock(classOf[ReplicaQuota])
    val log: UnifiedLog = mock(classOf[UnifiedLog])

    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)
    when(replicaManager.brokerTopicStats).thenReturn(mock(classOf[BrokerTopicStats]))
    when(replicaManager.localLogOrException(any[TopicPartition])).thenReturn(log)
    when(replicaQuota.isThrottled(any[TopicPartition])).thenReturn(false)
    when(log.logStartOffset).thenReturn(0)

    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${config.brokerId}, leaderId=${brokerEndPoint.id}, fetcherId=0] ")
    val fetchSessionHandler = new FetchSessionHandler(logContext, brokerEndPoint.id)
    val leader = new RemoteLeaderEndPoint(logContext.logPrefix, mockBlockingSend, fetchSessionHandler, config,
      replicaManager, replicaQuota, () => MetadataVersion.MINIMUM_VERSION, () => 1)
    val thread = new ReplicaFetcherThread("bob",
      leader,
      config,
      failedPartitions,
      replicaManager,
      replicaQuota,
      logContext.logPrefix)

    val leaderEpoch = 1

    val partitionMap = Map(
        t1p0 -> new PartitionFetchState(Optional.of(topicId1), 150, Optional.empty, leaderEpoch, Optional.empty, ReplicaState.FETCHING, Optional.empty),
        t1p1 -> new PartitionFetchState(Optional.of(topicId1), 155, Optional.empty, leaderEpoch, Optional.empty, ReplicaState.FETCHING, Optional.empty),
        t2p1 -> new PartitionFetchState(Optional.of(topicId2), 160, Optional.empty, leaderEpoch, Optional.empty, ReplicaState.FETCHING, Optional.empty))

    val result = thread.leader.buildFetch(partitionMap.asJava)
    val fetchRequestOpt = result.result

    assertTrue(fetchRequestOpt.isPresent)
    val fetchRequestBuilder = fetchRequestOpt.get.fetchRequest

    val partitionDataMap = partitionMap.map { case (tp, state) =>
      (tp, new FetchRequest.PartitionData(state.topicId.get, state.fetchOffset, 0L,
        config.replicaFetchMaxBytes, Optional.of(state.currentLeaderEpoch), Optional.empty()))
    }

    assertEquals(partitionDataMap.asJava, fetchRequestBuilder.fetchData())
    assertEquals(0, fetchRequestBuilder.replaced().size)
    assertEquals(0, fetchRequestBuilder.removed().size)

    val responseData = new util.LinkedHashMap[TopicIdPartition, FetchResponseData.PartitionData]
    responseData.put(tid1p0, new FetchResponseData.PartitionData())
    responseData.put(tid1p1, new FetchResponseData.PartitionData())
    responseData.put(tid2p1, new FetchResponseData.PartitionData())
    val fetchResponse = FetchResponse.of(Errors.NONE, 0, 123, responseData,  List.empty.asJava)

    leader.fetchSessionHandler.handleResponse(fetchResponse, ApiKeys.FETCH.latestVersion())

    // Remove t1p0, change the ID for t2p1, and keep t1p1 the same
    val newTopicId = Uuid.randomUuid()
    val partitionMap2 = Map(
      t1p1 -> new PartitionFetchState(Optional.of(topicId1), 155, Optional.empty, leaderEpoch, Optional.empty, ReplicaState.FETCHING, Optional.empty),
      t2p1 -> new PartitionFetchState(Optional.of(newTopicId), 160, Optional.empty, leaderEpoch, Optional.empty, ReplicaState.FETCHING, Optional.empty))
    val result2 = thread.leader.buildFetch(partitionMap2.asJava)
    val fetchRequestOpt2 = result2.result

    // Since t1p1 didn't change, we drop that one
    val partitionDataMap2 = partitionMap2.drop(1).map { case (tp, state) =>
      (tp, new FetchRequest.PartitionData(state.topicId.get, state.fetchOffset, 0L,
        config.replicaFetchMaxBytes, Optional.of(state.currentLeaderEpoch), Optional.empty()))
    }

    assertTrue(fetchRequestOpt2.isPresent)
    val fetchRequestBuilder2 = fetchRequestOpt2.get.fetchRequest
    assertEquals(partitionDataMap2.asJava, fetchRequestBuilder2.fetchData())
    assertEquals(Collections.singletonList(tid2p1), fetchRequestBuilder2.replaced())
    assertEquals(Collections.singletonList(tid1p0), fetchRequestBuilder2.removed())
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testLocalFetchCompletionIfHighWatermarkUpdated(highWatermarkUpdated: Boolean): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)
    val highWatermarkReceivedFromLeader = 100L

    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)

    val maybeNewHighWatermark: Optional[JLong] = if (highWatermarkUpdated) {
      Optional.of(highWatermarkReceivedFromLeader)
    } else {
      Optional.empty
    }
    val log: UnifiedLog = mock(classOf[UnifiedLog])
    when(log.maybeUpdateHighWatermark(highWatermarkReceivedFromLeader, -1L))
      .thenReturn(maybeNewHighWatermark)

    val appendInfo: Option[LogAppendInfo] = Some(mock(classOf[LogAppendInfo]))

    val partition: Partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    when(partition.appendRecordsToFollowerOrFutureReplica(any[MemoryRecords], any[Boolean], any[Int])).thenReturn(appendInfo)

    // Capture the argument at the time of invocation.
    val completeDelayedFetchRequestsArgument = mutable.Buffer.empty[TopicPartition]
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.getPartitionOrException(any[TopicPartition])).thenReturn(partition)
    when(replicaManager.completeDelayedFetchRequests(any[Seq[TopicPartition]])).thenAnswer(invocation =>
      completeDelayedFetchRequestsArgument ++= invocation.getArguments()(0).asInstanceOf[Seq[TopicPartition]]
    )
    val brokerTopicStats = new BrokerTopicStats
    when(replicaManager.brokerTopicStats).thenReturn(brokerTopicStats)

    val replicaQuota: ReplicaQuota = mock(classOf[ReplicaQuota])

    val thread = createReplicaFetcherThread(
      name = "replica-fetcher",
      fetcherId = 0,
      brokerConfig = config,
      failedPartitions = failedPartitions,
      replicaMgr = replicaManager,
      quota = replicaQuota,
      leaderEndpointBlockingSend = mockBlockingSend)

    val tp0 = new TopicPartition("testTopic", 0)
    val tp1 = new TopicPartition("testTopic", 1)
    val records = MemoryRecords.withRecords(Compression.NONE,
      new SimpleRecord(1000, "foo".getBytes(StandardCharsets.UTF_8)))
    val partitionData = new FetchResponseData.PartitionData()
      .setRecords(records)
      .setHighWatermark(highWatermarkReceivedFromLeader)

    thread.processPartitionData(tp0, 0, Int.MaxValue, partitionData.setPartitionIndex(0))
    thread.processPartitionData(tp1, 0, Int.MaxValue, partitionData.setPartitionIndex(1))
    verify(replicaManager, times(0)).completeDelayedFetchRequests(any[Seq[TopicPartition]])

    thread.doWork()
    if (highWatermarkUpdated) {
      assertEquals(Seq(tp0, tp1), completeDelayedFetchRequestsArgument)
      verify(replicaManager, times(1)).completeDelayedFetchRequests(any[Seq[TopicPartition]])
    } else {
      verify(replicaManager, times(0)).completeDelayedFetchRequests(any[Seq[TopicPartition]])
    }
    assertEquals(mutable.Buffer.empty, thread.partitionsWithNewHighWatermark)
  }

  private def newOffsetForLeaderPartitionResult(
   tp: TopicPartition,
   leaderEpoch: Int,
   endOffset: Long
 ): EpochEndOffset = {
    newOffsetForLeaderPartitionResult(tp, Errors.NONE, leaderEpoch, endOffset)
  }

  private def newOffsetForLeaderPartitionResult(
    tp: TopicPartition,
    error: Errors,
    leaderEpoch: Int,
    endOffset: Long
  ): EpochEndOffset = {
    new EpochEndOffset()
      .setPartition(tp.partition)
      .setErrorCode(error.code)
      .setLeaderEpoch(leaderEpoch)
      .setEndOffset(endOffset)
  }

  private def assertProcessPartitionDataWhen(isReassigning: Boolean): Unit = {
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)

    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)

    val log: UnifiedLog = mock(classOf[UnifiedLog])
    val records = MemoryRecords.withRecords(Compression.NONE,
      new SimpleRecord(1000, "foo".getBytes(StandardCharsets.UTF_8)))
    when(log.maybeUpdateHighWatermark(0, 0)).thenReturn(Optional.empty)

    val partition: Partition = mock(classOf[Partition])
    when(partition.localLogOrException).thenReturn(log)
    when(partition.isReassigning).thenReturn(isReassigning)
    when(partition.isAddingLocalReplica).thenReturn(isReassigning)
    when(partition.appendRecordsToFollowerOrFutureReplica(records, isFuture = false, Int.MaxValue)).thenReturn(None)

    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.getPartitionOrException(any[TopicPartition])).thenReturn(partition)
    val brokerTopicStats = new BrokerTopicStats
    when(replicaManager.brokerTopicStats).thenReturn(brokerTopicStats)

    val replicaQuota: ReplicaQuota = mock(classOf[ReplicaQuota])

    val thread = createReplicaFetcherThread(
      "bob",
      0,
      config,
      failedPartitions,
      replicaManager,
      replicaQuota,
      mockBlockingSend
    )

    val partitionData: thread.FetchData = new FetchResponseData.PartitionData()
      .setPartitionIndex(t1p0.partition)
      .setLastStableOffset(0)
      .setLogStartOffset(0)
      .setRecords(records)
    thread.processPartitionData(t1p0, 0, Int.MaxValue, partitionData)

    if (isReassigning)
      assertEquals(records.sizeInBytes(), brokerTopicStats.allTopicsStats.reassignmentBytesInPerSec.get.count())
    else
      assertEquals(0, brokerTopicStats.allTopicsStats.reassignmentBytesInPerSec.get.count())

    assertEquals(records.sizeInBytes(), brokerTopicStats.allTopicsStats.replicationBytesInRate.get.count())
  }

  def stub(partition: Partition, replicaManager: ReplicaManager, log: UnifiedLog): Unit = {
    when(replicaManager.localLogOrException(t1p0)).thenReturn(log)
    when(replicaManager.getPartitionOrException(t1p0)).thenReturn(partition)
    when(replicaManager.localLogOrException(t1p1)).thenReturn(log)
    when(replicaManager.getPartitionOrException(t1p1)).thenReturn(partition)
    when(replicaManager.localLogOrException(t2p1)).thenReturn(log)
    when(replicaManager.getPartitionOrException(t2p1)).thenReturn(partition)
  }

  @ParameterizedTest
  @CsvSource(Array(
    "false, false, compact, 0, 0, false",
    "false, false, compact, 5, 0, false",
    "false, false, compact, 5, 1, false",
    "false, false, delete, 0, 0, false",
    "false, false, delete, 5, 0, false",
    "false, false, delete, 5, 1, false",
    "false, true, compact, 0, 0, false",
    "false, true, compact, 5, 0, false",
    "false, true, compact, 5, 1, false",
    "false, true, delete, 0, 0, false",
    "false, true, delete, 5, 0, false",
    "false, true, delete, 5, 1, false",
    "true, false, compact, 0, 0, false",
    "true, false, compact, 5, 0, false",
    "true, false, compact, 5, 1, false",
    "true, false, delete, 0, 0, false",
    "true, false, delete, 5, 0, false",
    "true, false, delete, 5, 1, false",
    "true, true, compact, 0, 0, false",
    "true, true, compact, 5, 0, false",
    "true, true, compact, 5, 1, false",
    "true, true, delete, 0, 0, false",
    "true, true, delete, 5, 0, true",
    "true, true, delete, 5, 1, false"))
  def testShouldFetchFromLastTieredOffset(enableLastTieredOffsetFetch: Boolean,
                                          remoteStorageEnabled: Boolean,
                                          cleanUpPolicy: String,
                                          leaderEndOffset: Long,
                                          replicaEndOffset: Long,
                                          expected: Boolean): Unit = {
    val tp = new TopicPartition("t", 0)

    val props = TestUtils.createBrokerConfig(1)
    props.put(ReplicationConfigs.FOLLOWER_FETCH_LAST_TIERED_OFFSET_ENABLE_CONFIG, String.valueOf(enableLastTieredOffsetFetch))
    val config = KafkaConfig.fromProps(props)

    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)

    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)

    val lcOverrides = new Properties()
    lcOverrides.put(TopicConfig.CLEANUP_POLICY_CONFIG, cleanUpPolicy)
    val logConfig = LogConfig.fromProps(config.extractLogConfigMap, lcOverrides)

    val log: UnifiedLog = mock(classOf[UnifiedLog])
    when(log.config).thenReturn(logConfig)
    when(log.remoteLogEnabled()).thenReturn(remoteStorageEnabled)
    when(replicaManager.localLog(tp)).thenReturn(Some(log))

    val logContext = new LogContext(s"[ReplicaFetcher replicaId=${config.brokerId}, leaderId=${mockBlockingSend.brokerEndPoint().id}, fetcherId=0] ")
    val fetchSessionHandler = new FetchSessionHandler(logContext, mockBlockingSend.brokerEndPoint().id)
    val leader = new RemoteLeaderEndPoint(logContext.logPrefix, mockBlockingSend, fetchSessionHandler,
      config, replicaManager, UNBOUNDED_QUOTA, () => MetadataVersion.MINIMUM_VERSION, () => 1)

    val thread = new ReplicaFetcherThread("test-fetcher", leader, config, failedPartitions, replicaManager, UNBOUNDED_QUOTA, logContext.logPrefix)

    assertEquals(expected, thread.shouldFetchFromLastTieredOffset(tp, leaderEndOffset, replicaEndOffset))
  }

  @Test
  def testEmptyFetchDoesNotAdvanceHighWatermarkIntoUnverifiedRecoveryTail(): Unit = {
    val fixture = buildRecoveryTestFixture(highWatermarkAfterRecovery = 62L)
    import fixture._

    // The follower fetches from its own log end offset (63). The leader currently has nothing new to
    // send, but reports its own (higher) high watermark anyway, as a real leader would on any fetch.
    thread.processPartitionData(tp, 63L, epoch, emptyResponse(fixture, leaderHighWatermark = 70L))

    // The empty fetch must not have moved the high watermark into the unverified tail, nor consumed
    // the marker: both are needed for the next, genuinely conflicting batch to be repaired correctly.
    assertEquals(62L, recoveredLog.highWatermark(), "Empty fetch must not advance the high watermark into the unverified tail")
    assertTrue(recoveredLog.unverifiedRecoveryStartOffset.isPresent, "Empty fetch must not consume the recovery marker")

    // The leader's batch covering offsets 62-65 arrives next (Kafka returns whole batches, so a batch
    // based at 62 can still be the one covering the follower's requested offset of 63). This replaces
    // the conflicting local record instead of failing the partition.
    thread.processPartitionData(tp, 63L, epoch, overlappingResponse(fixture, leaderHighWatermark = 70L))

    assertEquals(66L, recoveredLog.logEndOffset(), "The conflicting record should have been replaced and replication should continue")
    assertFalse(recoveredLog.unverifiedRecoveryStartOffset.isPresent, "Marker should be cleared once the follower append is reconciled")
    assertEquals(66L, recoveredLog.highWatermark(), "High watermark should catch up normally once the marker is resolved")
  }

  @Test
  def testEmptyFetchDoesNotLowerExistingHighWatermarkBelowCommittedBoundary(): Unit = {
    // The follower's existing high watermark (63, i.e. equal to its log end offset) already covers the
    // "unverified" offset 62: the recovery-point checkpoint the marker derives from tracks disk flushes
    // and can lag behind an already-higher high watermark legitimately established before the crash
    // (e.g. loaded from the on-disk checkpoint at startup). The follower already treats offset 62 as
    // committed, and must not have that undone by the recovery cap.
    val fixture = buildRecoveryTestFixture(highWatermarkAfterRecovery = 63L)
    import fixture._

    thread.processPartitionData(tp, 63L, epoch, emptyResponse(fixture, leaderHighWatermark = 70L))
    assertEquals(63L, recoveredLog.highWatermark(), "Empty fetch must not lower an already-higher, already-committed high watermark")

    // The overlapping batch conflicts at offset 62, which is at (not past) the existing high watermark,
    // so this must still be refused rather than repaired: offset 62 is committed, so it must be left
    // untouched rather than discarded in favor of the leader's batch.
    assertThrows(classOf[UnexpectedAppendOffsetException],
      () => thread.processPartitionData(tp, 63L, epoch, overlappingResponse(fixture, leaderHighWatermark = 70L)))

    assertEquals(63L, recoveredLog.logEndOffset(), "The committed record at offset 62 must be left intact")
    assertEquals(63L, recoveredLog.highWatermark())
  }

  @Test
  def testEmptyFetchAppliesLeaderLogStartAdvanceWithoutFailingThePartition(): Unit = {
    // The leader's retention has moved past the unverified offset (62): the follower can never verify
    // that record against the leader again, so an empty fetch reporting both a leader log start offset
    // and a leader high watermark of 63 must be applied without failing the partition, even though the
    // recovery marker (which starts at the now-unreachable offset 62) is still set going into this call.
    val fixture = buildRecoveryTestFixture(highWatermarkAfterRecovery = 62L)
    import fixture._

    thread.processPartitionData(tp, 63L, epoch,
      emptyResponse(fixture, leaderHighWatermark = 63L, leaderLogStartOffset = 63L))

    assertEquals(63L, recoveredLog.logStartOffset(), "The follower must apply the leader's new log start offset")
    assertEquals(63L, recoveredLog.highWatermark())
    assertFalse(recoveredLog.unverifiedRecoveryStartOffset.isPresent,
      "The marker must be cleared once the leader's log start passes it, since the data can never be verified now")
  }

  @Test
  def testEmptyFetchKeepsPartiallyExpiredTailEligibleForRepair(): Unit = {
    // Two stale records recovered (offsets 62 and 63), giving a log end of 64 and a recovery marker
    // starting at 62. An empty fetch reports a leader log start of 63 (only offset 62 has fallen out of
    // the leader's retention) alongside a leader high watermark of 64.
    val fixture = buildRecoveryTestFixture(highWatermarkAfterRecovery = 62L, staleRecordCount = 2)
    import fixture._

    thread.processPartitionData(tp, 64L, epoch,
      emptyResponse(fixture, leaderHighWatermark = 64L, leaderLogStartOffset = 63L))

    // The log-start advance itself must still be applied. The leader's own retention can only ever
    // expire already-committed data, so the leader advancing its log start past offset 62 is itself
    // proof that offset 62 was already committed - it is therefore safe for the high watermark to
    // advance to 63. But it must advance no further than that: offset 63 is still retained on the
    // leader and must stay outside the committed range (i.e. at or after the high watermark) until it
    // is actually reconciled, rather than jumping all the way to the leader's reported high watermark
    // of 64.
    assertEquals(63L, recoveredLog.logStartOffset(), "The follower must apply the leader's new log start offset")
    assertEquals(63L, recoveredLog.highWatermark(),
      "High watermark may advance past the now-expired offset 62, but not into the still-retained, still-unverified offset 63")
    assertTrue(recoveredLog.unverifiedRecoveryStartOffset.isPresent,
      "Marker must not be fully cleared while part of the tail is still retained on the leader")
    assertEquals(63L, recoveredLog.unverifiedRecoveryStartOffset.getAsLong,
      "Marker must advance to the leader's new log start so only the expired prefix is released")

    // The leader's batch covering offsets 63-66 arrives next (Kafka returns whole batches, so a batch
    // based at 63 can still be the one covering the follower's requested offset of 64). This repairs
    // the remaining tail instead of being refused as an unrecoverable conflict.
    thread.processPartitionData(tp, 64L, epoch,
      overlappingResponse(fixture, leaderHighWatermark = 70L, leaderLogStartOffset = 63L, batchBaseOffset = 63L))

    assertEquals(67L, recoveredLog.logEndOffset(), "The conflicting record should have been replaced and replication should continue")
    assertFalse(recoveredLog.unverifiedRecoveryStartOffset.isPresent, "Marker should be cleared once the follower append is reconciled")
    assertEquals(67L, recoveredLog.highWatermark(), "High watermark should catch up normally once the marker is resolved")
  }

  private case class RecoveryTestFixture(tp: TopicPartition, epoch: Int, mockTime: MockTime, recoveredLog: UnifiedLog, thread: ReplicaFetcherThread)

  // Builds, independently of the partition's own (empty, logManager-tracked) log, a log that stands in
  // for what this broker would have on disk after an unclean shutdown: one or more stale records starting
  // at offset 62 written before the crash, which recovery only validated structurally (CRC), never
  // confirmed against any leader. Wires it into a real Partition/LogManager/ReplicaFetcherThread so the
  // full production call path (append, then high-watermark update, then log-start update) is exercised.
  private def buildRecoveryTestFixture(highWatermarkAfterRecovery: Long, staleRecordCount: Int = 1): RecoveryTestFixture = {
    val epoch = 7
    val tp = new TopicPartition("recovery-test-topic", 0)
    val mockTime = new MockTime()
    val logConfig = new LogConfig(new Properties())

    val tmpDir = TestUtils.tempDir()
    val logDir = TestUtils.randomPartitionLogDir(tmpDir)
    val logManager = TestUtils.createLogManager(Seq(logDir), logConfig, time = mockTime)
    logManager.startup(util.Set.of)

    val offsetCheckpoints: OffsetCheckpoints = mock(classOf[OffsetCheckpoints])
    when(offsetCheckpoints.fetch(ArgumentMatchers.anyString, ArgumentMatchers.eq(tp)))
      .thenReturn(Optional.empty[JLong])

    val partition = new Partition(tp,
      replicaLagTimeMaxMs = ReplicationConfigs.REPLICA_LAG_TIME_MAX_MS_DEFAULT,
      localBrokerId = 1,
      localBrokerEpochSupplier = () => 1L,
      time = mockTime,
      alterPartitionListener = mock(classOf[AlterPartitionListener]),
      delayedOperations = mock(classOf[DelayedOperations]),
      metadataCache = mock(classOf[MetadataCache]),
      logManager = logManager,
      alterIsrManager = new MockAlterPartitionManager())
    partition.createLogIfNotExists(isNew = false, isFutureReplica = false, offsetCheckpoints, None)

    val replicas = Array(0, 1, 2)
    val partitionRegistration = new PartitionRegistration.Builder()
      .setLeader(0)
      .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
      .setLeaderEpoch(epoch)
      .setIsr(replicas)
      .setPartitionEpoch(1)
      .setReplicas(replicas)
      .setDirectories(DirectoryId.unassignedArray(replicas.length))
      .build()
    partition.makeFollower(partitionRegistration, isNew = false, offsetCheckpoints, None)

    val restartDir = new File(tmpDir, tp.toString)
    val producerStateManagerConfig = new ProducerStateManagerConfig(TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT, false)
    val preCrashLog = UnifiedLog.create(
      restartDir, logConfig, 62L, 62L, mockTime.scheduler, new BrokerTopicStats, mockTime,
      5 * 60 * 1000, producerStateManagerConfig, TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT,
      new LogDirFailureChannel(1), true, Optional.empty[Uuid]())
    (0 until staleRecordCount).foreach { i =>
      preCrashLog.appendAsLeader(
        MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(s"stale-${62 + i}".getBytes(StandardCharsets.UTF_8))),
        epoch, AppendOrigin.CLIENT)
    }
    preCrashLog.close()

    val expectedLogEndOffset = 62L + staleRecordCount
    val recoveredLog = UnifiedLog.create(
      restartDir, logConfig, 62L, 62L, mockTime.scheduler, new BrokerTopicStats, mockTime,
      5 * 60 * 1000, producerStateManagerConfig, TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT,
      new LogDirFailureChannel(1), false, Optional.empty[Uuid]())
    assertEquals(expectedLogEndOffset, recoveredLog.logEndOffset())
    assertTrue(recoveredLog.unverifiedRecoveryStartOffset.isPresent)
    assertEquals(62L, recoveredLog.unverifiedRecoveryStartOffset.getAsLong)
    recoveredLog.updateHighWatermark(highWatermarkAfterRecovery)

    val currentLogsField = classOf[LogManager].getDeclaredField("currentLogs")
    currentLogsField.setAccessible(true)
    val currentLogs = currentLogsField.get(logManager)
      .asInstanceOf[util.concurrent.ConcurrentHashMap[TopicPartition, UnifiedLog]]
    partition.localLogOrException.close()
    currentLogs.put(tp, recoveredLog)
    partition.log = Some(recoveredLog)

    val mockBlockingSend: BlockingSend = mock(classOf[BlockingSend])
    when(mockBlockingSend.brokerEndPoint()).thenReturn(brokerEndPoint)
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.getPartitionOrException(tp)).thenReturn(partition)
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)
    val replicaQuota: ReplicaQuota = mock(classOf[ReplicaQuota])
    val props = TestUtils.createBrokerConfig(1)
    val config = KafkaConfig.fromProps(props)

    val thread = createReplicaFetcherThread(
      name = "replica-fetcher",
      fetcherId = 0,
      brokerConfig = config,
      failedPartitions = failedPartitions,
      replicaMgr = replicaManager,
      quota = replicaQuota,
      leaderEndpointBlockingSend = mockBlockingSend)

    RecoveryTestFixture(tp, epoch, mockTime, recoveredLog, thread)
  }

  private def emptyResponse(fixture: RecoveryTestFixture, leaderHighWatermark: Long, leaderLogStartOffset: Long = 62L): FetchResponseData.PartitionData =
    new FetchResponseData.PartitionData()
      .setPartitionIndex(fixture.tp.partition)
      .setRecords(MemoryRecords.EMPTY)
      .setHighWatermark(leaderHighWatermark)
      .setLogStartOffset(leaderLogStartOffset)

  // The leader's batch covering four offsets starting at batchBaseOffset (Kafka returns whole batches, so
  // a batch based earlier than the follower's requested offset can still be the one covering it).
  private def overlappingResponse(fixture: RecoveryTestFixture, leaderHighWatermark: Long, leaderLogStartOffset: Long = 62L,
                                   batchBaseOffset: Long = 62L): FetchResponseData.PartitionData = {
    val buf = ByteBuffer.allocate(1024)
    val builder = MemoryRecords.builder(buf, RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
      TimestampType.CREATE_TIME, batchBaseOffset, fixture.mockTime.milliseconds(), fixture.epoch)
    (0 until 4).foreach(i => builder.append(new SimpleRecord(s"leader-${batchBaseOffset + i}".getBytes(StandardCharsets.UTF_8))))
    new FetchResponseData.PartitionData()
      .setPartitionIndex(fixture.tp.partition)
      .setRecords(builder.build())
      .setHighWatermark(leaderHighWatermark)
      .setLogStartOffset(leaderLogStartOffset)
  }

  @Test
  def testRecoveryRefetchPreservesCommittedPrefixAndReplaysTailWithoutNewWrites(): Unit = {
    // Offsets 62 and 63 were recovered after an unclean shutdown (log end 64) from a recovery point of 62,
    // and the high watermark restored from the checkpoint is 63, so offset 62 is already committed.
    val fixture = buildLoadedRecoveryFixture(
      logConfig = new LogConfig(new Properties()),
      recoveryPoint = 62L,
      restoredHighWatermark = 63L) { log =>
      appendSingleRecordBatches(log, Seq("stale-62", "stale-63"), epoch = 7)
    }
    import fixture._
    try {
      assertEquals(64L, log.logEndOffset)
      assertEquals(63L, log.highWatermark, "The high watermark must be restored from the checkpoint")
      assertEquals(62L, log.unverifiedRecoveryStartOffset.getAsLong)

      startFetching()
      assertEquals(63L, thread.fetchState(tp).get.fetchOffset, "The re-fetch must not reach into the committed prefix")
      assertEquals(Optional.of(epoch), thread.fetchState(tp).get.lastFetchedEpoch)
      assertEquals(64L, log.logEndOffset, "Nothing may be discarded before the leader's replacement records arrive")
      assertEquals("stale-63", valueAt(log, 63L))

      // No new writes on the leader: its log also ends at 64, so it only resends offset 63.
      leaderResponds(leaderRecords(63L, Seq("leader-63")), leaderHighWatermark = 64L, leaderLogStartOffset = 62L)

      assertEquals(1, mockNetwork.fetchCount)
      assertEquals("stale-62", valueAt(log, 62L), "The committed record at offset 62 must stay intact")
      assertEquals("leader-63", valueAt(log, 63L), "The unverified record must be replaced by the leader's copy")
      assertEquals(64L, log.logEndOffset)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertEquals(64L, log.highWatermark, "The high watermark must catch up once the tail is replayed")
      assertEquals(64L, thread.fetchState(tp).get.fetchOffset)
    } finally shutdown()
  }

  @Test
  def testRecoveryRefetchOfCompactedReplicaTruncatesThroughLogManager(): Unit = {
    val props = new Properties()
    props.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
    // Keep the cleaner from compacting the test log on its own, so only the truncation interacts with it.
    props.put(TopicConfig.MIN_COMPACTION_LAG_MS_CONFIG, (24 * 60 * 60 * 1000L).toString)
    // Segments [0..3], [4..5] and the active segment [6..7]. The recovery point (4), and so the re-fetch
    // boundary, falls in an older segment, below the active segment's base offset.
    val fixture = buildLoadedRecoveryFixture(
      logConfig = new LogConfig(props),
      logStartOffset = 0L,
      recoveryPoint = 4L,
      restoredHighWatermark = 4L,
      cleanerCheckpointOffset = Some(6L)) { log =>
      appendSingleRecordBatches(log, Seq("v0", "v1", "v2", "v3"), epoch = 7)
      log.roll()
      appendSingleRecordBatches(log, Seq("v4", "v5"), epoch = 7)
      log.roll()
      appendSingleRecordBatches(log, Seq("v6", "v7"), epoch = 7)
    }
    import fixture._
    try {
      val cleaner = logManager.cleaner
      assertNotNull(cleaner)
      assertEquals(3, log.numberOfSegments)
      assertEquals(6L, log.activeSegment.baseOffset)
      assertEquals(4L, log.unverifiedRecoveryStartOffset.getAsLong)
      assertEquals(6L, cleanerCheckpointFile.read().get(tp))

      startFetching()
      assertEquals(4L, thread.fetchState(tp).get.fetchOffset)
      assertEquals(8L, log.logEndOffset, "Setting up the fetcher must not truncate the log")
      assertEquals(3, log.numberOfSegments)
      verify(cleaner, never()).abortAndPauseCleaning(tp)

      // Drop the recovery-point checkpoint written so far, so the assertion below sees the one written by
      // the truncation itself.
      recoveryPointCheckpointFile.write(util.Map.of[TopicPartition, JLong]())

      leaderResponds(leaderRecords(4L, Seq("leader-4", "leader-5", "leader-6", "leader-7")),
        leaderHighWatermark = 8L, leaderLogStartOffset = 0L)

      // The local tail was discarded through LogManager#truncateTo: cleaning was paused around the
      // truncation, the cleaner checkpoint was moved back to the new active segment, and the recovery
      // point was checkpointed.
      val cleanerCalls = inOrder(cleaner)
      cleanerCalls.verify(cleaner).abortAndPauseCleaning(tp)
      cleanerCalls.verify(cleaner).maybeTruncateCheckpoint(any[File](), ArgumentMatchers.eq(tp), ArgumentMatchers.eq(4L))
      cleanerCalls.verify(cleaner).resumeCleaning(util.Set.of(tp))
      assertEquals(4L, cleanerCheckpointFile.read().get(tp))
      assertEquals(4L, recoveryPointCheckpointFile.read().get(tp))

      (0 until 4).foreach(i => assertEquals(s"v$i", valueAt(log, i.toLong), s"Committed offset $i must stay intact"))
      (4 until 8).foreach(i => assertEquals(s"leader-$i", valueAt(log, i.toLong)))
      assertEquals(8L, log.logEndOffset)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertEquals(8L, log.highWatermark)
      assertEquals(8L, thread.fetchState(tp).get.fetchOffset)
    } finally shutdown()
  }

  @Test
  def testRecoveryRefetchSendsEpochOfRecordBeforeFetchOffset(): Unit = {
    // Offsets 60 and 61 were written in epoch 5 and are committed; the unverified tail (62, 63) is in epoch 7.
    // The fetch starts at 62, so the last fetched epoch must be the epoch of offset 61, not the latest epoch.
    val fixture = buildLoadedRecoveryFixture(
      logConfig = new LogConfig(new Properties()),
      logStartOffset = 60L,
      recoveryPoint = 62L,
      restoredHighWatermark = 62L) { log =>
      appendSingleRecordBatches(log, Seq("committed-60", "committed-61"), epoch = 5)
      appendSingleRecordBatches(log, Seq("stale-62", "stale-63"), epoch = 7)
    }
    import fixture._
    try {
      assertEquals(Optional.of(7), log.latestEpoch)

      startFetching()
      assertEquals(62L, thread.fetchState(tp).get.fetchOffset)
      assertEquals(Optional.of(5), thread.fetchState(tp).get.lastFetchedEpoch)
    } finally shutdown()
  }

  @Test
  def testDivergingEpochTruncationInsideUnverifiedTailStillRefetchesTheRest(): Unit = {
    val fixture = buildLoadedRecoveryFixture(
      logConfig = new LogConfig(new Properties()),
      recoveryPoint = 62L,
      restoredHighWatermark = 62L) { log =>
      appendSingleRecordBatches(log, Seq("stale-62", "stale-63", "stale-64", "stale-65"), epoch = 7)
    }
    import fixture._
    try {
      startFetching()
      assertEquals(62L, thread.fetchState(tp).get.fetchOffset)

      // The leader reports that epoch 7 ends at 64, which truncates the follower to 64. Offsets 62 and 63
      // are still unverified, so fetching must resume at 62 rather than at the new log end offset.
      thread.truncateOnFetchResponse(Map(tp -> new EpochEndOffset()
        .setPartition(tp.partition).setLeaderEpoch(epoch).setEndOffset(64L)))

      assertEquals(64L, log.logEndOffset)
      assertEquals(62L, log.unverifiedRecoveryStartOffset.getAsLong)
      assertEquals(62L, thread.fetchState(tp).get.fetchOffset)
      assertEquals(ReplicaState.FETCHING, thread.fetchState(tp).get.state)

      leaderResponds(leaderRecords(62L, Seq("leader-62", "leader-63")), leaderHighWatermark = 64L, leaderLogStartOffset = 62L)

      assertEquals("leader-62", valueAt(log, 62L))
      assertEquals("leader-63", valueAt(log, 63L))
      assertEquals(64L, log.logEndOffset)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertEquals(64L, log.highWatermark)
      assertEquals(64L, thread.fetchState(tp).get.fetchOffset)
    } finally shutdown()
  }

  @Test
  def testDivergingEpochTruncationRemovingWholeUnverifiedTailClearsMarker(): Unit = {
    val fixture = buildLoadedRecoveryFixture(
      logConfig = new LogConfig(new Properties()),
      recoveryPoint = 62L,
      restoredHighWatermark = 62L) { log =>
      appendSingleRecordBatches(log, Seq("stale-62", "stale-63"), epoch = 7)
    }
    import fixture._
    try {
      startFetching()

      thread.truncateOnFetchResponse(Map(tp -> new EpochEndOffset()
        .setPartition(tp.partition).setLeaderEpoch(epoch).setEndOffset(62L)))

      assertEquals(62L, log.logEndOffset)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent, "Nothing of the tail is left to verify")
      assertEquals(62L, thread.fetchState(tp).get.fetchOffset)
    } finally shutdown()
  }

  @Test
  def testRecoveryAwareFetchOffsetKeepsRetainedPartOfTailAfterLeaderLogStartAdvance(): Unit = {
    // Local batches [62, 63], [64] and [65]; nothing is committed beyond 62.
    val fixture = buildFixtureWithStaleBatch62To63(restoredHighWatermark = 62L)
    import fixture._
    try {
      assertEquals(66L, log.logEndOffset)
      startFetching()
      assertEquals(62L, thread.fetchState(tp).get.fetchOffset)

      // The leader has expired 62 (its log start is now 63) but still has 63, so fetching from 62 is out of
      // range. After the reset, 63 must stay eligible for re-fetch: the part of the local batch below it (62)
      // is unverified and gone from the leader, so it may be dropped together with the rest of that batch.
      leaderRespondsOutOfRange(leaderLogStartOffset = 63L, leaderLogEndOffset = 66L)

      assertEquals(63L, thread.fetchState(tp).get.fetchOffset)
      assertEquals(63L, log.unverifiedRecoveryStartOffset.getAsLong)
      assertEquals(66L, log.logEndOffset, "Resetting the fetch offset must not truncate")
      assertEquals(62L, log.highWatermark)
      assertTrue(ReplicaFetcherThread.isValidFetchOffset(log, 63L))
      assertFalse(ReplicaFetcherThread.isValidFetchOffset(log, 62L))

      // The leader has a different record at 63, and its next batch starts at 64.
      leaderResponds(leaderRecords(63L, Seq("leader-63")), leaderHighWatermark = 66L, leaderLogStartOffset = 63L)

      assertFalse(failedPartitions.contains(tp), "The partition must not be marked as failed")
      assertEquals("leader-63", valueAt(log, 63L))
      assertEquals(64L, log.logEndOffset)
      assertEquals(63L, log.logStartOffset)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertEquals(64L, log.highWatermark)
      assertEquals(64L, thread.fetchState(tp).get.fetchOffset)

      leaderResponds(leaderRecords(64L, Seq("leader-64", "leader-65")), leaderHighWatermark = 66L, leaderLogStartOffset = 63L)

      (63 until 66).foreach(i => assertEquals(s"leader-$i", valueAt(log, i.toLong)))
      assertEquals(66L, log.logEndOffset)
      assertEquals(66L, log.highWatermark)
    } finally shutdown()
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testRecoveryRefetchAcceptsLeaderBatchStartingBelowLeaderLogStartOffset(emptyFetchBeforeData: Boolean): Unit = {
    // As above, but the leader's log start (63) was moved inside its batch [62, 63] (e.g. by DeleteRecords),
    // so the leader answers the fetch from 63 with that whole batch, which starts below the marker.
    val fixture = buildFixtureWithStaleBatch62To63(restoredHighWatermark = 62L)
    import fixture._
    try {
      startFetching()
      leaderRespondsOutOfRange(leaderLogStartOffset = 63L, leaderLogEndOffset = 66L)
      assertEquals(63L, thread.fetchState(tp).get.fetchOffset)

      if (emptyFetchBeforeData) {
        // The leader reports its offsets before sending any data (e.g. because replication is throttled). The
        // follower's high watermark and log start offset catch up with the marker at 63, which leaves 62 below
        // both, so the leader's batch [62, 63] below now starts under the follower's own high watermark.
        leaderResponds(MemoryRecords.EMPTY, leaderHighWatermark = 66L, leaderLogStartOffset = 63L)

        assertFalse(failedPartitions.contains(tp), "The partition must not be marked as failed")
        assertEquals(63L, thread.fetchState(tp).get.fetchOffset)
        assertEquals(63L, log.unverifiedRecoveryStartOffset.getAsLong)
        assertEquals(63L, log.highWatermark)
        assertEquals(63L, log.logStartOffset)
        assertEquals(66L, log.logEndOffset, "An empty fetch must not truncate")
      }

      leaderResponds(leaderRecords(62L, Seq("leader-62", "leader-63")), leaderHighWatermark = 66L, leaderLogStartOffset = 63L)

      assertFalse(failedPartitions.contains(tp), "The partition must not be marked as failed")
      assertEquals("leader-63", valueAt(log, 63L))
      assertEquals(64L, log.logEndOffset)
      assertEquals(63L, log.logStartOffset)
      assertEquals(64L, log.highWatermark)
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertEquals(64L, thread.fetchState(tp).get.fetchOffset)
    } finally shutdown()
  }

  @Test
  def testRecoveryAwareFetchOffsetSkipsBatchHoldingCommittedRecordsAfterLeaderLogStartAdvance(): Unit = {
    // Same local batches, but 62 is committed (high watermark 63). The batch [62, 63] cannot be re-fetched
    // without discarding 62, so re-fetching starts at the next batch, and the repair must not remove it either.
    val fixture = buildFixtureWithStaleBatch62To63(restoredHighWatermark = 63L)
    import fixture._
    try {
      assertEquals(64L, ReplicaFetcherThread.recoveryAwareFetchOffset(log, 66L, 63L))
      assertEquals(64L, log.unverifiedRecoveryStartOffset.getAsLong)
      assertEquals(66L, log.logEndOffset, "Resolving the fetch offset must not truncate")
      assertTrue(ReplicaFetcherThread.isValidFetchOffset(log, 64L))
      assertTrue(ReplicaFetcherThread.isValidFetchOffset(log, 66L))
      assertFalse(ReplicaFetcherThread.isValidFetchOffset(log, 63L))
      assertFalse(ReplicaFetcherThread.isValidFetchOffset(log, 67L))

      startFetching()
      assertEquals(64L, thread.fetchState(tp).get.fetchOffset)

      // The leader still retains 62 but batched 63 together with 64, so it answers the fetch from 64 with
      // [63, 64]. The batch reaches the marker and starts at the high watermark, but truncating to 63 would
      // remove the whole local batch [62, 63], including the committed record at 62, so it must be refused.
      leaderResponds(leaderRecords(63L, Seq("leader-63", "leader-64")), leaderHighWatermark = 66L, leaderLogStartOffset = 62L)

      assertTrue(failedPartitions.contains(tp), "The conflict reaches committed records, so it must not be repaired")
      assertEquals("stale-62", valueAt(log, 62L), "The committed record at 62 must be kept")
      assertEquals("stale-63", valueAt(log, 63L))
      assertEquals(66L, log.logEndOffset, "The refused repair must not truncate")
      assertEquals(63L, log.highWatermark)
      assertEquals(64L, log.unverifiedRecoveryStartOffset.getAsLong)

      // Once the leader's log start reaches the log end, nothing of the tail is left to verify.
      assertEquals(66L, ReplicaFetcherThread.recoveryAwareFetchOffset(log, 66L, 66L))
      assertFalse(log.unverifiedRecoveryStartOffset.isPresent)
      assertFalse(ReplicaFetcherThread.isValidFetchOffset(log, 64L))
    } finally shutdown()
  }

  // Local batches [62, 63], [64] and [65] in epoch 7, recovered from offset 62.
  private def buildFixtureWithStaleBatch62To63(restoredHighWatermark: Long): LoadedRecoveryFixture = {
    buildLoadedRecoveryFixture(
      logConfig = new LogConfig(new Properties()),
      recoveryPoint = 62L,
      restoredHighWatermark = restoredHighWatermark) { log =>
      log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
        new SimpleRecord("stale-62".getBytes(StandardCharsets.UTF_8)),
        new SimpleRecord("stale-63".getBytes(StandardCharsets.UTF_8))), 7, AppendOrigin.CLIENT)
      appendSingleRecordBatches(log, Seq("stale-64", "stale-65"), epoch = 7)
    }
  }

  private class LoadedRecoveryFixture(val tp: TopicPartition,
                                      val topicId: Uuid,
                                      val epoch: Int,
                                      val mockTime: MockTime,
                                      val dataDir: File,
                                      val logManager: LogManager,
                                      val log: UnifiedLog,
                                      val replicaManager: ReplicaManager,
                                      val mockNetwork: MockBlockingSender,
                                      val thread: ReplicaFetcherThread) {
    val recoveryPointCheckpointFile = new OffsetCheckpointFile(new File(dataDir, LogManager.RECOVERY_POINT_CHECKPOINT_FILE), null)
    val cleanerCheckpointFile = new OffsetCheckpointFile(new File(dataDir, LogCleanerManager.OFFSET_CHECKPOINT_FILE), null)

    // Sets up fetching the way ReplicaManager does when the broker becomes a follower.
    def startFetching(): Unit = {
      val initOffset = replicaManager.initialFetchOffset(log)
      thread.addPartitions(Map(tp -> InitialFetchState(Some(topicId), brokerEndPoint, epoch, initOffset)))
    }

    def leaderResponds(records: MemoryRecords, leaderHighWatermark: Long, leaderLogStartOffset: Long): Unit = {
      mockNetwork.setFetchPartitionDataForNextResponse(Map(tp -> new FetchResponseData.PartitionData()
        .setPartitionIndex(tp.partition)
        .setRecords(records)
        .setHighWatermark(leaderHighWatermark)
        .setLastStableOffset(leaderHighWatermark)
        .setLogStartOffset(leaderLogStartOffset)))
      mockNetwork.setIdsForNextResponse(Map(tp.topic -> topicId))
      thread.doWork()
    }

    // Answers the next fetch with OFFSET_OUT_OF_RANGE, then the latest and earliest offset lookups made by
    // the fetcher's out-of-range reset.
    def leaderRespondsOutOfRange(leaderLogStartOffset: Long, leaderLogEndOffset: Long): Unit = {
      mockNetwork.enqueueListOffsetsResponses(
        Map(tp -> new ListOffsetsPartitionResponse().setPartitionIndex(tp.partition)
          .setLeaderEpoch(epoch).setOffset(leaderLogEndOffset)),
        Map(tp -> new ListOffsetsPartitionResponse().setPartitionIndex(tp.partition)
          .setLeaderEpoch(epoch).setOffset(leaderLogStartOffset)))
      mockNetwork.setFetchPartitionDataForNextResponse(Map(tp -> new FetchResponseData.PartitionData()
        .setPartitionIndex(tp.partition)
        .setErrorCode(Errors.OFFSET_OUT_OF_RANGE.code)
        .setHighWatermark(-1L)
        .setLogStartOffset(-1L)))
      mockNetwork.setIdsForNextResponse(Map(tp.topic -> topicId))
      thread.doWork()
    }

    def leaderRecords(baseOffset: Long, values: Seq[String]): MemoryRecords = {
      val builder = MemoryRecords.builder(ByteBuffer.allocate(1024), RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE,
        TimestampType.CREATE_TIME, baseOffset, mockTime.milliseconds(), epoch)
      values.zipWithIndex.foreach { case (value, i) =>
        builder.append(new SimpleRecord(mockTime.milliseconds(), s"key-${baseOffset + i}".getBytes(StandardCharsets.UTF_8),
          value.getBytes(StandardCharsets.UTF_8)))
      }
      builder.build()
    }

    def shutdown(): Unit = logManager.shutdown()
  }

  // Writes the partition's log with `writePreCrashLog`, then starts a LogManager over the data directory
  // without a clean-shutdown marker, so the LogManager recovers the log from `recoveryPoint` exactly as on a
  // broker restart after a crash. The partition is then made a follower, which restores the high watermark
  // from the (mocked) high-watermark checkpoint, and wired into a ReplicaFetcherThread whose leader is mocked.
  private def buildLoadedRecoveryFixture(logConfig: LogConfig,
                                         logStartOffset: Long = 62L,
                                         recoveryPoint: Long,
                                         restoredHighWatermark: Long,
                                         cleanerCheckpointOffset: Option[Long] = None)
                                        (writePreCrashLog: UnifiedLog => Unit): LoadedRecoveryFixture = {
    val epoch = 7
    val topicId = Uuid.randomUuid()
    val tp = new TopicPartition("recovery-refetch-topic", 0)
    val mockTime = new MockTime()
    val dataDir = TestUtils.tempDir()

    val producerStateManagerConfig = new ProducerStateManagerConfig(TransactionLogConfig.PRODUCER_ID_EXPIRATION_MS_DEFAULT, false)
    val preCrashLog = UnifiedLog.create(
      new File(dataDir, tp.toString), logConfig, logStartOffset, logStartOffset, mockTime.scheduler, new BrokerTopicStats, mockTime,
      5 * 60 * 1000, producerStateManagerConfig, TransactionLogConfig.PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS_DEFAULT,
      new LogDirFailureChannel(1), true, Optional.empty[Uuid]())
    writePreCrashLog(preCrashLog)
    preCrashLog.close()

    new OffsetCheckpointFile(new File(dataDir, LogManager.RECOVERY_POINT_CHECKPOINT_FILE), null)
      .write(util.Map.of[TopicPartition, JLong](tp, recoveryPoint))
    cleanerCheckpointOffset.foreach { offset =>
      new OffsetCheckpointFile(new File(dataDir, LogCleanerManager.OFFSET_CHECKPOINT_FILE), null)
        .write(util.Map.of[TopicPartition, JLong](tp, offset))
    }

    val logManager = TestUtils.createLogManager(Seq(dataDir), logConfig, cleanerConfig = new CleanerConfig(true), time = mockTime)
    logManager.startup(util.Set.of)

    val offsetCheckpoints: OffsetCheckpoints = mock(classOf[OffsetCheckpoints])
    when(offsetCheckpoints.fetch(ArgumentMatchers.anyString, ArgumentMatchers.eq(tp)))
      .thenReturn(Optional.of[JLong](restoredHighWatermark))

    val partition = new Partition(tp,
      replicaLagTimeMaxMs = ReplicationConfigs.REPLICA_LAG_TIME_MAX_MS_DEFAULT,
      localBrokerId = 1,
      localBrokerEpochSupplier = () => 1L,
      time = mockTime,
      alterPartitionListener = mock(classOf[AlterPartitionListener]),
      delayedOperations = mock(classOf[DelayedOperations]),
      metadataCache = mock(classOf[MetadataCache]),
      logManager = logManager,
      alterIsrManager = new MockAlterPartitionManager())
    partition.createLogIfNotExists(isNew = false, isFutureReplica = false, offsetCheckpoints, None)

    val replicas = Array(0, 1, 2)
    val partitionRegistration = new PartitionRegistration.Builder()
      .setLeader(0)
      .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
      .setLeaderEpoch(epoch)
      .setIsr(replicas)
      .setPartitionEpoch(1)
      .setReplicas(replicas)
      .setDirectories(DirectoryId.unassignedArray(replicas.length))
      .build()
    partition.makeFollower(partitionRegistration, isNew = false, offsetCheckpoints, None)
    val log = partition.localLogOrException
    assertTrue(log.unverifiedRecoveryStartOffset.isPresent, "The LogManager should have recovered an unverified tail")

    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.getPartitionOrException(tp)).thenReturn(partition)
    when(replicaManager.localLogOrException(tp)).thenReturn(log)
    when(replicaManager.localLog(tp)).thenReturn(Some(log))
    when(replicaManager.brokerTopicStats).thenReturn(new BrokerTopicStats)
    when(replicaManager.initialFetchOffset(any[UnifiedLog]())).thenCallRealMethod()

    val mockNetwork = new MockBlockingSender(Collections.emptyMap(), brokerEndPoint, Time.SYSTEM)
    val thread = createReplicaFetcherThread(
      name = "replica-fetcher",
      fetcherId = 0,
      brokerConfig = KafkaConfig.fromProps(TestUtils.createBrokerConfig(1)),
      failedPartitions = failedPartitions,
      replicaMgr = replicaManager,
      quota = UNBOUNDED_QUOTA,
      leaderEndpointBlockingSend = mockNetwork)

    new LoadedRecoveryFixture(tp, topicId, epoch, mockTime, dataDir, logManager, log, replicaManager, mockNetwork, thread)
  }

  private def appendSingleRecordBatches(log: UnifiedLog, values: Seq[String], epoch: Int): Unit = {
    values.foreach { value =>
      val offset = log.logEndOffset
      log.appendAsLeader(MemoryRecords.withRecords(Compression.NONE,
        new SimpleRecord(System.currentTimeMillis(), s"key-$offset".getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8))),
        epoch, AppendOrigin.CLIENT)
    }
  }

  private def valueAt(log: UnifiedLog, offset: Long): String = {
    val records = log.read(offset, Int.MaxValue, FetchIsolation.LOG_END, true).records
    val record = records.records.asScala.find(_.offset == offset)
      .getOrElse(throw new AssertionError(s"No record at offset $offset"))
    Utils.utf8(record.value)
  }
}
