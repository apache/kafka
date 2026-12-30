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

import java.util.{Optional, OptionalLong}
import scala.collection.Seq
import scala.jdk.CollectionConverters._
import kafka.cluster.Partition
import org.apache.kafka.common.{TopicIdPartition, Uuid}
import org.apache.kafka.common.errors.{FencedLeaderEpochException, NotLeaderOrFollowerException}
import org.apache.kafka.common.message.OffsetForLeaderEpochResponseData.EpochEndOffset
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record.internal.MemoryRecords
import org.apache.kafka.common.requests.FetchRequest
import org.apache.kafka.server.purgatory.DelayedFetch
import org.apache.kafka.server.quota.ReplicaQuota
import org.apache.kafka.server.storage.log.{FetchIsolation, FetchParams, FetchPartitionData}
import org.apache.kafka.storage.internals.log.{FetchDataInfo, FetchPartitionStatus, LogOffsetMetadata, LogOffsetSnapshot, LogReadResult}
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito.{mock, when}

import java.util

class DelayedFetchTest {
  private val maxBytes = 1024
  private val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
  private val replicaQuota: ReplicaQuota = mock(classOf[ReplicaQuota])

  @Test
  def testFetchWithFencedEpoch(): Unit = {
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "topic")
    val fetchOffset = 500L
    val logStartOffset = 0L
    val currentLeaderEpoch = Optional.of[Integer](10)
    val replicaId = 1

    val fetchStatus = new FetchPartitionStatus(
      new LogOffsetMetadata(fetchOffset),
      new FetchRequest.PartitionData(topicIdPartition.topicId(), fetchOffset, logStartOffset, maxBytes, currentLeaderEpoch))
    val fetchParams = buildFollowerFetchParams(replicaId, maxWaitMs = 500)

    var fetchResultOpt: Option[FetchPartitionData] = None
    def callback(responses: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      fetchResultOpt = Some(responses.head._2)
    }

    val delayedFetch = buildDelayedFetch(
      fetchParams,
      createFetchPartitionStatusMap(topicIdPartition, fetchStatus),
      callback
    )

    val partition: Partition = mock(classOf[Partition])

    when(replicaManager.getPartitionOrException(topicIdPartition.topicPartition))
        .thenReturn(partition)
    when(partition.fetchOffsetSnapshot(
        currentLeaderEpoch,
        fetchOnlyFromLeader = true))
        .thenThrow(new FencedLeaderEpochException("Requested epoch has been fenced"))
    when(replicaManager.isAddingReplica(any(), anyInt())).thenReturn(false)

    expectReadFromReplica(fetchParams, topicIdPartition, fetchStatus.fetchInfo, Errors.FENCED_LEADER_EPOCH)

    assertTrue(delayedFetch.tryComplete())
    assertTrue(delayedFetch.isCompleted)
    assertTrue(fetchResultOpt.isDefined)

    val fetchResult = fetchResultOpt.get
    assertEquals(Errors.FENCED_LEADER_EPOCH, fetchResult.error)
  }

  @Test
  def testNotLeaderOrFollower(): Unit = {
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "topic")
    val fetchOffset = 500L
    val logStartOffset = 0L
    val currentLeaderEpoch = Optional.of[Integer](10)
    val replicaId = 1

    val fetchStatus = new FetchPartitionStatus(
      new LogOffsetMetadata(fetchOffset),
      new FetchRequest.PartitionData(topicIdPartition.topicId(), fetchOffset, logStartOffset, maxBytes, currentLeaderEpoch))
    val fetchParams = buildFollowerFetchParams(replicaId, maxWaitMs = 500)

    var fetchResultOpt: Option[FetchPartitionData] = None
    def callback(responses: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      fetchResultOpt = Some(responses.head._2)
    }

    val delayedFetch = buildDelayedFetch(
      fetchParams,
      createFetchPartitionStatusMap(topicIdPartition, fetchStatus),
      callback
    )

    when(replicaManager.getPartitionOrException(topicIdPartition.topicPartition))
      .thenThrow(new NotLeaderOrFollowerException(s"Replica for $topicIdPartition not available"))
    expectReadFromReplica(fetchParams, topicIdPartition, fetchStatus.fetchInfo, Errors.NOT_LEADER_OR_FOLLOWER)
    when(replicaManager.isAddingReplica(any(), anyInt())).thenReturn(false)

    assertTrue(delayedFetch.tryComplete())
    assertTrue(delayedFetch.isCompleted)
    assertTrue(fetchResultOpt.isDefined)

    val fetchResult = fetchResultOpt.get
    assertEquals(Errors.NOT_LEADER_OR_FOLLOWER, fetchResult.error)
  }

  @Test
  def testDivergingEpoch(): Unit = {
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "topic")
    val fetchOffset = 500L
    val logStartOffset = 0L
    val currentLeaderEpoch = Optional.of[Integer](10)
    val lastFetchedEpoch = Optional.of[Integer](9)
    val replicaId = 1

    val fetchStatus = new FetchPartitionStatus(
      new LogOffsetMetadata(fetchOffset),
      new FetchRequest.PartitionData(topicIdPartition.topicId, fetchOffset, logStartOffset, maxBytes, currentLeaderEpoch, lastFetchedEpoch))
    val fetchParams = buildFollowerFetchParams(replicaId, maxWaitMs = 500)

    var fetchResultOpt: Option[FetchPartitionData] = None
    def callback(responses: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      fetchResultOpt = Some(responses.head._2)
    }

    val delayedFetch = buildDelayedFetch(
      fetchParams,
      createFetchPartitionStatusMap(topicIdPartition, fetchStatus),
      callback
    )

    val partition: Partition = mock(classOf[Partition])
    when(replicaManager.getPartitionOrException(topicIdPartition.topicPartition)).thenReturn(partition)
    val endOffsetMetadata = new LogOffsetMetadata(500L, 0L, 500)
    when(partition.fetchOffsetSnapshot(
      currentLeaderEpoch,
      fetchOnlyFromLeader = true))
      .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
    when(partition.lastOffsetForLeaderEpoch(currentLeaderEpoch, lastFetchedEpoch.get, fetchOnlyFromLeader = false))
      .thenReturn(new EpochEndOffset()
        .setPartition(topicIdPartition.partition)
        .setErrorCode(Errors.NONE.code)
        .setLeaderEpoch(lastFetchedEpoch.get)
        .setEndOffset(fetchOffset - 1))
    when(replicaManager.isAddingReplica(any(), anyInt())).thenReturn(false)
    expectReadFromReplica(fetchParams, topicIdPartition, fetchStatus.fetchInfo, Errors.NONE)

    assertTrue(delayedFetch.tryComplete())
    assertTrue(delayedFetch.isCompleted)
    assertTrue(fetchResultOpt.isDefined)

    val fetchResult = fetchResultOpt.get
    assertEquals(Errors.NONE, fetchResult.error)
  }

  @ParameterizedTest(name = "testDelayedFetchWithMessageOnlyHighWatermark endOffset={0}")
  @ValueSource(longs = Array(0, 500))
  def testDelayedFetchWithMessageOnlyHighWatermark(endOffset: Long): Unit = {
    val topicIdPartition = new TopicIdPartition(Uuid.randomUuid(), 0, "topic")
    val fetchOffset = 450L
    val logStartOffset = 5L
    val currentLeaderEpoch = Optional.of[Integer](10)
    val replicaId = 1

    val fetchStatus = new FetchPartitionStatus(
      new LogOffsetMetadata(fetchOffset),
      new FetchRequest.PartitionData(topicIdPartition.topicId, fetchOffset, logStartOffset, maxBytes, currentLeaderEpoch))
    val fetchParams = buildFollowerFetchParams(replicaId, maxWaitMs = 500)

    var fetchResultOpt: Option[FetchPartitionData] = None
    def callback(responses: Seq[(TopicIdPartition, FetchPartitionData)]): Unit = {
      fetchResultOpt = Some(responses.head._2)
    }

    val delayedFetch = buildDelayedFetch(
      fetchParams,
      createFetchPartitionStatusMap(topicIdPartition, fetchStatus),
      callback
    )

    val partition: Partition = mock(classOf[Partition])
    when(replicaManager.getPartitionOrException(topicIdPartition.topicPartition)).thenReturn(partition)
    // Note that the high-watermark does not contain the complete metadata
    val endOffsetMetadata = new LogOffsetMetadata(endOffset, -1L, -1)
    when(partition.fetchOffsetSnapshot(
      currentLeaderEpoch,
      fetchOnlyFromLeader = true))
      .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
    when(replicaManager.isAddingReplica(any(), anyInt())).thenReturn(false)
    expectReadFromReplica(fetchParams, topicIdPartition, fetchStatus.fetchInfo, Errors.NONE)

    // 1. When `endOffset` is 0, it refers to the truncation case
    // 2. When `endOffset` is 500, we won't complete because it doesn't contain offset metadata
    val expected = endOffset == 0
    assertEquals(expected, delayedFetch.tryComplete())
    assertEquals(expected, delayedFetch.isCompleted)
    assertEquals(expected, fetchResultOpt.isDefined)
    if (fetchResultOpt.isDefined) {
      assertEquals(Errors.NONE, fetchResultOpt.get.error)
    }
  }

  @ParameterizedTest(name = "testAccumulatedBytesAboveIntMaxValue minBytes={0}")
  @ValueSource(ints = Array(1, Int.MaxValue))
  def testAccumulatedBytesAboveIntMaxValue(minBytes: Int): Unit = {
    // 2 x 1.5 GiB on the active segment overflows an int to a negative value, so without a long
    // accumulator the minBytes check would fail even when minBytes is tiny (e.g. 1).
    assertTryCompleteWithBytesAvailable(bytesPerPartition = 3 << 29, minBytes, expectComplete = true)
  }

  @Test
  def testAccumulatedBytesBelowMinBytes(): Unit = {
    // 2 x 0.5 GiB is still below minBytes.
    assertTryCompleteWithBytesAvailable(bytesPerPartition = 1 << 29, minBytes = Int.MaxValue, expectComplete = false)
  }

  private def assertTryCompleteWithBytesAvailable(bytesPerPartition: Int, minBytes: Int, expectComplete: Boolean): Unit = {
    val topicId = Uuid.randomUuid()
    val fetchOffset = 500L
    val currentLeaderEpoch = Optional.of[Integer](10)
    // KafkaApis caps minBytes at the request maxBytes, so the request allows Int.MaxValue bytes here.
    val fetchParams = buildFollowerFetchParams(replicaId = 1, maxWaitMs = 500, minBytes = minBytes,
      requestMaxBytes = Int.MaxValue)

    val fetchPartitionStatus = new util.LinkedHashMap[TopicIdPartition, FetchPartitionStatus]
    val readPartitionInfo = new util.LinkedHashMap[TopicIdPartition, FetchRequest.PartitionData]
    val fetchPartitionDataMap = new util.LinkedHashMap[TopicIdPartition, FetchPartitionData]
    for (partitionIndex <- 0 until 2) {
      val topicIdPartition = new TopicIdPartition(topicId, partitionIndex, "topic")
      val fetchInfo = new FetchRequest.PartitionData(topicId, fetchOffset, 0L, Int.MaxValue, currentLeaderEpoch)
      fetchPartitionStatus.put(topicIdPartition, new FetchPartitionStatus(new LogOffsetMetadata(fetchOffset, 0L, 0), fetchInfo))
      readPartitionInfo.put(topicIdPartition, fetchInfo)
      fetchPartitionDataMap.put(topicIdPartition, buildReadResult(Errors.NONE).toFetchPartitionData(false))

      // The log end is on the same segment as the fetch offset, bytesPerPartition bytes later.
      val partition: Partition = mock(classOf[Partition])
      when(replicaManager.getPartitionOrException(topicIdPartition.topicPartition)).thenReturn(partition)
      val endOffsetMetadata = new LogOffsetMetadata(fetchOffset + 100, 0L, bytesPerPartition)
      when(partition.fetchOffsetSnapshot(currentLeaderEpoch, fetchOnlyFromLeader = true))
        .thenReturn(new LogOffsetSnapshot(0L, endOffsetMetadata, endOffsetMetadata, endOffsetMetadata))
    }
    when(replicaManager.isAddingReplica(any(), anyInt())).thenReturn(false)
    when(replicaManager.readFromLogByPurgatory(fetchParams, readPartitionInfo, replicaQuota)).thenReturn(fetchPartitionDataMap)

    var fetchResultOpt: Option[Seq[(TopicIdPartition, FetchPartitionData)]] = None
    val delayedFetch = buildDelayedFetch(fetchParams, fetchPartitionStatus, responses => fetchResultOpt = Some(responses))

    assertEquals(expectComplete, delayedFetch.tryComplete())
    assertEquals(expectComplete, delayedFetch.isCompleted)
    if (expectComplete) {
      assertEquals(Seq(Errors.NONE, Errors.NONE), fetchResultOpt.get.map(_._2.error))
    } else {
      assertEquals(None, fetchResultOpt)
    }
  }

  private def buildDelayedFetch(
    fetchParams: FetchParams,
    fetchPartitionStatus: util.LinkedHashMap[TopicIdPartition, FetchPartitionStatus],
    responseCallback: Seq[(TopicIdPartition, FetchPartitionData)] => Unit
  ): DelayedFetch = {
    new DelayedFetch(
      fetchParams,
      fetchPartitionStatus,
      replicaManager,
      replicaQuota,
      (fetchPartitionData: util.LinkedHashMap[TopicIdPartition, FetchPartitionData]) => responseCallback(fetchPartitionData.asScala.toSeq)
    )
  }

  private def buildFollowerFetchParams(
    replicaId: Int,
    maxWaitMs: Int,
    minBytes: Int = 1,
    requestMaxBytes: Int = maxBytes,
  ): FetchParams = {
    new FetchParams(
      replicaId,
      1,
      maxWaitMs,
      minBytes,
      requestMaxBytes,
      FetchIsolation.LOG_END,
      Optional.empty()
    )
  }

  private def expectReadFromReplica(
    fetchParams: FetchParams,
    topicIdPartition: TopicIdPartition,
    fetchPartitionData: FetchRequest.PartitionData,
    error: Errors
  ): Unit = {
    val readPartitionInfo = new util.LinkedHashMap[TopicIdPartition, FetchRequest.PartitionData]
    readPartitionInfo.put(topicIdPartition, fetchPartitionData)

    val fetchPartitionDataMap = new util.LinkedHashMap[TopicIdPartition, FetchPartitionData]
    fetchPartitionDataMap.put(topicIdPartition, buildReadResult(error).toFetchPartitionData(false))

    when(replicaManager.readFromLogByPurgatory(
      fetchParams,
      readPartitionInfo,
      replicaQuota
    )).thenReturn(fetchPartitionDataMap)
  }

  private def buildReadResult(error: Errors): LogReadResult = {
    new LogReadResult(
      new FetchDataInfo(LogOffsetMetadata.UNKNOWN_OFFSET_METADATA, MemoryRecords.EMPTY),
      Optional.empty(),
      -1L,
      -1L,
      -1L,
      -1L,
      -1L,
      OptionalLong.empty(),
      error)
  }

  private def createFetchPartitionStatusMap(tpId: TopicIdPartition, status: FetchPartitionStatus): util.LinkedHashMap[TopicIdPartition, FetchPartitionStatus] = {
    val statusMap = new util.LinkedHashMap[TopicIdPartition, FetchPartitionStatus]
    statusMap.put(tpId, status)
    statusMap
  }
}
