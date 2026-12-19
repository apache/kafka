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

import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.requests.FetchResponse
import org.apache.kafka.server.common.OffsetAndEpoch
import org.apache.kafka.storage.internals.log.{LogAppendInfo, LogStartOffsetIncrementReason, UnifiedLog}
import org.apache.kafka.server.LeaderEndPoint
import org.apache.kafka.server.quota.ReplicaQuota

import java.util.Optional
import scala.collection.mutable

class ReplicaFetcherThread(name: String,
                           leader: LeaderEndPoint,
                           brokerConfig: KafkaConfig,
                           failedPartitions: FailedPartitions,
                           replicaMgr: ReplicaManager,
                           quota: ReplicaQuota,
                           logPrefix: String)
  extends AbstractFetcherThread(name = name,
                                clientId = name,
                                leader = leader,
                                failedPartitions,
                                fetchTierStateMachine = new TierStateMachine(leader, replicaMgr, false),
                                fetchBackOffMs = brokerConfig.replicaFetchBackoffMs,
                                isInterruptible = false,
                                replicaMgr.brokerTopicStats) {

  this.logIdent = logPrefix

  // Visible for testing
  private[server] val partitionsWithNewHighWatermark = mutable.Buffer[TopicPartition]()

  override protected def latestEpoch(topicPartition: TopicPartition): Optional[Integer] = {
    replicaMgr.localLogOrException(topicPartition).latestEpoch
  }

  override protected def logStartOffset(topicPartition: TopicPartition): Long = {
    replicaMgr.localLogOrException(topicPartition).logStartOffset
  }

  override protected def logEndOffset(topicPartition: TopicPartition): Long = {
    replicaMgr.localLogOrException(topicPartition).logEndOffset
  }

  override protected def endOffsetForEpoch(topicPartition: TopicPartition, epoch: Int): Optional[OffsetAndEpoch] = {
    replicaMgr.localLogOrException(topicPartition).endOffsetForEpoch(epoch)
  }

  override protected def recoveryAwareFetchOffset(topicPartition: TopicPartition, fetchOffset: Long, leaderLogStartOffset: Long): Long = {
    ReplicaFetcherThread.recoveryAwareFetchOffset(replicaMgr.localLogOrException(topicPartition), fetchOffset, leaderLogStartOffset)
  }

  override protected def lastFetchedEpochBefore(topicPartition: TopicPartition, fetchOffset: Long): Optional[Integer] = {
    ReplicaFetcherThread.lastFetchedEpochBefore(replicaMgr.localLogOrException(topicPartition), fetchOffset)
  }

  override protected[server] def shouldFetchFromLastTieredOffset(topicPartition: TopicPartition, leaderEndOffset: Long, replicaEndOffset: Long): Boolean = {
    val isCompactTopic = replicaMgr.localLog(topicPartition).exists(_.config.compact)
    val remoteStorageEnabled = replicaMgr.localLog(topicPartition).exists(_.remoteLogEnabled())

    brokerConfig.followerFetchLastTieredOffsetEnable &&
      remoteStorageEnabled &&
      !isCompactTopic &&
      replicaEndOffset == 0 &&
      leaderEndOffset != 0
  }

  override def initiateShutdown(): Boolean = {
    val justShutdown = super.initiateShutdown()
    if (justShutdown) {
      // This is thread-safe, so we don't expect any exceptions, but catch and log any errors
      // to avoid failing the caller, especially during shutdown. We will attempt to close
      // leaderEndpoint after the thread terminates.
      try {
        leader.initiateClose()
      } catch {
        case t: Throwable =>
          error(s"Failed to initiate shutdown of $leader after initiating replica fetcher thread shutdown", t)
      }
    }
    justShutdown
  }

  override def awaitShutdown(): Unit = {
    super.awaitShutdown()
    // We don't expect any exceptions here, but catch and log any errors to avoid failing the caller,
    // especially during shutdown. It is safe to catch the exception here without causing correctness
    // issue because we are going to shutdown the thread and will not re-use the leaderEndpoint anyway.
    try {
      leader.close()
    } catch {
      case t: Throwable =>
        error(s"Failed to close $leader after shutting down replica fetcher thread", t)
    }
  }

  override def doWork(): Unit = {
    super.doWork()
    completeDelayedFetchRequests()
  }

  // process fetched data
  override def processPartitionData(
    topicPartition: TopicPartition,
    fetchOffset: Long,
    partitionLeaderEpoch: Int,
    partitionData: FetchData
  ): Option[LogAppendInfo] = {
    val logTrace = isTraceEnabled
    val partition = replicaMgr.getPartitionOrException(topicPartition)
    val log = partition.localLogOrException
    val records = toMemoryRecords(FetchResponse.recordsOrFail(partitionData))

    if (!ReplicaFetcherThread.isValidFetchOffset(log, fetchOffset))
      throw new IllegalStateException("Offset mismatch for partition %s: fetched offset = %d, log end offset = %d.".format(
        topicPartition, fetchOffset, log.logEndOffset))

    if (logTrace)
      trace("Follower has replica log end offset %d for partition %s. Received %d bytes of messages and leader hw %d"
        .format(log.logEndOffset, topicPartition, records.sizeInBytes, partitionData.highWatermark))

    // Append the leader's messages to the log
    val logAppendInfo = partition.appendRecordsToFollowerOrFutureReplica(records, isFuture = false, partitionLeaderEpoch)

    if (logTrace)
      trace("Follower has replica log end offset %d after appending %d bytes of messages for partition %s"
        .format(log.logEndOffset, records.sizeInBytes, topicPartition))
    val leaderLogStartOffset = partitionData.logStartOffset

    // For the follower replica, we do not need to keep its segment base offset and physical position.
    // These values will be computed upon becoming leader or handling a preferred read replica fetch.
    var maybeUpdateHighWatermarkMessage = s"but did not update replica high watermark"
    log.maybeUpdateHighWatermark(partitionData.highWatermark, leaderLogStartOffset).ifPresent { newHighWatermark =>
      maybeUpdateHighWatermarkMessage = s"and updated replica high watermark to $newHighWatermark"
      partitionsWithNewHighWatermark += topicPartition
    }

    log.maybeIncrementLogStartOffset(leaderLogStartOffset, LogStartOffsetIncrementReason.LeaderOffsetIncremented)
    if (logTrace)
      trace(s"Follower received high watermark ${partitionData.highWatermark} from the leader " +
        s"$maybeUpdateHighWatermarkMessage for partition $topicPartition")

    // Traffic from both in-sync and out of sync replicas are accounted for in replication quota to ensure total replication
    // traffic doesn't exceed quota.
    if (quota.isThrottled(topicPartition))
      quota.record(records.sizeInBytes)

    if (partition.isReassigning && partition.isAddingLocalReplica)
      brokerTopicStats.updateReassignmentBytesIn(records.sizeInBytes)

    brokerTopicStats.updateReplicationBytesIn(records.sizeInBytes)

    logAppendInfo
  }

  private def completeDelayedFetchRequests(): Unit = {
    if (partitionsWithNewHighWatermark.nonEmpty) {
      replicaMgr.completeDelayedFetchRequests(partitionsWithNewHighWatermark.toSeq)
      partitionsWithNewHighWatermark.clear()
    }
  }

  /**
   * Truncate the log to the given offset. When the offset comes from a diverging epoch returned by
   * the leader, the logic for finding it is implemented in AbstractFetcherThread.truncationOffset.
   */
  override def truncate(tp: TopicPartition, offset: Long): Unit = {
    val partition = replicaMgr.getPartitionOrException(tp)
    partition.truncateTo(offset, isFuture = false)
  }

  override protected def truncateFullyAndStartAt(topicPartition: TopicPartition, offset: Long): Unit = {
    val partition = replicaMgr.getPartitionOrException(topicPartition)
    partition.truncateFullyAndStartAt(offset, isFuture = false)
  }
}

object ReplicaFetcherThread {

  /**
   * A follower (or future replica) normally fetches from its log end offset. While a recovered tail that
   * has not been verified against the leader is being re-fetched, it fetches from the start of that tail
   * instead, below the log end offset, and the local copy is only replaced once the leader's records arrive
   * (see `Partition#appendRecordsToFollowerOrFutureReplica`).
   */
  private[server] def isValidFetchOffset(log: UnifiedLog, fetchOffset: Long): Boolean = {
    val logEndOffset = log.logEndOffset
    fetchOffset == logEndOffset || {
      val unverifiedRecoveryStartOffset = log.unverifiedRecoveryStartOffset
      unverifiedRecoveryStartOffset.isPresent &&
        fetchOffset >= unverifiedRecoveryStartOffset.getAsLong &&
        fetchOffset < logEndOffset
    }
  }

  /**
   * After the fetch position is reset to `fetchOffset`, returns the earlier start of the unverified recovery
   * tail if part of that tail is still on disk, so that it is re-fetched rather than skipped.
   */
  private[server] def recoveryAwareFetchOffset(log: UnifiedLog, fetchOffset: Long, leaderLogStartOffset: Long): Long = {
    if (log.unverifiedRecoveryStartOffset.isPresent)
      Math.min(fetchOffset, log.resolveUnverifiedRecoveryFetchOffset(leaderLogStartOffset))
    else
      fetchOffset
  }

  private[server] def lastFetchedEpochBefore(log: UnifiedLog, fetchOffset: Long): Optional[Integer] = {
    if (log.unverifiedRecoveryStartOffset.isPresent && fetchOffset < log.logEndOffset)
      log.lastFetchedEpochBefore(fetchOffset)
    else
      log.latestEpoch
  }
}
