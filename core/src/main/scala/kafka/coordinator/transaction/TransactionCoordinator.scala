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
package kafka.coordinator.transaction

import kafka.server.{KafkaConfig, ReplicaManager}
import kafka.utils.Logging
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.TopicConfig
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.common.message.AddPartitionsToTxnResponseData.AddPartitionsToTxnResult
import org.apache.kafka.common.message.{DescribeTransactionsResponseData, ListTransactionsResponseData}
import org.apache.kafka.common.metrics.Metrics
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.record.internal.RecordBatch
import org.apache.kafka.common.requests.{AddPartitionsToTxnResponse, TransactionResult}
import org.apache.kafka.common.utils.Time
import org.apache.kafka.common.utils.internals.LogContext
import org.apache.kafka.common.utils.internals.ProducerIdAndEpoch
import org.apache.kafka.coordinator.transaction.{InitProducerIdResult, ProducerIdManager, TransactionConfig, TransactionLogConfig, TransactionMetadata, TransactionState, TransactionStateManagerConfig, TransactionalIdAndProducerIdEpoch, TxnTransitMetadata}
import org.apache.kafka.metadata.MetadataCache
import org.apache.kafka.server.common.{RequestLocal, TransactionVersion}
import org.apache.kafka.server.record.BrokerCompressionType
import org.apache.kafka.server.util.Scheduler

import java.util
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.OptionConverters._

object TransactionCoordinator {
  val EnforcedRequiredAcks: Short = -1.toShort

  def apply(config: KafkaConfig,
            replicaManager: ReplicaManager,
            scheduler: Scheduler,
            createProducerIdGenerator: () => ProducerIdManager,
            metrics: Metrics,
            metadataCache: MetadataCache,
            time: Time,
            requestHeaderVersionSupplier: () => Short): TransactionCoordinator = {

    val transactionLogConfig = new TransactionLogConfig(config)
    val transactionStateManagerConfig = new TransactionStateManagerConfig(config)
    val txnConfig = new TransactionConfig(transactionStateManagerConfig.transactionalIdExpirationMs,
      transactionStateManagerConfig.transactionMaxTimeoutMs,
      transactionLogConfig.transactionTopicPartitions,
      transactionLogConfig.transactionTopicReplicationFactor,
      transactionLogConfig.transactionTopicSegmentBytes,
      transactionLogConfig.transactionLoadBufferSize,
      transactionLogConfig.transactionTopicMinISR,
      transactionStateManagerConfig.transactionAbortTimedOutTransactionCleanupIntervalMs,
      transactionStateManagerConfig.transactionRemoveExpiredTransactionalIdCleanupIntervalMs,
      transactionStateManagerConfig.transaction2PCEnabled,
      config.requestTimeoutMs)

    val txnStateManager = new TransactionStateManager(config.brokerId, scheduler, replicaManager, metadataCache, txnConfig,
      time, metrics)

    val logContext = new LogContext(s"[TransactionCoordinator id=${config.brokerId}] ")
    val txnMarkerChannelManager = TransactionMarkerChannelManager(config, metrics, metadataCache, txnStateManager,
      time, logContext, requestHeaderVersionSupplier)

    new TransactionCoordinator(txnConfig, scheduler, createProducerIdGenerator, txnStateManager, txnMarkerChannelManager,
      time, logContext)
  }

  private def initTransactionError(error: Errors): InitProducerIdResult = {
    new InitProducerIdResult(RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH, error)
  }

  private def initTransactionMetadata(txnMetadata: TxnTransitMetadata): InitProducerIdResult = {
    new InitProducerIdResult(txnMetadata.clientProducerId, txnMetadata.clientProducerEpoch, Errors.NONE,
      txnMetadata.ongoingTxnProducerId, txnMetadata.ongoingTxnProducerEpoch)
  }
}

/**
 * Transaction coordinator handles message transactions sent by producers and communicate with brokers
 * to update ongoing transaction's status.
 *
 * Each Kafka server instantiates a transaction coordinator which is responsible for a set of
 * producers. Producers with specific transactional ids are assigned to their corresponding coordinators;
 * Producers with no specific transactional id may talk to a random broker as their coordinators.
 */
class TransactionCoordinator(txnConfig: TransactionConfig,
                             scheduler: Scheduler,
                             createProducerIdManager: () => ProducerIdManager,
                             txnManager: TransactionStateManager,
                             txnMarkerChannelManager: TransactionMarkerChannelManager,
                             time: Time,
                             logContext: LogContext) extends Logging {
  this.logIdent = logContext.logPrefix

  import TransactionCoordinator._

  private type InitProducerIdCallback = InitProducerIdResult => Unit
  private type AddPartitionsCallback = Errors => Unit
  private type VerifyPartitionsCallback = AddPartitionsToTxnResult => Unit
  private type EndTxnCallback = (Errors, Long, Short) => Unit
  private type ApiResult[T] = Either[Errors, T]

  /* Active flag of the coordinator */
  private val isActive = new AtomicBoolean(false)

  val producerIdManager: ProducerIdManager = createProducerIdManager()

  def handleInitProducerId(transactionalId: String,
                           transactionTimeoutMs: Int,
                           enableTwoPCFlag: Boolean,
                           keepPreparedTxn: Boolean,
                           expectedProducerIdAndEpoch: Option[ProducerIdAndEpoch],
                           responseCallback: InitProducerIdCallback,
                           requestLocal: RequestLocal = RequestLocal.noCaching): Unit = {

    if (transactionalId == null) {
      // if the transactional id is null, then always blindly accept the request
      // and return a new producerId from the producerId manager
      try {
        responseCallback(new InitProducerIdResult(producerIdManager.generateProducerId(), 0, Errors.NONE))
      } catch {
        case e: Exception => responseCallback(initTransactionError(Errors.forException(e)))
      }
    } else if (transactionalId.isEmpty) {
      // if transactional id is empty then return error as invalid request. This is
      // to make TransactionCoordinator's behavior consistent with producer client
      responseCallback(initTransactionError(Errors.INVALID_REQUEST))
    } else if (enableTwoPCFlag && !txnManager.isTransaction2pcEnabled()) {
      // if the request is to enable two-phase commit but the broker 2PC config is set to false,
      // 2PC functionality is disabled, clients that attempt to use this functionality
      // would receive an authorization failed error.
      responseCallback(initTransactionError(Errors.TRANSACTIONAL_ID_AUTHORIZATION_FAILED))
    } else if (keepPreparedTxn && expectedProducerIdAndEpoch.nonEmpty) {
      // keepPreparedTxn can only be specified in the initial call of InitProducerId, so
      // no expected producerId / epoch should be set
      responseCallback(initTransactionError(Errors.INVALID_REQUEST))
    } else if (keepPreparedTxn && !txnManager.transactionVersionLevel().supportsEpochBump()) {
      // keepPreparedTxn requires TV_2+
      responseCallback(initTransactionError(Errors.UNSUPPORTED_VERSION))
    } else if (!txnManager.validateTransactionTimeoutMs(enableTwoPCFlag, transactionTimeoutMs)) {
      // check transactionTimeoutMs is not larger than the broker configured maximum allowed value
      responseCallback(initTransactionError(Errors.INVALID_TRANSACTION_TIMEOUT))
    } else {
      val resolvedTxnTimeoutMs = if (enableTwoPCFlag) Int.MaxValue else transactionTimeoutMs
      val coordinatorEpochAndMetadata = txnManager.getTransactionState(transactionalId).flatMap {
        case None =>
          try {
            val createdMetadata = new TransactionMetadata(transactionalId,
              producerIdManager.generateProducerId(),
              RecordBatch.NO_PRODUCER_ID,
              RecordBatch.NO_PRODUCER_ID,
              RecordBatch.NO_PRODUCER_EPOCH,
              RecordBatch.NO_PRODUCER_EPOCH,
              RecordBatch.NO_PRODUCER_EPOCH,
              resolvedTxnTimeoutMs,
              TransactionState.EMPTY,
              util.Set.of(),
              -1,
              time.milliseconds(),
              TransactionVersion.TV_0)
            txnManager.putTransactionStateIfNotExists(createdMetadata)
          } catch {
            case e: Exception => Left(Errors.forException(e))
          }

        case Some(epochAndTxnMetadata) => Right(epochAndTxnMetadata)
      }

      val result: ApiResult[(Int, TxnTransitMetadata)] = coordinatorEpochAndMetadata.flatMap {
        existingEpochAndMetadata =>
          val coordinatorEpoch = existingEpochAndMetadata.coordinatorEpoch
          val txnMetadata = existingEpochAndMetadata.transactionMetadata

          txnMetadata.inLock(() =>
            prepareInitProducerIdTransit(transactionalId, resolvedTxnTimeoutMs, enableTwoPCFlag, keepPreparedTxn,
              coordinatorEpoch, txnMetadata, expectedProducerIdAndEpoch)
          )
      }

      result match {
        case Left(error) =>
          responseCallback(initTransactionError(error))

        case Right((coordinatorEpoch, newMetadata)) =>
          if (newMetadata.txnState == TransactionState.PREPARE_EPOCH_FENCE) {
            // abort the ongoing transaction and then return CONCURRENT_TRANSACTIONS to let client wait and retry
            def sendRetriableErrorCallback(error: Errors, newProducerId: Long, newProducerEpoch: Short): Unit = {
              if (error != Errors.NONE) {
                responseCallback(initTransactionError(error))
              } else {
                responseCallback(initTransactionError(Errors.CONCURRENT_TRANSACTIONS))
              }
            }

            endTransaction(transactionalId,
              newMetadata.clientProducerId,
              newMetadata.clientProducerEpoch,
              TransactionResult.ABORT,
              isFromClient = false,
              clientTransactionVersion = txnManager.transactionVersionLevel(), // Since this is not from client, use server TV
              sendRetriableErrorCallback,
              requestLocal)
          } else {
            def sendPidResponseCallback(error: Errors): Unit = {
              if (error == Errors.NONE) {
                info(s"Initialized transactionalId $transactionalId with producerId ${newMetadata.producerId} and producer " +
                  s"epoch ${newMetadata.producerEpoch} on partition " +
                  s"${Topic.TRANSACTION_STATE_TOPIC_NAME}-${txnManager.partitionFor(transactionalId)}")
                responseCallback(initTransactionMetadata(newMetadata))
              } else {
                info(s"Returning $error error code to client for $transactionalId's InitProducerId request")
                responseCallback(initTransactionError(error))
              }
            }

            txnManager.appendTransactionToLog(transactionalId, coordinatorEpoch, newMetadata,
              sendPidResponseCallback, requestLocal = requestLocal)
          }
      }
    }
  }

  private def prepareInitProducerIdTransit(transactionalId: String,
                                           transactionTimeoutMs: Int,
                                           enableTwoPCFlag: Boolean,
                                           keepPreparedTxn: Boolean,
                                           coordinatorEpoch: Int,
                                           txnMetadata: TransactionMetadata,
                                           expectedProducerIdAndEpoch: Option[ProducerIdAndEpoch]): ApiResult[(Int, TxnTransitMetadata)] = {

    def isValidProducerId(producerIdAndEpoch: ProducerIdAndEpoch): Boolean = {
      // If a producer ID and epoch are provided by the request, fence the producer unless one of the following is true:
      //   1. The producer epoch is equal to -1, which implies that the metadata was just created. This is the case of a
      //      producer recovering from an UNKNOWN_PRODUCER_ID error, and it is safe to return the newly-generated
      //      producer ID.
      //   2. The expected producer ID matches the ID in current metadata (the epoch will be checked when we try to
      //      increment it)
      //   3. The expected producer ID matches the previous one and the expected epoch is exhausted, in which case this
      //      could be a retry after a valid epoch bump that the producer never received the response for
      // The checks are done against the client-facing identity: if InitProducerId(keepPreparedTxn=true) was used, the
      // producerId / producerEpoch are frozen to be used for the transaction markers.  In that case prevProducerId
      // refers to the frozen producerId rather than to a previous client-facing producer ID, so check 3 doesn't apply.
      // Note that these checks never run for InitProducerId(keepPreparedTxn=true): it is rejected with INVALID_REQUEST
      // if the expected producer ID and epoch are set, so they only apply to a subsequent InitProducerId with
      // keepPreparedTxn=false (e.g. an epoch bump after an abortable error).
      txnMetadata.clientProducerEpoch == RecordBatch.NO_PRODUCER_EPOCH ||
        producerIdAndEpoch.producerId == txnMetadata.clientProducerId ||
        (!txnMetadata.hasNextProducerEpoch && producerIdAndEpoch.producerId == txnMetadata.prevProducerId &&
          TransactionMetadata.isEpochExhausted(producerIdAndEpoch.epoch))
    }

    if (txnMetadata.pendingTransitionInProgress) {
      // return a retriable exception to let the client backoff and retry
      Left(Errors.CONCURRENT_TRANSACTIONS)
    }
    else if (!expectedProducerIdAndEpoch.forall(isValidProducerId)) {
      Left(Errors.PRODUCER_FENCED)
    } else {
      // caller should have synchronized on txnMetadata already
      txnMetadata.state match {
        case TransactionState.PREPARE_ABORT | TransactionState.PREPARE_COMMIT =>
          // reply to client and let it backoff and retry
          Left(Errors.CONCURRENT_TRANSACTIONS)

        case TransactionState.COMPLETE_ABORT | TransactionState.COMPLETE_COMMIT | TransactionState.EMPTY =>
          val transitMetadataResult =
            // If the epoch is exhausted and the expected epoch (if provided) matches it, generate a new producer ID
            try {
              if (txnMetadata.isClientFacingEpochExhausted &&
                  expectedProducerIdAndEpoch.forall(_.epoch == txnMetadata.clientProducerEpoch))
                Right(txnMetadata.prepareProducerIdRotation(producerIdManager.generateProducerId(), transactionTimeoutMs, time.milliseconds(),
                  expectedProducerIdAndEpoch.isDefined))
              else
                Right(txnMetadata.prepareIncrementProducerEpoch(transactionTimeoutMs, expectedProducerIdAndEpoch.map(e => Short.box(e.epoch)).toJava,
                  time.milliseconds()))
            } catch {
              case e: Exception => Left(Errors.forException(e))
            }

          transitMetadataResult match {
            case Right(transitMetadata) => Right((coordinatorEpoch, transitMetadata))
            case Left(err) => Left(err)
          }

        case TransactionState.ONGOING =>
          if (keepPreparedTxn && enableTwoPCFlag != txnMetadata.isDistributedTwoPhaseCommitTxn) {
            // The kept transaction keeps its timeout (which also determines whether it's a 2PC transaction) and
            // the timeout is carried over to the subsequent transactions, so the 2PC setting of the client must
            // match the transaction being kept.
            warn(s"Rejecting InitProducerId(keepPreparedTxn=true) for $transactionalId: enable2Pc=$enableTwoPCFlag " +
              s"doesn't match the ongoing transaction (2PC=${txnMetadata.isDistributedTwoPhaseCommitTxn}). Use the " +
              "same 2PC setting as the previous producer, or InitProducerId(keepPreparedTxn=false) to abort it.")
            Left(Errors.INVALID_TXN_STATE)
          } else if (keepPreparedTxn) {
            // Note: expectedProducerIdAndEpoch is always empty (we error out earlier).
            val transitMetadataResult = if (txnMetadata.isClientFacingEpochExhausted) {
              try {
                Right(txnMetadata.prepareProducerIdRotationForOngoing(producerIdManager.generateProducerId(), time.milliseconds()))
              } catch {
                case e: Exception => Left(Errors.forException(e))
              }
            } else {
              Right(txnMetadata.prepareIncrementProducerEpochForOngoing(time.milliseconds()))
            }

            transitMetadataResult.map((coordinatorEpoch, _))
          } else {
            // indicate to abort the current ongoing txn first. Note that this epoch is never returned to the
            // user. We will abort the ongoing transaction and return CONCURRENT_TRANSACTIONS to the client.
            // This forces the client to retry, which will ensure that the epoch is bumped a second time. In
            // particular, if fencing the current producer exhausts the available epochs for the current producerId,
            // then when the client retries, we will generate a new producerId.
            Right(coordinatorEpoch, txnMetadata.prepareFenceProducerEpoch())
          }

        case TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE =>
          val errorMsg = s"Found transactionalId $transactionalId with state ${txnMetadata.state}. " +
            s"This is illegal as we should never have transitioned to this state."
          fatal(errorMsg)
          throw new IllegalStateException(errorMsg)
      }
    }
  }

  def handleListTransactions(
    filteredProducerIds: Set[Long],
    filteredStates: Set[String],
    filteredDuration: Long = -1L,
    filteredTransactionalIdPattern: String = null
  ): ListTransactionsResponseData = {
    if (!isActive.get()) {
      new ListTransactionsResponseData().setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code)
    } else {
      txnManager.listTransactionStates(filteredProducerIds, filteredStates, filteredDuration, filteredTransactionalIdPattern)
    }
  }

  def handleDescribeTransactions(
    transactionalId: String
  ): DescribeTransactionsResponseData.TransactionState = {
    if (transactionalId == null) {
      throw new IllegalArgumentException("Invalid null transactionalId")
    }

    val transactionState = new DescribeTransactionsResponseData.TransactionState()
      .setTransactionalId(transactionalId)

    if (!isActive.get()) {
      transactionState.setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code)
    } else if (transactionalId.isEmpty) {
      transactionState.setErrorCode(Errors.INVALID_REQUEST.code)
    } else {
      txnManager.getTransactionState(transactionalId) match {
        case Left(error) =>
          transactionState.setErrorCode(error.code)
        case Right(None) =>
          transactionState.setErrorCode(Errors.TRANSACTIONAL_ID_NOT_FOUND.code)
        case Right(Some(coordinatorEpochAndMetadata)) =>
          val txnMetadata = coordinatorEpochAndMetadata.transactionMetadata
          txnMetadata.inLock(() => {
            if (txnMetadata.state == TransactionState.DEAD) {
              // The transaction state is being expired, so ignore it
              transactionState.setErrorCode(Errors.TRANSACTIONAL_ID_NOT_FOUND.code)
            } else {
              txnMetadata.topicPartitions.forEach(topicPartition => {
                var topicData = transactionState.topics.find(topicPartition.topic)
                if (topicData == null) {
                  topicData = new DescribeTransactionsResponseData.TopicData()
                    .setTopic(topicPartition.topic)
                  transactionState.topics.add(topicData)
                }
                topicData.partitions.add(topicPartition.partition)
              })

              transactionState
                .setErrorCode(Errors.NONE.code)
                .setProducerId(txnMetadata.producerId)
                .setProducerEpoch(txnMetadata.producerEpoch)
                .setTransactionState(txnMetadata.state.stateName)
                .setTransactionTimeoutMs(txnMetadata.txnTimeoutMs)
                .setTransactionStartTimeMs(txnMetadata.txnStartTimestamp)
            }
          })
      }
    }
  }
  
  def handleVerifyPartitionsInTransaction(transactionalId: String,
                                          producerId: Long,
                                          producerEpoch: Short,
                                          partitions: util.Set[TopicPartition],
                                          responseCallback: VerifyPartitionsCallback): Unit = {
    if (transactionalId == null || transactionalId.isEmpty) {
      debug(s"Returning ${Errors.INVALID_REQUEST} error code to client for $transactionalId's AddPartitions request for verification")
      val errors = new util.HashMap[TopicPartition, Errors]()
      partitions.forEach(partition => errors.put(partition, Errors.INVALID_REQUEST))
      responseCallback(AddPartitionsToTxnResponse.resultForTransaction(transactionalId, errors))
    } else {
      val result: ApiResult[util.Map[TopicPartition, Errors]] =
        txnManager.getTransactionState(transactionalId).flatMap {
          case None => Left(Errors.INVALID_PRODUCER_ID_MAPPING)

          case Some(epochAndMetadata) =>
            val txnMetadata = epochAndMetadata.transactionMetadata

            // Given the txnMetadata is valid, we check if the partitions are in the transaction.
            // Pending state is not checked since there is a final validation on the append to the log.
            // Partitions are added to metadata when the add partitions state is persisted, and removed when the end marker is persisted.
            txnMetadata.inLock(() => {
              if (txnMetadata.producerId != producerId) {
                Left(Errors.INVALID_PRODUCER_ID_MAPPING)
              } else if (txnMetadata.producerEpoch != producerEpoch) {
                Left(Errors.PRODUCER_FENCED)
              } else if (txnMetadata.state == TransactionState.PREPARE_COMMIT || txnMetadata.state == TransactionState.PREPARE_ABORT) {
                Left(Errors.CONCURRENT_TRANSACTIONS)
              } else {
                val errors = new util.HashMap[TopicPartition, Errors]()
                partitions.forEach(part => {
                  if (txnMetadata.topicPartitions.contains(part))
                    errors.put(part, Errors.NONE)
                  else
                    errors.put(part, Errors.TRANSACTION_ABORTABLE)
                })
                Right(errors)
              }
            })
        }

      result match {
        case Left(err) =>
          debug(s"Returning $err error code to client for $transactionalId's AddPartitions request for verification")
          val errors = new util.HashMap[TopicPartition, Errors]()
          partitions.forEach(partition => errors.put(partition, err))
          responseCallback(AddPartitionsToTxnResponse.resultForTransaction(transactionalId, errors))
          
        case Right(errors) =>
          responseCallback(AddPartitionsToTxnResponse.resultForTransaction(transactionalId, errors))
      }
    }
    
  }

  def handleAddPartitionsToTransaction(transactionalId: String,
                                       producerId: Long,
                                       producerEpoch: Short,
                                       partitions: util.Set[TopicPartition],
                                       responseCallback: AddPartitionsCallback,
                                       clientTransactionVersion: TransactionVersion,
                                       requestLocal: RequestLocal = RequestLocal.noCaching): Unit = {
    if (transactionalId == null || transactionalId.isEmpty) {
      debug(s"Returning ${Errors.INVALID_REQUEST} error code to client for $transactionalId's AddPartitions request")
      responseCallback(Errors.INVALID_REQUEST)
    } else {
      // try to update the transaction metadata and append the updated metadata to txn log;
      // if there is no such metadata treat it as invalid producerId mapping error.
      val result: ApiResult[(Int, TxnTransitMetadata)] = txnManager.getTransactionState(transactionalId).flatMap {
        case None => Left(Errors.INVALID_PRODUCER_ID_MAPPING)

        case Some(epochAndMetadata) =>
          val coordinatorEpoch = epochAndMetadata.coordinatorEpoch
          val txnMetadata = epochAndMetadata.transactionMetadata

          // generate the new transaction metadata with added partitions
          txnMetadata.inLock(() => {
            if (txnMetadata.pendingTransitionInProgress) {
              // return a retriable exception to let the client backoff and retry
              // This check is performed first so that the pending transition can complete before subsequent checks.
              // With TV2, we may be transitioning over a producer epoch overflow, and the producer may be using the
              // new producer ID that is still only in pending state.
              Left(Errors.CONCURRENT_TRANSACTIONS)
            } else if (txnMetadata.hasNextProducerEpoch) {
              // InitProducerId(keepPreparedTxn=true) kept the ongoing transaction, it can only be committed
              // or aborted, so adding partitions is not allowed regardless of the identity in the request
              // (including the frozen producerId / producerEpoch used for the markers).  The client that kept
              // the transaction never does this: it is in the prepared state and doesn't let the application
              // send records or offsets.  So this is a stale request, e.g. a produce request from the producer
              // instance that started the transaction (which is a zombie at this point), and we fence it.
              Left(Errors.PRODUCER_FENCED)
            } else if (txnMetadata.producerId != producerId) {
              Left(Errors.INVALID_PRODUCER_ID_MAPPING)
            } else if (txnMetadata.producerEpoch != producerEpoch) {
              Left(Errors.PRODUCER_FENCED)
            } else if (txnMetadata.state == TransactionState.PREPARE_COMMIT || txnMetadata.state == TransactionState.PREPARE_ABORT) {
              Left(Errors.CONCURRENT_TRANSACTIONS)
            } else if (txnMetadata.state == TransactionState.ONGOING && txnMetadata.topicPartitions.containsAll(partitions)) {
              // this is an optimization: if the partitions are already in the metadata reply OK immediately
              Left(Errors.NONE)
            } else {
              Right(coordinatorEpoch, txnMetadata.prepareAddPartitions(partitions, time.milliseconds(), clientTransactionVersion))
            }
          })
      }

      result match {
        case Left(err) =>
          debug(s"Returning $err error code to client for $transactionalId's AddPartitions request")
          responseCallback(err)

        case Right((coordinatorEpoch, newMetadata)) =>
          txnManager.appendTransactionToLog(transactionalId, coordinatorEpoch, newMetadata,
            responseCallback, requestLocal = requestLocal)
      }
    }
  }

  /**
   * Load state from the given partition and begin handling requests for groups which map to this partition.
   *
   * @param txnTopicPartitionId The partition that we are now leading
   * @param coordinatorEpoch The partition coordinator (or leader) epoch from the received LeaderAndIsr request
   */
  def onElection(txnTopicPartitionId: Int, coordinatorEpoch: Int): Unit = {
    info(s"Elected as the txn coordinator for partition $txnTopicPartitionId at epoch $coordinatorEpoch")
    // The operations performed during immigration must be resilient to any previous errors we saw or partial state we
    // left off during the unloading phase. Ensure we remove all associated state for this partition before we continue
    // loading it.
    txnMarkerChannelManager.removeMarkersForTxnTopicPartition(txnTopicPartitionId)

    // Now load the partition.
    txnManager.loadTransactionsForTxnTopicPartition(txnTopicPartitionId, coordinatorEpoch,
      txnMarkerChannelManager.addTxnMarkersToSend)
  }

  /**
   * Clear coordinator caches for the given partition after giving up leadership.
   *
   * @param txnTopicPartitionId The partition that we are no longer leading
   * @param coordinatorEpoch The partition coordinator (or leader) epoch, which may be absent if we
   *                         are resigning after receiving a StopReplica request from the controller
   */
  def onResignation(txnTopicPartitionId: Int, coordinatorEpoch: Option[Int]): Unit = {
    info(s"Resigned as the txn coordinator for partition $txnTopicPartitionId at epoch $coordinatorEpoch")
    coordinatorEpoch match {
      case Some(epoch) =>
        txnManager.removeTransactionsForTxnTopicPartition(txnTopicPartitionId, epoch)
      case None =>
        txnManager.removeTransactionsForTxnTopicPartition(txnTopicPartitionId)
    }
    txnMarkerChannelManager.removeMarkersForTxnTopicPartition(txnTopicPartitionId)
  }

  private def logInvalidStateTransitionAndReturnError(transactionalId: String,
                                                      transactionState: TransactionState,
                                                      transactionResult: TransactionResult) = {
    warn(s"TransactionalId: $transactionalId's state is $transactionState, but received transaction " +
      s"marker result to send: $transactionResult")
    Left(Errors.INVALID_TXN_STATE)
  }

  def handleEndTransaction(transactionalId: String,
                           producerId: Long,
                           producerEpoch: Short,
                           txnMarkerResult: TransactionResult,
                           clientTransactionVersion: TransactionVersion,
                           responseCallback: EndTxnCallback,
                           requestLocal: RequestLocal = RequestLocal.noCaching): Unit = {
    endTransaction(transactionalId,
      producerId,
      producerEpoch,
      txnMarkerResult,
      isFromClient = true,
      clientTransactionVersion,
      responseCallback,
      requestLocal)
  }

  /**
   * Handling the endTxn request under the Transaction Version 1.
   *
   * @param transactionalId     The transaction ID from the endTxn request
   * @param producerId          The producer ID from the endTxn request
   * @param producerEpoch       The producer epoch from the endTxn request
   * @param txnMarkerResult     To commit or abort the transaction
   * @param isFromClient        Is the request from client
   * @param responseCallback    The response callback
   * @param requestLocal        The request local object
   */
  private def endTransactionWithTV1(transactionalId: String,
                             producerId: Long,
                             producerEpoch: Short,
                             txnMarkerResult: TransactionResult,
                             isFromClient: Boolean,
                             responseCallback: EndTxnCallback,
                             requestLocal: RequestLocal): Unit = {
    var isEpochFence = false
    if (transactionalId == null || transactionalId.isEmpty)
      responseCallback(Errors.INVALID_REQUEST, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)
    else {
      val preAppendResult: ApiResult[(Int, TxnTransitMetadata)] = txnManager.getTransactionState(transactionalId).flatMap {
        case None =>
          Left(Errors.INVALID_PRODUCER_ID_MAPPING)

        case Some(epochAndTxnMetadata) =>
          val txnMetadata = epochAndTxnMetadata.transactionMetadata
          val coordinatorEpoch = epochAndTxnMetadata.coordinatorEpoch

          txnMetadata.inLock(() => {
            // A transaction kept with InitProducerId(keepPreparedTxn=true) can only be completed with TV2.  The client
            // that kept the transaction uses TV2, so this is a stale request (e.g. from a zombie producer instance
            // that uses TV1) and we fence it.
            if (txnMetadata.hasNextProducerEpoch)
              Left(Errors.PRODUCER_FENCED)
            else if (txnMetadata.producerId != producerId)
              Left(Errors.INVALID_PRODUCER_ID_MAPPING)
            // Strict equality is enforced on the client side requests, as they shouldn't bump the producer epoch.
            else if ((isFromClient && producerEpoch != txnMetadata.producerEpoch) || producerEpoch < txnMetadata.producerEpoch)
              Left(Errors.PRODUCER_FENCED)
            else if (txnMetadata.pendingTransitionInProgress && txnMetadata.pendingState.get != TransactionState.PREPARE_EPOCH_FENCE)
              Left(Errors.CONCURRENT_TRANSACTIONS)
            else txnMetadata.state match {
              case TransactionState.ONGOING =>
                val nextState = if (txnMarkerResult == TransactionResult.COMMIT)
                  TransactionState.PREPARE_COMMIT
                else
                  TransactionState.PREPARE_ABORT

                if (nextState == TransactionState.PREPARE_ABORT && txnMetadata.pendingState.filter(s => s == TransactionState.PREPARE_EPOCH_FENCE).isPresent) {
                  // We should clear the pending state to make way for the transition to PrepareAbort and also bump
                  // the epoch in the transaction metadata we are about to append.
                  isEpochFence = true
                  txnMetadata.pendingState(util.Optional.empty())
                  txnMetadata.setProducerEpoch(producerEpoch)
                  txnMetadata.setLastProducerEpoch(RecordBatch.NO_PRODUCER_EPOCH)
                }

                Right((coordinatorEpoch, txnMetadata.prepareAbortOrCommit(nextState,
                  TransactionVersion.fromFeatureLevel(0), RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH,
                  time.milliseconds(), false)))
              case TransactionState.COMPLETE_COMMIT =>
                if (txnMarkerResult == TransactionResult.COMMIT)
                  Left(Errors.NONE)
                else
                  logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
              case TransactionState.COMPLETE_ABORT =>
                if (txnMarkerResult == TransactionResult.ABORT)
                  Left(Errors.NONE)
                else
                  logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
              case TransactionState.PREPARE_COMMIT =>
                if (txnMarkerResult == TransactionResult.COMMIT)
                  Left(Errors.CONCURRENT_TRANSACTIONS)
                else
                  logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
              case TransactionState.PREPARE_ABORT =>
                if (txnMarkerResult == TransactionResult.ABORT)
                  Left(Errors.CONCURRENT_TRANSACTIONS)
                else
                  logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
              case TransactionState.EMPTY =>
                logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
              case TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE =>
                val errorMsg = s"Found transactionalId $transactionalId with state ${txnMetadata.state}. " +
                  s"This is illegal as we should never have transitioned to this state."
                fatal(errorMsg)
                throw new IllegalStateException(errorMsg)
            }
          })
      }

      preAppendResult match {
        case Left(err) =>
          debug(s"Aborting append of $txnMarkerResult to transaction log with coordinator and returning $err error to client for $transactionalId's EndTransaction request")
          responseCallback(err, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)

        case Right((coordinatorEpoch, newMetadata)) =>
          def sendTxnMarkersCallback(error: Errors): Unit = {
            if (error == Errors.NONE) {
              val preSendResult: ApiResult[(TransactionMetadata, TxnTransitMetadata)] = txnManager.getTransactionState(transactionalId).flatMap {
                case None =>
                  val errorMsg = s"The coordinator still owns the transaction partition for $transactionalId, but there is " +
                    s"no metadata in the cache; this is not expected"
                  fatal(errorMsg)
                  throw new IllegalStateException(errorMsg)

                case Some(epochAndMetadata) =>
                  if (epochAndMetadata.coordinatorEpoch == coordinatorEpoch) {
                    val txnMetadata = epochAndMetadata.transactionMetadata
                    txnMetadata.inLock(() => {
                      if (txnMetadata.producerId != producerId)
                        Left(Errors.INVALID_PRODUCER_ID_MAPPING)
                      else if (txnMetadata.producerEpoch != producerEpoch)
                        Left(Errors.PRODUCER_FENCED)
                      else if (txnMetadata.pendingTransitionInProgress)
                        Left(Errors.CONCURRENT_TRANSACTIONS)
                      else txnMetadata.state match {
                        case TransactionState.EMPTY| TransactionState.ONGOING | TransactionState.COMPLETE_COMMIT | TransactionState.COMPLETE_ABORT =>
                          logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                        case TransactionState.PREPARE_COMMIT =>
                          if (txnMarkerResult != TransactionResult.COMMIT)
                            logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                          else
                            Right(txnMetadata, txnMetadata.prepareComplete(time.milliseconds()))
                        case TransactionState.PREPARE_ABORT =>
                          if (txnMarkerResult != TransactionResult.ABORT)
                            logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                          else
                            Right(txnMetadata, txnMetadata.prepareComplete(time.milliseconds()))
                        case TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE =>
                          val errorMsg = s"Found transactionalId $transactionalId with state ${txnMetadata.state}. " +
                            s"This is illegal as we should never have transitioned to this state."
                          fatal(errorMsg)
                          throw new IllegalStateException(errorMsg)
                      }
                    })
                  } else {
                    debug(s"The transaction coordinator epoch has changed to ${epochAndMetadata.coordinatorEpoch} after $txnMarkerResult was " +
                      s"successfully appended to the log for $transactionalId with old epoch $coordinatorEpoch")
                    Left(Errors.NOT_COORDINATOR)
                  }
              }

              preSendResult match {
                case Left(err) =>
                  info(s"Aborting sending of transaction markers after appended $txnMarkerResult to transaction log and returning $err error to client for $transactionalId's EndTransaction request")
                  responseCallback(err, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)

                case Right((txnMetadata, newPreSendMetadata)) =>
                  // we can respond to the client immediately and continue to write the txn markers if
                  // the log append was successful
                  responseCallback(Errors.NONE, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)

                  txnMarkerChannelManager.addTxnMarkersToSend(coordinatorEpoch, txnMarkerResult, txnMetadata, newPreSendMetadata)
              }
            } else {
              info(s"Aborting sending of transaction markers and returning $error error to client for $transactionalId's EndTransaction request of $txnMarkerResult, " +
                s"since appending $newMetadata to transaction log with coordinator epoch $coordinatorEpoch failed")

              if (isEpochFence) {
                txnManager.getTransactionState(transactionalId).foreach {
                  case None =>
                    warn(s"The coordinator still owns the transaction partition for $transactionalId, but there is " +
                      s"no metadata in the cache; this is not expected")

                  case Some(epochAndMetadata) =>
                    if (epochAndMetadata.coordinatorEpoch == coordinatorEpoch) {
                      // This was attempted epoch fence that failed, so mark this state on the metadata
                      epochAndMetadata.transactionMetadata.hasFailedEpochFence(true)
                      warn(s"The coordinator failed to write an epoch fence transition for producer $transactionalId to the transaction log " +
                        s"with error $error. The epoch was increased to ${newMetadata.producerEpoch} but not returned to the client")
                    }
                }
              }

              responseCallback(error, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)
            }
          }

          txnManager.appendTransactionToLog(transactionalId, coordinatorEpoch, newMetadata,
            sendTxnMarkersCallback, requestLocal = requestLocal)
      }
    }
  }


  /*
    Here is the table to demonstrate the state transition for Empty, CompleteAbort, CompleteCommit in Transaction V2.
    Note:
    PF = PRODUCER_FENCED
    ITS = INVALID_TXN_STATE
    NONE = No error and no epoch bump
    EB = No error and epoch bump

    Retry => producerEpoch = txnState.ProducerEpoch - 1
    Current => producerEpoch = txnState.ProducerEpoch

    ------------------------------------------------------
    With transaction V1, Retry is not allowed, PRODUCER_FENCED will be returned if the epoch does not match.
    Empty does not accept Abort and Commit.
    CompleteAbort only accepts Abort.
    CompleteCommit only accepts Commit.
    For all invalid cases, INVALID_TXN_STATE is returned.

    ------------------------------------------------------
    With transaction V2.
    +----------------+-----------------+-----------------+
    |                | Abort           | Commit          |
    +----------------+-------+---------+-------+---------+
    |                | Retry | Current | Retry | Current |
    +----------------+-------+---------+-------+---------+
    | Empty          | PF    | EB      | PF    | EB      |
    +----------------+-------+---------+-------+---------+
    | CompleteAbort  | NONE  | EB      | PF    | EB      |
    +----------------+-------+---------+-------+---------+
    | CompleteCommit | ITS   | EB      | NONE  | EB      |
    +----------------+-------+---------+-------+---------+

    Empty, CompleteAbort and CompleteCommit + Commit + Current commits an empty transaction, the same way an abort
    there aborts one: the epoch is bumped and the transition is written to the log. A coordinator that has lost
    leadership but has not applied the metadata change yet can only see the transaction as empty, since the
    partitions were added on the new coordinator. Returning ITS from its cache would be fatal to the client; going
    through the log instead fails with a retriable error because the write cannot be replicated (KAFKA-21181).

    CompleteAbort + Commit + Retry returns PF rather than ITS because the coordinator may abort an open
    transaction on its own (e.g. when it exceeds transaction.timeout.ms), bumping the epoch without the
    producer's knowledge. A commit that was already in flight when such an abort completed arrives with the
    pre-abort epoch and is indistinguishable from a retry. The commit is guaranteed not to have taken effect.
    Under transaction V1 this race fails the strict epoch check above and returns the recoverable
    PRODUCER_FENCED; V2's retry-tolerant epoch check accepts the request instead, so the recoverable outcome
    is restored here at the state check (KAFKA-20785).
   */

  /**
   * Handling the endTxn request above the Transaction Version 2.
   *
   * @param transactionalId           The transaction ID from the endTxn request
   * @param producerId                The producer ID from the endTxn request
   * @param producerEpoch             The producer epoch from the endTxn request
   * @param txnMarkerResult           To commit or abort the transaction
   * @param isFromClient              Is the request from client
   * @param clientTransactionVersion  The transaction version for the endTxn request
   * @param responseCallback          The response callback
   * @param requestLocal              The request local object
   */
  private def endTransaction(transactionalId: String,
                             producerId: Long,
                             producerEpoch: Short,
                             txnMarkerResult: TransactionResult,
                             isFromClient: Boolean,
                             clientTransactionVersion: TransactionVersion,
                             responseCallback: EndTxnCallback,
                             requestLocal: RequestLocal): Unit = {
    if (!clientTransactionVersion.supportsEpochBump()) {
      endTransactionWithTV1(transactionalId, producerId, producerEpoch, txnMarkerResult, isFromClient, responseCallback, requestLocal)
      return
    }
    var isEpochFence = false
    if (transactionalId == null || transactionalId.isEmpty)
      responseCallback(Errors.INVALID_REQUEST, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)
    else {
      var producerIdCopy = RecordBatch.NO_PRODUCER_ID
      var producerEpochCopy = RecordBatch.NO_PRODUCER_EPOCH
      val preAppendResult: ApiResult[(Int, TxnTransitMetadata)] = txnManager.getTransactionState(transactionalId).flatMap {
        case None =>
          Left(Errors.INVALID_PRODUCER_ID_MAPPING)

        case Some(epochAndTxnMetadata) =>
          val txnMetadata = epochAndTxnMetadata.transactionMetadata
          val coordinatorEpoch = epochAndTxnMetadata.coordinatorEpoch

          txnMetadata.inLock(() => {
            // These checks are performed first so that we don't have to deal with intermediate states
            // (including PrepareCommit and PrepareAbort) in already complex state machine.
            if (txnMetadata.pendingTransitionInProgress && !txnMetadata.pendingState.filter(s => s == TransactionState.PREPARE_EPOCH_FENCE).isPresent) {
              Left(Errors.CONCURRENT_TRANSACTIONS)
            } else if (txnMetadata.state == TransactionState.PREPARE_COMMIT || txnMetadata.state == TransactionState.PREPARE_ABORT) {
              Left(Errors.CONCURRENT_TRANSACTIONS)
            } else {
              // Copy the data under lock, this is going to be used if we want to return success
              // on retrying commit / abort.
              producerIdCopy = txnMetadata.producerId
              producerEpochCopy = txnMetadata.producerEpoch

              // PrepareEpochFence has slightly different epoch bumping logic so don't include it here.
              // Note that, it can only happen when the current state is Ongoing.
              isEpochFence = txnMetadata.pendingState.filter(s => s == TransactionState.PREPARE_EPOCH_FENCE).isPresent

              // Calculate retry conditions.  A retry is only possible in CompleteCommit / CompleteAbort states (the
              // endTxn request that is being retried bumped the epoch), so the retry conditions only apply to these
              // states.  In these states the client-facing producerId / epoch are the same as producerId / epoch.
              // Note that the retry-on-overflow condition happens only when the producer id is rotated during the
              // last commit / abort, rotations during InitProducerId(keepPreparedTxn=true) go through the
              // retry-on-epoch-bump path.  Example:
              //  1. State ONGOING, {pid, epoch} = {42, 10}, {nextPid, nextEpoch} = {73, 85} -- the client-facing producer id was rotated
              //  2. Commit transitions to {pid, epoch} = {73, 86} and the client retries with {73, 85} -- retryOnEpochBump
              // Another example where the producer id is rotated during commit after it was rotated with keepPreparedTxn = true
              //  1. State ONGOING, {pid, epoch} = {42, 10}, {nextPid, nextEpoch} = {73, 32766}
              //  2. Commit transitions to {pid, epoch} = {85, 0}, prevPid = 73 and the client retries with {73, 32766} -- retryOnOverflow
              val isCompleteState = txnMetadata.state == TransactionState.COMPLETE_COMMIT ||
                txnMetadata.state == TransactionState.COMPLETE_ABORT

              // True if the client retried an endTxn request that rotated the producer id on epoch overflow, the new
              // producer id is stored in the txnMetadata and the client's producer id in prevProducerId.
              val retryOnOverflow = isCompleteState && !isEpochFence && producerId != RecordBatch.NO_PRODUCER_ID &&
                txnMetadata.prevProducerId == producerId && producerEpoch == Short.MaxValue - 1 && txnMetadata.producerEpoch == 0
              // True if the client retried an endTxn request, and the bumped producer epoch is stored in the txnMetadata.
              val retryOnEpochBump = isCompleteState && !isEpochFence && txnMetadata.producerEpoch == producerEpoch + 1

              val isValidEpoch = {
                if (isEpochFence) {
                  // If the epoch is going to be fenced, it bumps the epoch differently with TV2: the coordinator
                  // fences with a bumped client-facing epoch, and the client must use the current one.
                  if (isFromClient)
                    producerEpoch == txnMetadata.clientProducerEpoch
                  else
                    producerEpoch >= txnMetadata.clientProducerEpoch
                } else {
                  // With transactions V2, every endTxn request bumps the epoch, so the expected epoch depends on the state.
                  // In Ongoing / Empty the request must use the current client-facing epoch.  In CompleteCommit /
                  // CompleteAbort the request either uses the current epoch (the next endTxn request, e.g. an abort of an
                  // empty transaction) or is a retry of the endTxn request that completed the transaction (see the retry
                  // conditions above).  Return producer fenced for other epochs, even in the cases where the epoch is higher
                  // and could indicate an invalid state transition.
                  txnMetadata.state match {
                    case TransactionState.ONGOING | TransactionState.EMPTY | TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE =>
                      producerEpoch == txnMetadata.clientProducerEpoch
                    case TransactionState.PREPARE_COMMIT | TransactionState.PREPARE_ABORT =>
                      throw new IllegalStateException(s"Unexpected state ${txnMetadata.state} for $transactionalId, " +
                        "it should've been handled earlier")
                    case TransactionState.COMPLETE_COMMIT | TransactionState.COMPLETE_ABORT =>
                      retryOnEpochBump || retryOnOverflow || producerEpoch == txnMetadata.producerEpoch
                  }
                }
              }

              val isRetry = retryOnEpochBump || retryOnOverflow

              def generateTxnTransitMetadataForTxnCompletion(nextState: TransactionState, noPartitionAdded: Boolean): ApiResult[(Int, TxnTransitMetadata)] = {
                // EndTxn completion on TV2 bumps epoch, so rotate producer ID whenever the current epoch is exhausted.
                // This must also apply to the epoch-fence path.
                val nextProducerIdOrErrors =
                  if (txnMetadata.isClientFacingEpochExhausted) {
                    try {
                      Right(producerIdManager.generateProducerId())
                    } catch {
                      case e: Exception => Left(Errors.forException(e))
                    }
                  } else {
                    Right(txnMetadata.nextProducerId)
                  }

                // If the next producer epoch is set (which can happen if we used InitProducerId(keepPreparedTxn=true))
                // then we also need to bump this epoch -- we want to fence requests that were issued with that
                // epoch after the transaction is complete.  Consider this example:
                //  1. (initial state): Ongoing, producerId = 42, producerEpoch = 100, nextProducerId = -1, nextProducerEpoch = -1
                //  2. InitProducerId(keepPreparedTxn=true): Ongoing, producerId = 42, producerEpoch = 100, nextProducerId = 42, nextProducerEpoch = 101
                //  3. CommitTxn: timed out (but actually delayed)
                //  4. CommitTxn + complete: CompleteCommit, producerId = 42, producerEpoch = 101, nextProducerId = -1, nextProducerEpoch = -1
                //  5. Start new transaction, do some actions
                //  6. Delayed CommitTxn from step 3 arrives and commits partially completed transaction.
                // In order to prevent this problem, we need to bump the epoch at step 4 (so it becomes 102) even though we
                // already bumped it at step 2.
                // Note that we can arrive at this scenario when a client did a few InitProducerId(keepPreparedTxn=true)
                // calls and then decided to do one with keepPreparedTxn=false (e.g. to force-terminate), so this logic
                // applies to isEpochFence as well.
                val nextProducerEpoch = if (txnMetadata.hasNextProducerEpoch) {
                  if (txnMetadata.isClientFacingEpochExhausted) 0.toShort else (txnMetadata.nextProducerEpoch + 1).toShort
                } else {
                  RecordBatch.NO_PRODUCER_EPOCH
                }

                if (nextState == TransactionState.PREPARE_ABORT && isEpochFence) {
                  // We should clear the pending state to make way for the transition to PrepareAbort
                  txnMetadata.pendingState(util.Optional.empty())
                  // For TV2+, don't manually set the epoch - let prepareAbortOrCommit handle it naturally.
                }

                nextProducerIdOrErrors.flatMap {
                  nextProducerId =>
                    Right(coordinatorEpoch, txnMetadata.prepareAbortOrCommit(nextState, clientTransactionVersion, nextProducerId, nextProducerEpoch, time.milliseconds(), noPartitionAdded))
                }
              }

              def commitEmptyTransaction(): ApiResult[(Int, TxnTransitMetadata)] = {
                info(s"TransactionalId: $transactionalId's state is ${txnMetadata.state} with no partitions, committing an " +
                  s"empty transaction for producer $producerId at epoch $producerEpoch.")
                generateTxnTransitMetadataForTxnCompletion(TransactionState.PREPARE_COMMIT, noPartitionAdded = true)
              }

              if (txnMetadata.clientProducerId != producerId && !retryOnOverflow)
                Left(Errors.INVALID_PRODUCER_ID_MAPPING)
              else if (!isValidEpoch)
                Left(Errors.PRODUCER_FENCED)
              else txnMetadata.state match {
                case TransactionState.ONGOING =>
                  val nextState = if (txnMarkerResult == TransactionResult.COMMIT)
                    TransactionState.PREPARE_COMMIT
                  else
                    TransactionState.PREPARE_ABORT

                  generateTxnTransitMetadataForTxnCompletion(nextState, noPartitionAdded = false)
                case TransactionState.COMPLETE_COMMIT =>
                  if (txnMarkerResult == TransactionResult.COMMIT) {
                    if (isRetry)
                      Left(Errors.NONE)
                    else
                      commitEmptyTransaction()
                  } else {
                    // Abort.
                    if (isRetry)
                      logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                    else
                      generateTxnTransitMetadataForTxnCompletion(TransactionState.PREPARE_ABORT, noPartitionAdded = true)
                  }
                case TransactionState.COMPLETE_ABORT =>
                  if (txnMarkerResult == TransactionResult.ABORT) {
                    if (isRetry)
                      Left(Errors.NONE)
                    else
                      generateTxnTransitMetadataForTxnCompletion(TransactionState.PREPARE_ABORT, noPartitionAdded = true)
                  } else {
                    // Commit.
                    if (isRetry) {
                      // The commit raced with a coordinator-side abort (e.g. on transaction.timeout.ms) and is guaranteed
                      // not to have taken effect; see the CompleteAbort + Commit + Retry note under the state table above (KAFKA-20785).
                      info(s"TransactionalId: $transactionalId's state is ${txnMetadata.state}, but received a COMMIT at " +
                        s"the pre-abort epoch $producerEpoch. The transaction was likely aborted by the coordinator on " +
                        s"timeout while the commit was in flight. Returning ${Errors.PRODUCER_FENCED}.")
                      Left(Errors.PRODUCER_FENCED)
                    } else {
                      commitEmptyTransaction()
                    }
                  }
                case TransactionState.EMPTY =>
                  if (txnMarkerResult == TransactionResult.ABORT) {
                    generateTxnTransitMetadataForTxnCompletion(TransactionState.PREPARE_ABORT, noPartitionAdded = true)
                  } else {
                    commitEmptyTransaction()
                  }
                case TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE | TransactionState.PREPARE_COMMIT | TransactionState.PREPARE_ABORT =>
                  val errorMsg = s"Found transactionalId $transactionalId with state ${txnMetadata.state}. " +
                    s"This is illegal as we should never have transitioned to this state."
                  fatal(errorMsg)
                  throw new IllegalStateException(errorMsg)

              }
            }
          })
      }

      preAppendResult match {
        case Left(err) =>
          if (err == Errors.NONE) {
            // This is a case of retry, we just return the existing values.
            responseCallback(err, producerIdCopy, producerEpochCopy)
          } else {
            debug(s"Aborting append of $txnMarkerResult to transaction log with coordinator and returning $err error to client for $transactionalId's EndTransaction request")
            responseCallback(err, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)
          }

        case Right((coordinatorEpoch, newMetadata)) =>
          def sendTxnMarkersCallback(error: Errors): Unit = {
            if (error == Errors.NONE) {
              val preSendResult: ApiResult[(TransactionMetadata, TxnTransitMetadata)] = txnManager.getTransactionState(transactionalId).flatMap {
                case None =>
                  val errorMsg = s"The coordinator still owns the transaction partition for $transactionalId, but there is " +
                    s"no metadata in the cache; this is not expected"
                  fatal(errorMsg)
                  throw new IllegalStateException(errorMsg)

                case Some(epochAndMetadata) =>
                  if (epochAndMetadata.coordinatorEpoch == coordinatorEpoch) {
                    val txnMetadata = epochAndMetadata.transactionMetadata
                    txnMetadata.inLock(() => {
                      // Sanity check that the metadata didn't change while the PREPARE_* transition was being
                      // appended to the log.  It's not expected to fail: other transitions are blocked while a
                      // transition is pending, the PREPARE_* transition doesn't change the producerId, and a
                      // coordinator reload is detected by the coordinator epoch check above.  It is kept as a
                      // safeguard against sending markers with a wrong producer id / epoch.  We check with the copy of the
                      // producerId / producerEpoch in txnMetadata rather than with the request: if
                      // InitProducerId(keepPreparedTxn=true) was used, the request has the client-facing producer
                      // id / epoch (nextProducerId / nextProducerEpoch), while txnMetadata.producerId / producerEpoch
                      // are frozen to be used for the markers.
                      if (txnMetadata.producerId != producerIdCopy)
                        Left(Errors.INVALID_PRODUCER_ID_MAPPING)
                      // This is the transaction V2 path: the PREPARE_* transition normally bumps the producer epoch
                      // for the markers (producerEpochCopy + 1).  The only case where the epoch stays the same
                      // (producerEpochCopy) is aborting a transaction whose producer epoch is already at
                      // Short.MaxValue, which can't be bumped any further, see prepareAbortOrCommit.
                      else if (txnMetadata.producerEpoch != producerEpochCopy && txnMetadata.producerEpoch != producerEpochCopy + 1)
                        Left(Errors.PRODUCER_FENCED)
                      else if (txnMetadata.pendingTransitionInProgress)
                        Left(Errors.CONCURRENT_TRANSACTIONS)
                      else txnMetadata.state match {
                        case TransactionState.EMPTY | TransactionState.ONGOING | TransactionState.COMPLETE_COMMIT | TransactionState.COMPLETE_ABORT =>
                          logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                        case TransactionState.PREPARE_COMMIT =>
                          if (txnMarkerResult != TransactionResult.COMMIT)
                            logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                          else
                            Right(txnMetadata, txnMetadata.prepareComplete(time.milliseconds()))
                        case TransactionState.PREPARE_ABORT =>
                          if (txnMarkerResult != TransactionResult.ABORT)
                            logInvalidStateTransitionAndReturnError(transactionalId, txnMetadata.state, txnMarkerResult)
                          else
                            Right(txnMetadata, txnMetadata.prepareComplete(time.milliseconds()))
                        case TransactionState.DEAD | TransactionState.PREPARE_EPOCH_FENCE =>
                          val errorMsg = s"Found transactionalId $transactionalId with state ${txnMetadata.state}. " +
                            s"This is illegal as we should never have transitioned to this state."
                          fatal(errorMsg)
                          throw new IllegalStateException(errorMsg)

                      }
                    })
                  } else {
                    debug(s"The transaction coordinator epoch has changed to ${epochAndMetadata.coordinatorEpoch} after $txnMarkerResult was " +
                      s"successfully appended to the log for $transactionalId with old epoch $coordinatorEpoch")
                    Left(Errors.NOT_COORDINATOR)
                  }
              }

              preSendResult match {
                case Left(err) =>
                  info(s"Aborting sending of transaction markers after appended $txnMarkerResult to transaction log and returning $err error to client for $transactionalId's EndTransaction request")
                  responseCallback(err, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)

                case Right((txnMetadata, newPreSendMetadata)) =>
                  // we can respond to the client immediately and continue to write the txn markers if
                  // the log append was successful
                  responseCallback(Errors.NONE, newPreSendMetadata.producerId, newPreSendMetadata.producerEpoch)

                  txnMarkerChannelManager.addTxnMarkersToSend(coordinatorEpoch, txnMarkerResult, txnMetadata, newPreSendMetadata)
              }
            } else {
              info(s"Aborting sending of transaction markers and returning $error error to client for $transactionalId's EndTransaction request of $txnMarkerResult, " +
                s"since appending $newMetadata to transaction log with coordinator epoch $coordinatorEpoch failed")

              if (isEpochFence) {
                txnManager.getTransactionState(transactionalId).foreach {
                  case None =>
                    warn(s"The coordinator still owns the transaction partition for $transactionalId, but there is " +
                      s"no metadata in the cache; this is not expected")

                  case Some(epochAndMetadata) =>
                    if (epochAndMetadata.coordinatorEpoch == coordinatorEpoch) {
                      // For TV2, we allow re-bumping the epoch on retry, since we don't complete the epoch bump.
                      // Therefore, we don't set hasFailedEpochFence = true.
                      warn(s"The coordinator failed to write an epoch fence transition for producer $transactionalId to the transaction log " +
                        s"with error $error")
                    }
                }
              }

              responseCallback(error, RecordBatch.NO_PRODUCER_ID, RecordBatch.NO_PRODUCER_EPOCH)
            }
          }

          txnManager.appendTransactionToLog(transactionalId, coordinatorEpoch, newMetadata,
            sendTxnMarkersCallback, requestLocal = requestLocal)
      }
    }
  }

  /**
   * Return the configuration properties of the transaction state topic.
   *
   * @return Properties of the transaction state topic.
   */
  def transactionStateTopicConfigs: util.Map[String, String] = {
    util.Map.of(
      TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false",
      TopicConfig.COMPRESSION_TYPE_CONFIG, BrokerCompressionType.UNCOMPRESSED.name,
      TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT,
      TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, txnConfig.transactionLogMinInsyncReplicas.toString,
      TopicConfig.SEGMENT_BYTES_CONFIG, txnConfig.transactionLogSegmentBytes.toString
    )
  }

  def partitionFor(transactionalId: String): Int = txnManager.partitionFor(transactionalId)

  // Package-private for testing
  private[kafka] def transactionManager: TransactionStateManager = txnManager

  private def onEndTransactionComplete(txnIdAndPidEpoch: TransactionalIdAndProducerIdEpoch)(error: Errors, newProducerId: Long, newProducerEpoch: Short): Unit = {
    error match {
      case Errors.NONE =>
        info("Completed rollback of ongoing transaction for transactionalId " +
          s"${txnIdAndPidEpoch.transactionalId} due to timeout")

      case error@(Errors.INVALID_PRODUCER_ID_MAPPING |
                  Errors.PRODUCER_FENCED |
                  Errors.CONCURRENT_TRANSACTIONS) =>
        debug(s"Rollback of ongoing transaction for transactionalId ${txnIdAndPidEpoch.transactionalId} " +
          s"has been cancelled due to error $error")

      case error =>
        warn(s"Rollback of ongoing transaction for transactionalId ${txnIdAndPidEpoch.transactionalId} " +
          s"failed due to error $error")
    }
  }

  private[transaction] def abortTimedOutTransactions(onComplete: TransactionalIdAndProducerIdEpoch => EndTxnCallback): Unit = {

    txnManager.timedOutTransactions().foreach { txnIdAndPidEpoch =>
      txnManager.getTransactionState(txnIdAndPidEpoch.transactionalId).foreach {
        case None =>
          error(s"Could not find transaction metadata when trying to timeout transaction for $txnIdAndPidEpoch")

        case Some(epochAndTxnMetadata) =>
          val txnMetadata = epochAndTxnMetadata.transactionMetadata
          val transitMetadataOpt = txnMetadata.inLock(() => {
            if (txnMetadata.clientProducerId != txnIdAndPidEpoch.producerId) {
              error(s"Found incorrect producerId when expiring transactionalId: ${txnIdAndPidEpoch.transactionalId}. " +
                s"Expected producerId: ${txnIdAndPidEpoch.producerId}. Found producerId: " +
                s"${txnMetadata.clientProducerId}")
              None
            } else if (txnMetadata.pendingTransitionInProgress) {
              debug(s"Skipping abort of timed out transaction $txnIdAndPidEpoch since there is a " +
                "pending state transition")
              None
            } else {
              Some(txnMetadata.prepareFenceProducerEpoch())
            }
          })

          transitMetadataOpt.foreach { txnTransitMetadata =>
            endTransaction(txnMetadata.transactionalId,
              txnTransitMetadata.clientProducerId,
              txnTransitMetadata.clientProducerEpoch,
              TransactionResult.ABORT,
              isFromClient = false,
              clientTransactionVersion = txnManager.transactionVersionLevel(), // Since this is not from client, use server TV
              onComplete(txnIdAndPidEpoch),
              RequestLocal.noCaching)
          }
      }
    }
  }

  /**
   * Startup logic executed at the same time when the server starts up.
   */
  def startup(retrieveTransactionTopicPartitionCount: () => Int, enableTransactionalIdExpiration: Boolean = true): Unit = {
    info("Starting up.")
    scheduler.startup()
    scheduler.schedule("transaction-abort",
      () => abortTimedOutTransactions(onEndTransactionComplete),
      txnConfig.abortTimedOutTransactionsIntervalMs,
      txnConfig.abortTimedOutTransactionsIntervalMs
    )
    txnManager.startup(retrieveTransactionTopicPartitionCount, enableTransactionalIdExpiration)
    txnMarkerChannelManager.start()
    isActive.set(true)

    info("Startup complete.")
  }

  /**
   * Shutdown logic executed at the same time when server shuts down.
   * Ordering of actions should be reversed from the startup process.
   */
  def shutdown(): Unit = {
    info("Shutting down.")
    isActive.set(false)
    scheduler.shutdown()
    txnManager.shutdown()
    txnMarkerChannelManager.shutdown()
    info("Shutdown complete.")
  }
}
