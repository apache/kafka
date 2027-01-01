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
package kafka.server.share;

import kafka.server.share.SharePartition.SharePartitionState;
import kafka.server.share.SharePartitionManager.SharePartitionListener;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.internals.ShareAcquireMode;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidRecordStateException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.message.ReadShareGroupStateResponseData;
import org.apache.kafka.common.message.ShareFetchResponseData.AcquiredRecords;
import org.apache.kafka.common.message.TxnShareAcknowledgeRequestData;
import org.apache.kafka.common.message.WriteShareGroupStateRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.coordinator.group.GroupConfig;
import org.apache.kafka.coordinator.group.GroupConfigManager;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfigProvider;
import org.apache.kafka.server.share.PartitionMetadataProvider;
import org.apache.kafka.server.share.acknowledge.ShareAcknowledgementBatch;
import org.apache.kafka.server.share.dlq.ShareGroupDLQManager;
import org.apache.kafka.server.share.dlq.ShareGroupDLQRecordParameter;
import org.apache.kafka.server.share.fetch.InFlightBatch;
import org.apache.kafka.server.share.fetch.RecordState;
import org.apache.kafka.server.share.fetch.ShareAcquiredRecords;
import org.apache.kafka.server.share.metrics.SharePartitionMetrics;
import org.apache.kafka.server.share.persister.NoOpStatePersister;
import org.apache.kafka.server.share.persister.Persister;
import org.apache.kafka.server.storage.log.FetchIsolation;
import org.apache.kafka.server.storage.log.FetchPartitionData;
import org.apache.kafka.server.util.timer.MockTimer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.kafka.server.share.fetch.ShareFetchTestUtils.memoryRecordsBuilder;
import static org.apache.kafka.test.TestUtils.assertFutureThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SharePartitionTransactionalTest {
    private static final String GROUP = "group";
    private static final String MEMBER = "member";
    private static final String TRANSACTION = "transaction";
    private static final TopicIdPartition PARTITION = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("input", 0));
    private final Persister persister = mock(Persister.class);
    private final ShareGroupDLQManager dlq = mock(ShareGroupDLQManager.class);
    private final PartitionMetadataProvider metadataProvider = mock(PartitionMetadataProvider.class);
    private final SharePartitionListener listener = mock(SharePartitionListener.class);
    private final GroupConfigManager groupConfigManager = mock(GroupConfigManager.class);
    private final MockTimer timer = new MockTimer();
    private final AtomicReference<ReadShareGroupStateResponseData.PartitionResult> persisted = new AtomicReference<>();
    private SharePartition sharePartition;

    @BeforeEach
    void setUp() {
        persisted.set(new ReadShareGroupStateResponseData.PartitionResult().setPartition(0).setStateEpoch(1)
            .setStateIncarnationId(Uuid.randomUuid()).setStartOffset(10));
        when(persister.readFencedState(any(), anyInt(), any(), any())).thenAnswer(invocation -> {
            Uuid expected = invocation.getArgument(2);
            Uuid generation = invocation.getArgument(3);
            ReadShareGroupStateResponseData.PartitionResult state = persisted.get();
            if (!generation.equals(Uuid.ZERO_UUID)) {
                if (!expected.equals(state.writerGeneration())) {
                    return CompletableFuture.completedFuture(state.duplicate().setErrorCode(Errors.FENCED_STATE_EPOCH.code()));
                }
                state.setWriterGeneration(generation);
            }
            return CompletableFuture.completedFuture(state.duplicate());
        });
        when(persister.writeFencedState(any(), any(), any(), anyLong(), anyShort()))
            .thenReturn(CompletableFuture.completedFuture(null));
        when(dlq.enqueue(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(metadataProvider.offsetForLatestTimestamp(PARTITION, 0)).thenReturn(10L);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (sharePartition != null) {
            sharePartition.markFenced();
            sharePartition.close();
        }
        timer.close();
    }

    @Test
    void testDuplicateStageWaitsForOriginalDurabilityAndDoesNotFinalize() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        assertNotEquals(Uuid.ZERO_UUID, acquired.acquisitionId());
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7))).thenReturn(write);
        List<TxnShareAcknowledgeRequestData.AcknowledgementBatch> batches = acknowledgements(acquired, (byte) 1);

        CompletableFuture<Void> first = stage(batches);
        CompletableFuture<Void> retry = stage(batches);
        assertFalse(first.isDone());
        assertFalse(retry.isDone());
        assertEquals(RecordState.ACKNOWLEDGED, sharePartition.cachedState().get(10L).batchState());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
        assertEquals(0, sharePartition.deliveryCompleteCount());
        assertEquals(0, acquire().count());
        write.complete(null);
        first.join();
        retry.join();

        assertEquals(10, sharePartition.startOffset());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
        ArgumentCaptor<WriteShareGroupStateRequestData.PartitionData> data =
            ArgumentCaptor.forClass(WriteShareGroupStateRequestData.PartitionData.class);
        verify(persister).writeFencedState(any(), data.capture(), eq(TRANSACTION), eq(42L), eq((short) 7));
        assertEquals(-1, data.getValue().startOffset());
        assertEquals(-1, data.getValue().deliveryCompleteCount());
        assertEquals(persisted.get().writerGeneration(), data.getValue().writerGeneration());
    }

    @Test
    void testUncertainStageFailureFencesCacheAndEveryDuplicateFails() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7))).thenReturn(write);
        CompletableFuture<Void> first = stage(acknowledgements(acquired, (byte) 1));
        CompletableFuture<Void> retry = stage(acknowledgements(acquired, (byte) 1));
        List<Boolean> answeredBeforeEviction = new ArrayList<>();
        doAnswer(ignored -> answeredBeforeEviction.add(first.isDone())).when(listener).onFenced(sharePartition);
        write.completeExceptionally(Errors.REQUEST_TIMED_OUT.exception());

        assertFutureThrows(NotLeaderOrFollowerException.class, first);
        assertFutureThrows(NotLeaderOrFollowerException.class, retry);
        assertEquals(List.of(false), answeredBeforeEviction);
        assertEquals(SharePartitionState.FENCED, sharePartition.partitionState());
        assertEquals(0, acquire().count());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
    }

    @Test
    void testSameMemberReacquisitionRejectsOldAcquisitionId() {
        initialize();
        AcquiredRecords first = acquire().acquiredRecords().get(0);
        sharePartition.acknowledge(MEMBER, List.of(new ShareAcknowledgementBatch(10, 14,
            List.of(AcknowledgeType.RELEASE.id)))).join();
        AcquiredRecords second = acquire().acquiredRecords().get(0);

        assertNotEquals(first.acquisitionId(), second.acquisitionId());
        assertEquals(2, second.deliveryCount());
        assertFutureThrows(InvalidRecordStateException.class, stage(acknowledgements(first, (byte) 1)));
        assertEquals(RecordState.ACQUIRED, sharePartition.cachedState().get(10L).batchState());
        verify(persister, never()).writeFencedState(any(), any(), eq(TRANSACTION), anyLong(), anyShort());
    }

    @Test
    void testCommittedReadResolvesOnlyHeldOffsetsAndLostHintIsRecoverable() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(List.of(new TxnShareAcknowledgeRequestData.AcknowledgementBatch().setFirstOffset(10).setLastOffset(10)
            .setAcquisitionId(acquired.acquisitionId()).setAcknowledgeTypes(List.of((byte) 1)))).join();
        persisted.get().setStateBatches(List.of(stateBatch(10, 10, RecordState.ACKNOWLEDGED, 1),
            stateBatch(11, 14, RecordState.AVAILABLE, 0)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(11, sharePartition.startOffset());
        InFlightBatch batch = sharePartition.cachedState().get(10L);
        for (long offset = 11; offset <= 14; offset++) {
            assertEquals(RecordState.ACQUIRED, batch.offsetState().get(offset).state());
            assertEquals(MEMBER, batch.offsetState().get(offset).memberId());
            assertEquals(acquired.acquisitionId(), batch.offsetState().get(offset).acquisitionId());
        }
        WriteShareGroupStateRequestData.PartitionData written = plainWrite();
        assertEquals(11, written.startOffset());
        assertTrue(written.stateBatches().isEmpty());
    }

    @Test
    void testAbsenceWithoutCoveringCommittedStateDoesNotReleaseHeldInput() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(10, sharePartition.startOffset());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
        assertEquals(0, acquire().count());
    }

    @Test
    void testRestoredRejectDoesNotStartDlqUntilCommittedStateIsObserved() {
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 1)))
            .setPendingTransactions(List.of(new ReadShareGroupStateResponseData.PendingTransaction()
                .setTransactionalId(TRANSACTION).setProducerId(42).setProducerEpoch((short) 7)
                .setStateBatches(List.of(stateBatch(10, 14, RecordState.ARCHIVING, 1)))));
        initialize();

        verify(dlq, never()).enqueue(any());
        assertEquals(0, sharePartition.deliveryCompleteCount());
        assertEquals(10, sharePartition.startOffset());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
        persisted.get().setPendingTransactions(List.of())
            .setStateBatches(List.of(stateBatch(10, 14, RecordState.ARCHIVING, 1)));
        sharePartition.reconcileTransactionalAcknowledgements();

        verify(dlq).enqueue(any());
        assertEquals(15, sharePartition.startOffset());
        assertTrue(sharePartition.cachedState().isEmpty());
    }

    @Test
    void testAbortReleasesRecordsForRedelivery() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        AcquiredRecords redelivered = acquire().acquiredRecords().get(0);
        assertEquals(10, redelivered.firstOffset());
        assertEquals(14, redelivered.lastOffset());
        assertEquals(2, redelivered.deliveryCount());
        assertNotEquals(acquired.acquisitionId(), redelivered.acquisitionId());
        verify(persister, never()).writeFencedState(any(), any(), isNull(), anyLong(), anyShort());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAbortAtDeliveryLimitArchivesRecords(boolean dlqEnabled) throws Exception {
        if (dlqEnabled) configureDlqTopic();
        persisted.get().setStateBatches(List.of(stateBatch(10, 10, RecordState.AVAILABLE, 4)));
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        assertEquals(10, acquired.lastOffset());
        assertEquals(5, acquired.deliveryCount());
        stage(acknowledgements(acquired, (byte) 1)).join();
        persisted.get().setPendingTransactions(List.of(new ReadShareGroupStateResponseData.PendingTransaction()
            .setTransactionalId(TRANSACTION).setProducerId(42).setProducerEpoch((short) 7)
            .setStateBatches(List.of(stateBatch(10, 10, RecordState.ACKNOWLEDGED, 5)))));
        timer.advanceClock(31000);
        assertTrue(sharePartition.cachedState().get(10L).offsetState().get(10L).hasOngoingStateTransition());
        persisted.get().setPendingTransactions(List.of())
            .setStateBatches(List.of(stateBatch(10, 10, RecordState.AVAILABLE, 5)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(11, sharePartition.startOffset());
        assertEquals(11, sharePartition.nextFetchOffset());
        assertEquals(0, sharePartition.deliveryCompleteCount());
        List<WriteShareGroupStateRequestData.PartitionData> writes = plainWrites();
        WriteShareGroupStateRequestData.StateBatch released = writes.get(0).stateBatches().get(0);
        assertEquals((dlqEnabled ? RecordState.ARCHIVING : RecordState.ARCHIVED).id(), released.deliveryState());
        assertEquals(5, released.deliveryCount());
        if (dlqEnabled) {
            assertEquals(Set.of(ShareGroupDLQManager.DELIVERY_COUNT_EXCEEDED), deadLetterReasons());
            assertEquals(RecordState.ARCHIVED.id(), writes.get(1).stateBatches().get(0).deliveryState());
        } else {
            assertEquals(11, writes.get(0).startOffset());
            verify(dlq, never()).enqueue(any());
        }
    }

    @Test
    void testAbortReleasesOnlyRecordsFromStartOffset() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        sharePartition.updateCacheAndOffsets(12);
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(12, sharePartition.startOffset());
        assertEquals(12, sharePartition.nextFetchOffset());
        assertEquals(12, plainWrite().startOffset());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAbortOfRecordsBelowStartOffsetClearsTheirState(boolean perOffsetState) {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        if (perOffsetState) {
            stage(acknowledgements(acquired, 10, 11)).join();
            stage(acknowledgements(acquired, 12, 14)).join();
        } else {
            stage(acknowledgements(acquired, (byte) 1)).join();
        }
        sharePartition.updateCacheAndOffsets(20);
        assertFalse(sharePartition.cachedState().isEmpty());
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertTrue(sharePartition.cachedState().isEmpty());
        assertEquals(20, sharePartition.startOffset());
        assertEquals(20, sharePartition.nextFetchOffset());
        assertEquals(20, plainWrite().startOffset());
    }

    @Test
    void testCommitOfRangeAcrossPersistedStartOffsetIsResolved() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        sharePartition.updateCacheAndOffsets(12);
        persisted.get().setStartOffset(12).setStateBatches(List.of(stateBatch(12, 14, RecordState.ACKNOWLEDGED, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(15, sharePartition.startOffset());
        assertTrue(sharePartition.cachedState().isEmpty());
    }

    @Test
    void testCommittedRejectIsDeadLetteredAsClientReject() {
        configureDlqTopic();
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 3)).join();
        verify(dlq, never()).enqueue(any());
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.ARCHIVING, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(Set.of(ShareGroupDLQManager.CLIENT_REJECT), deadLetterReasons());
        assertEquals(15, sharePartition.startOffset());
    }

    @ParameterizedTest
    @EnumSource(value = Errors.class, names = {"INVALID_PRODUCER_EPOCH", "PRODUCER_FENCED", "INVALID_PRODUCER_ID_MAPPING",
        "INVALID_TXN_STATE", "TRANSACTION_ABORTABLE", "CONCURRENT_TRANSACTIONS"})
    void testRefusedStagingRollsBackOnlyItsRecords(Errors error) {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, 10, 11)).join();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7)))
            .thenReturn(CompletableFuture.failedFuture(error.exception()));

        assertFutureThrows(error.exception().getClass(), stage(acknowledgements(acquired, 12, 14)));

        assertEquals(SharePartitionState.ACTIVE, sharePartition.partitionState());
        verify(listener, never()).onFenced(any());
        InFlightBatch batch = sharePartition.cachedState().get(10L);
        for (long offset = 10; offset <= 14; offset++) {
            assertEquals(offset < 12, batch.offsetState().get(offset).hasOngoingStateTransition());
        }
        sharePartition.acknowledge(MEMBER, List.of(new ShareAcknowledgementBatch(12, 14,
            List.of(AcknowledgeType.RELEASE.id)))).join();
        assertEquals(3, acquire().count());
    }

    @ParameterizedTest
    @CsvSource({"1, 10", "4, 11"})
    void testRefusedStagingAfterExpiredLockReleasesRecords(int deliveryCount, long nextFetchOffset) throws Exception {
        persisted.get().setStateBatches(List.of(stateBatch(10, 10, RecordState.AVAILABLE, deliveryCount)));
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7))).thenReturn(write);
        CompletableFuture<Void> staged = stage(acknowledgements(acquired, (byte) 1));
        timer.advanceClock(31000);
        assertFalse(staged.isDone());

        write.completeExceptionally(Errors.PRODUCER_FENCED.exception());

        assertFutureThrows(ProducerFencedException.class, staged);
        assertEquals(nextFetchOffset, sharePartition.nextFetchOffset());
        assertEquals(nextFetchOffset, sharePartition.startOffset());
        assertEquals(0, sharePartition.deliveryCompleteCount());
    }

    @ParameterizedTest
    @ValueSource(longs = {12, 20})
    void testRefusedStagingBelowLogStartOffsetDoesNotHoldBackFetches(long logStartOffset) throws Exception {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7))).thenReturn(write);
        CompletableFuture<Void> staged = stage(acknowledgements(acquired, (byte) 1));
        timer.advanceClock(31000);
        sharePartition.updateCacheAndOffsets(logStartOffset);
        if (logStartOffset == 20) {
            assertEquals(5, acquire(20).count());
        }

        write.completeExceptionally(Errors.PRODUCER_FENCED.exception());

        assertFutureThrows(ProducerFencedException.class, staged);
        assertEquals(logStartOffset, sharePartition.startOffset());
        assertEquals(logStartOffset == 20 ? 25 : 12, sharePartition.nextFetchOffset());
        assertEquals(0, sharePartition.deliveryCompleteCount());
    }

    @Test
    void testCompletionHintReadsStateOnlyForHeldTransactions() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.ACKNOWLEDGED, 1)));

        sharePartition.reconcileTransactionalAcknowledgements(Set.of(41L));
        verify(persister, times(2)).readFencedState(any(), anyInt(), any(), any());
        assertEquals(10, sharePartition.startOffset());

        sharePartition.reconcileTransactionalAcknowledgements(Set.of(41L, 42L));
        verify(persister, times(3)).readFencedState(any(), anyInt(), any(), any());
        assertEquals(15, sharePartition.startOffset());
    }

    @Test
    void testCompletionHintDuringReadIsNotLost() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        ReadShareGroupStateResponseData.PartitionResult beforeCompletion = persisted.get().duplicate();
        CompletableFuture<ReadShareGroupStateResponseData.PartitionResult> read = new CompletableFuture<>();
        doReturn(read).doAnswer(ignored -> CompletableFuture.completedFuture(persisted.get().duplicate()))
            .when(persister).readFencedState(any(), anyInt(), any(), any());
        sharePartition.reconcileTransactionalAcknowledgements();
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.ACKNOWLEDGED, 1)));

        sharePartition.reconcileTransactionalAcknowledgements(Set.of(42L));
        read.complete(beforeCompletion);

        assertEquals(15, sharePartition.startOffset());
    }

    @Test
    void testChangedStateEpochEvictsSharePartition() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        persisted.get().setStateEpoch(2);

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(SharePartitionState.FENCED, sharePartition.partitionState());
        verify(listener).onFenced(sharePartition);
    }

    @ParameterizedTest
    @CsvSource({"FENCED_STATE_EPOCH, NOT_LEADER_OR_FOLLOWER", "FENCED_LEADER_EPOCH, NOT_LEADER_OR_FOLLOWER",
        "NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE", "COORDINATOR_LOAD_IN_PROGRESS, COORDINATOR_NOT_AVAILABLE",
        "UNKNOWN_TOPIC_OR_PARTITION, UNKNOWN_TOPIC_OR_PARTITION", "REQUEST_TIMED_OUT, UNKNOWN_SERVER_ERROR"})
    void testPersisterErrorsAreReportedAsShareFetchErrors(Errors persisterError, Errors expected) {
        doReturn(CompletableFuture.failedFuture(persisterError.exception()))
            .when(persister).readFencedState(any(), anyInt(), any(), any());
        createSharePartition();

        assertFutureThrows(expected.exception().getClass(), sharePartition.maybeInitialize());

        assertEquals(SharePartitionState.FAILED, sharePartition.partitionState());
    }

    @Test
    void testFencedAcknowledgementIsReportedAsNotLeader() {
        initialize();
        acquire();
        when(persister.writeFencedState(any(), any(), isNull(), anyLong(), anyShort()))
            .thenReturn(CompletableFuture.failedFuture(Errors.FENCED_STATE_EPOCH.exception()));

        assertFutureThrows(NotLeaderOrFollowerException.class, sharePartition.acknowledge(MEMBER,
            List.of(new ShareAcknowledgementBatch(10, 14, List.of(AcknowledgeType.ACCEPT.id)))));
    }

    @Test
    void testEvictedSharePartitionDoesNotClaimWriterGeneration() {
        CompletableFuture<ReadShareGroupStateResponseData.PartitionResult> read = new CompletableFuture<>();
        doReturn(read).when(persister).readFencedState(any(), anyInt(), any(), any());
        createSharePartition();
        CompletableFuture<Void> initialized = sharePartition.maybeInitialize();

        sharePartition.markFenced();
        read.complete(persisted.get().duplicate());

        assertFutureThrows(NotLeaderOrFollowerException.class, initialized);
        verify(persister).readFencedState(any(), anyInt(), any(), any());
    }

    @Test
    void testReconciliationCannotUseReadIssuedBeforeStageIsDurable() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), eq(TRANSACTION), eq(42L), eq((short) 7))).thenReturn(write);
        stage(acknowledgements(acquired, (byte) 1));
        persisted.get().setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 0)));

        sharePartition.reconcileTransactionalAcknowledgements();
        write.complete(null);

        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
        verify(persister, times(2)).readFencedState(any(), anyInt(), any(), any());
    }

    @Test
    void testReadFromSupersededWriterFencesHeldState() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();
        persisted.get().setWriterGeneration(Uuid.randomUuid())
            .setStateBatches(List.of(stateBatch(10, 14, RecordState.AVAILABLE, 1)));

        sharePartition.reconcileTransactionalAcknowledgements();

        assertEquals(SharePartitionState.FENCED, sharePartition.partitionState());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
    }

    @Test
    void testInvalidLaterRangeDoesNotPoisonEarlierAcquisition() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        List<TxnShareAcknowledgeRequestData.AcknowledgementBatch> batches = List.of(
            new TxnShareAcknowledgeRequestData.AcknowledgementBatch().setFirstOffset(10).setLastOffset(10)
                .setAcquisitionId(acquired.acquisitionId()).setAcknowledgeTypes(List.of((byte) 1)),
            new TxnShareAcknowledgeRequestData.AcknowledgementBatch().setFirstOffset(11).setLastOffset(11)
                .setAcquisitionId(Uuid.randomUuid()).setAcknowledgeTypes(List.of((byte) 1)));

        assertFutureThrows(InvalidRecordStateException.class, stage(batches));

        InFlightBatch batch = sharePartition.cachedState().get(10L);
        for (long offset = 10; offset <= 14; offset++) {
            assertEquals(RecordState.ACQUIRED, batch.offsetState().get(offset).state());
            assertFalse(batch.offsetState().get(offset).hasOngoingStateTransition());
        }
        verify(persister, never()).writeFencedState(any(), any(), eq(TRANSACTION), anyLong(), anyShort());
    }

    @Test
    void testLogStartMovementDoesNotSubtractPendingTerminalRecords() {
        initialize();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);
        stage(acknowledgements(acquired, (byte) 1)).join();

        sharePartition.updateCacheAndOffsets(12);

        assertEquals(0, sharePartition.deliveryCompleteCount());
        assertTrue(sharePartition.cachedState().get(10L).batchHasOngoingStateTransition());
    }

    @Test
    void testInitialAutoResetFrontierIsDurableBeforeAcquisition() {
        persisted.get().setStartOffset(-1);
        CompletableFuture<Void> baseline = new CompletableFuture<>();
        when(persister.writeFencedState(any(), any(), isNull(), eq(-1L), eq((short) -1))).thenReturn(baseline);
        createSharePartition();

        CompletableFuture<Void> initialized = sharePartition.maybeInitialize();

        assertFalse(initialized.isDone());
        assertEquals(SharePartitionState.INITIALIZING, sharePartition.partitionState());
        assertEquals(0, acquire().count());
        ArgumentCaptor<WriteShareGroupStateRequestData.PartitionData> data =
            ArgumentCaptor.forClass(WriteShareGroupStateRequestData.PartitionData.class);
        verify(persister).writeFencedState(any(), data.capture(), isNull(), eq(-1L), eq((short) -1));
        assertEquals(10, data.getValue().startOffset());
        assertTrue(data.getValue().stateBatches().isEmpty());
        baseline.complete(null);
        initialized.join();
        assertEquals(SharePartitionState.ACTIVE, sharePartition.partitionState());
    }

    @Test
    void testPlainAcknowledgementsWithNoOpStatePersister() {
        createSharePartition(new NoOpStatePersister());
        sharePartition.maybeInitialize().join();
        AcquiredRecords acquired = acquire().acquiredRecords().get(0);

        sharePartition.acknowledge(MEMBER, List.of(new ShareAcknowledgementBatch(10, 14,
            List.of(AcknowledgeType.ACCEPT.id)))).join();

        assertEquals(15, sharePartition.startOffset());
        assertFutureThrows(InvalidRecordStateException.class, stage(acknowledgements(acquired, (byte) 1)));
    }

    @Test
    void testRestoreRejectsPendingRangeBeforePersistedFrontier() {
        persisted.get().setStartOffset(12).setPendingTransactions(List.of(new ReadShareGroupStateResponseData.PendingTransaction()
            .setTransactionalId(TRANSACTION).setProducerId(42).setProducerEpoch((short) 7)
            .setStateBatches(List.of(stateBatch(10, 14, RecordState.ACKNOWLEDGED, 1)))));
        createSharePartition();

        assertFutureThrows(IllegalStateException.class, sharePartition.maybeInitialize());

        assertEquals(SharePartitionState.FAILED, sharePartition.partitionState());
        assertEquals(0, acquire().count());
    }

    @Test
    void testAcquiredRangeCoalescingPreservesDifferentIdentities() {
        Uuid first = Uuid.randomUuid();
        Uuid second = Uuid.randomUuid();
        List<AcquiredRecords> result = new ArrayList<>();
        ShareFetchUtils.accumulateAcquiredRecords(result, List.of(
            new AcquiredRecords().setFirstOffset(10).setLastOffset(10).setDeliveryCount((short) 1).setAcquisitionId(first),
            new AcquiredRecords().setFirstOffset(11).setLastOffset(11).setDeliveryCount((short) 1).setAcquisitionId(second),
            new AcquiredRecords().setFirstOffset(12).setLastOffset(12).setDeliveryCount((short) 1).setAcquisitionId(second)));

        assertEquals(2, result.size());
        assertEquals(first, result.get(0).acquisitionId());
        assertEquals(11, result.get(1).firstOffset());
        assertEquals(12, result.get(1).lastOffset());
        assertEquals(second, result.get(1).acquisitionId());
    }

    private void initialize() {
        createSharePartition();
        sharePartition.maybeInitialize().join();
    }

    private void createSharePartition() {
        createSharePartition(persister);
    }

    private void createSharePartition(Persister persister) {
        sharePartition = new SharePartition(GROUP, PARTITION, 0, 100, 5, 30000, timer, timer.time(), persister,
            metadataProvider, ignored -> { },
            new ShareGroupConfigProvider(groupConfigManager), SharePartitionState.EMPTY,
            listener, mock(SharePartitionMetrics.class), () -> true, dlq, () -> true);
    }

    private ShareAcquiredRecords acquire() {
        return acquire(10);
    }

    private ShareAcquiredRecords acquire(long offset) {
        MemoryRecords records;
        try (MemoryRecordsBuilder builder = memoryRecordsBuilder(offset, 5)) {
            records = builder.build();
        }
        return sharePartition.acquire(MEMBER, ShareAcquireMode.RECORD_LIMIT, 100, 5, offset,
            new FetchPartitionData(Errors.NONE, offset + 5, 0, records, Optional.empty(), OptionalLong.empty(),
                Optional.empty(), OptionalInt.empty(), false), FetchIsolation.HIGH_WATERMARK);
    }

    private CompletableFuture<Void> stage(List<TxnShareAcknowledgeRequestData.AcknowledgementBatch> batches) {
        return sharePartition.acknowledgeTransactional(MEMBER, TRANSACTION, 42L, (short) 7, batches);
    }

    private List<TxnShareAcknowledgeRequestData.AcknowledgementBatch> acknowledgements(AcquiredRecords acquired, byte type) {
        return List.of(new TxnShareAcknowledgeRequestData.AcknowledgementBatch()
            .setFirstOffset(acquired.firstOffset()).setLastOffset(acquired.lastOffset())
            .setAcquisitionId(acquired.acquisitionId()).setAcknowledgeTypes(List.of(type)));
    }

    private List<TxnShareAcknowledgeRequestData.AcknowledgementBatch> acknowledgements(AcquiredRecords acquired, long first, long last) {
        return List.of(new TxnShareAcknowledgeRequestData.AcknowledgementBatch().setFirstOffset(first).setLastOffset(last)
            .setAcquisitionId(acquired.acquisitionId()).setAcknowledgeTypes(List.of(AcknowledgeType.ACCEPT.id)));
    }

    private List<WriteShareGroupStateRequestData.PartitionData> plainWrites() {
        ArgumentCaptor<WriteShareGroupStateRequestData.PartitionData> data =
            ArgumentCaptor.forClass(WriteShareGroupStateRequestData.PartitionData.class);
        verify(persister, atLeastOnce()).writeFencedState(any(), data.capture(), isNull(), eq(-1L), eq((short) -1));
        return data.getAllValues();
    }

    private WriteShareGroupStateRequestData.PartitionData plainWrite() {
        List<WriteShareGroupStateRequestData.PartitionData> writes = plainWrites();
        assertEquals(1, writes.size());
        return writes.get(0);
    }

    private void configureDlqTopic() {
        GroupConfig groupConfig = mock(GroupConfig.class);
        when(groupConfig.errorsDLQTopicName()).thenReturn("dlq");
        when(groupConfigManager.groupConfig(GROUP)).thenReturn(Optional.of(groupConfig));
    }

    private Set<Throwable> deadLetterReasons() {
        ArgumentCaptor<ShareGroupDLQRecordParameter> records = ArgumentCaptor.forClass(ShareGroupDLQRecordParameter.class);
        verify(dlq, atLeastOnce()).enqueue(records.capture());
        return records.getAllValues().stream().map(record -> record.cause().orElseThrow()).collect(Collectors.toSet());
    }

    private ReadShareGroupStateResponseData.StateBatch stateBatch(long first, long last, RecordState state, int count) {
        return new ReadShareGroupStateResponseData.StateBatch().setFirstOffset(first).setLastOffset(last)
            .setDeliveryState(state.id()).setDeliveryCount((short) count);
    }
}
