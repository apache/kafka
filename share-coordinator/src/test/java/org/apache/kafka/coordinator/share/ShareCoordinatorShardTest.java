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

package org.apache.kafka.coordinator.share;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DeleteShareGroupStateRequestData;
import org.apache.kafka.common.message.DeleteShareGroupStateResponseData;
import org.apache.kafka.common.message.InitializeShareGroupStateRequestData;
import org.apache.kafka.common.message.InitializeShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryResponseData;
import org.apache.kafka.common.message.WriteShareGroupStateRequestData;
import org.apache.kafka.common.message.WriteShareGroupStateResponseData;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DeleteShareGroupStateResponse;
import org.apache.kafka.common.requests.InitializeShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateSummaryResponse;
import org.apache.kafka.common.requests.TransactionResult;
import org.apache.kafka.common.requests.WriteShareGroupStateResponse;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetadataImage;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetrics;
import org.apache.kafka.coordinator.common.runtime.CoordinatorMetricsShard;
import org.apache.kafka.coordinator.common.runtime.CoordinatorRecord;
import org.apache.kafka.coordinator.common.runtime.CoordinatorResult;
import org.apache.kafka.coordinator.common.runtime.KRaftCoordinatorMetadataImage;
import org.apache.kafka.coordinator.share.generated.ShareSnapshotKey;
import org.apache.kafka.coordinator.share.generated.ShareSnapshotValue;
import org.apache.kafka.coordinator.share.generated.ShareUpdateKey;
import org.apache.kafka.coordinator.share.generated.ShareUpdateValue;
import org.apache.kafka.coordinator.share.metrics.ShareCoordinatorMetrics;
import org.apache.kafka.image.ClusterImage;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.TopicsImage;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.share.persister.PartitionFactory;
import org.apache.kafka.server.share.persister.PersisterStateBatch;
import org.apache.kafka.timeline.SnapshotRegistry;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("ClassDataAbstractionCoupling")
class ShareCoordinatorShardTest {

    private static final String GROUP_ID = "group1";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final Uuid TOPIC_ID_2 = Uuid.randomUuid();
    private static final int PARTITION = 0;
    private static final long LAST_REDUNDANT_OFFSET = 100L;
    private static final SharePartitionKey SHARE_PARTITION_KEY = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, PARTITION);
    private static final Time TIME = new MockTime();

    public static class ShareCoordinatorShardBuilder {
        private final LogContext logContext = new LogContext();
        private ShareCoordinatorConfig config = null;
        private final CoordinatorMetrics coordinatorMetrics = mock(CoordinatorMetrics.class);
        private final CoordinatorMetricsShard metricsShard = mock(CoordinatorMetricsShard.class);
        private final SnapshotRegistry snapshotRegistry = new SnapshotRegistry(logContext);
        private CoordinatorMetadataImage metadataImage = null;
        private Map<String, String> configOverrides = new HashMap<>();
        ShareCoordinatorOffsetsManager offsetsManager = null;
        private Time time;
        private BooleanSupplier transactionalAcksEnabled = () -> true;

        ShareCoordinatorShard build() {
            if (metadataImage == null) metadataImage = mock(CoordinatorMetadataImage.class, RETURNS_DEEP_STUBS);
            if (offsetsManager == null) {
                offsetsManager = mock(ShareCoordinatorOffsetsManager.class);
                when(offsetsManager.lastRedundantOffset()).thenReturn(Optional.of(LAST_REDUNDANT_OFFSET));
            }
            if (config == null) {
                config = ShareCoordinatorTestConfig.createConfig(ShareCoordinatorTestConfig.testConfigMap(configOverrides));
            }

            ShareCoordinatorShard shard = new ShareCoordinatorShard(
                logContext,
                config,
                coordinatorMetrics,
                metricsShard,
                snapshotRegistry,
                offsetsManager,
                time == null ? TIME : time,
                transactionalAcksEnabled
            );

            var topicMetadata = mock(CoordinatorMetadataImage.TopicMetadata.class);
            when(topicMetadata.partitionCount()).thenReturn(PARTITION + 1);
            when(metadataImage.topicMetadata((Uuid) any())).thenReturn(Optional.of(topicMetadata));
            shard.onMetadataUpdate(null, metadataImage);
            return shard;
        }

        public ShareCoordinatorShardBuilder setConfigOverrides(Map<String, String> configOverrides) {
            this.configOverrides = configOverrides;
            return this;
        }

        public ShareCoordinatorShardBuilder setOffsetsManager(ShareCoordinatorOffsetsManager offsetsManager) {
            this.offsetsManager = offsetsManager;
            return this;
        }

        public ShareCoordinatorShardBuilder setTime(Time time) {
            this.time = time;
            return this;
        }

        public ShareCoordinatorShardBuilder setTransactionalAcksEnabled(BooleanSupplier transactionalAcksEnabled) {
            this.transactionalAcksEnabled = transactionalAcksEnabled;
            return this;
        }
    }

    private void writeAndReplayDefaultRecord(ShareCoordinatorShard shard) {
        writeAndReplayRecord(shard, 0);
    }

    private void writeAndReplayRecord(ShareCoordinatorShard shard, int leaderEpoch) {
        // Read is necessary before write!
        ReadShareGroupStateRequestData readRequest = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(leaderEpoch)
                ))
            ));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(readRequest);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        int readStateEpoch = result.response().results().get(0).partitions().get(0).stateEpoch();
        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(0)
                    .setStateEpoch(readStateEpoch)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result2 = shard.writeState(request);

        shard.replay(0L, 0L, (short) 0, result2.records().get(0));
    }

    private ShareCoordinatorShard shard;

    @BeforeEach
    public void setUp() {
        shard = new ShareCoordinatorShardBuilder().build();
    }

    @Test
    public void testReplayWithShareSnapshot() {
        long offset = 0;
        long producerId = 0;
        short producerEpoch = 0;

        int leaderEpoch = 1;

        SharePartitionKey shareCoordinatorKey = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, PARTITION);

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(PARTITION),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        CoordinatorRecord record2 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(PARTITION),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(1)
                    .setStateEpoch(1)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(13)
                    .setLeaderEpoch(leaderEpoch + 1)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(11)
                            .setLastOffset(12)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        // First replay should populate values in otherwise empty shareStateMap and leaderMap.
        shard.replay(offset, producerId, producerEpoch, record1);

        assertEquals(groupOffset(record1.value().message()),
            shard.getShareStateMapValue(shareCoordinatorKey));
        assertEquals(leaderEpoch, shard.getLeaderMapValue(shareCoordinatorKey));


        // Second replay should update the existing values in shareStateMap and leaderMap.
        shard.replay(offset + 1, producerId, producerEpoch, record2);

        assertEquals(groupOffset(record2.value().message()), shard.getShareStateMapValue(shareCoordinatorKey));
        assertEquals(leaderEpoch + 1, shard.getLeaderMapValue(shareCoordinatorKey));
    }

    @Test
    public void testWriteFailsOnUninitializedPartition() {
        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, PARTITION,
            Errors.INVALID_REQUEST,
            ShareCoordinatorShard.WRITE_UNINITIALIZED_SHARE_PARTITION.getMessage()
        );
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateSuccess() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayRecord(shard, 0);

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertEquals(groupOffset(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request.topics().get(0).partitions().get(0), TIME.milliseconds())
        ).value().message()), shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard(), times(3)).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);
    }

    @Test
    public void testSubsequentWriteStateSnapshotEpochUpdatesSuccessfully() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayRecord(shard, 0);

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        WriteShareGroupStateRequestData request2 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(21)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(11)
                        .setLastOffset(20)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request1.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertEquals(groupOffset(expectedRecords.get(0).value().message()),
            shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));

        result = shard.writeState(request2);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        // The snapshot epoch here will be 1 since this is a snapshot update record,
        // and it refers to parent share snapshot.
        expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request2.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        ShareGroupOffset incrementalUpdate = groupOffset(expectedRecords.get(0).value().message());
        ShareGroupOffset combinedState = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        assertEquals(incrementalUpdate.snapshotEpoch(), combinedState.snapshotEpoch());
        assertEquals(incrementalUpdate.leaderEpoch(), combinedState.leaderEpoch());
        assertEquals(incrementalUpdate.startOffset(), combinedState.startOffset());
        // The batches should have combined to 1 since same state.
        assertEquals(List.of(new PersisterStateBatch(0, 20, (byte) 0, (short) 1)),
            combinedState.stateBatches());
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateInvalidPartitionRequestData() {
        int partition = -1;

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(partition)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_PARTITION_ID.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateInvalidLeaderEpochRequestData() {
        int leaderEpoch = -1;

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_LEADER_EPOCH.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateInvalidStateEpochRequestData() {
        int stateEpoch = -1;

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(stateEpoch)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_STATE_EPOCH.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateInvalidStateBatchRequestData() {
        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(10)
                        .setLastOffset(5)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.INVALID_REQUEST, ShareCoordinatorShard.INVALID_STATE_BATCH.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteNullMetadataImage() {
        initSharePartition(shard, SHARE_PARTITION_KEY);

        shard.onMetadataUpdate(null, null);

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        assertEquals(-1, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateFencedLeaderEpochError() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayRecord(shard, 1);

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, PARTITION, Errors.FENCED_LEADER_EPOCH, Errors.FENCED_LEADER_EPOCH.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        assertEquals(1, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testWriteStateFencedStateEpochError() {
        initSharePartition(shard, SHARE_PARTITION_KEY, 1);

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(0)   // Lower state epoch in the second request.
                    .setLeaderEpoch(5)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(11)
                        .setLastOffset(20)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, PARTITION, Errors.FENCED_STATE_EPOCH, Errors.FENCED_STATE_EPOCH.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        assertNotEquals(5, shard.getLeaderMapValue(SHARE_PARTITION_KEY));

        // No changes to the stateEpochMap.
        assertEquals(1, shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
    }

    /**
     * The test validates that if a previous write state request with higher start offset
     * had been applied to the state machine, then a subsequent write request
     * on the same share partition key with lower start offset will have the start offset value
     * superseded by the previous higher value.
     * <p>
     * For example,
     * req1: {
     *  startOffset: 5,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  stateBatches: [(11, 20, 1, ARCHIVED)]
     * }
     * <p>
     * req2: {
     *  startOffset: 2,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  stateBatches: [(0, 20, 1, AVAILABLE)]
     * }
     * <p>
     * Then, final state would be
     * result: {
     *  startOffset: 5,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  stateBatches: [(5, 10, 1, AVAILABLE), (11, 20, 1, ARCHIVED)]
     * }
     *
     */
    @Test
    public void testWriteStateDiscardsStartOffsetRegression() {
        initSharePartition(shard, SHARE_PARTITION_KEY, 5);
        writeAndReplayRecord(shard, 3);
        int request1StartOffset = 5;
        int request2StartOffset = 2;

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request1StartOffset)
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(11)
                        .setLastOffset(20)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 4)))))));

        WriteShareGroupStateRequestData request2 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request2StartOffset)  // Lower start offset in second request
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)  // First offset lower than in request1
                        .setLastOffset(20)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request1.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        // Verify request2
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result2 = shard.writeState(request2);
        shard.replay(0L, 0L, (short) 0, result2.records().get(0));

        WriteShareGroupStateResponseData expectedData2 = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords2 = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request2.topics().get(0).partitions().get(0), TIME.milliseconds()).builderSupplier()
                .setStartOffset(request1StartOffset)
                .setStateBatches(List.of(new PersisterStateBatch(request1StartOffset, 20, (byte) 0, (short) 1)))
                .build()
        ));

        assertEquals(expectedData2, result2.response());
        assertEquals(expectedRecords2, result2.records());

        ShareGroupOffset expectedFinalValue = new ShareGroupOffset.Builder()
            .setStartOffset(request1StartOffset)
            .setStateEpoch(5)
            .setLeaderEpoch(3)
            .setDeliveryCompleteCount(10)
            .setStateBatches(List.of(
                new PersisterStateBatch(5, 10, (byte) 0, (short) 1),
                new PersisterStateBatch(11, 20, (byte) 4, (short) 1)
            ))
            .build();

        assertEquals(expectedFinalValue, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    /**
     * This test validates that the delivery complete count advances correctly, in relation to
     * start offset.
     * case 1: incoming request start offset > current state
     * <p>
     * For example,
     * req1: {
     *  startOffset: 5,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 10
     *  stateBatches: []
     * }
     * <p>
     * req2: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 4
     *  stateBatches: []
     * }
     * <p>
     * Then, final state would be
     * result: {
     *  startOffset: 5,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 4    // req2 delivery count preferred as start offset advanced
     *  stateBatches: []
     * }
     *
     */
    @Test
    public void testWriteStateDiscardsDeliveryCompleteCountRegressionIncomingStartOffsetGreater() {
        initSharePartition(shard, SHARE_PARTITION_KEY, 5);
        writeAndReplayRecord(shard, 3);
        int request1StartOffset = 5;
        int request2StartOffset = 11;
        int request2DeliveryCompleteCount = 4;

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request1StartOffset)
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        WriteShareGroupStateRequestData request2 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request2StartOffset)    // higher start offset than req1
                    .setDeliveryCompleteCount(request2DeliveryCompleteCount)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request1.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        // Verify request2
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result2 = shard.writeState(request2);
        shard.replay(0L, 0L, (short) 0, result2.records().get(0));

        WriteShareGroupStateResponseData expectedData2 = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords2 = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request2.topics().get(0).partitions().get(0), TIME.milliseconds()).builderSupplier()
                .setStartOffset(request2StartOffset)
                .setDeliveryCompleteCount(request2DeliveryCompleteCount)
                .build()
        ));

        assertEquals(expectedData2, result2.response());
        assertEquals(expectedRecords2, result2.records());

        ShareGroupOffset expectedFinalValue = new ShareGroupOffset.Builder()
            .setStartOffset(request2StartOffset)
            .setStateEpoch(5)
            .setLeaderEpoch(3)
            .setDeliveryCompleteCount(request2DeliveryCompleteCount)
            .setStateBatches(List.of())
            .build();

        assertEquals(expectedFinalValue, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    /**
     * This test validates that the delivery complete count advances correctly, in relation to
     * start offset.
     * case 1: incoming request start offset > current state
     * <p>
     * For example,
     * req1: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 10
     *  stateBatches: []
     * }
     * <p>
     * req2: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 5
     *  stateBatches: []
     * }
     * <p>
     * Then, final state would be
     * result: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 10    // req1 delivery count preferred as start offsets equal
     *  stateBatches: []
     * }
     *
     */
    @Test
    public void testWriteStateDiscardsDeliveryCompleteCountRegressionIncomingStartOffsetEqual() {
        initSharePartition(shard, SHARE_PARTITION_KEY, 5);
        writeAndReplayRecord(shard, 3);
        int request1StartOffset = 11;
        int request2StartOffset = 11;
        int request1DeliveryCompleteCount = 10;
        int request2DeliveryCompleteCount = 5;

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request1StartOffset)
                    .setDeliveryCompleteCount(request1DeliveryCompleteCount)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        WriteShareGroupStateRequestData request2 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request2StartOffset)    // same start offset than req1
                    .setDeliveryCompleteCount(request2DeliveryCompleteCount)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request1.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        // Verify request2
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result2 = shard.writeState(request2);
        shard.replay(0L, 0L, (short) 0, result2.records().get(0));

        WriteShareGroupStateResponseData expectedData2 = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords2 = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request2.topics().get(0).partitions().get(0), TIME.milliseconds()).builderSupplier()
                .setStartOffset(request2StartOffset)
                .setDeliveryCompleteCount(request1DeliveryCompleteCount)
                .build()
        ));

        assertEquals(expectedData2, result2.response());
        assertEquals(expectedRecords2, result2.records());

        ShareGroupOffset expectedFinalValue = new ShareGroupOffset.Builder()
            .setStartOffset(request2StartOffset)
            .setStateEpoch(5)
            .setLeaderEpoch(3)
            .setDeliveryCompleteCount(request1DeliveryCompleteCount)
            .setStateBatches(List.of())
            .build();

        assertEquals(expectedFinalValue, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    /**
     * This test validates that the delivery complete count advances correctly, in relation to
     * start offset.
     * case 1: incoming request start offset > current state
     * <p>
     * For example,
     * req1: {
     *  startOffset: 15,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 10
     *  stateBatches: []
     * }
     * <p>
     * req2: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 20
     *  stateBatches: []
     * }
     * <p>
     * Then, final state would be
     * result: {
     *  startOffset: 11,
     *  stateEpoch: 5,
     *  leaderEpoch: 3,
     *  deliveryCompleteCount: 10    // req1 delivery count preferred as incoming start offset smaller
     *  stateBatches: []
     * }
     *
     */
    @Test
    public void testWriteStateDiscardsDeliveryCompleteCountRegressionIncomingStartOffsetSmaller() {
        initSharePartition(shard, SHARE_PARTITION_KEY, 5);
        writeAndReplayRecord(shard, 3);
        int request1StartOffset = 15;
        int request2StartOffset = 11;
        int request1DeliveryCompleteCount = 10;
        int request2DeliveryCompleteCount = 20;

        WriteShareGroupStateRequestData request1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request1StartOffset)
                    .setDeliveryCompleteCount(request1DeliveryCompleteCount)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        WriteShareGroupStateRequestData request2 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(request2StartOffset)    // same start offset than req1
                    .setDeliveryCompleteCount(request2DeliveryCompleteCount)
                    .setStateEpoch(5)
                    .setLeaderEpoch(3)
                    .setStateBatches(List.of())))));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request1);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request1.topics().get(0).partitions().get(0), TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        // Verify request2
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result2 = shard.writeState(request2);
        shard.replay(0L, 0L, (short) 0, result2.records().get(0));

        WriteShareGroupStateResponseData expectedData2 = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords2 = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request2.topics().get(0).partitions().get(0), TIME.milliseconds()).builderSupplier()
                .setStartOffset(request1StartOffset)
                .setDeliveryCompleteCount(request1DeliveryCompleteCount)
                .build()
        ));

        assertEquals(expectedData2, result2.response());
        assertEquals(expectedRecords2, result2.records());

        ShareGroupOffset expectedFinalValue = new ShareGroupOffset.Builder()
            .setStartOffset(request1StartOffset)
            .setStateEpoch(5)
            .setLeaderEpoch(3)
            .setDeliveryCompleteCount(request1DeliveryCompleteCount)
            .setStateBatches(List.of())
            .build();

        assertEquals(expectedFinalValue, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadFailsOnUninitializedPartition() {
        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(1)))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        assertEquals(ReadShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID,
            PARTITION,
            Errors.INVALID_REQUEST,
            ShareCoordinatorShard.READ_UNINITIALIZED_SHARE_PARTITION.getMessage()
        ), result.response());

        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadStateSuccess() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);

        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(1)))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        assertEquals(ReadShareGroupStateResponse.toResponseData(
            TOPIC_ID,
            PARTITION,
            0,
            0,
            List.of(new ReadShareGroupStateResponseData.StateBatch()
                .setFirstOffset(0)
                .setLastOffset(10)
                .setDeliveryCount((short) 1)
                .setDeliveryState((byte) 0)
            )
        ), result.response());

        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadStateSummarySuccess() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);

        ReadShareGroupStateSummaryRequestData request = new ReadShareGroupStateSummaryRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateSummaryRequestData.ReadStateSummaryData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateSummaryRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(1)))));

        CoordinatorResult<ReadShareGroupStateSummaryResponseData, CoordinatorRecord> result = shard.readStateSummary(request);

        assertEquals(ReadShareGroupStateSummaryResponse.toResponseData(
            TOPIC_ID,
            PARTITION,
            0,
            0,
            0,
            0
        ), result.response());

        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadStateInvalidRequestData() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);

        int partition = -1;
        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(partition)
                    .setLeaderEpoch(5)))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        ReadShareGroupStateResponseData expectedData = ReadShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_PARTITION_ID.getMessage());

        assertEquals(expectedData, result.response());

        // Leader epoch should not be changed because the request failed.
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadStateSummaryInvalidRequestData() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);

        int partition = -1;
        ReadShareGroupStateSummaryRequestData request = new ReadShareGroupStateSummaryRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateSummaryRequestData.ReadStateSummaryData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateSummaryRequestData.PartitionData()
                    .setPartition(partition)
                    .setLeaderEpoch(5)))));

        CoordinatorResult<ReadShareGroupStateSummaryResponseData, CoordinatorRecord> result = shard.readStateSummary(request);

        ReadShareGroupStateSummaryResponseData expectedData = ReadShareGroupStateSummaryResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_PARTITION_ID.getMessage());

        assertEquals(expectedData, result.response());

        // Leader epoch should not be changed because the request failed.
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadNullMetadataImage() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);

        shard.onMetadataUpdate(null, null);

        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(0)
                    .setLeaderEpoch(5)))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        ReadShareGroupStateResponseData expectedData = ReadShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());

        assertEquals(expectedData, result.response());

        // Leader epoch should not be changed because the request failed.
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testReadStateFencedLeaderEpochError() {
        initSharePartition(shard, SHARE_PARTITION_KEY);

        int leaderEpoch = 5;
        writeAndReplayRecord(shard, leaderEpoch); // leaderEpoch in the leaderMap will be 5.

        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(3))))); // Lower leaderEpoch than the one stored in leaderMap.

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        ReadShareGroupStateResponseData expectedData = ReadShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID,
            PARTITION,
            Errors.FENCED_LEADER_EPOCH,
            Errors.FENCED_LEADER_EPOCH.message());

        assertEquals(expectedData, result.response());

        assertEquals(leaderEpoch, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testNonSequentialBatchUpdates() {
        //        startOffset: 100
        //        Batch1 {
        //            firstOffset: 100
        //            lastOffset: 109
        //            deliverState: Acquired
        //            deliverCount: 1
        //        }
        //        Batch2 {
        //            firstOffset: 110
        //            lastOffset: 119
        //            deliverState: Acquired
        //            deliverCount: 2
        //        }
        //        Batch3 {
        //            firstOffset: 120
        //            lastOffset: 129
        //            deliverState: Acquired
        //            deliverCount: 0
        //        }
        //
        //        -Share leader acks batch 1 and sends the state of batch 1 to Share Coordinator.
        //        -Share leader advances startOffset to 110.
        //        -Share leader acks batch 3 and sends the new startOffset and the state of batch 3 to share coordinator.
        //        -Share coordinator writes the snapshot with startOffset 110 and batch 3.
        //        -batch2 should NOT be lost
        shard = new ShareCoordinatorShardBuilder()
            .setConfigOverrides(Map.of(ShareCoordinatorConfig.SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT_CONFIG, "0"))
            .build();

        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayRecord(shard, 0);

        // Set initial state.
        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(100)
                    .setDeliveryCompleteCount(0)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(
                        new WriteShareGroupStateRequestData.StateBatch()    //b1
                            .setFirstOffset(100)
                            .setLastOffset(109)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 1),   //acquired
                        new WriteShareGroupStateRequestData.StateBatch()    //b2
                            .setFirstOffset(110)
                            .setLastOffset(119)
                            .setDeliveryCount((short) 2)
                            .setDeliveryState((byte) 1),   //acquired
                        new WriteShareGroupStateRequestData.StateBatch()    //b3
                            .setFirstOffset(120)
                            .setLastOffset(129)
                            .setDeliveryCount((short) 0)
                            .setDeliveryState((byte) 1)))   //acquired
                ))
            ));

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedData = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request.topics().get(0).partitions().get(0), 3, TIME.milliseconds())
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertEquals(groupOffset(ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(request.topics().get(0).partitions().get(0), 3, TIME.milliseconds())
        ).value().message()), shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard(), times(3)).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);

        // Acknowledge b1.
        WriteShareGroupStateRequestData requestUpdateB1 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(-1)
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(
                        new WriteShareGroupStateRequestData.StateBatch()    //b1
                            .setFirstOffset(100)
                            .setLastOffset(109)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 2)))   // Acked
                ))
            ));

        result = shard.writeState(requestUpdateB1);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Ack batch 3 and move start offset.
        WriteShareGroupStateRequestData requestUpdateStartOffsetAndB3 = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(110)    // 100 -> 110
                    .setDeliveryCompleteCount(10)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(
                        new WriteShareGroupStateRequestData.StateBatch()    //b3
                            .setFirstOffset(120)
                            .setLastOffset(129)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 2)))   //Acked
                ))
            ));

        result = shard.writeState(requestUpdateStartOffsetAndB3);
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        WriteShareGroupStateResponseData expectedDataFinal = WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        ShareGroupOffset offsetFinal = new ShareGroupOffset.Builder()
            .setStartOffset(110)
            .setDeliveryCompleteCount(10)
            .setLeaderEpoch(0)
            .setStateEpoch(0)
            .setSnapshotEpoch(5)    // since subsequent share snapshot
            .setStateBatches(List.of(
                new PersisterStateBatch(110, 119, (byte) 1, (short) 2),  // b2 not lost
                new PersisterStateBatch(120, 129, (byte) 2, (short) 1)
            ))
            .setCreateTimestamp(TIME.milliseconds())
            .setWriteTimestamp(TIME.milliseconds())
            .build();
        List<CoordinatorRecord> expectedRecordsFinal = List.of(ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, offsetFinal
        ));

        assertEquals(expectedDataFinal, result.response());
        assertEquals(expectedRecordsFinal, result.records());

        assertEquals(groupOffset(ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, offsetFinal
        ).value().message()), shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(0, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard(), times(5)).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);
    }

    @Test
    public void testSnapshotUpdateCountBoundary() {
        shard = new ShareCoordinatorShardBuilder()
            .setConfigOverrides(Map.of(ShareCoordinatorConfig.SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT_CONFIG, "2"))
            .build();

        initSharePartition(shard, SHARE_PARTITION_KEY);

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(0)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        // Write 1: update count 0 < limit 2, should produce update record.
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);
        assertInstanceOf(ShareUpdateKey.class, result.records().get(0).key());
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Write 2: update count 1 < limit 2, should produce update record.
        result = shard.writeState(request);
        assertInstanceOf(ShareUpdateKey.class, result.records().get(0).key());
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Write 3: update count 2 >= limit 2, should produce snapshot record.
        result = shard.writeState(request);
        assertInstanceOf(ShareSnapshotKey.class, result.records().get(0).key());
    }

    @Test
    public void testLastRedundantOffset() {
        ShareCoordinatorOffsetsManager manager = mock(ShareCoordinatorOffsetsManager.class);
        shard = new ShareCoordinatorShardBuilder()
            .setOffsetsManager(manager)
            .build();

        when(manager.lastRedundantOffset()).thenReturn(Optional.of(10L));
        assertEquals(new CoordinatorResult<>(List.of(), Optional.of(10L)), shard.lastRedundantOffset());
    }

    @Test
    public void testReadStateLeaderEpochUpdateSuccess() {
        initSharePartition(shard, SHARE_PARTITION_KEY);

        ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(2)
                ))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request);

        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        ReadShareGroupStateResponseData expectedData = ReadShareGroupStateResponse.toResponseData(
            TOPIC_ID, PARTITION,
            PartitionFactory.UNINITIALIZED_START_OFFSET,
            PartitionFactory.DEFAULT_STATE_EPOCH,
            List.of());
        List<CoordinatorRecord> expectedRecords = List.of(ShareCoordinatorRecordHelpers.newShareUpdateRecord(
            GROUP_ID, TOPIC_ID, PARTITION, new ShareGroupOffset.Builder()
                .setStartOffset(PartitionFactory.UNINITIALIZED_START_OFFSET)
                .setDeliveryCompleteCount(PartitionFactory.UNINITIALIZED_DELIVERY_COMPLETE_COUNT)
                .setLeaderEpoch(2)
                .setStateBatches(List.of())
                .setSnapshotEpoch(0)
                .setStateEpoch(PartitionFactory.DEFAULT_STATE_EPOCH)
                .setCreateTimestamp(TIME.milliseconds())
                .setWriteTimestamp(TIME.milliseconds())
                .build()
        ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertEquals(groupOffset(expectedRecords.get(0).value().message()), shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(2, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard()).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);
    }

    @Test
    public void testReadStateLeaderEpochUpdateNoUpdate() {
        initSharePartition(shard, SHARE_PARTITION_KEY);

        ReadShareGroupStateRequestData request1 = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(2)
                ))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request1);
        assertFalse(result.records().isEmpty());    // Record generated.

        // Apply record to update soft state.
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        ReadShareGroupStateRequestData request2 = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(2)
                ))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result2 = shard.readStateAndMaybeUpdateLeaderEpoch(request2);

        assertTrue(result2.records().isEmpty());    // Leader epoch same - no update.
        assertEquals(Errors.NONE.code(), result2.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(2, shard.getLeaderMapValue(SHARE_PARTITION_KEY));

        ReadShareGroupStateRequestData request3 = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(2)
                ))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result3 = shard.readStateAndMaybeUpdateLeaderEpoch(request3);

        assertTrue(result3.records().isEmpty());    // Same leader epoch - no update.
        assertEquals(Errors.NONE.code(), result3.response().results().get(0).partitions().get(0).errorCode());
        assertEquals(2, shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard()).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);
    }

    @Test
    public void testReadStateNegativeLeaderEpochDisallowed() {
        ReadShareGroupStateRequestData request1 = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(-1)
                ))));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> result = shard.readStateAndMaybeUpdateLeaderEpoch(request1);
        short errCode = result.response().results().get(0).partitions().get(0).errorCode();
        String errMessage = result.response().results().get(0).partitions().get(0).errorMessage();

        assertEquals(Errors.INVALID_REQUEST.code(), errCode);
        assertEquals(ShareCoordinatorShard.NEGATIVE_LEADER_EPOCH.getMessage(), errMessage);
        assertTrue(result.records().isEmpty());    // Record not generated.

        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        verify(shard.getMetricsShard(), times(0)).record(ShareCoordinatorMetrics.SHARE_COORDINATOR_WRITE_SENSOR_NAME);
    }

    @Test
    public void testDeleteStateSuccess() {
        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)))));

        // Apply a record to the state machine so that delete can be verified.
        CoordinatorRecord record = ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID,
            TOPIC_ID,
            PARTITION,
            new ShareGroupOffset.Builder()
                .setSnapshotEpoch(0)
                .setStateEpoch(0)
                .setLeaderEpoch(0)
                .setStateBatches(List.of(
                        new PersisterStateBatch(
                            0,
                            10,
                            (byte) 0,
                            (short) 1
                        )
                    )
                )
                .build()
        );
        shard.replay(0L, 0L, (short) 0, record);
        assertNotNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNotNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        assertNotNull(shard.getStateEpochMapValue(SHARE_PARTITION_KEY));

        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        // Apply tombstone.
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(
                GROUP_ID, TOPIC_ID, PARTITION)
        );

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testDeleteStateUninitializedRecord() {
        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)))));

        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getLeaderMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getStateEpochMapValue(SHARE_PARTITION_KEY));

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);

        assertEquals(expectedData, result.response());
        assertEquals(List.of(), result.records());
    }

    @Test
    public void testDeleteStateInvalidRequestData() {
        // invalid partition
        int partition = -1;

        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(partition)))));

        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_PARTITION_ID.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        assertEquals(expectedRecords, result.records());
    }

    @Test
    public void testDeleteNullMetadataImage() {
        shard.onMetadataUpdate(null, null);

        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)))));

        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
    }

    @Test
    public void testDeleteTopicIdNonExistentInMetadataImage() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));

        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)))));

        // topic id not found in cache
        TopicsImage topicsImage = mock(TopicsImage.class);
        when(topicsImage.getTopic(eq(TOPIC_ID))).thenReturn(
            null
        );
        when(image.topics()).thenReturn(
            topicsImage
        );
        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        verify(topicsImage, times(1)).getTopic(eq(TOPIC_ID));
    }

    @Test
    public void testDeletePartitionIdNonExistentInMetadataImage() {
        MetadataImage image = mock(MetadataImage.class);
        when(image.cluster()).thenReturn(mock(ClusterImage.class));
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));

        DeleteShareGroupStateRequestData request = new DeleteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData()
                    .setPartition(0)))));

        // topic id found in cache
        TopicsImage topicsImage = mock(TopicsImage.class);
        TopicImage topicImage = mock(TopicImage.class);
        when(topicImage.partitions()).thenReturn(Map.of());
        when(topicsImage.getTopic(eq(TOPIC_ID))).thenReturn(topicImage);
        when(image.topics()).thenReturn(topicsImage);

        // partition id not found
        when(topicsImage.getPartition(eq(TOPIC_ID), eq(0))).thenReturn(
            null
        );
        CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> result = shard.deleteState(request);

        DeleteShareGroupStateResponseData expectedData = DeleteShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        verify(topicsImage, times(1)).getTopic(eq(TOPIC_ID));
        verify(topicImage, times(1)).partitions();
    }

    @Test
    public void testInitializeStateSuccess() {
        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION)
            .setStartOffset(10)
            .setStateEpoch(5);

        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNull(shard.getStateEpochMapValue(SHARE_PARTITION_KEY));

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);
        result.records().forEach(record -> shard.replay(0L, 0L, (short) 0, record));

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);
        List<CoordinatorRecord> expectedRecords = List.of(
            ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
                GROUP_ID, TOPIC_ID, PARTITION, ShareGroupOffset.fromRequest(partitionData, TIME.milliseconds())
            ));

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        assertNotNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertNotNull(shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testInitializeStateIdempotent() {
        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION)
            .setStartOffset(10)
            .setStateEpoch(5);

        // First call initializes the state and writes a record.
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);
        result.records().forEach(record -> shard.replay(0L, 0L, (short) 0, record));

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION);

        assertEquals(expectedData, result.response());
        assertEquals(1, result.records().size());

        ShareGroupOffset stateAfterFirstCall = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        Integer stateEpochAfterFirstCall = shard.getStateEpochMapValue(SHARE_PARTITION_KEY);
        assertNotNull(stateAfterFirstCall);
        assertNotNull(stateEpochAfterFirstCall);

        // A retry of the exact same request (same stateEpoch and startOffset) should be
        // treated as a no-op -- it should return the same successful response but generate
        // no new record, and the in-memory state should remain unchanged.
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> retryResult = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        assertEquals(expectedData, retryResult.response());
        assertEquals(List.of(), retryResult.records());

        assertEquals(stateAfterFirstCall, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(stateEpochAfterFirstCall, shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testInitializeStateRetryPreservesConsumptionProgress() {
        // New partitions of an already-known topic are initialized at offset zero.
        InitializeShareGroupStateRequestData.PartitionData initializeRequest = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION)
            .setStartOffset(0)
            .setStateEpoch(5);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> initializeResult =
            shard.initializeState(GROUP_ID, TOPIC_ID, initializeRequest);
        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION), initializeResult.response());
        initializeResult.records().forEach(record -> shard.replay(0L, 0L, (short) 0, record));

        ReadShareGroupStateRequestData readRequest = new ReadShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new ReadShareGroupStateRequestData.ReadStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new ReadShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setLeaderEpoch(1)))));
        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> readResult =
            shard.readStateAndMaybeUpdateLeaderEpoch(readRequest);
        assertEquals(Errors.NONE.code(), readResult.response().results().get(0).partitions().get(0).errorCode());
        readResult.records().forEach(record -> shard.replay(1L, 0L, (short) 0, record));

        // Consumption advances the start offset and persists acknowledgements without changing the state epoch.
        WriteShareGroupStateRequestData writeRequest = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStateEpoch(5)
                    .setLeaderEpoch(1)
                    .setStartOffset(20)
                    .setDeliveryCompleteCount(5)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(25)
                        .setLastOffset(29)
                        .setDeliveryState((byte) 2)
                        .setDeliveryCount((short) 1)))))));
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> writeResult = shard.writeState(writeRequest);
        assertEquals(WriteShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION), writeResult.response());
        writeResult.records().forEach(record -> shard.replay(2L, 0L, (short) 0, record));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> readBeforeRetryResult =
            shard.readStateAndMaybeUpdateLeaderEpoch(readRequest);
        assertEquals(List.of(), readBeforeRetryResult.records());
        ReadShareGroupStateResponseData.PartitionResult stateBeforeRetry =
            readBeforeRetryResult.response().results().get(0).partitions().get(0);
        assertEquals(20, stateBeforeRetry.startOffset());
        assertEquals(1, stateBeforeRetry.stateBatches().size());
        int deliveryCompleteCountBeforeRetry = shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount();
        assertEquals(5, deliveryCompleteCountBeforeRetry);

        // A delayed retry from an overlapping initialization must preserve the state already consumed.
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> retryResult =
            shard.initializeState(GROUP_ID, TOPIC_ID, initializeRequest);
        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION), retryResult.response());
        retryResult.records().forEach(record -> shard.replay(3L, 0L, (short) 0, record));

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> readAfterRetryResult =
            shard.readStateAndMaybeUpdateLeaderEpoch(readRequest);
        assertEquals(List.of(), readAfterRetryResult.records());
        ReadShareGroupStateResponseData.PartitionResult stateAfterRetry =
            readAfterRetryResult.response().results().get(0).partitions().get(0);
        assertAll(
            () -> assertEquals(stateBeforeRetry.startOffset(), stateAfterRetry.startOffset(), "Start offset must not regress"),
            () -> assertEquals(stateBeforeRetry.stateBatches(), stateAfterRetry.stateBatches(), "Persisted acknowledgements must be preserved"),
            () -> assertEquals(deliveryCompleteCountBeforeRetry, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount(),
                "Delivery complete count must be preserved")
        );
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 10, 20})
    public void testInitializeStateSameEpochPreservesState(long startOffset) {
        ShareGroupOffset currentState = new ShareGroupOffset.Builder()
            .setStateEpoch(5)
            .setSnapshotEpoch(7)
            .setLeaderEpoch(2)
            .setStartOffset(10)
            .setDeliveryCompleteCount(5)
            .setStateBatches(List.of(new PersisterStateBatch(25, 29, (byte) 2, (short) 1)))
            .build();
        shard.replay(0L, 0L, (short) 0, ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, currentState));

        // Consumption can change the offset while initialization retries retain the same epoch.
        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION)
            .setStartOffset(startOffset)
            .setStateEpoch(5);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);
        result.records().forEach(record -> shard.replay(1L, 0L, (short) 0, record));

        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION), result.response());
        assertEquals(List.of(), result.records());
        assertEquals(currentState, shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertEquals(5, shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0, 10, 20})
    public void testInitializeStateHigherEpochResetsState(long startOffset) {
        ShareGroupOffset currentState = new ShareGroupOffset.Builder()
            .setStateEpoch(5)
            .setSnapshotEpoch(7)
            .setLeaderEpoch(2)
            .setStartOffset(10)
            .setDeliveryCompleteCount(5)
            .setStateBatches(List.of(new PersisterStateBatch(25, 29, (byte) 2, (short) 1)))
            .build();
        shard.replay(0L, 0L, (short) 0, ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, PARTITION, currentState));

        // Administrative offset resets use a new epoch, including resets to the same offset.
        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION)
            .setStartOffset(startOffset)
            .setStateEpoch(6);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);
        assertEquals(InitializeShareGroupStateResponse.toResponseData(TOPIC_ID, PARTITION), result.response());
        assertEquals(1, result.records().size());
        result.records().forEach(record -> shard.replay(1L, 0L, (short) 0, record));

        ShareGroupOffset resetState = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        assertEquals(6, shard.getStateEpochMapValue(SHARE_PARTITION_KEY));
        assertEquals(6, resetState.stateEpoch());
        assertEquals(8, resetState.snapshotEpoch());
        assertEquals(0, resetState.leaderEpoch());
        assertEquals(startOffset, resetState.startOffset());
        assertEquals(startOffset == PartitionFactory.UNINITIALIZED_START_OFFSET ?
            PartitionFactory.UNINITIALIZED_DELIVERY_COMPLETE_COUNT : 0, resetState.deliveryCompleteCount());
        assertEquals(List.of(), resetState.stateBatches());
    }

    @Test
    public void testInitializeStateInvalidRequestData() {
        // invalid partition
        int partition = -1;

        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(partition);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_PARTITION_ID.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());

        // invalid state epoch
        partition = 0;
        shard.replay(0L, 0L, (short) 0, ShareCoordinatorRecordHelpers.newShareSnapshotRecord(
            GROUP_ID, TOPIC_ID, partition, new ShareGroupOffset.Builder()
                .setStateEpoch(5)
                .setSnapshotEpoch(0)
                .setStateBatches(List.of())
                .build()
        ));

        partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(partition);

        result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, partition, Errors.FENCED_STATE_EPOCH, Errors.FENCED_STATE_EPOCH.exception().getMessage());
        expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
    }

    @Test
    public void testInitializeStateInvalidStateEpochRequestData() {
        // invalid stateEpoch
        int stateEpoch = -1;

        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(0)
            .setStateEpoch(stateEpoch)
            .setStartOffset(1);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.INVALID_REQUEST, ShareCoordinatorShard.NEGATIVE_STATE_EPOCH.getMessage());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
    }

    @Test
    public void testInitializeNullMetadataImage() {
        shard.onMetadataUpdate(null, null);

        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(0);

        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
    }

    @Test
    public void testInitializeTopicIdNonExistentInMetadataImage() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));

        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(0);

        // topic id not found in cache
        TopicsImage topicsImage = mock(TopicsImage.class);
        when(topicsImage.getTopic(eq(TOPIC_ID))).thenReturn(null);
        when(image.topics()).thenReturn(topicsImage);
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        verify(topicsImage, times(1)).getTopic(eq(TOPIC_ID));
    }

    @Test
    public void testInitializePartitionIdNonExistentInMetadataImage() {
        MetadataImage image = mock(MetadataImage.class);
        when(image.cluster()).thenReturn(mock(ClusterImage.class));
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));

        InitializeShareGroupStateRequestData.PartitionData partitionData = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(0);

        // topic id found in cache
        TopicImage topicImage = mock(TopicImage.class);
        when(topicImage.partitions()).thenReturn(Map.of());
        TopicsImage topicsImage = mock(TopicsImage.class);
        when(topicsImage.getTopic(eq(TOPIC_ID))).thenReturn(topicImage);
        when(image.topics()).thenReturn(topicsImage);

        // partition id not found
        when(topicsImage.getPartition(eq(TOPIC_ID), eq(0))).thenReturn(null);
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, partitionData);

        InitializeShareGroupStateResponseData expectedData = InitializeShareGroupStateResponse.toErrorResponseData(
            TOPIC_ID, 0, Errors.UNKNOWN_TOPIC_OR_PARTITION, Errors.UNKNOWN_TOPIC_OR_PARTITION.message());
        List<CoordinatorRecord> expectedRecords = List.of();

        assertEquals(expectedData, result.response());
        assertEquals(expectedRecords, result.records());
        verify(topicsImage, times(1)).getTopic(eq(TOPIC_ID));
        verify(topicImage, times(1)).partitions();
    }

    @Test
    public void testSnapshotColdPartitionsNoEligiblePartitions() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));
        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;

        long timestamp = TIME.milliseconds();

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        CoordinatorRecord record2 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(1),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        shard.replay(offset, producerId, producerEpoch, record1);
        shard.replay(offset + 1, producerId, producerEpoch, record2);

        assertNotNull(shard.getShareStateMapValue(SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0)));
        assertNotNull(shard.getShareStateMapValue(SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 1)));

        TIME.sleep(5000);   // Less than config.

        assertEquals(0, shard.snapshotColdPartitions().records().size());
    }

    @Test
    public void testSnapshotColdPartitionsSnapshotsPendingUpdate() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));
        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;

        long timestamp = TIME.milliseconds();

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        SharePartitionKey key = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0);

        shard.replay(offset, producerId, producerEpoch, record1);
        assertNotNull(shard.getShareStateMapValue(key));

        long sleep = 12000;
        TIME.sleep(sleep);

        List<CoordinatorRecord> expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareSnapshotKey()
                    .setGroupId(GROUP_ID)
                    .setTopicId(TOPIC_ID)
                    .setPartition(0),
                new ApiMessageAndVersion(
                    new ShareSnapshotValue()
                        .setSnapshotEpoch(1)
                        .setStateEpoch(0)
                        .setStartOffset(0)
                        .setDeliveryCompleteCount(11)
                        .setLeaderEpoch(leaderEpoch)
                        .setCreateTimestamp(timestamp)
                        .setWriteTimestamp(timestamp + sleep)
                        .setStateBatches(List.of(
                            new ShareSnapshotValue.StateBatch()
                                .setFirstOffset(0)
                                .setLastOffset(10)
                                .setDeliveryCount((short) 1)
                                .setDeliveryState((byte) 0))),
                    (short) 0
                )
            )
        );

        assertEquals(expectedRecords, shard.snapshotColdPartitions().records());

        shard.replay(offset + 1, producerId, producerEpoch, expectedRecords.get(0));
        assertNotNull(shard.getShareStateMapValue(key));

        CoordinatorRecord record2 = CoordinatorRecord.record(
            new ShareUpdateKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareUpdateValue()
                    .setSnapshotEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateBatches(List.of(
                        new ShareUpdateValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        shard.replay(offset + 2, producerId, producerEpoch, record2);

        TIME.sleep(sleep);

        assertNotNull(shard.getShareStateMapValue(key));
        // Share updates do not change the snapshot timestamps, so the partition still looks cold snapshotted.
        assertEquals(timestamp + sleep, shard.getShareStateMapValue(key).writeTimestamp());

        // The pending update must still be folded into a new cold snapshot.
        expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareSnapshotKey()
                    .setGroupId(GROUP_ID)
                    .setTopicId(TOPIC_ID)
                    .setPartition(0),
                new ApiMessageAndVersion(
                    new ShareSnapshotValue()
                        .setSnapshotEpoch(2)
                        .setStateEpoch(0)
                        .setStartOffset(0)
                        .setDeliveryCompleteCount(11)
                        .setLeaderEpoch(leaderEpoch)
                        .setCreateTimestamp(timestamp)
                        .setWriteTimestamp(timestamp + 2 * sleep)
                        .setStateBatches(List.of(
                            new ShareSnapshotValue.StateBatch()
                                .setFirstOffset(0)
                                .setLastOffset(10)
                                .setDeliveryCount((short) 1)
                                .setDeliveryState((byte) 0))),
                    (short) 0
                )
            )
        );

        assertEquals(expectedRecords, shard.snapshotColdPartitions().records());
    }

    @Test
    public void testSnapshotColdPartitionsDoesNotPerpetuallySnapshot() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));
        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;

        long timestamp = TIME.milliseconds();

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        shard.replay(offset, producerId, producerEpoch, record1);
        assertNotNull(shard.getShareStateMapValue(SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0)));

        long sleep = 12000;
        TIME.sleep(sleep);

        List<CoordinatorRecord> expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareSnapshotKey()
                    .setGroupId(GROUP_ID)
                    .setTopicId(TOPIC_ID)
                    .setPartition(0),
                new ApiMessageAndVersion(
                    new ShareSnapshotValue()
                        .setSnapshotEpoch(1)
                        .setStateEpoch(0)
                        .setStartOffset(0)
                        .setDeliveryCompleteCount(11)
                        .setLeaderEpoch(leaderEpoch)
                        .setCreateTimestamp(timestamp)
                        .setWriteTimestamp(timestamp + sleep)
                        .setStateBatches(List.of(
                            new ShareSnapshotValue.StateBatch()
                                .setFirstOffset(0)
                                .setLastOffset(10)
                                .setDeliveryCount((short) 1)
                                .setDeliveryState((byte) 0))),
                    (short) 0
                )
            )
        );

        assertEquals(expectedRecords, shard.snapshotColdPartitions().records());

        shard.replay(offset + 1, producerId, producerEpoch, expectedRecords.get(0));
        assertNotNull(shard.getShareStateMapValue(SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0)));

        // Since all existing snapshots are already snapshotted, no new records will be created.
        TIME.sleep(12000);

        assertEquals(0, shard.snapshotColdPartitions().records().size());
    }

    @Test
    public void testSnapshotColdPartitionsConsidersUpdatesAfterColdSnapshot() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));
        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;
        SharePartitionKey key0 = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0);
        SharePartitionKey key1 = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 1);

        long timestamp = TIME.milliseconds();

        for (int partition = 0; partition < 2; partition++) {
            shard.replay(offset++, producerId, producerEpoch, CoordinatorRecord.record(
                new ShareSnapshotKey()
                    .setGroupId(GROUP_ID)
                    .setTopicId(TOPIC_ID)
                    .setPartition(partition),
                new ApiMessageAndVersion(
                    new ShareSnapshotValue()
                        .setSnapshotEpoch(0)
                        .setStateEpoch(0)
                        .setStartOffset(0)
                        .setDeliveryCompleteCount(11)
                        .setLeaderEpoch(leaderEpoch)
                        .setCreateTimestamp(timestamp)
                        .setWriteTimestamp(timestamp)
                        .setStateBatches(List.of(
                            new ShareSnapshotValue.StateBatch()
                                .setFirstOffset(0)
                                .setLastOffset(10)
                                .setDeliveryCount((short) 1)
                                .setDeliveryState((byte) 0))),
                    (short) 0
                )
            ));
        }

        long sleep = 12000;
        TIME.sleep(sleep);

        // Both partitions are cold snapshotted.
        List<CoordinatorRecord> coldRecords = shard.snapshotColdPartitions().records();
        assertEquals(2, coldRecords.size());
        for (CoordinatorRecord record : coldRecords) {
            shard.replay(offset++, producerId, producerEpoch, record);
        }

        // A share update on a cold snapshotted partition does not change the snapshot timestamps.
        shard.replay(offset++, producerId, producerEpoch, CoordinatorRecord.record(
            new ShareUpdateKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareUpdateValue()
                    .setSnapshotEpoch(1)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(15)
                    .setLeaderEpoch(leaderEpoch)
                    .setStateBatches(List.of(
                        new ShareUpdateValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        ));
        assertEquals(timestamp, shard.getShareStateMapValue(key0).createTimestamp());
        assertEquals(timestamp + sleep, shard.getShareStateMapValue(key0).writeTimestamp());

        TIME.sleep(sleep);

        // The pending update must not be starved. Both partitions are snapshotted again,
        // the updated one with the merged state.
        ShareGroupOffset state0 = shard.getShareStateMapValue(key0);
        ShareGroupOffset state1 = shard.getShareStateMapValue(key1);
        List<CoordinatorRecord> expectedRecords = List.of(
            ShareCoordinatorRecordHelpers.newShareSnapshotRecord(GROUP_ID, TOPIC_ID, 0,
                state0.builderSupplier()
                    .setSnapshotEpoch(state0.snapshotEpoch() + 1)
                    .setWriteTimestamp(TIME.milliseconds())
                    .build()),
            ShareCoordinatorRecordHelpers.newShareSnapshotRecord(GROUP_ID, TOPIC_ID, 1,
                state1.builderSupplier()
                    .setSnapshotEpoch(state1.snapshotEpoch() + 1)
                    .setWriteTimestamp(TIME.milliseconds())
                    .build())
        );

        List<CoordinatorRecord> records = shard.snapshotColdPartitions().records();
        assertEquals(Set.copyOf(expectedRecords), Set.copyOf(records));
        assertEquals(15, ((ShareSnapshotValue) expectedRecords.get(0).value().message()).deliveryCompleteCount());

        for (CoordinatorRecord record : records) {
            shard.replay(offset++, producerId, producerEpoch, record);
        }

        // No pending updates remain, so the system is quiet again.
        TIME.sleep(sleep);
        assertEquals(0, shard.snapshotColdPartitions().records().size());
    }

    @Test
    public void testColdSnapshotResetsSnapshotUpdateCount() {
        shard = new ShareCoordinatorShardBuilder()
            .setConfigOverrides(Map.of(ShareCoordinatorConfig.SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT_CONFIG, "2"))
            .build();

        initSharePartition(shard, SHARE_PARTITION_KEY);

        WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
            .setGroupId(GROUP_ID)
            .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                .setTopicId(TOPIC_ID)
                .setPartitions(List.of(new WriteShareGroupStateRequestData.PartitionData()
                    .setPartition(PARTITION)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(0)
                    .setStateEpoch(0)
                    .setLeaderEpoch(0)
                    .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(0)
                        .setLastOffset(10)
                        .setDeliveryCount((short) 1)
                        .setDeliveryState((byte) 0)))))));

        // Write 1: update count 0 < limit 2, should produce update record.
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> result = shard.writeState(request);
        assertInstanceOf(ShareUpdateKey.class, result.records().get(0).key());
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Cold snapshot folds the pending update into a new snapshot.
        TIME.sleep(12000);
        List<CoordinatorRecord> coldRecords = shard.snapshotColdPartitions().records();
        assertEquals(1, coldRecords.size());
        assertInstanceOf(ShareSnapshotKey.class, coldRecords.get(0).key());
        shard.replay(0L, 0L, (short) 0, coldRecords.get(0));

        // Write 2: update count was reset by the cold snapshot, should produce update record.
        result = shard.writeState(request);
        assertInstanceOf(ShareUpdateKey.class, result.records().get(0).key());
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Write 3: update count 1 < limit 2, should still produce update record.
        result = shard.writeState(request);
        assertInstanceOf(ShareUpdateKey.class, result.records().get(0).key());
        shard.replay(0L, 0L, (short) 0, result.records().get(0));

        // Write 4: update count 2 >= limit 2, should produce snapshot record.
        result = shard.writeState(request);
        assertInstanceOf(ShareSnapshotKey.class, result.records().get(0).key());
    }

    @Test
    public void testSnapshotColdPartitionsPartialEligiblePartitions() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));
        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;
        SharePartitionKey key0 = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0);
        SharePartitionKey key1 = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 1);

        long timestamp = TIME.milliseconds();
        int record1SnapshotEpoch = 0;

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(record1SnapshotEpoch)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        long delta = 15000; // 15 seconds

        CoordinatorRecord record2 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(1),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(0)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp + delta)
                    .setWriteTimestamp(timestamp + delta)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        shard.replay(offset, producerId, producerEpoch, record1);
        shard.replay(offset + 1, producerId, producerEpoch, record2);

        assertNotNull(shard.getShareStateMapValue(key0));
        assertNotNull(shard.getShareStateMapValue(key1));
        assertEquals(timestamp, shard.getShareStateMapValue(key0).writeTimestamp());
        assertEquals(timestamp + delta, shard.getShareStateMapValue(key1).writeTimestamp());

        long sleep = 12000;
        TIME.sleep(sleep);  // Record 1 is eligible now.

        List<CoordinatorRecord> expectedRecords = List.of(
            CoordinatorRecord.record(
                new ShareSnapshotKey()
                    .setGroupId(GROUP_ID)
                    .setTopicId(TOPIC_ID)
                    .setPartition(0),
                new ApiMessageAndVersion(
                    new ShareSnapshotValue()
                        .setSnapshotEpoch(record1SnapshotEpoch + 1)
                        .setStateEpoch(0)
                        .setStartOffset(0)
                        .setDeliveryCompleteCount(11)
                        .setLeaderEpoch(leaderEpoch)
                        .setCreateTimestamp(timestamp)
                        .setWriteTimestamp(timestamp + sleep)
                        .setStateBatches(List.of(
                            new ShareSnapshotValue.StateBatch()
                                .setFirstOffset(0)
                                .setLastOffset(10)
                                .setDeliveryCount((short) 1)
                                .setDeliveryState((byte) 0))),
                    (short) 0
                )
            )
        );

        List<CoordinatorRecord> records = shard.snapshotColdPartitions().records();
        assertEquals(expectedRecords, records);

        shard.replay(offset + 2, producerId, producerEpoch, records.get(0));

        assertEquals(timestamp + delta, shard.getShareStateMapValue(key1).writeTimestamp());
        assertEquals(timestamp + sleep, shard.getShareStateMapValue(key0).writeTimestamp());
    }

    @Test
    public void testOnTopicsDeletedEmptyTopicIds() {
        CoordinatorResult<Void, CoordinatorRecord> expectedResult = new CoordinatorResult<>(List.of());
        assertEquals(expectedResult, shard.maybeCleanupShareState(Set.of()));

        // No internal state map.
        shard = new ShareCoordinatorShardBuilder().build();
        assertEquals(expectedResult, shard.maybeCleanupShareState(Set.of(Uuid.randomUuid())));
    }

    @Test
    public void testOnTopicsDeletedTopicIds() {
        MetadataImage image = mock(MetadataImage.class);
        shard.onMetadataUpdate(null, new KRaftCoordinatorMetadataImage(image));

        int offset = 0;
        int producerId = 0;
        short producerEpoch = 0;
        int leaderEpoch = 0;
        SharePartitionKey key1 = SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, 0);

        long timestamp = TIME.milliseconds();
        int record1SnapshotEpoch = 0;

        CoordinatorRecord record1 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(record1SnapshotEpoch)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        CoordinatorRecord record2 = CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(GROUP_ID)
                .setTopicId(TOPIC_ID_2)
                .setPartition(0),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setSnapshotEpoch(record1SnapshotEpoch)
                    .setStateEpoch(0)
                    .setStartOffset(0)
                    .setDeliveryCompleteCount(11)
                    .setLeaderEpoch(leaderEpoch)
                    .setCreateTimestamp(timestamp)
                    .setWriteTimestamp(timestamp)
                    .setStateBatches(List.of(
                        new ShareSnapshotValue.StateBatch()
                            .setFirstOffset(0)
                            .setLastOffset(10)
                            .setDeliveryCount((short) 1)
                            .setDeliveryState((byte) 0))),
                (short) 0
            )
        );

        shard.replay(offset, producerId, producerEpoch, record1);
        shard.replay(offset + 1, producerId, producerEpoch, record2);

        CoordinatorResult<Void, CoordinatorRecord> expectedResult = new CoordinatorResult<>(List.of(
            ShareCoordinatorRecordHelpers.newShareStateTombstoneRecord(key1.groupId(), key1.topicId(), key1.partition())
        ));

        assertEquals(expectedResult, shard.maybeCleanupShareState(Set.of(TOPIC_ID)));
    }

    private static ShareGroupOffset groupOffset(ApiMessage record) {
        if (record instanceof ShareSnapshotValue) {
            return ShareGroupOffset.fromRecord((ShareSnapshotValue) record);
        }
        return ShareGroupOffset.fromRecord((ShareUpdateValue) record);
    }

    @Test
    public void testTransactionalShareUpdateIsPendingUntilCommitAndSnapshot() {
        Uuid incarnation = activateTransactionalState();
        WriteShareGroupStateRequestData request = transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2);
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> staged = shard.writeState(request);
        assertEquals(Errors.NONE.code(), staged.response().results().get(0).partitions().get(0).errorCode());
        shard.replay(3L, 17L, (short) 2, staged.records().get(0));

        assertEquals(List.of(new PersisterStateBatch(0, 10, (byte) 0, (short) 1)),
            shard.getShareStateMapValue(SHARE_PARTITION_KEY).stateBatches());
        assertEquals(1, transactionalRead().pendingTransactions().size());
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());
        assertTrue(shard.writeState(request).records().isEmpty());

        assertEquals(new ShareCoordinatorShard.TransactionCompletion("txn", 17L, (short) 2, Set.of(SHARE_PARTITION_KEY)),
            shard.transactionCompletion(17L).orElseThrow());
        assertTrue(shard.transactionCompletion(18L).isEmpty());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertTrue(transactionalRead().pendingTransactions().isEmpty());
        assertTrue(shard.transactionCompletion(17L).isEmpty());
        assertEquals(4, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(4, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());

        CoordinatorResult<Void, CoordinatorRecord> covering = shard.snapshotColdPartitions();
        assertEquals(1, covering.records().size());
        shard.replay(5L, -1L, (short) -1, covering.records().get(0));
        assertEquals(Optional.of(LAST_REDUNDANT_OFFSET), shard.lastRedundantOffset().response());
        assertTrue(shard.snapshotColdPartitions().records().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 100})
    public void testFencedFrontierWriteRetainsCommittedTerminalCount(int snapshotUpdateLimit) {
        shard = new ShareCoordinatorShardBuilder().setConfigOverrides(Map.of(
            ShareCoordinatorConfig.SNAPSHOT_UPDATE_RECORDS_PER_SNAPSHOT_CONFIG, Integer.toString(snapshotUpdateLimit))).build();
        Uuid incarnation = activateTransactionalState();
        CoordinatorRecord staged = shard.writeState(transactionalWrite(incarnation, transactionalWriter, 3, 9, (byte) 2))
            .records().get(0);
        shard.replay(3L, 17L, (short) 2, staged);
        WriteShareGroupStateRequestData delayed = transactionalWrite(incarnation, transactionalWriter, 10, 10, (byte) 0)
            .setTransactionalId(null).setProducerId(-1).setProducerEpoch((short) -1);
        delayed.topics().get(0).partitions().get(0).setStartOffset(5).setDeliveryCompleteCount(0);

        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(7, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> written = shard.writeState(delayed);
        assertEquals(Errors.NONE.code(), written.response().results().get(0).partitions().get(0).errorCode());
        CoordinatorRecord record = written.records().get(0);
        if (snapshotUpdateLimit == 0) {
            assertEquals(5, assertInstanceOf(ShareSnapshotValue.class, record.value().message()).deliveryCompleteCount());
        } else {
            assertEquals(5, assertInstanceOf(ShareUpdateValue.class, record.value().message()).deliveryCompleteCount());
        }
        shard.replay(4L, -1L, (short) -1, record);

        ShareGroupOffset persisted = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        assertEquals(5, persisted.startOffset());
        assertEquals(5, persisted.deliveryCompleteCount());
        assertEquals(List.of(new PersisterStateBatch(5, 9, (byte) 2, (short) 1),
            new PersisterStateBatch(10, 10, (byte) 0, (short) 1)), persisted.stateBatches());
        assertEquals(10, persisted.startOffset() + persisted.deliveryCompleteCount());
    }

    @Test
    public void testTransactionalAbortAndOrdinaryOverlap() {
        Uuid incarnation = activateTransactionalState();
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> staged = shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 3));
        shard.replay(3L, 17L, (short) 2, staged.records().get(0));
        assertEquals((byte) 3, transactionalRead().pendingTransactions().get(0).stateBatches().get(0).deliveryState());
        assertEquals((byte) 0, transactionalRead().stateBatches().get(0).deliveryState());

        WriteShareGroupStateRequestData conflict = transactionalWrite(incarnation, transactionalWriter, 5, 8, (byte) 2)
            .setTransactionalId(null).setProducerId(-1).setProducerEpoch((short) -1);
        assertEquals(Errors.INVALID_RECORD_STATE.code(), shard.writeState(conflict).response()
            .results().get(0).partitions().get(0).errorCode());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.ABORT);
        assertTrue(transactionalRead().pendingTransactions().isEmpty());
        assertEquals(List.of(new PersisterStateBatch(0, 10, (byte) 0, (short) 1)),
            shard.getShareStateMapValue(SHARE_PARTITION_KEY).stateBatches());
    }

    @Test
    public void testWriterGenerationFenceIsIdempotentAndPreservesPending() {
        Uuid incarnation = activateTransactionalState();
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> staged = shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2));
        shard.replay(3L, 17L, (short) 2, staged.records().get(0));
        Uuid next = Uuid.randomUuid();
        ReadShareGroupStateRequestData read = transactionalReadRequest();
        read.topics().get(0).partitions().get(0).setExpectedWriterGeneration(transactionalWriter).setNewWriterGeneration(next);
        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> fenced = shard.readStateAndMaybeUpdateLeaderEpoch(read);
        assertEquals(1, fenced.records().size());
        shard.replay(4L, -1L, (short) -1, fenced.records().get(0));
        assertTrue(shard.readStateAndMaybeUpdateLeaderEpoch(read).records().isEmpty());
        assertEquals(1, transactionalRead().pendingTransactions().size());
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());
        assertEquals(Errors.FENCED_STATE_EPOCH.code(), shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).response()
            .results().get(0).partitions().get(0).errorCode());
    }

    @Test
    public void testMarkerRollbackRestoresPendingStateAndPin() {
        ShareCoordinatorShardBuilder builder = new ShareCoordinatorShardBuilder();
        shard = builder.build();
        Uuid incarnation = activateTransactionalState();
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> staged = shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2));
        shard.replay(3L, 17L, (short) 2, staged.records().get(0));
        builder.snapshotRegistry.idempotentCreateSnapshot(4L);
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(4, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
        builder.snapshotRegistry.revertToSnapshot(4L);
        assertEquals(0, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
        assertEquals(1, transactionalRead().pendingTransactions().size());
        assertTrue(shard.transactionCompletion(17L).isPresent());
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());
    }

    @Test
    public void testPendingTransactionSurvivesSnapshotBeforeMarkerReplay() {
        Uuid incarnation = activateTransactionalState();
        CoordinatorRecord update = shard.writeState(transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2))
            .records().get(0);
        shard.replay(3L, 17L, (short) 2, update);
        CoordinatorRecord snapshot = ShareCoordinatorRecordHelpers.newShareSnapshotRecord(GROUP_ID, TOPIC_ID, PARTITION,
            shard.getShareStateMapValue(SHARE_PARTITION_KEY).builderSupplier().setSnapshotEpoch(2).build());
        shard.replay(4L, -1L, (short) -1, snapshot);
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());

        ShareCoordinatorShard recovered = new ShareCoordinatorShardBuilder().build();
        recovered.replay(3L, 17L, (short) 2, update);
        recovered.replay(4L, -1L, (short) -1, snapshot);
        recovered.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(4, recovered.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDeleteDiscardsPendingTransaction(boolean topicCleanup) {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));

        List<CoordinatorRecord> records;
        if (topicCleanup) {
            records = shard.maybeCleanupShareState(Set.of(TOPIC_ID)).records();
        } else {
            CoordinatorResult<DeleteShareGroupStateResponseData, CoordinatorRecord> deleted = shard.deleteState(
                new DeleteShareGroupStateRequestData().setGroupId(GROUP_ID)
                    .setTopics(List.of(new DeleteShareGroupStateRequestData.DeleteStateData().setTopicId(TOPIC_ID)
                        .setPartitions(List.of(new DeleteShareGroupStateRequestData.PartitionData().setPartition(PARTITION))))));
            assertEquals(Errors.NONE.code(), deleted.response().results().get(0).partitions().get(0).errorCode());
            records = deleted.records();
        }
        assertEquals(1, records.size());
        shard.replay(4L, -1L, (short) -1, records.get(0));
        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
        assertTrue(shard.transactionCompletion(17L).isEmpty());
        assertEquals(Optional.of(LAST_REDUNDANT_OFFSET), shard.lastRedundantOffset().response());

        // The marker of the open transaction does not bring the state back.
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertNull(shard.getShareStateMapValue(SHARE_PARTITION_KEY));
    }

    @Test
    public void testActivatedInitializeRequiresNewStateEpoch() {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        InitializeShareGroupStateRequestData.PartitionData reset = new InitializeShareGroupStateRequestData.PartitionData()
            .setPartition(PARTITION).setStateEpoch(0).setStartOffset(5);
        CoordinatorResult<InitializeShareGroupStateResponseData, CoordinatorRecord> result = shard.initializeState(GROUP_ID, TOPIC_ID, reset);
        assertEquals(Errors.NONE.code(), result.response().results().get(0).partitions().get(0).errorCode());
        assertTrue(result.records().isEmpty());

        reset.setStateEpoch(1);
        assertEquals(Errors.CONCURRENT_TRANSACTIONS.code(), shard.initializeState(GROUP_ID, TOPIC_ID, reset)
            .response().results().get(0).partitions().get(0).errorCode());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.ABORT);
        result = shard.initializeState(GROUP_ID, TOPIC_ID, reset);
        shard.replay(4L, -1L, (short) -1, result.records().get(0));
        assertNotEquals(incarnation, shard.getShareStateMapValue(SHARE_PARTITION_KEY).stateIncarnationId());
        assertEquals(Uuid.ZERO_UUID, shard.getShareStateMapValue(SHARE_PARTITION_KEY).writerGeneration());
    }

    @Test
    public void testStartOffsetMovesWithTransactionalAcknowledgementsOnly() {
        Uuid incarnation = activateTransactionalState();
        long nextOffset = 0;
        for (int transaction = 0; transaction < 100; transaction++) {
            WriteShareGroupStateRequestData request = transactionalWrite(incarnation, transactionalWriter, nextOffset, nextOffset + 10, (byte) 2)
                .setProducerEpoch((short) transaction);
            request.topics().get(0).partitions().get(0).stateBatches().get(0).setDeliveryCount((short) (1 + transaction % 2));
            shard.replay(3L + transaction, 17L, (short) transaction, shard.writeState(request).records().get(0));
            shard.replayEndTransactionMarker(17L, (short) (transaction + 1), TransactionResult.COMMIT);
            nextOffset += 11;

            ShareGroupOffset state = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
            assertEquals(nextOffset, state.startOffset());
            assertEquals(0, state.deliveryCompleteCount());
            assertEquals(List.of(), state.stateBatches());
        }
    }

    @Test
    public void testStartOffsetStopsAtIncompleteRecords() {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 0, 3, (byte) 2)).records().get(0));
        shard.replay(4L, 18L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 4, 6, (byte) 4).setProducerId(18L)).records().get(0));

        // Producer 18 completes first, but the records of producer 17 are in front.
        shard.replayEndTransactionMarker(18L, (short) 3, TransactionResult.COMMIT);
        ShareGroupOffset state = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        assertEquals(0, state.startOffset());
        assertEquals(3, state.deliveryCompleteCount());
        assertEquals(1, transactionalRead().pendingTransactions().size());
        assertEquals(17L, transactionalRead().pendingTransactions().get(0).producerId());
        assertEquals(Optional.of(3L), shard.lastRedundantOffset().response());

        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        state = shard.getShareStateMapValue(SHARE_PARTITION_KEY);
        assertEquals(7, state.startOffset());
        assertEquals(0, state.deliveryCompleteCount());
        assertEquals(List.of(new PersisterStateBatch(7, 10, (byte) 0, (short) 1)), state.stateBatches());
    }

    @Test
    public void testStartOffsetWaitsForPendingTransaction() {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        // Retention moved the log start offset, and so the start offset of the leader, to 8.
        WriteShareGroupStateRequestData ordinary = transactionalWrite(incarnation, transactionalWriter, 9, 10, (byte) 2)
            .setTransactionalId(null).setProducerId(-1).setProducerEpoch((short) -1);
        ordinary.topics().get(0).partitions().get(0).setStartOffset(8).setDeliveryCompleteCount(0);

        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> written = shard.writeState(ordinary);
        assertEquals(Errors.NONE.code(), written.response().results().get(0).partitions().get(0).errorCode());
        shard.replay(4L, -1L, (short) -1, written.records().get(0));
        assertEquals(3, shard.getShareStateMapValue(SHARE_PARTITION_KEY).startOffset());
        assertEquals(1, transactionalRead().pendingTransactions().size());

        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(7, shard.getShareStateMapValue(SHARE_PARTITION_KEY).startOffset());
        shard.replay(5L, -1L, (short) -1, shard.writeState(ordinary).records().get(0));
        assertEquals(8, shard.getShareStateMapValue(SHARE_PARTITION_KEY).startOffset());
        assertEquals(2, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
    }

    @ParameterizedTest
    @EnumSource(TransactionResult.class)
    public void testMarkerWithoutProducerEpochBumpCompletesTransaction(TransactionResult result) {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        shard.replayEndTransactionMarker(17L, (short) 2, result);
        assertTrue(transactionalRead().pendingTransactions().isEmpty());
        assertEquals(result == TransactionResult.COMMIT ? 4 : 0,
            shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
    }

    @Test
    public void testNextTransactionWaitsForMarkerOfPreviousTransaction() {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        WriteShareGroupStateRequestData next = transactionalWrite(incarnation, transactionalWriter, 7, 8, (byte) 2)
            .setProducerEpoch((short) 3);
        assertEquals(Errors.CONCURRENT_TRANSACTIONS.code(), shard.writeState(next).response()
            .results().get(0).partitions().get(0).errorCode());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.ABORT);
        assertEquals(1, shard.writeState(next).records().size());
    }

    @Test
    public void testPendingTransactionDoesNotAllowPruningOfOtherSharePartitions() {
        ShareCoordinatorShardBuilder builder = new ShareCoordinatorShardBuilder();
        shard = builder.setOffsetsManager(new ShareCoordinatorOffsetsManager(builder.snapshotRegistry)).build();
        // The only snapshot of the other share partition is at offset 0.
        initSharePartition(shard, SharePartitionKey.getInstance(GROUP_ID, TOPIC_ID, PARTITION + 1));
        Uuid incarnation = activateTransactionalState();
        assertEquals(Optional.empty(), shard.lastRedundantOffset().response());

        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        assertEquals(Optional.empty(), shard.lastRedundantOffset().response());
    }

    @Test
    public void testDeliveryCompleteCountKeepsRecordsCompletedOnlyOnLeader() {
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));
        // The leader acknowledges 10. It also counts 7 and 8, which it archived without writing them.
        WriteShareGroupStateRequestData ordinary = transactionalWrite(incarnation, transactionalWriter, 10, 10, (byte) 2)
            .setTransactionalId(null).setProducerId(-1).setProducerEpoch((short) -1);
        ordinary.topics().get(0).partitions().get(0).setStartOffset(0).setDeliveryCompleteCount(3);
        shard.replay(4L, -1L, (short) -1, shard.writeState(ordinary).records().get(0));
        assertEquals(3, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());

        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);
        assertEquals(7, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());

        // The start offset moves over 0-6 with the next transaction, while 7 and 8 stay in the count.
        shard.replay(5L, 17L, (short) 3, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 0, 2, (byte) 2).setProducerEpoch((short) 3)).records().get(0));
        shard.replayEndTransactionMarker(17L, (short) 4, TransactionResult.COMMIT);
        assertEquals(7, shard.getShareStateMapValue(SHARE_PARTITION_KEY).startOffset());
        assertEquals(3, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
    }

    @Test
    public void testReadAfterDowngradeRemovesWriterIdentity() {
        AtomicBoolean transactionalAcks = new AtomicBoolean(true);
        shard = new ShareCoordinatorShardBuilder().setTransactionalAcksEnabled(transactionalAcks::get).build();
        Uuid incarnation = activateTransactionalState();
        shard.replay(3L, 17L, (short) 2, shard.writeState(
            transactionalWrite(incarnation, transactionalWriter, 3, 6, (byte) 2)).records().get(0));

        // A read without an identity keeps the current one as long as the feature is enabled.
        assertEquals(transactionalWriter, transactionalRead().writerGeneration());
        assertTrue(shard.readStateAndMaybeUpdateLeaderEpoch(transactionalReadRequest()).records().isEmpty());

        transactionalAcks.set(false);
        assertEquals(Errors.CONCURRENT_TRANSACTIONS.code(), transactionalRead().errorCode());
        shard.replayEndTransactionMarker(17L, (short) 3, TransactionResult.COMMIT);

        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> read =
            shard.readStateAndMaybeUpdateLeaderEpoch(transactionalReadRequest());
        ReadShareGroupStateResponseData.PartitionResult partition = read.response().results().get(0).partitions().get(0);
        assertEquals(Errors.NONE.code(), partition.errorCode());
        assertEquals(Uuid.ZERO_UUID, partition.stateIncarnationId());
        assertEquals(Uuid.ZERO_UUID, partition.writerGeneration());
        assertEquals(3, partition.stateBatches().size());
        shard.replay(4L, -1L, (short) -1, read.records().get(0));
        assertTrue(shard.readStateAndMaybeUpdateLeaderEpoch(transactionalReadRequest()).records().isEmpty());

        // The leader writes without an identity now, and a delayed write of the previous one is still fenced.
        WriteShareGroupStateRequestData delayed = transactionalWrite(incarnation, transactionalWriter, 10, 10, (byte) 2)
            .setTransactionalId(null).setProducerId(-1).setProducerEpoch((short) -1);
        delayed.topics().get(0).partitions().get(0).setStartOffset(0).setDeliveryCompleteCount(5);
        assertEquals(Errors.FENCED_STATE_EPOCH.code(), shard.writeState(delayed).response()
            .results().get(0).partitions().get(0).errorCode());
        WriteShareGroupStateRequestData write = delayed.duplicate();
        write.topics().get(0).partitions().get(0).setStateIncarnationId(Uuid.ZERO_UUID).setWriterGeneration(Uuid.ZERO_UUID);
        CoordinatorResult<WriteShareGroupStateResponseData, CoordinatorRecord> written = shard.writeState(write);
        assertEquals(Errors.NONE.code(), written.response().results().get(0).partitions().get(0).errorCode());
        shard.replay(5L, -1L, (short) -1, written.records().get(0));
        assertEquals(5, shard.getShareStateMapValue(SHARE_PARTITION_KEY).deliveryCompleteCount());
    }

    private Uuid transactionalWriter;

    private Uuid activateTransactionalState() {
        initSharePartition(shard, SHARE_PARTITION_KEY);
        writeAndReplayDefaultRecord(shard);
        transactionalWriter = Uuid.randomUuid();
        ReadShareGroupStateRequestData read = transactionalReadRequest();
        read.topics().get(0).partitions().get(0).setNewWriterGeneration(transactionalWriter);
        CoordinatorResult<ReadShareGroupStateResponseData, CoordinatorRecord> activation = shard.readStateAndMaybeUpdateLeaderEpoch(read);
        assertEquals(1, activation.records().size());
        shard.replay(2L, -1L, (short) -1, activation.records().get(0));
        return activation.response().results().get(0).partitions().get(0).stateIncarnationId();
    }

    private ReadShareGroupStateRequestData transactionalReadRequest() {
        return new ReadShareGroupStateRequestData().setGroupId(GROUP_ID).setTopics(List.of(
            new ReadShareGroupStateRequestData.ReadStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                new ReadShareGroupStateRequestData.PartitionData().setPartition(PARTITION).setLeaderEpoch(0)))));
    }

    private ReadShareGroupStateResponseData.PartitionResult transactionalRead() {
        return shard.readStateAndMaybeUpdateLeaderEpoch(transactionalReadRequest()).response().results().get(0).partitions().get(0);
    }

    private WriteShareGroupStateRequestData transactionalWrite(Uuid incarnation, Uuid writer, long first, long last, byte state) {
        return new WriteShareGroupStateRequestData().setGroupId(GROUP_ID).setTransactionalId("txn")
            .setProducerId(17L).setProducerEpoch((short) 2).setTopics(List.of(
                new WriteShareGroupStateRequestData.WriteStateData().setTopicId(TOPIC_ID).setPartitions(List.of(
                    new WriteShareGroupStateRequestData.PartitionData().setPartition(PARTITION).setStateEpoch(0).setLeaderEpoch(0)
                        .setStateIncarnationId(incarnation).setWriterGeneration(writer).setStartOffset(-1).setDeliveryCompleteCount(-1)
                        .setStateBatches(List.of(new WriteShareGroupStateRequestData.StateBatch().setFirstOffset(first)
                            .setLastOffset(last).setDeliveryCount((short) 1).setDeliveryState(state)))))));
    }

    private void initSharePartition(ShareCoordinatorShard shard, SharePartitionKey key) {
        initSharePartition(shard, key, 0);
    }

    private void initSharePartition(ShareCoordinatorShard shard, SharePartitionKey key, int stateEpoch) {
        shard.replay(0L, 0L, (short) 0, CoordinatorRecord.record(
            new ShareSnapshotKey()
                .setGroupId(key.groupId())
                .setTopicId(key.topicId())
                .setPartition(key.partition()),
            new ApiMessageAndVersion(
                new ShareSnapshotValue()
                    .setStateEpoch(stateEpoch)
                    .setLeaderEpoch(-1)
                    .setStartOffset(-1)
                    .setDeliveryCompleteCount(-1),
                (short) 0
            )
        ));
    }
}
