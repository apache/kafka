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

package org.apache.kafka.image;

import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.ClearElrRecord;
import org.apache.kafka.common.metadata.MirrorTopicStateChangeRecord;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RemoveTopicRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.image.writer.ImageWriterOptions;
import org.apache.kafka.image.writer.RecordListWriter;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.RecordTestUtils;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.mirror.MirrorPartitionState;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.kafka.common.metadata.MetadataRecordType.CLEAR_ELR_RECORD;
import static org.apache.kafka.common.metadata.MetadataRecordType.MIRROR_TOPIC_STATE_CHANGE_RECORD;
import static org.apache.kafka.common.metadata.MetadataRecordType.PARTITION_CHANGE_RECORD;
import static org.apache.kafka.common.metadata.MetadataRecordType.PARTITION_RECORD;
import static org.apache.kafka.common.metadata.MetadataRecordType.REMOVE_TOPIC_RECORD;
import static org.apache.kafka.common.metadata.MetadataRecordType.TOPIC_RECORD;
import static org.apache.kafka.image.TopicsImageFixtures.BAM_UUID2;
import static org.apache.kafka.image.TopicsImageFixtures.BAR_UUID;
import static org.apache.kafka.image.TopicsImageFixtures.BAZ_UUID;
import static org.apache.kafka.image.TopicsImageFixtures.FOO_0;
import static org.apache.kafka.image.TopicsImageFixtures.FOO_UUID;
import static org.apache.kafka.image.TopicsImageFixtures.newTopicImage;
import static org.apache.kafka.image.TopicsImageFixtures.newTopicsByIdMap;
import static org.apache.kafka.image.TopicsImageFixtures.newTopicsByNameMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 40)
public class TopicsImageTest {
    public static final TopicsImage IMAGE1 = TopicsImageFixtures.IMAGE1;
    public static final List<ApiMessageAndVersion> DELTA1_RECORDS = TopicsImageFixtures.DELTA1_RECORDS;

    static final TopicsImage IMAGE2 = TopicsImageFixtures.IMAGE2;

    private static final TopicsDelta DELTA1 = TopicsImageFixtures.DELTA1;

    private ApiMessageAndVersion newPartitionRecord(Uuid topicId, int partitionId, List<Integer> replicas) {
        return new ApiMessageAndVersion(
            new PartitionRecord()
                .setPartitionId(partitionId)
                .setTopicId(topicId)
                .setReplicas(replicas)
                .setIsr(replicas)
                .setLeader(replicas.get(0))
                .setLeaderEpoch(1)
                .setPartitionEpoch(1),
            PARTITION_RECORD.highestSupportedVersion()
        );
    }

    private static PartitionRegistration newPartition(int[] replicas) {
        Uuid[] directories = new Uuid[replicas.length];
        for (int i = 0; i < replicas.length; i++) {
            directories[i] = DirectoryId.random();
        }
        return new PartitionRegistration.Builder().
            setReplicas(replicas).
            setDirectories(directories).
            setIsr(replicas).
            setLeader(replicas[0]).
            setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).
            setLeaderEpoch(1).
            setPartitionEpoch(1).
            build();
    }

    @Test
    public void testBasicLocalChanges() {
        int localId = 3;
        /* Changes already include in DELTA1_RECORDS and IMAGE1:
         * foo - topic id deleted then recreated with different topic id
         * bar-0 - stay as follower with different partition epoch
         * baz-0 - new topic to leader
         * bam - topic id created then deleted
         */
        List<ApiMessageAndVersion> topicRecords = new ArrayList<>(DELTA1_RECORDS);

        // Create a new bam topic with a different id
        topicRecords.add(
            new ApiMessageAndVersion(
                new TopicRecord().setName("bam").setTopicId(BAM_UUID2),
                TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(newPartitionRecord(BAM_UUID2, 0, List.of(0, 1, 2)));
        topicRecords.add(newPartitionRecord(BAM_UUID2, 1, List.of(0, 1, localId)));

        // baz-1 - new partition to follower
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionRecord()
                    .setPartitionId(1)
                    .setTopicId(BAZ_UUID)
                    .setReplicas(List.of(4, 2, localId))
                    .setIsr(List.of(4, 2, localId))
                    .setLeader(4)
                    .setLeaderEpoch(2)
                    .setPartitionEpoch(1),
                PARTITION_RECORD.highestSupportedVersion()
            )
        );

        // baz - new topic associated with a cluster mirror. This is kept out of the shared fixtures
        // because they are also written at metadata versions which do not support cluster mirroring.
        topicRecords.add(
            new ApiMessageAndVersion(
                new MirrorTopicStateChangeRecord()
                    .setTopicName("baz")
                    .setMirrorName("test-mirror")
                    .setDesiredState(MirrorPartitionState.LOG_ALIGNMENT.value()),
                MIRROR_TOPIC_STATE_CHANGE_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(IMAGE1);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(
            Set.of(new TopicPartition("baz", 0)),
            changes.electedLeaders().keySet()
        );
        assertEquals(
            Set.of(new TopicPartition("baz", 0)),
            changes.leaders().keySet()
        );
        assertEquals(
            Set.of(new TopicPartition("baz", 1), new TopicPartition("bar", 0),
                    new TopicPartition("bam", 1)),
            changes.followers().keySet()
        );
        assertEquals(
            Map.of(BAZ_UUID, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.LOG_ALIGNMENT)),
            changes.mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        TopicImage baz = finalImage.getTopic(BAZ_UUID);
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.LOG_ALIGNMENT), baz.mirror());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(IMAGE1);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
        // The mirror association survives a snapshot round trip at a metadata version which supports it.
        testToImage(finalImage, getImageRecords(finalImage, MetadataVersion.IBP_4_5_IV1));
    }

    @Test
    public void testDeleteAfterChanges() {
        int localId = 3;
        Uuid zooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "zoo",
                zooId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        // leader to follower
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord().setTopicId(zooId).setPartitionId(0).setLeader(1),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // remove zoo topic
        topicRecords.add(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(zooId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(new TopicPartition("zoo", 0)), changes.deletes());
        assertEquals(Map.of(), changes.electedLeaders());
        assertEquals(Map.of(), changes.leaders());
        assertEquals(Map.of(), changes.followers());

        TopicsImage finalImage = delta.apply();
        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testUpdatedLeaders() {
        int localId = 3;
        Uuid zooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "zoo",
                zooId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics),
            newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord().setTopicId(zooId).setPartitionId(0).setIsr(List.of(localId, 1)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(), changes.deletes());
        assertEquals(Map.of(), changes.electedLeaders());
        assertEquals(
            Set.of(new TopicPartition("zoo", 0)),
            changes.leaders().keySet()
        );
        assertEquals(Map.of(), changes.followers());
        assertEquals(Map.of(), changes.mirrorTopicStates());
    }

    @Test
    public void testClearElrRecords() {
        Uuid fooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid barId = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "foo",
                fooId,
                newPartition(new int[] {0, 1, 2, 3})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics),
            newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord().setTopicId(fooId).setPartitionId(0).
                    setIsr(List.of(0, 1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();

        assertEquals(1, image.getTopic(fooId).partitions().get(0).elr.length);
        assertEquals(1, image.getTopic(fooId).partitions().get(0).lastKnownElr.length);

        topicRecords = new ArrayList<>();

        /* Test the following:
        1. The clear elr record should work on all existing topics(foo).
        2. The clear elr record should work on the new topic(bar) in the same batch.
        */
        topicRecords.addAll(List.of(
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(barId).
                    setName("bar"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(barId).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new ClearElrRecord().setTopicName("bar"),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new ClearElrRecord(),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ))
        );
        delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();

        assertEquals(0, image.getTopic(fooId).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(fooId).partitions().get(0).lastKnownElr.length);
        assertEquals(0, image.getTopic(barId).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(barId).partitions().get(0).lastKnownElr.length);
    }

    @Test
    public void testClearElrRecordOnNonExistingTopic() {
        TopicsImage image = TopicsImage.EMPTY;

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.addAll(List.of(
            new ApiMessageAndVersion(
                new ClearElrRecord().setTopicName("foo"),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ))
        );
        TopicsDelta delta = new TopicsDelta(image);
        assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
    }

    @Test
    public void testClearElrRecords_All_ForDeletedTopics() {
        Uuid fooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid fooId2 = Uuid.randomUuid();
        Uuid barId = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");
        Uuid barId2 = Uuid.randomUuid();

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "foo",
                fooId,
                newPartition(new int[] {0, 1, 2, 3})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics),
            newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(fooId).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1, 2, 3)),
                PARTITION_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();

        topicRecords = new ArrayList<>();
        /* Test the following:
            1. Topic foo is deleted and created in the same delta, the clear elr applies on the new topic
            2. Topic bar is created, deleted, then created in the same delta, the clear elr applies on the new topic
        */
        topicRecords.addAll(List.of(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(fooId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(fooId2).
                    setName("foo"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(fooId2).setPartitionId(0).
                    setIsr(List.of(0, 1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(barId).
                    setName("bar"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(barId).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1, 2, 3)),
                PARTITION_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(barId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(barId2).
                    setName("bar"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(barId2).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new ClearElrRecord(),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ))
        );
        delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();
        assertEquals(2, image.topicsById().size());
        assertEquals(2, image.topicsByName().size());

        assertEquals(0, image.getTopic(fooId2).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(fooId2).partitions().get(0).lastKnownElr.length);
        assertEquals(0, image.getTopic(barId2).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(barId2).partitions().get(0).lastKnownElr.length);
    }

    @Test
    public void testClearElrRecords_Single_ForDeletedTopics() {
        Uuid fooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid fooId2 = Uuid.randomUuid();
        Uuid barId = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");
        Uuid barId2 = Uuid.randomUuid();

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "foo",
                fooId,
                newPartition(new int[] {0, 1, 2, 3})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics),
            newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(fooId).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1, 2, 3)),
                PARTITION_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();

        topicRecords = new ArrayList<>();
        /* Test the following:
            1. Topic foo is deleted and created in the same delta, the clear elr applies on the new topic
            2. Topic bar is created, deleted, then created in the same delta, the clear elr applies on the new topic
        */
        topicRecords.addAll(List.of(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(fooId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(fooId2).
                    setName("foo"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(fooId2).setPartitionId(0).
                    setIsr(List.of(0, 1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(barId).
                    setName("bar"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(barId).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1, 2, 3)),
                PARTITION_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(barId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new TopicRecord().setTopicId(barId2).
                    setName("bar"),
                TOPIC_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new PartitionRecord().setTopicId(barId2).
                    setPartitionId(0).
                    setLeader(0).
                    setIsr(List.of(1)).
                    setEligibleLeaderReplicas(List.of(2)).
                    setLastKnownElr(List.of(3)),
                PARTITION_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new ClearElrRecord().setTopicName("foo"),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ),
            new ApiMessageAndVersion(
                new ClearElrRecord().setTopicName("bar"),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            ))
        );
        delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        image = delta.apply();
        assertEquals(2, image.topicsById().size());
        assertEquals(2, image.topicsByName().size());

        assertEquals(0, image.getTopic(fooId2).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(fooId2).partitions().get(0).lastKnownElr.length);
        assertEquals(0, image.getTopic(barId2).partitions().get(0).elr.length);
        assertEquals(0, image.getTopic(barId2).partitions().get(0).lastKnownElr.length);
    }

    @Test
    public void testClearElrRecordForNonExistTopic() {
        TopicsImage image = new TopicsImage(newTopicsByIdMap(List.of()),
            newTopicsByNameMap(List.of()));
        TopicsDelta delta = new TopicsDelta(image);
        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new ClearElrRecord().setTopicName("non-exist"),
                CLEAR_ELR_RECORD.highestSupportedVersion()
            )
        );
        assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
    }

    @Test
    public void testTopicDeltaElectionStatsWithEmptyImage() {
        TopicImage image = new TopicImage("topic", Uuid.randomUuid(), Map.of());
        TopicDelta delta = new TopicDelta(image);
        delta.replay(new PartitionRecord().setPartitionId(0).setLeader(0).setIsr(List.of(0, 1)).setReplicas(List.of(0, 1, 2)));
        delta.replay(new PartitionChangeRecord().setPartitionId(0).setLeader(2).setIsr(List.of(2)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING.value()));
        assertEquals(1, delta.partitionToUncleanLeaderElectionCount().get(0));
        delta.replay(new PartitionChangeRecord().setPartitionId(0).setIsr(List.of(1, 2)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value()));
        assertEquals(1, delta.partitionToUncleanLeaderElectionCount().get(0));
        delta.replay(new PartitionChangeRecord().setPartitionId(0).setLeader(0).setIsr(List.of(0)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING.value()));
        assertEquals(2, delta.partitionToUncleanLeaderElectionCount().get(0));
        delta.replay(new PartitionChangeRecord().setPartitionId(0).setLeader(1).setIsr(List.of(1)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING.value()));
        assertEquals(3, delta.partitionToUncleanLeaderElectionCount().get(0));
        assertTrue(delta.partitionToElrElectionCount().isEmpty());

        delta.replay(new PartitionRecord().setPartitionId(1).setLeader(0).setIsr(List.of(0, 1)).setReplicas(List.of(0, 1, 2)));
        delta.replay(new PartitionChangeRecord().setPartitionId(1).setLeader(-1).setIsr(List.of()).setEligibleLeaderReplicas(List.of(0, 1)));
        assertTrue(delta.partitionToElrElectionCount().isEmpty());
        delta.replay(new PartitionChangeRecord().setPartitionId(1).setLeader(1).setIsr(List.of(1)).setEligibleLeaderReplicas(List.of(0, 1)));
        assertEquals(1, delta.partitionToElrElectionCount().get(1));
    }

    @Test
    public void testTopicDeltaElectionStatsWithNonEmptyImage() {
        TopicImage image = new TopicImage("topic", Uuid.randomUuid(), Map.of(
            0, new PartitionRegistration(new PartitionRecord().setPartitionId(0).setLeader(0).setIsr(List.of(0, 1)).setReplicas(List.of(0, 1, 2))),
            1, new PartitionRegistration(new PartitionRecord().setPartitionId(1).setLeader(-1).setIsr(List.of()).setEligibleLeaderReplicas(List.of(0, 1)).setReplicas(List.of(0, 1, 2)))
        ));
        TopicDelta delta = new TopicDelta(image);
        delta.replay(new PartitionRecord().setPartitionId(0).setLeader(2).setIsr(List.of(2)).setReplicas(List.of(0, 1, 2)).setLeaderRecoveryState(LeaderRecoveryState.RECOVERING.value()));
        assertEquals(1, delta.partitionToUncleanLeaderElectionCount().get(0));
        assertTrue(delta.partitionToElrElectionCount().isEmpty());

        delta.replay(new PartitionChangeRecord().setPartitionId(1).setLeader(1).setIsr(List.of(1)).setEligibleLeaderReplicas(List.of(0, 1)));
        assertEquals(1, delta.partitionToElrElectionCount().get(1));
    }

    @Test
    public void testLocalReassignmentChanges() {
        int localId = 3;
        Uuid zooId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "zoo",
                zooId,
                newPartition(new int[] {0, 1, localId}),
                newPartition(new int[] {localId, 1, 2}),
                newPartition(new int[] {0, 1, localId}),
                newPartition(new int[] {localId, 1, 2}),
                newPartition(new int[] {0, 1, 2}),
                newPartition(new int[] {0, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        // zoo-0 - follower to leader
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord().setTopicId(zooId).setPartitionId(0).setLeader(localId),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // zoo-1 - leader to follower
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord().setTopicId(zooId).setPartitionId(1).setLeader(1),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // zoo-2 - follower to removed
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord()
                  .setTopicId(zooId)
                  .setPartitionId(2)
                  .setIsr(List.of(0, 1, 2))
                  .setReplicas(List.of(0, 1, 2)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // zoo-3 - leader to removed
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord()
                  .setTopicId(zooId)
                  .setPartitionId(3)
                  .setLeader(0)
                  .setIsr(List.of(0, 1, 2))
                  .setReplicas(List.of(0, 1, 2)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // zoo-4 - not replica to leader
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord()
                  .setTopicId(zooId)
                  .setPartitionId(4)
                  .setLeader(localId)
                  .setIsr(List.of(localId, 1, 2))
                  .setReplicas(List.of(localId, 1, 2)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );
        // zoo-5 - not replica to follower
        topicRecords.add(
            new ApiMessageAndVersion(
                new PartitionChangeRecord()
                  .setTopicId(zooId)
                  .setPartitionId(5)
                  .setIsr(List.of(0, 1, localId))
                  .setReplicas(List.of(0, 1, localId)),
                PARTITION_CHANGE_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(
            Set.of(new TopicPartition("zoo", 2), new TopicPartition("zoo", 3)),
            changes.deletes()
        );
        assertEquals(
            Set.of(new TopicPartition("zoo", 0), new TopicPartition("zoo", 4)),
            changes.electedLeaders().keySet()
        );
        assertEquals(
            Set.of(new TopicPartition("zoo", 0), new TopicPartition("zoo", 4)),
            changes.leaders().keySet()
        );
        assertEquals(
            Set.of(new TopicPartition("zoo", 1), new TopicPartition("zoo", 5)),
            changes.followers().keySet()
        );


        TopicsImage finalImage = delta.apply();
        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    private static ApiMessageAndVersion newMirrorTopicStateChangeRecord(String topicName, String mirrorName, MirrorPartitionState state) {
        return new ApiMessageAndVersion(
            new MirrorTopicStateChangeRecord()
                .setTopicName(topicName)
                .setMirrorName(mirrorName)
                .setDesiredState(state.value()),
            MIRROR_TOPIC_STATE_CHANGE_RECORD.highestSupportedVersion()
        );
    }

    @Test
    public void testMirrorTopicStateChangeOnExistingTopic() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.MIRRORING));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(), changes.deletes());
        assertEquals(Map.of(), changes.electedLeaders());
        assertEquals(Map.of(), changes.leaders());
        assertEquals(Map.of(), changes.followers());
        assertEquals(
            Map.of(topicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING)),
            changes.mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        TopicImage topic = finalImage.getTopic(topicId);
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING), topic.mirror());
        assertEquals(image.getTopic(topicId).partitions(), topic.partitions());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeOnNewTopic() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new TopicRecord().setName("topic").setTopicId(topicId),
                TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.LOG_ALIGNMENT));
        topicRecords.add(newPartitionRecord(topicId, 0, List.of(localId, 1, 2)));

        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(new TopicPartition("topic", 0)), changes.electedLeaders().keySet());
        assertEquals(
            Map.of(topicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.LOG_ALIGNMENT)),
            changes.mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        TopicImage topic = finalImage.getTopic(topicId);
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.LOG_ALIGNMENT), topic.mirror());
        assertEquals(1, topic.partitions().size());

        testToImage(finalImage, Optional.of(topicRecords));
    }

    @Test
    public void testMirrorTopicDesiredStateChange() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.PAUSED));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(
            Map.of(topicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED)),
            changes.mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        TopicImage topic = finalImage.getTopic(topicId);
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED), topic.mirror());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image, MetadataVersion.IBP_4_5_IV1);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeLastRecordWins() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.MIRRORING));
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.PAUSED));
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.STOPPED));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        assertEquals(
            Map.of(topicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.STOPPED)),
            delta.localChanges(localId).mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        assertEquals(MirrorPartitionState.STOPPED, ((TopicImage.ActiveMirror) finalImage.getTopic(topicId).mirror()).desiredState());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicDisassociation() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.STOPPED),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", null, MirrorPartitionState.UNKNOWN));
        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);
        assertEquals(
            Map.of(topicId, new TopicImage.NoMirror()),
            delta.localChanges(localId).mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        assertEquals(new TopicImage.NoMirror(), finalImage.getTopic(topicId).mirror());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image, MetadataVersion.IBP_4_5_IV1);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicDisassociationWithInvalidDesiredState() {
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.STOPPED),
                newPartition(new int[] {3, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", null, MirrorPartitionState.LOG_ALIGNMENT));
        TopicsDelta delta = new TopicsDelta(image);
        RuntimeException ex = assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
        assertEquals(IllegalArgumentException.class, ex.getCause().getClass());
        assertEquals("desiredState must be UNKNOWN when mirrorName is null, got LOG_ALIGNMENT", ex.getCause().getMessage());
    }

    @Test
    public void testMirrorTopicDesiredStateCannotBeFailed() {
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
                newTopicImage(
                        "topic",
                        topicId,
                        new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING),
                        newPartition(new int[] {3, 1, 2})
                )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.FAILED));
        TopicsDelta delta = new TopicsDelta(image);
        RuntimeException ex = assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
        assertEquals(IllegalArgumentException.class, ex.getCause().getClass());
        assertEquals("invalid active mirror: name=test-mirror, desiredState=FAILED", ex.getCause().getMessage());
    }

    @Test
    public void testSnapshotClearsMirrorTopicAssociation() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid otherTopicId = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        topics.add(
            newTopicImage(
                "other-topic",
                otherTopicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        // The snapshot contains both topics, but "topic" is no longer associated with the mirror.
        List<TopicImage> snapshotTopics = new ArrayList<>();
        snapshotTopics.add(
            newTopicImage(
                "topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        snapshotTopics.add(topics.get(1));
        TopicsImage snapshotImage = new TopicsImage(newTopicsByIdMap(snapshotTopics), newTopicsByNameMap(snapshotTopics));
        List<ApiMessageAndVersion> snapshotRecords = getImageRecords(snapshotImage, MetadataVersion.IBP_4_5_IV1);

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, snapshotRecords);
        delta.finishSnapshot();

        // The topic whose mirror association was removed is reported even though the snapshot has no
        // MirrorTopicStateChangeRecord for it. The other topic is reported because its record is replayed.
        assertEquals(
            Map.of(
                topicId, new TopicImage.NoMirror(),
                otherTopicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED)
            ),
            delta.localChanges(localId).mirrorTopicStates()
        );

        // The topic-level deltas report the same changes: the cleared association is detected because the
        // delta compares against the topic image in the parent TopicsImage, not against its own fresh image.
        assertEquals(
            Map.of(topicId, new TopicImage.NoMirror()),
            delta.changedTopic(topicId).localChanges(localId).mirrorTopicStates()
        );
        assertEquals(
            Map.of(otherTopicId, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED)),
            delta.changedTopic(otherTopicId).localChanges(localId).mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        assertEquals(snapshotImage, finalImage);
        TopicImage topic = finalImage.getTopic(topicId);
        assertEquals(new TopicImage.NoMirror(), topic.mirror());
        TopicImage otherTopic = finalImage.getTopic(otherTopicId);
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.PAUSED), otherTopic.mirror());

        testToImage(finalImage, Optional.of(snapshotRecords));
    }

    @Test
    public void testMirrorTopicStateChangeWithUnchangedStateReported() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.MIRRORING));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        // Re-writing the current state must still be reported, so that brokers re-process the mirror partitions.
        TopicImage.Mirror expected = new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING);
        assertEquals(Map.of(topicId, expected), delta.localChanges(localId).mirrorTopicStates());
        assertEquals(Map.of(topicId, expected), delta.changedTopic(topicId).localChanges(localId).mirrorTopicStates());

        TopicsImage finalImage = delta.apply();
        assertEquals(image, finalImage);

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image, MetadataVersion.IBP_4_5_IV1);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeAfterTopicRecreated() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid topicId2 = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(topicId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(
            new ApiMessageAndVersion(
                new TopicRecord().setName("topic").setTopicId(topicId2),
                TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(newPartitionRecord(topicId2, 0, List.of(localId, 1, 2)));
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.MIRRORING));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(new TopicPartition("topic", 0)), changes.deletes());
        assertEquals(
            Map.of(topicId2, new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING)),
            changes.mirrorTopicStates()
        );

        TopicsImage finalImage = delta.apply();
        assertNull(finalImage.getTopic(topicId));
        TopicImage topic = finalImage.getTopic("topic");
        assertEquals(topicId2, topic.id());
        assertEquals(new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING), topic.mirror());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeAfterRecreatingMirroredTopic() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");
        Uuid topicId2 = Uuid.fromString("f62ptyETTjet8SL5ZeREiw");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                new TopicImage.ActiveMirror("test-mirror", MirrorPartitionState.MIRRORING),
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(topicId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(
            new ApiMessageAndVersion(
                new TopicRecord().setName("topic").setTopicId(topicId2),
                TOPIC_RECORD.highestSupportedVersion()
            )
        );
        topicRecords.add(newPartitionRecord(topicId2, 0, List.of(localId, 1, 2)));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        assertEquals(Map.of(), delta.localChanges(localId).mirrorTopicStates());

        TopicsImage finalImage = delta.apply();
        TopicImage topic = finalImage.getTopic("topic");
        assertEquals(topicId2, topic.id());
        assertEquals(new TopicImage.NoMirror(), topic.mirror());

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image, MetadataVersion.IBP_4_5_IV1);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeOnDeletedTopic() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "test-topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, List.of(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(topicId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            )
        ));

        List<ApiMessageAndVersion> mirrorRecords = List.of(
            newMirrorTopicStateChangeRecord("test-topic", "test-mirror", MirrorPartitionState.MIRRORING));
        RuntimeException e = assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, mirrorRecords));
        assertTrue(e.getMessage().contains("no such topic found"), e.getMessage());

        assertNull(delta.changedTopic(topicId));
        assertNull(delta.apply().getTopic("test-topic"));
    }

    @Test
    public void testMirrorTopicStateChangeThenTopicDeleted() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<TopicImage> topics = new ArrayList<>();
        topics.add(
            newTopicImage(
                "topic",
                topicId,
                newPartition(new int[] {localId, 1, 2})
            )
        );
        TopicsImage image = new TopicsImage(newTopicsByIdMap(topics), newTopicsByNameMap(topics));

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(newMirrorTopicStateChangeRecord("topic", "test-mirror", MirrorPartitionState.MIRRORING));
        topicRecords.add(
            new ApiMessageAndVersion(
                new RemoveTopicRecord().setTopicId(topicId),
                REMOVE_TOPIC_RECORD.highestSupportedVersion()
            )
        );

        TopicsDelta delta = new TopicsDelta(image);
        RecordTestUtils.replayAll(delta, topicRecords);

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Set.of(new TopicPartition("topic", 0)), changes.deletes());
        assertEquals(Map.of(), changes.mirrorTopicStates());

        TopicsImage finalImage = delta.apply();
        assertNull(finalImage.getTopic(topicId));
        assertNull(finalImage.getTopic("topic"));

        List<ApiMessageAndVersion> imageRecords = getImageRecords(image);
        imageRecords.addAll(topicRecords);
        testToImage(finalImage, Optional.of(imageRecords));
    }

    @Test
    public void testMirrorTopicStateChangeAfterCreatedTopicDeleted() {
        int localId = 3;
        Uuid topicId = Uuid.fromString("0hHJ3X5ZQ-CFfQ5xgpj90w");

        List<ApiMessageAndVersion> topicRecords = new ArrayList<>();
        topicRecords.add(
                new ApiMessageAndVersion(
                        new TopicRecord().setName("test-topic").setTopicId(topicId),
                        TOPIC_RECORD.highestSupportedVersion()
                )
        );
        topicRecords.add(newPartitionRecord(topicId, 0, List.of(0, 1, 2)));
        topicRecords.add(
                new ApiMessageAndVersion(
                        new RemoveTopicRecord().setTopicId(topicId),
                        REMOVE_TOPIC_RECORD.highestSupportedVersion()
                )
        );
        topicRecords.add(newMirrorTopicStateChangeRecord("test-topic", "test-mirror", MirrorPartitionState.MIRRORING));

        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY);
        RuntimeException e = assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
        assertTrue(e.getMessage().contains("Unable to process mirror topic state change for mirror test-mirror with topic name test-topic: no such topic found."));

        LocalReplicaChanges changes = delta.localChanges(localId);
        assertEquals(Map.of(), changes.leaders());
        assertEquals(Map.of(), changes.followers());
        assertEquals(Set.of(), changes.deletes());
        assertEquals(Map.of(), changes.topicIds());
        assertEquals(Map.of(), changes.mirrorTopicStates());

        TopicsImage finalImage = delta.apply();
        assertNull(finalImage.getTopic(topicId));
        assertNull(finalImage.getTopic("test-topic"));
    }

    @Test
    public void testMirrorTopicStateChangeOnNonExistingTopic() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY);
        List<ApiMessageAndVersion> topicRecords = List.of(
            newMirrorTopicStateChangeRecord("non-exist", "test-mirror", MirrorPartitionState.MIRRORING));
        RuntimeException e = assertThrows(RuntimeException.class, () -> RecordTestUtils.replayAll(delta, topicRecords));
        assertTrue(e.getMessage().contains("no such topic found"), e.getMessage());
    }

    @Test
    public void testEmptyImageRoundTrip() {
        testToImage(TopicsImage.EMPTY);
    }

    @Test
    public void testImage1RoundTrip() {
        testToImage(IMAGE1);
    }

    @Test
    public void testApplyDelta1() {
        assertEquals(IMAGE2, DELTA1.apply());
        // check image1 + delta1 = image2, since records for image1 + delta1 might differ from records from image2
        List<ApiMessageAndVersion> records = getImageRecords(IMAGE1);
        records.addAll(DELTA1_RECORDS);
        testToImage(IMAGE2, records);
    }

    @Test
    public void testImage2RoundTrip() {
        testToImage(IMAGE2);
    }

    private static void testToImage(TopicsImage image) {
        testToImage(image, Optional.empty());
    }

    private static void testToImage(TopicsImage image, Optional<List<ApiMessageAndVersion>> fromRecords) {
        testToImage(image, fromRecords.orElseGet(() -> getImageRecords(image)));
    }

    private static void testToImage(TopicsImage image, List<ApiMessageAndVersion> fromRecords) {
        // test from empty image stopping each of the various intermediate images along the way
        new RecordTestUtils.TestThroughAllIntermediateImagesLeadingToFinalImageHelper<>(
            () -> TopicsImage.EMPTY,
            TopicsDelta::new
        ).test(image, fromRecords);
    }

    private static List<ApiMessageAndVersion> getImageRecords(TopicsImage image) {
        return getImageRecords(image, MetadataVersion.latestProduction());
    }

    private static List<ApiMessageAndVersion> getImageRecords(TopicsImage image, MetadataVersion metadataVersion) {
        RecordListWriter writer = new RecordListWriter();
        image.write(writer, new ImageWriterOptions.Builder(metadataVersion).build());
        return writer.records();
    }

    @Test
    public void testTopicNameToIdView() {
        Map<String, Uuid> map = IMAGE1.topicNameToIdView();
        assertTrue(map.containsKey("foo"));
        assertEquals(FOO_UUID, map.get("foo"));
        assertTrue(map.containsKey("bar"));
        assertEquals(BAR_UUID, map.get("bar"));
        assertFalse(map.containsKey("baz"));
        assertNull(map.get("baz"));
        Set<Uuid> uuids = new HashSet<>();
        map.values().iterator().forEachRemaining(uuids::add);
        Set<Uuid> expectedUuids = Set.of(
            Uuid.fromString("ThIaNwRnSM2Nt9Mx1v0RvA"),
            Uuid.fromString("f62ptyETTjet8SL5ZeREiw"));
        assertEquals(expectedUuids, uuids);
        assertThrows(UnsupportedOperationException.class, () -> map.remove("foo"));
        assertThrows(UnsupportedOperationException.class, () -> map.put("bar", FOO_UUID));
    }

    @Test
    public void testTopicIdToNameView() {
        Map<Uuid, String> map = IMAGE1.topicIdToNameView();
        assertTrue(map.containsKey(FOO_UUID));
        assertEquals("foo", map.get(FOO_UUID));
        assertTrue(map.containsKey(BAR_UUID));
        assertEquals("bar", map.get(BAR_UUID));
        assertFalse(map.containsKey(BAZ_UUID));
        assertNull(map.get(BAZ_UUID));
        Set<String> names = new HashSet<>();
        map.values().iterator().forEachRemaining(names::add);
        Set<String> expectedNames = Set.of("foo", "bar");
        assertEquals(expectedNames, names);
        assertThrows(UnsupportedOperationException.class, () -> map.remove(FOO_UUID));
        assertThrows(UnsupportedOperationException.class, () -> map.put(FOO_UUID, "bar"));

        var result = IMAGE1.topicIdToNameView().get("zar");
        assertNull(result);
    }

    @Test
    public void testTopicsDeltaCreateThenDelete() {
        TopicsDelta delta = new TopicsDelta(TopicsImage.EMPTY);
        delta.replay(new TopicRecord().setName("test").setTopicId(FOO_UUID));
        assertTrue(delta.createdTopicIds().contains(FOO_UUID));
        assertFalse(delta.deletedTopicIds().contains(FOO_UUID));
        delta.replay(new RemoveTopicRecord().setTopicId(FOO_UUID));
        assertFalse(delta.deletedTopicIds().contains(FOO_UUID));
        assertFalse(delta.createdTopicIds().contains(FOO_UUID));
    }

    @Test
    public void testPartitionReplicasWithEmptyImage() {
        TopicsImage image = topicsImage(List.of());
        assertTrue(image.partitionReplicas(FOO_UUID, 0).isEmpty());
    }

    @Test
    public void testPartitionReplicas() {
        TopicsImage image = topicsImage(List.of(
                newTopicImage(FOO_0.topic(), FOO_0.topicId(), newPartition(new int[]{0, 1, 2}))
        ));
        assertEquals(List.of(0, 1, 2), image.partitionReplicas(FOO_UUID, 0));
    }

    private static TopicsImage topicsImage(List<TopicImage> topics) {
        TopicsImage retval = TopicsImage.EMPTY;
        for (TopicImage topic : topics) {
            retval = retval.including(topic);
        }
        return retval;
    }
}
