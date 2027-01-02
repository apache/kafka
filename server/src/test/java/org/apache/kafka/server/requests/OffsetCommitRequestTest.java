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
package org.apache.kafka.server.requests;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.server.config.ServerConfigs;

@ClusterTestDefaults(
    types = {Type.KRAFT},
    serverProperties = {
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    }
)
public class OffsetCommitRequestTest {

    @ClusterTest
    public void testOffsetCommitWithNewConsumerGroupProtocol(ClusterInstance cluster) throws Exception {
        testOffsetCommit(cluster, true);
    }

    @ClusterTest
    public void testOffsetCommitWithOldConsumerGroupProtocol(ClusterInstance cluster) throws Exception {
        testOffsetCommit(cluster, false);
    }

    @ClusterTest(
        serverProperties = {
            @ClusterConfigProperty(key = ServerConfigs.MESSAGE_MAX_BYTES_CONFIG, value = "1000")
        }
    )
    public void testOffsetCommitExceedingMaxMessageSize(ClusterInstance cluster) throws Exception {
        var groups = new GroupCoordinatorRequestHelper(cluster);

        // Creates the __consumer_offsets topics because it won't be created automatically
        // in this test because it does not use FindCoordinator API.
        groups.createOffsetsTopic();

        // Create the topic.
        Uuid topicId = groups.createTopic("foo", 1);

        short latestVersion = ApiKeys.OFFSET_COMMIT.latestVersion(groups.isUnstableApiEnabled());
        for (short version = ApiKeys.OFFSET_COMMIT.oldestVersion(); version <= latestVersion; version++) {
            // Commit offset with metadata larger than message.max.bytes should fail.
            groups.commitOffset(
                "grp",
                "",
                -1,
                "foo",
                topicId,
                0,
                100L,
                "m".repeat(2000),
                Errors.INVALID_COMMIT_OFFSET_SIZE,
                version
            );
        }
    }

    private void testOffsetCommit(ClusterInstance cluster, boolean useNewProtocol) throws Exception {
        var groups = new GroupCoordinatorRequestHelper(cluster);

        // Creates the __consumer_offsets topics because it won't be created automatically
        // in this test because it does not use FindCoordinator API.
        groups.createOffsetsTopic();

        // Create the topic.
        Uuid topicId = groups.createTopic("foo", 3);

        // Join the consumer group. Note that we don't heartbeat here so we must use
        // a session long enough for the duration of the test.
        var member = groups.joinConsumerGroup("grp", useNewProtocol);

        short latestVersion = ApiKeys.OFFSET_COMMIT.latestVersion(groups.isUnstableApiEnabled());
        for (short version = ApiKeys.OFFSET_COMMIT.oldestVersion(); version <= latestVersion; version++) {
            // Commit offset.
            groups.commitOffset(
                "grp",
                member.memberId(),
                member.memberEpoch(),
                "foo",
                topicId,
                0,
                100L,
                useNewProtocol && version < 9 ? Errors.UNSUPPORTED_VERSION : Errors.NONE,
                version
            );

            // Commit offset with unknown group should fail.
            groups.commitOffset(
                "unknown",
                member.memberId(),
                member.memberEpoch(),
                "foo",
                topicId,
                0,
                100L,
                version >= 9 ? Errors.GROUP_ID_NOT_FOUND : Errors.ILLEGAL_GENERATION,
                version
            );

            // Commit offset with empty group id should fail.
            groups.commitOffset(
                "",
                member.memberId(),
                member.memberEpoch(),
                "foo",
                topicId,
                0,
                100L,
                version >= 9 ? Errors.GROUP_ID_NOT_FOUND : Errors.ILLEGAL_GENERATION,
                version
            );

            // Commit offset with unknown member id should fail.
            groups.commitOffset(
                "grp",
                "",
                member.memberEpoch(),
                "foo",
                topicId,
                0,
                100L,
                Errors.UNKNOWN_MEMBER_ID,
                version
            );

            // Commit offset with stale member epoch should fail.
            groups.commitOffset(
                "grp",
                member.memberId(),
                member.memberEpoch() + 1,
                "foo",
                topicId,
                0,
                100L,
                staleMemberEpochError(useNewProtocol, version),
                version
            );

            // Commit offset to a group without member id/epoch should succeed.
            // This simulates a call from the admin client.
            groups.commitOffset(
                "other-grp",
                "",
                -1,
                "foo",
                topicId,
                0,
                100L,
                Errors.NONE,
                version
            );

            // Commit offset to a group with an unknown topic id.
            if (version >= 10) {
                groups.commitOffset(
                    "grp",
                    member.memberId(),
                    member.memberEpoch(),
                    "bar",
                    Uuid.randomUuid(),
                    0,
                    100L,
                    Errors.UNKNOWN_TOPIC_ID,
                    version
                );
            }
        }
    }

    private static Errors staleMemberEpochError(boolean useNewProtocol, short version) {
        if (useNewProtocol && version >= 9) {
            return Errors.STALE_MEMBER_EPOCH;
        } else if (useNewProtocol) {
            return Errors.UNSUPPORTED_VERSION;
        } else {
            return Errors.ILLEGAL_GENERATION;
        }
    }
}
