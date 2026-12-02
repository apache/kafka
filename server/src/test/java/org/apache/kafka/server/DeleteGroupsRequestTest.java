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
package org.apache.kafka.server;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeGroupsResponseData.DescribedGroup;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.coordinator.group.classic.ClassicGroupState;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

@ClusterTestDefaults(
    types = {Type.KRAFT},
    serverProperties = {
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, value = "1"),
        @ClusterConfigProperty(key = GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, value = "1")
    }
)
public class DeleteGroupsRequestTest extends GroupCoordinatorBaseRequestTest {

    DeleteGroupsRequestTest(ClusterInstance cluster) {
        super(cluster);
    }

    @ClusterTest
    public void testDeleteGroupsWithNewConsumerGroupProtocol() throws Exception {
        testDeleteGroups(true);
    }

    @ClusterTest
    public void testDeleteGroupsWithOldConsumerGroupProtocol() throws Exception {
        testDeleteGroups(false);
    }

    private void testDeleteGroups(boolean useNewProtocol) throws Exception {
        // Creates the __consumer_offsets topics because it won't be created automatically
        // in this test because it does not use FindCoordinator API.
        createOffsetsTopic();

        // Create the topic.
        Uuid topicId = createTopic("foo", 3);

        // Join the consumer group. Note that we don't heartbeat here so we must use
        // a session long enough for the duration of the test.
        // We test DeleteGroups on empty and non-empty groups. Here we create the non-empty group.
        joinConsumerGroup("grp-non-empty", useNewProtocol);

        short latestVersion = ApiKeys.DELETE_GROUPS.latestVersion(isUnstableApiEnabled());
        for (short version = ApiKeys.DELETE_GROUPS.oldestVersion(); version <= latestVersion; version++) {
            // Join the consumer group. Note that we don't heartbeat here so we must use
            // a session long enough for the duration of the test.
            MemberIdAndEpoch member = joinConsumerGroup("grp", useNewProtocol);

            // The member leaves the group so that grp is empty and ready to be deleted.
            leaveGroup(
                "grp",
                member.memberId(),
                useNewProtocol,
                ApiKeys.LEAVE_GROUP.latestVersion(isUnstableApiEnabled())
            );

            deleteGroups(
                List.of("grp-non-empty", "grp", ""),
                List.of(Errors.NON_EMPTY_GROUP, Errors.NONE, Errors.GROUP_ID_NOT_FOUND),
                version
            );

            if (useNewProtocol) {
                commitOffset(
                    "grp",
                    member.memberId(),
                    member.memberEpoch(),
                    "foo",
                    topicId,
                    0,
                    100L,
                    Errors.GROUP_ID_NOT_FOUND,
                    ApiKeys.OFFSET_COMMIT.latestVersion(isUnstableApiEnabled())
                );
            } else {
                assertEquals(
                    List.of(new DescribedGroup()
                        .setGroupId("grp")
                        .setGroupState(ClassicGroupState.DEAD.toString())
                        .setErrorCode(Errors.GROUP_ID_NOT_FOUND.code())
                        .setErrorMessage("Group grp not found.")
                    ),
                    describeGroups(List.of("grp"))
                );
            }
        }
    }
}
