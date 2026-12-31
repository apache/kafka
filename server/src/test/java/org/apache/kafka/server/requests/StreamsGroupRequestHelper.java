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

import org.apache.kafka.common.message.StreamsGroupDescribeRequestData;
import org.apache.kafka.common.message.StreamsGroupDescribeResponseData.DescribedGroup;
import org.apache.kafka.common.message.StreamsGroupHeartbeatRequestData;
import org.apache.kafka.common.message.StreamsGroupHeartbeatResponseData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateRequestData.TopologyDescription;
import org.apache.kafka.common.message.StreamsGroupTopologyDescriptionUpdateResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.StreamsGroupDescribeRequest;
import org.apache.kafka.common.requests.StreamsGroupDescribeResponse;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest;
import org.apache.kafka.common.requests.StreamsGroupHeartbeatResponse;
import org.apache.kafka.common.requests.StreamsGroupTopologyDescriptionUpdateRequest;
import org.apache.kafka.common.requests.StreamsGroupTopologyDescriptionUpdateResponse;
import org.apache.kafka.common.test.ClusterInstance;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.kafka.test.TestUtils.retryOnExceptionWithTimeout;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Helper for the tests which send streams group requests to a broker. A test creates it with
 * the {@link ClusterInstance} it runs against.
 * <p>
 * This is the Java version of the streams group helpers of the Scala
 * {@code kafka.server.GroupCoordinatorBaseRequestTest} in the core module. It only has the helpers
 * used by the tests which have been rewritten in Java so far (KAFKA-21705).
 */
public class StreamsGroupRequestHelper {

    private final GroupCoordinatorRequestHelper groups;

    public StreamsGroupRequestHelper(ClusterInstance cluster) {
        this.groups = new GroupCoordinatorRequestHelper(cluster);
    }

    public List<DescribedGroup> streamsGroupDescribe(
        List<String> groupIds,
        boolean includeTopologyDescription
    ) throws IOException {
        StreamsGroupDescribeRequest streamsGroupDescribeRequest = new StreamsGroupDescribeRequest.Builder(
            new StreamsGroupDescribeRequestData()
                .setGroupIds(groupIds)
                .setIncludeTopologyDescription(includeTopologyDescription)
        ).build(ApiKeys.STREAMS_GROUP_DESCRIBE.latestVersion(groups.isUnstableApiEnabled()));

        StreamsGroupDescribeResponse streamsGroupDescribeResponse = groups.connectAndReceive(streamsGroupDescribeRequest);
        return streamsGroupDescribeResponse.data().groups();
    }

    public StreamsGroupTopologyDescriptionUpdateResponseData streamsGroupTopologyDescriptionUpdate(
        String groupId,
        String memberId,
        int topologyEpoch,
        TopologyDescription topologyDescription
    ) throws IOException {
        StreamsGroupTopologyDescriptionUpdateRequest streamsGroupTopologyDescriptionUpdateRequest =
            new StreamsGroupTopologyDescriptionUpdateRequest.Builder(
                new StreamsGroupTopologyDescriptionUpdateRequestData()
                    .setGroupId(groupId)
                    .setMemberId(memberId)
                    .setTopologyEpoch(topologyEpoch)
                    .setTopologyDescription(topologyDescription)
            ).build(ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE.latestVersion(groups.isUnstableApiEnabled()));

        StreamsGroupTopologyDescriptionUpdateResponse streamsGroupTopologyDescriptionUpdateResponse =
            groups.connectAndReceive(streamsGroupTopologyDescriptionUpdateRequest);
        return streamsGroupTopologyDescriptionUpdateResponse.data();
    }

    /**
     * Sends the heartbeat until the response has no error.
     * <p>
     * The caller passes the request data, so the fields which it does not set keep their default values.
     */
    public StreamsGroupHeartbeatResponseData streamsGroupHeartbeat(
        StreamsGroupHeartbeatRequestData data
    ) throws InterruptedException {
        StreamsGroupHeartbeatRequest streamsGroupHeartbeatRequest = new StreamsGroupHeartbeatRequest.Builder(data)
            .build(ApiKeys.STREAMS_GROUP_HEARTBEAT.latestVersion(groups.isUnstableApiEnabled()));

        // Send the request until receiving a successful response. There is a delay
        // here because the group coordinator is loaded in the background.
        AtomicReference<StreamsGroupHeartbeatResponse> streamsGroupHeartbeatResponse = new AtomicReference<>();
        retryOnExceptionWithTimeout(() -> {
            streamsGroupHeartbeatResponse.set(groups.connectAndReceive(streamsGroupHeartbeatRequest));
            assertEquals(
                Errors.NONE.code(),
                streamsGroupHeartbeatResponse.get().data().errorCode(),
                "Could not heartbeat successfully. Last response " + streamsGroupHeartbeatResponse.get() + "."
            );
        });

        return streamsGroupHeartbeatResponse.get().data();
    }
}
