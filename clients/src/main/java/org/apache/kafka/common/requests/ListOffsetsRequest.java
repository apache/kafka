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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ListOffsetsRequestData;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsPartition;
import org.apache.kafka.common.message.ListOffsetsRequestData.ListOffsetsTopic;
import org.apache.kafka.common.message.ListOffsetsResponseData;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsPartitionResponse;
import org.apache.kafka.common.message.ListOffsetsResponseData.ListOffsetsTopicResponse;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Readable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ListOffsetsRequest extends AbstractRequest {
    public static final long EARLIEST_TIMESTAMP = -2L;
    public static final long LATEST_TIMESTAMP = -1L;
    public static final long MAX_TIMESTAMP = -3L;

    /**
     * It is used to represent the earliest message stored in the local log which is also called the local-log-start-offset
     */
    public static final long EARLIEST_LOCAL_TIMESTAMP = -4L;

    public static final long LATEST_TIERED_TIMESTAMP = -5L;

    public static final long EARLIEST_PENDING_UPLOAD_TIMESTAMP = -6L;

    /**
     * The latest version which identifies topics by name. Later versions identify topics by ID.
     */
    public static final short LATEST_VERSION_WITH_TOPIC_NAMES = 11;

    public static final int CONSUMER_REPLICA_ID = -1;
    public static final int DEBUGGING_REPLICA_ID = -2;

    private final ListOffsetsRequestData data;
    private final Set<TopicPartition> duplicatePartitions;

    public static class Builder extends AbstractRequest.Builder<ListOffsetsRequest> {
        private final ListOffsetsRequestData data;

        public static Builder forConsumer(IsolationLevel isolationLevel) {
            return forConsumer(isolationLevel, false, false, false, false);
        }

        public static Builder forConsumer(IsolationLevel isolationLevel, boolean canUseTopicIds) {
            return forConsumer(isolationLevel, false, false, false, false, canUseTopicIds);
        }

        public static Builder forConsumer(IsolationLevel isolationLevel,
                                          boolean requireMaxTimestamp,
                                          boolean requireEarliestLocalTimestamp,
                                          boolean requireTieredStorageTimestamp,
                                          boolean requireEarliestPendingUploadTimestamp) {
            return forConsumer(isolationLevel, requireMaxTimestamp, requireEarliestLocalTimestamp,
                    requireTieredStorageTimestamp, requireEarliestPendingUploadTimestamp, false);
        }

        public static Builder forConsumer(IsolationLevel isolationLevel,
                                          boolean requireMaxTimestamp,
                                          boolean requireEarliestLocalTimestamp,
                                          boolean requireTieredStorageTimestamp,
                                          boolean requireEarliestPendingUploadTimestamp,
                                          boolean canUseTopicIds) {
            short minVersion = minVersionFor(isolationLevel);
            if (requireEarliestPendingUploadTimestamp)
                minVersion = 11;
            else if (requireTieredStorageTimestamp)
                minVersion = 9;
            else if (requireEarliestLocalTimestamp)
                minVersion = 8;
            else if (requireMaxTimestamp)
                minVersion = 7;
            short maxVersion = canUseTopicIds ? ApiKeys.LIST_OFFSETS.latestVersion() : LATEST_VERSION_WITH_TOPIC_NAMES;
            return new Builder(minVersion, maxVersion, CONSUMER_REPLICA_ID, isolationLevel);
        }

        /**
         * @param isolationLevel       the isolation level
         * @param requestHeaderVersion the latest request header version which may be used
         * @param canUseTopicIds       whether every topic of the request has a topic ID
         */
        public static Builder forConsumer(IsolationLevel isolationLevel, short requestHeaderVersion, boolean canUseTopicIds) {
            short maxVersion = ApiKeys.LIST_OFFSETS.latestVersionForRequestHeader(requestHeaderVersion);
            if (!canUseTopicIds)
                maxVersion = (short) Math.min(maxVersion, LATEST_VERSION_WITH_TOPIC_NAMES);
            return new Builder(minVersionFor(isolationLevel), maxVersion, CONSUMER_REPLICA_ID, isolationLevel);
        }

        private static short minVersionFor(IsolationLevel isolationLevel) {
            return isolationLevel == IsolationLevel.READ_COMMITTED ? 2 : ApiKeys.LIST_OFFSETS.oldestVersion();
        }

        public static Builder forReplica(short allowedVersion, int replicaId) {
            return new Builder(ApiKeys.LIST_OFFSETS.oldestVersion(), allowedVersion, replicaId, IsolationLevel.READ_UNCOMMITTED);
        }

        private Builder(short oldestAllowedVersion,
                        short latestAllowedVersion,
                        int replicaId,
                        IsolationLevel isolationLevel) {
            super(ApiKeys.LIST_OFFSETS, oldestAllowedVersion, latestAllowedVersion);
            data = new ListOffsetsRequestData()
                      .setIsolationLevel(isolationLevel.id())
                      .setReplicaId(replicaId);
        }

        public Builder setTargetTimes(List<ListOffsetsTopic> topics) {
            data.setTopics(topics);
            return this;
        }

        public Builder setTimeoutMs(int timeoutMs) {
            data.setTimeoutMs(timeoutMs);
            return this;
        }

        @Override
        public ListOffsetsRequest build(short version) {
            if (version > LATEST_VERSION_WITH_TOPIC_NAMES) {
                data.topics().forEach(topic -> {
                    if (topic.topicId() == null || topic.topicId().equals(Uuid.ZERO_UUID)) {
                        throw new UnsupportedVersionException("The broker list offsets api version " +
                                version + " does require usage of topic ids.");
                    }
                });
            } else {
                data.topics().forEach(topic -> {
                    if (topic.name() == null || topic.name().isEmpty()) {
                        throw new UnsupportedVersionException("The broker list offsets api version " +
                                version + " does require usage of topic names.");
                    }
                });
            }

            return new ListOffsetsRequest(data, version);
        }

        @Override
        public String toString() {
            return data.toString();
        }
    }

    /**
     * Private constructor with a specified version.
     */
    private ListOffsetsRequest(ListOffsetsRequestData data, short version) {
        super(ApiKeys.LIST_OFFSETS, version);
        this.data = data;
        // Topics are identified by ID in later versions, so their duplicates can only be found
        // after the IDs are resolved to names.
        duplicatePartitions = version > LATEST_VERSION_WITH_TOPIC_NAMES ? Set.of() : duplicatePartitions(data.topics());
    }

    /**
     * Returns the partitions which appear more than once in the given topics, identified by topic name.
     */
    public static Set<TopicPartition> duplicatePartitions(List<ListOffsetsTopic> topics) {
        Set<TopicPartition> duplicatePartitions = new HashSet<>();
        Set<TopicPartition> partitions = new HashSet<>();
        for (ListOffsetsTopic topic : topics) {
            for (ListOffsetsPartition partition : topic.partitions()) {
                TopicPartition tp = new TopicPartition(topic.name(), partition.partitionIndex());
                if (!partitions.add(tp)) {
                    duplicatePartitions.add(tp);
                }
            }
        }
        return duplicatePartitions;
    }

    @Override
    public AbstractResponse getErrorResponse(int throttleTimeMs, Throwable e) {
        short errorCode = Errors.forException(e).code();

        List<ListOffsetsTopicResponse> responses = new ArrayList<>();
        for (ListOffsetsTopic topic : data.topics()) {
            ListOffsetsTopicResponse topicResponse = new ListOffsetsTopicResponse()
                    .setName(topic.name())
                    .setTopicId(topic.topicId());
            List<ListOffsetsPartitionResponse> partitions = new ArrayList<>();
            for (ListOffsetsPartition partition : topic.partitions()) {
                ListOffsetsPartitionResponse partitionResponse = new ListOffsetsPartitionResponse()
                        .setErrorCode(errorCode)
                        .setPartitionIndex(partition.partitionIndex());
                partitionResponse.setOffset(ListOffsetsResponse.UNKNOWN_OFFSET)
                        .setTimestamp(ListOffsetsResponse.UNKNOWN_TIMESTAMP);
                partitions.add(partitionResponse);
            }
            topicResponse.setPartitions(partitions);
            responses.add(topicResponse);
        }
        ListOffsetsResponseData responseData = new ListOffsetsResponseData()
                .setThrottleTimeMs(throttleTimeMs)
                .setTopics(responses);
        return new ListOffsetsResponse(responseData);
    }

    @Override
    public ListOffsetsRequestData data() {
        return data;
    }

    public int replicaId() {
        return data.replicaId();
    }

    public IsolationLevel isolationLevel() {
        return IsolationLevel.forId(data.isolationLevel());
    }

    public List<ListOffsetsTopic> topics() {
        return data.topics();
    }

    public Set<TopicPartition> duplicatePartitions() {
        return duplicatePartitions;
    }

    public int timeoutMs() {
        return data.timeoutMs();
    }

    public static ListOffsetsRequest parse(Readable readable, short version) {
        return new ListOffsetsRequest(new ListOffsetsRequestData(readable, version), version);
    }

    /**
     * Groups the partitions by topic. A topic gets its ID from {@code topicIds}, or no ID if it is not there.
     */
    public static List<ListOffsetsTopic> toListOffsetsTopics(Map<TopicPartition, ListOffsetsPartition> timestampsToSearch,
                                                             Map<String, Uuid> topicIds) {
        Map<String, ListOffsetsTopic> topics = new HashMap<>();
        for (Map.Entry<TopicPartition, ListOffsetsPartition> entry : timestampsToSearch.entrySet()) {
            TopicPartition tp = entry.getKey();
            ListOffsetsTopic topic = topics.computeIfAbsent(tp.topic(), k -> new ListOffsetsTopic()
                    .setName(tp.topic())
                    .setTopicId(topicIds.getOrDefault(tp.topic(), Uuid.ZERO_UUID)));
            topic.partitions().add(entry.getValue());
        }
        return new ArrayList<>(topics.values());
    }

    /**
     * Returns the topic IDs of the given partitions if all of them have one, otherwise an empty map,
     * so a request either identifies all its topics by ID or none of them.
     */
    public static Map<String, Uuid> topicIdsIfAllKnown(Collection<TopicPartition> partitions, Map<String, Uuid> topicIds) {
        Map<String, Uuid> result = new HashMap<>();
        for (TopicPartition tp : partitions) {
            Uuid topicId = topicIds.get(tp.topic());
            if (topicId == null || Uuid.ZERO_UUID.equals(topicId))
                return Map.of();
            result.put(tp.topic(), topicId);
        }
        return result;
    }
}
