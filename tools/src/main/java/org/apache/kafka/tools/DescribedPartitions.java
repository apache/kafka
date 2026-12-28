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
package org.apache.kafka.tools;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Partitions grouped by the result of one describeTopics call.
 *
 * @param nonExistent   Partitions that do not exist, because the topic does not exist or has fewer partitions.
 * @param withoutLeader Partitions that exist but have no leader.
 * @param withLeader    Partitions that exist and have a leader.
 */
public record DescribedPartitions(
    List<TopicPartition> nonExistent,
    List<TopicPartition> withoutLeader,
    List<TopicPartition> withLeader
) {

    public DescribedPartitions {
        nonExistent = List.copyOf(nonExistent);
        withoutLeader = List.copyOf(withoutLeader);
        withLeader = List.copyOf(withLeader);
    }

    /**
     * Describes the topics of the given partitions in one call, and groups the partitions by the result.
     * If a topic does not exist, all of its partitions are added to {@link #nonExistent()}.
     * Other errors are thrown as RuntimeException.
     */
    public static DescribedPartitions describe(Admin admin, Collection<TopicPartition> partitions, DescribeTopicsOptions options) {
        Set<String> topics = partitions.stream().map(TopicPartition::topic).collect(Collectors.toSet());

        Map<String, Map<Integer, TopicPartitionInfo>> partitionInfosByTopic = new HashMap<>();
        admin.describeTopics(topics, options).topicNameValues().forEach((topic, future) -> {
            try {
                partitionInfosByTopic.put(topic, future.get().partitions().stream()
                    .collect(Collectors.toMap(TopicPartitionInfo::partition, Function.identity())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof UnknownTopicOrPartitionException))
                    throw new RuntimeException(e);
                // The topic does not exist, so all of its partitions are added to nonExistent below
            }
        });

        List<TopicPartition> nonExistent = new ArrayList<>();
        List<TopicPartition> withoutLeader = new ArrayList<>();
        List<TopicPartition> withLeader = new ArrayList<>();
        for (TopicPartition tp : partitions) {
            // info is null if the topic does not exist, or if the topic has fewer partitions now
            TopicPartitionInfo info = partitionInfosByTopic.getOrDefault(tp.topic(), Map.of()).get(tp.partition());
            if (info == null)
                nonExistent.add(tp);
            else if (info.leader() == null)
                withoutLeader.add(tp);
            else
                withLeader.add(tp);
        }
        return new DescribedPartitions(nonExistent, withoutLeader, withLeader);
    }
}
