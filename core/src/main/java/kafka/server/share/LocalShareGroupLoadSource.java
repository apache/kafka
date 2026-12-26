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

import kafka.server.ReplicaManager;

import org.apache.kafka.coordinator.group.assignor.PartitionLoad;
import org.apache.kafka.coordinator.group.assignor.ShareGroupLoadSource;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.storage.internals.log.UnifiedLog;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import scala.Option;

/**
 * Samples the share partitions that this broker leads. Partitions led by other brokers are
 * unknown, so the adaptive assignor only sees the whole group when this broker leads all of it.
 * A multi-broker version needs a load request to each leader (KIP-1400).
 */
public class LocalShareGroupLoadSource implements ShareGroupLoadSource {
    private final SharePartitionManager sharePartitionManager;
    private final ReplicaManager replicaManager;

    public LocalShareGroupLoadSource(SharePartitionManager sharePartitionManager, ReplicaManager replicaManager) {
        this.sharePartitionManager = sharePartitionManager;
        this.replicaManager = replicaManager;
    }

    @Override
    public Map<TopicIdPartition, PartitionLoad> sample(String groupId, Set<TopicIdPartition> partitions) {
        Map<TopicIdPartition, PartitionLoad> loads = new HashMap<>();
        for (org.apache.kafka.common.TopicIdPartition topicIdPartition : sharePartitionManager.cachedTopicIdPartitions(groupId)) {
            TopicIdPartition key = new TopicIdPartition(topicIdPartition.topicId(), topicIdPartition.partition());
            if (!partitions.contains(key)) {
                continue;
            }
            SharePartition sharePartition = sharePartitionManager.cachedSharePartition(groupId, topicIdPartition);
            SharePartition.LoadSnapshot snapshot = sharePartition == null ? null : sharePartition.loadSnapshot();
            Option<UnifiedLog> log = replicaManager.localLog(topicIdPartition.topicPartition());
            if (snapshot == null || log.isEmpty()) {
                continue;
            }
            // Unread records only help another reader while they still fit in the in-flight window.
            long unread = Math.max(0, log.get().highWatermark() - snapshot.nextUnreadOffset());
            long room = Math.max(0, snapshot.maxInFlight() - snapshot.inFlight());
            loads.put(key, new PartitionLoad(
                snapshot.available() + Math.min(unread, room),
                snapshot.acquired(),
                snapshot.holders()
            ));
        }
        return loads;
    }
}
