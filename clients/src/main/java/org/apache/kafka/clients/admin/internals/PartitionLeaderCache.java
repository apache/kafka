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
package org.apache.kafka.clients.admin.internals;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

public class PartitionLeaderCache {

    private final Map<TopicPartition, Integer> cache = new HashMap<>();
    private final Map<String, Uuid> topicIds = new HashMap<>();

    public Map<TopicPartition, Integer> get(Collection<TopicPartition> keys) {
        Map<TopicPartition, Integer> result = new HashMap<>();
        synchronized (cache) {
            for (TopicPartition key : keys) {
                if (cache.containsKey(key)) {
                    result.put(key, cache.get(key));
                }
            }
        }
        return result;
    }

    public void put(Map<TopicPartition, Integer> values) {
        synchronized (cache) {
            cache.putAll(values);
        }
    }

    /**
     * Returns the topic ID of the topic, or null if it is not known.
     */
    public Uuid topicId(String topic) {
        synchronized (cache) {
            return topicIds.get(topic);
        }
    }

    public void putTopicIds(Map<String, Uuid> values) {
        synchronized (cache) {
            topicIds.putAll(values);
        }
    }

    public void removeTopicIds(Collection<String> topics) {
        synchronized (cache) {
            topics.forEach(topicIds::remove);
        }
    }

    public void remove(Collection<TopicPartition> keys) {
        synchronized (cache) {
            for (TopicPartition key : keys) {
                cache.remove(key);
            }
        }
    }
}
