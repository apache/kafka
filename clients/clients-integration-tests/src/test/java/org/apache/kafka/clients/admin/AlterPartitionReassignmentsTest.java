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
package org.apache.kafka.clients.admin;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.HostedPartition;
import org.apache.kafka.test.TestUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AlterPartitionReassignmentsTest {

    @ClusterTest(types = Type.KRAFT, brokers = 4)
    public void testAlterPartitionReassignments(ClusterInstance cluster) throws Exception {
        String topic = "foo";
        cluster.createTopicWithAssignment(topic, Map.of(
            0, List.of(0, 1, 2),
            1, List.of(1, 2, 3),
            2, List.of(2, 3, 0),
            3, List.of(3, 2, 1)
        ));

        try (Admin admin = cluster.admin()) {
            assertTrue(admin.listPartitionReassignments().reassignments().get().isEmpty());

            Map<TopicPartition, Optional<NewPartitionReassignment>> reassignments = Map.of(
                new TopicPartition(topic, 0), Optional.of(new NewPartitionReassignment(List.of(2, 1, 0))),
                new TopicPartition(topic, 1), Optional.of(new NewPartitionReassignment(List.of(0, 1, 2))),
                new TopicPartition(topic, 2), Optional.of(new NewPartitionReassignment(List.of(2, 3))),
                new TopicPartition(topic, 3), Optional.of(new NewPartitionReassignment(List.of(3, 2, 0, 1)))
            );
            admin.alterPartitionReassignments(reassignments).all().get();

            TestUtils.waitForCondition(
                () -> admin.listPartitionReassignments().reassignments().get().isEmpty(),
                "The reassignment never completed."
            );

            List<List<Integer>> expectedAssignments = List.of(
                List.of(2, 1, 0),
                List.of(0, 1, 2),
                List.of(2, 3),
                List.of(3, 2, 0, 1)
            );

            TestUtils.retryOnExceptionWithTimeout(() -> {
                TopicDescription description = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
                List<List<Integer>> actualAssignments = description.partitions().stream()
                    .map(partition -> partition.replicas().stream().map(Node::id).toList())
                    .toList();
                assertEquals(expectedAssignments, actualAssignments);
            });

            TestUtils.retryOnExceptionWithTimeout(60000, () -> assertHostedPartitions(cluster, topic, expectedAssignments));
        }
    }

    private static void assertHostedPartitions(ClusterInstance cluster, String topic, List<List<Integer>> assignments) {
        var noLocalPartition = new HostedPartition.None<>();
        cluster.brokers().forEach((brokerId, broker) -> {
            for (int partitionId = 0; partitionId < assignments.size(); partitionId++) {
                TopicPartition tp = new TopicPartition(topic, partitionId);
                var partition = broker.replicaManager().getPartition(tp);
                boolean hosted = !noLocalPartition.equals(partition);
                assertEquals(assignments.get(partitionId).contains(brokerId), hosted,
                    "Unexpected replica state for " + tp + " on broker " + brokerId);
            }
        });
    }
}
