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
import org.apache.kafka.clients.admin.AdminClientTestUtils;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.MockAdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DescribedPartitionsTest {

    private static final Node NODE = new Node(0, "localhost", 9092);

    @Test
    public void testDeletedTopic() {
        try (MockAdminClient adminClient = new MockAdminClient(List.of(NODE), NODE)) {
            adminClient.addTopic(false, "alive", List.of(partitionInfo(0, NODE)), Map.of());
            adminClient.addTopic(false, "deleted", List.of(partitionInfo(0, NODE)), Map.of());
            adminClient.markTopicForDeletion("deleted");
            TopicPartition alive = new TopicPartition("alive", 0);
            TopicPartition deleted = new TopicPartition("deleted", 0);

            DescribedPartitions result = DescribedPartitions.describe(adminClient, List.of(alive, deleted), new DescribeTopicsOptions());
            assertEquals(new DescribedPartitions(List.of(deleted), List.of(), List.of(alive)), result);
        }
    }

    @Test
    public void testMissingPartition() {
        try (MockAdminClient adminClient = new MockAdminClient(List.of(NODE), NODE)) {
            // The topic was recreated with only one partition, but the group still has partition 1.
            adminClient.addTopic(false, "recreated", List.of(partitionInfo(0, NODE)), Map.of());
            TopicPartition stillExists = new TopicPartition("recreated", 0);
            TopicPartition missing = new TopicPartition("recreated", 1);

            DescribedPartitions result = DescribedPartitions.describe(adminClient, List.of(stillExists, missing), new DescribeTopicsOptions());
            assertEquals(new DescribedPartitions(List.of(missing), List.of(), List.of(stillExists)), result);
        }
    }

    @Test
    public void testPartitionWithoutLeader() {
        // MockAdminClient#addTopic does not allow a partition without leader, so use a Mockito mock
        Admin admin = mock(Admin.class);
        when(admin.describeTopics(anyCollection(), any(DescribeTopicsOptions.class))).thenReturn(AdminClientTestUtils.describeTopicsResult("topic",
            new TopicDescription("topic", false, List.of(partitionInfo(0, NODE), partitionInfo(1, null)))));
        TopicPartition withLeader = new TopicPartition("topic", 0);
        TopicPartition withoutLeader = new TopicPartition("topic", 1);

        DescribedPartitions result = DescribedPartitions.describe(admin, List.of(withLeader, withoutLeader), new DescribeTopicsOptions());
        assertEquals(new DescribedPartitions(List.of(), List.of(withoutLeader), List.of(withLeader)), result);
    }

    @Test
    public void testOtherErrorIsThrown() {
        try (MockAdminClient adminClient = new MockAdminClient(List.of(NODE), NODE)) {
            adminClient.addTopic(false, "topic", List.of(partitionInfo(0, NODE)), Map.of());
            adminClient.timeoutNextRequest(1);

            RuntimeException e = assertThrows(RuntimeException.class,
                () -> DescribedPartitions.describe(adminClient, List.of(new TopicPartition("topic", 0)), new DescribeTopicsOptions()));
            ExecutionException cause = assertInstanceOf(ExecutionException.class, e.getCause());
            assertInstanceOf(TimeoutException.class, cause.getCause());
        }
    }

    private static TopicPartitionInfo partitionInfo(int partition, Node leader) {
        return new TopicPartitionInfo(partition, leader, List.of(NODE), List.of(NODE));
    }
}
