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
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import joptsimple.OptionParser;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GroupOffsetsResetterTest {

    private static final Node NODE = new Node(0, "localhost", 9092);

    @Test
    public void testCheckAllTopicPartitionsValid() {
        try (MockAdminClient adminClient = new MockAdminClient(List.of(NODE), NODE)) {
            adminClient.addTopic(false, "topic", List.of(partitionInfo(0, NODE)), Map.of());
            GroupOffsetsResetter resetter = newResetter(adminClient);

            assertDoesNotThrow(() -> resetter.checkAllTopicPartitionsValid(List.of(new TopicPartition("topic", 0))));
        }
    }

    @Test
    public void testCheckAllTopicPartitionsValidWithDeletedTopic() {
        try (MockAdminClient adminClient = new MockAdminClient(List.of(NODE), NODE)) {
            adminClient.addTopic(false, "deleted", List.of(partitionInfo(0, NODE)), Map.of());
            adminClient.markTopicForDeletion("deleted");
            GroupOffsetsResetter resetter = newResetter(adminClient);

            UnknownTopicOrPartitionException e = assertThrows(UnknownTopicOrPartitionException.class,
                () -> resetter.checkAllTopicPartitionsValid(List.of(new TopicPartition("deleted", 0))));
            assertEquals("The partitions \"deleted-0\" do not exist", e.getMessage());
        }
    }

    @Test
    public void testCheckAllTopicPartitionsValidWithoutLeader() {
        // MockAdminClient#addTopic does not allow a partition without leader, so use a Mockito mock
        Admin admin = mock(Admin.class);
        when(admin.describeTopics(anyCollection(), any(DescribeTopicsOptions.class))).thenReturn(AdminClientTestUtils.describeTopicsResult("topic",
            new TopicDescription("topic", false, List.of(partitionInfo(0, NODE), partitionInfo(1, null)))));
        GroupOffsetsResetter resetter = newResetter(admin);

        LeaderNotAvailableException e = assertThrows(LeaderNotAvailableException.class,
            () -> resetter.checkAllTopicPartitionsValid(List.of(new TopicPartition("topic", 0), new TopicPartition("topic", 1))));
        assertEquals("The partitions \"topic-1\" have no leader", e.getMessage());
    }

    private static TopicPartitionInfo partitionInfo(int partition, Node leader) {
        return new TopicPartitionInfo(partition, leader, List.of(NODE), List.of(NODE));
    }

    private static GroupOffsetsResetter newResetter(Admin adminClient) {
        return new GroupOffsetsResetter(adminClient, new OptionParser(),
            new GroupOffsetsResetter.GroupOffsetsResetterOptions(List.of(), List.of(), List.of(), List.of(), 5000L));
    }
}
