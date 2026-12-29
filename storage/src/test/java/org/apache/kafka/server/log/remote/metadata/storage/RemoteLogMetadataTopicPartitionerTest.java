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
package org.apache.kafka.server.log.remote.metadata.storage;

import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.utils.Utils;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RemoteLogMetadataTopicPartitionerTest {

    @Test
    public void testNullTopicIdPartitionThrows() {
        RemoteLogMetadataTopicPartitioner partitioner = new RemoteLogMetadataTopicPartitioner(5);
        assertThrows(NullPointerException.class, () -> partitioner.metadataPartition(null));
    }

    @Test
    public void testMetadataPartitionMatchesReferenceHashAndStaysWithinBounds() {
        List<Uuid> topicIds = List.of(
            Uuid.ZERO_UUID,
            new Uuid(0L, 1L),
            new Uuid(Long.MIN_VALUE, Long.MAX_VALUE),
            new Uuid(-1L, -1L),
            Uuid.randomUuid()
        );
        int[] partitions = {0, 1, 7, 42, Integer.MAX_VALUE, -1};
        int[] metadataPartitionCounts = {1, 5, 50};

        for (int numMetadataTopicPartitions : metadataPartitionCounts) {
            RemoteLogMetadataTopicPartitioner partitioner =
                new RemoteLogMetadataTopicPartitioner(numMetadataTopicPartitions);

            for (Uuid topicId : topicIds) {
                for (int partition : partitions) {
                    TopicIdPartition tp = new TopicIdPartition(topicId, partition, "test-topic");
                    int actual = partitioner.metadataPartition(tp);

                    assertTrue(
                        actual >= 0 && actual < numMetadataTopicPartitions,
                        "Partition " + actual + " out of range [0, " + numMetadataTopicPartitions + ")"
                    );

                    int expectedHash = Objects.hash(
                        topicId.getLeastSignificantBits(),
                        topicId.getMostSignificantBits(),
                        partition
                    );
                    byte[] expectedBytes = {
                        (byte) (expectedHash >> 24),
                        (byte) (expectedHash >> 16),
                        (byte) (expectedHash >> 8),
                        (byte) expectedHash
                    };
                    int expected = Utils.toPositive(Utils.murmur2(expectedBytes)) % numMetadataTopicPartitions;
                    assertEquals(expected, actual);
                }
            }
        }
    }

    @Test
    public void testMetadataPartitionIgnoresTopicName() {
        RemoteLogMetadataTopicPartitioner partitioner = new RemoteLogMetadataTopicPartitioner(50);
        Uuid topicId = new Uuid(123456789L, 987654321L);

        int first = partitioner.metadataPartition(new TopicIdPartition(topicId, 3, "topic-one"));
        int second = partitioner.metadataPartition(new TopicIdPartition(topicId, 3, "topic-two"));

        assertEquals(first, second);
    }
}
