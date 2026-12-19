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

package org.apache.kafka.metadata.placement;

import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.metadata.placement.StripedReplicaPlacer.BrokerList;
import org.apache.kafka.metadata.placement.StripedReplicaPlacer.RackList;
import org.apache.kafka.server.util.MockRandom;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;

import static org.apache.kafka.metadata.placement.PartitionAssignmentTest.partitionAssignment;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;


@Timeout(value = 40)
public class StripedReplicaPlacerTest {
    /**
     * Test that the BrokerList class works as expected.
     */
    @Test
    public void testBrokerList() {
        assertEquals(0, BrokerList.EMPTY.size());
        assertEquals(-1, BrokerList.EMPTY.next(1));
        BrokerList brokers = new BrokerList().add(0).add(1).add(2).add(3);
        assertEquals(4, brokers.size());
        assertEquals(0, brokers.next(0));
        assertEquals(1, brokers.next(0));
        assertEquals(2, brokers.next(0));
        assertEquals(3, brokers.next(0));
        assertEquals(-1, brokers.next(0));
        assertEquals(-1, brokers.next(0));
        assertEquals(1, brokers.next(1));
        assertEquals(2, brokers.next(1));
        assertEquals(3, brokers.next(1));
        assertEquals(0, brokers.next(1));
        assertEquals(-1, brokers.next(1));
    }

    /**
     * Test that we perform striped replica placement as expected, and don't use the
     * fenced replica if we don't have to.
     */
    @Test
    public void testAvoidFencedReplicaIfPossibleOnSingleRack() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
            new UsableBroker(3, Optional.empty(), false),
            new UsableBroker(1, Optional.empty(), true),
            new UsableBroker(0, Optional.empty(), false),
            new UsableBroker(4, Optional.empty(), false),
            new UsableBroker(2, Optional.empty(), false)).iterator());
        assertEquals(5, rackList.numTotalBrokers());
        assertEquals(4, rackList.numUnfencedBrokers());
        assertEquals(List.of(Optional.empty()), rackList.rackNames());
        assertThrows(InvalidReplicationFactorException.class, () -> rackList.place(0));
        assertThrows(InvalidReplicationFactorException.class, () -> rackList.place(-1));
        assertEquals(List.of(0, 3, 4, 2), rackList.place(4));
        assertEquals(List.of(2, 4, 0, 3), rackList.place(4));
        assertEquals(List.of(3, 0, 2, 4), rackList.place(4));
        assertEquals(List.of(4, 2, 3, 0), rackList.place(4));
        assertEquals(List.of(0, 2, 3, 4), rackList.place(4));
    }

    private TopicAssignment place(
        ReplicaPlacer placer,
        int startPartition,
        int numPartitions,
        short replicationFactor,
        List<UsableBroker> brokers
    ) {
        return place(placer, new PlacementSpec(startPartition, numPartitions, replicationFactor), brokers);
    }

    private TopicAssignment place(
        ReplicaPlacer placer,
        PlacementSpec placementSpec,
        List<UsableBroker> brokers
    ) {
        return placer.place(placementSpec, new ClusterDescriber() {
            @Override
            public Iterator<UsableBroker> usableBrokers() {
                return brokers.iterator();
            }

            @Override
            public Uuid defaultDir(int brokerId) {
                return DirectoryId.MIGRATING;
            }
        });
    }

    /**
     * Test that we perform striped replica placement as expected for a multi-partition topic
     * on a single unfenced broker
     */
    @Test
    public void testMultiPartitionTopicPlacementOnSingleUnfencedBroker() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        assertEquals(new TopicAssignment(List.of(partitionAssignment(List.of(0)),
                partitionAssignment(List.of(0)),
                partitionAssignment(List.of(0)))),
                place(placer, 0, 3, (short) 1, List.of(
                        new UsableBroker(0, Optional.empty(), false),
                        new UsableBroker(1, Optional.empty(), true))));
    }

    /**
     * Test that we will place on the fenced replica if we need to.
     */
    @Test
    public void testPlacementOnFencedReplicaOnSingleRack() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
            new UsableBroker(3, Optional.empty(), false),
            new UsableBroker(1, Optional.empty(), true),
            new UsableBroker(2, Optional.empty(), false)).iterator());
        assertEquals(3, rackList.numTotalBrokers());
        assertEquals(2, rackList.numUnfencedBrokers());
        assertEquals(List.of(Optional.empty()), rackList.rackNames());
        assertEquals(List.of(2, 3, 1), rackList.place(3));
        assertEquals(List.of(3, 2, 1), rackList.place(3));
        assertEquals(List.of(2, 3, 1), rackList.place(3));
        assertEquals(List.of(3, 2, 1), rackList.place(3));
    }

    @Test
    public void testRackListWithMultipleRacks() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
            new UsableBroker(11, Optional.of("1"), false),
            new UsableBroker(10, Optional.of("1"), false),
            new UsableBroker(30, Optional.of("3"), false),
            new UsableBroker(31, Optional.of("3"), false),
            new UsableBroker(21, Optional.of("2"), false),
            new UsableBroker(20, Optional.of("2"), true)).iterator());
        assertEquals(6, rackList.numTotalBrokers());
        assertEquals(5, rackList.numUnfencedBrokers());
        assertEquals(List.of(Optional.of("1"), Optional.of("2"), Optional.of("3")), rackList.rackNames());
        assertEquals(List.of(10, 21, 31, 11), rackList.place(4));
        assertEquals(List.of(21, 30, 10, 20), rackList.place(4));
        assertEquals(List.of(30, 11, 21, 31), rackList.place(4));
    }

    @Test
    public void testRackListWithInvalidRacks() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
            new UsableBroker(11, Optional.of("1"), false),
            new UsableBroker(10, Optional.of("1"), false),
            new UsableBroker(30, Optional.of("3"), true),
            new UsableBroker(31, Optional.of("3"), true),
            new UsableBroker(20, Optional.of("2"), true),
            new UsableBroker(21, Optional.of("2"), true),
            new UsableBroker(41, Optional.of("4"), false),
            new UsableBroker(40, Optional.of("4"), true)).iterator());
        assertEquals(8, rackList.numTotalBrokers());
        assertEquals(3, rackList.numUnfencedBrokers());
        assertEquals(List.of(Optional.of("1"),
            Optional.of("2"),
            Optional.of("3"),
            Optional.of("4")), rackList.rackNames());
        assertEquals(List.of(41, 11, 21, 30), rackList.place(4));
        assertEquals(List.of(11, 20, 31, 41), rackList.place(4));
        assertEquals(List.of(10, 21, 30, 41), rackList.place(4));
    }

    @Test
    public void testAllBrokersFenced() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        assertEquals("All brokers are currently fenced, or have all their log directories cordoned.",
            assertThrows(InvalidReplicationFactorException.class,
                () -> place(placer, 0, 1, (short) 1, List.of(
                    new UsableBroker(11, Optional.of("1"), true),
                    new UsableBroker(10, Optional.of("1"), true)))).getMessage());
    }

    @Test
    public void testNotEnoughBrokers() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        assertEquals("The target replication factor of 3 cannot be reached because only " +
            "2 broker(s) are registered or some brokers have all their log directories cordoned.",
            assertThrows(InvalidReplicationFactorException.class,
                () -> place(placer, 0, 1, (short) 3, List.of(
                    new UsableBroker(11, Optional.of("1"), false),
                    new UsableBroker(10, Optional.of("1"), false)))).getMessage());
    }

    @Test
    public void testNonPositiveReplicationFactor() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        assertEquals("Invalid replication factor 0: the replication factor must be positive.",
                assertThrows(InvalidReplicationFactorException.class,
                        () -> place(placer, 0, 1, (short) 0, List.of(
                                new UsableBroker(11, Optional.of("1"), false),
                                new UsableBroker(10, Optional.of("1"), false)))).getMessage());
    }

    @Test
    public void testSuccessfulPlacement() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        assertEquals(new TopicAssignment(List.of(partitionAssignment(List.of(2, 3, 0)),
                partitionAssignment(List.of(3, 0, 1)),
                partitionAssignment(List.of(0, 1, 2)),
                partitionAssignment(List.of(1, 2, 3)),
                partitionAssignment(List.of(2, 1, 3)))),
            place(placer, 0, 5, (short) 3, List.of(
                new UsableBroker(0, Optional.empty(), false),
                new UsableBroker(3, Optional.empty(), false),
                new UsableBroker(2, Optional.empty(), false),
                new UsableBroker(1, Optional.empty(), false))));
    }

    @Test
    public void testEvenDistribution() {
        MockRandom random = new MockRandom();
        StripedReplicaPlacer placer = new StripedReplicaPlacer(random);
        TopicAssignment topicAssignment = place(placer, 0, 200, (short) 2, List.of(
            new UsableBroker(0, Optional.empty(), false),
            new UsableBroker(1, Optional.empty(), false),
            new UsableBroker(2, Optional.empty(), false),
            new UsableBroker(3, Optional.empty(), false)));
        Map<List<Integer>, Integer> counts = new HashMap<>();
        for (PartitionAssignment partitionAssignment : topicAssignment.assignments()) {
            counts.put(partitionAssignment.replicas(), counts.getOrDefault(partitionAssignment.replicas(), 0) + 1);
        }
        assertEquals(21, counts.get(List.of(0, 1)));
        assertEquals(15, counts.get(List.of(0, 2)));
        assertEquals(14, counts.get(List.of(0, 3)));
        assertEquals(14, counts.get(List.of(1, 0)));
        assertEquals(21, counts.get(List.of(1, 2)));
        assertEquals(15, counts.get(List.of(1, 3)));
        assertEquals(15, counts.get(List.of(2, 0)));
        assertEquals(14, counts.get(List.of(2, 1)));
        assertEquals(21, counts.get(List.of(2, 3)));
        assertEquals(21, counts.get(List.of(3, 0)));
        assertEquals(15, counts.get(List.of(3, 1)));
        assertEquals(14, counts.get(List.of(3, 2)));
    }

    /**
     * Test that the leaders of a new topic are spread evenly over the brokers when
     * the number of racks and the number of brokers in each rack share a common factor.
     */
    @ParameterizedTest
    @CsvSource({"3, 6, 3", "4, 6, 4", "3, 15, 3", "2, 4, 2", "3, 5, 3", "1, 18, 3"})
    public void testEvenLeaderDistributionAcrossRacks(int numRacks, int brokersPerRack, short replicationFactor) {
        int numBrokers = numRacks * brokersPerRack;
        List<UsableBroker> brokers = new ArrayList<>();
        for (int broker = 0; broker < numBrokers; broker++) {
            brokers.add(new UsableBroker(broker, Optional.of("rack" + (broker % numRacks)), false));
        }
        for (int seed = 0; seed < 20; seed++) {
            for (int leadersPerBroker = 1; leadersPerBroker <= 3; leadersPerBroker++) {
                StripedReplicaPlacer placer = new StripedReplicaPlacer(new Random(seed));
                TopicAssignment topicAssignment = place(placer, 0, numBrokers * leadersPerBroker,
                    replicationFactor, brokers);
                Map<Integer, Integer> leaderCounts = new HashMap<>();
                for (PartitionAssignment partitionAssignment : topicAssignment.assignments()) {
                    leaderCounts.merge(partitionAssignment.replicas().get(0), 1, Integer::sum);
                }
                for (int broker = 0; broker < numBrokers; broker++) {
                    assertEquals(leadersPerBroker, leaderCounts.getOrDefault(broker, 0),
                        "Broker " + broker + " leads the wrong number of partitions with seed " + seed);
                }
            }
        }
    }

    /**
     * Test that fenced brokers never lead a partition, and that the leaders are spread
     * evenly over the unfenced brokers.
     */
    @Test
    public void testEvenLeaderDistributionWithFencedBrokers() {
        int numRacks = 3;
        int numBrokers = 24;
        Set<Integer> fencedBrokers = Set.of(0, 1, 2, 3, 4, 5);
        List<UsableBroker> brokers = new ArrayList<>();
        for (int broker = 0; broker < numBrokers; broker++) {
            brokers.add(new UsableBroker(broker, Optional.of("rack" + (broker % numRacks)),
                fencedBrokers.contains(broker)));
        }
        int numUnfencedBrokers = numBrokers - fencedBrokers.size();
        for (int seed = 0; seed < 20; seed++) {
            StripedReplicaPlacer placer = new StripedReplicaPlacer(new Random(seed));
            TopicAssignment topicAssignment = place(placer, 0, numUnfencedBrokers * 2, (short) 3, brokers);
            Map<Integer, Integer> leaderCounts = new HashMap<>();
            for (PartitionAssignment partitionAssignment : topicAssignment.assignments()) {
                assertEquals(3, Set.copyOf(partitionAssignment.replicas()).size());
                leaderCounts.merge(partitionAssignment.replicas().get(0), 1, Integer::sum);
            }
            for (int broker = 0; broker < numBrokers; broker++) {
                assertEquals(fencedBrokers.contains(broker) ? 0 : 2, leaderCounts.getOrDefault(broker, 0),
                    "Broker " + broker + " leads the wrong number of partitions with seed " + seed);
            }
        }
    }

    /**
     * Test that the leaders stay evenly spread over the brokers when partitions are added
     * to an existing topic, because the new partitions continue the rotation of the
     * existing ones.
     */
    @ParameterizedTest
    @CsvSource({
        "3, 15, 3, 120, 180",
        "3, 15, 3, 30, 90",
        "3, 15, 3, 90, 91",
        "4, 6, 4, 32, 64",
        "3, 30, 3, 90, 180",
        "3, 30, 3, 64, 256",
        "3, 12, 3, 36, 100",
        "3, 20, 3, 60, 100",
        "1, 18, 3, 18, 40"
    })
    public void testEvenLeaderDistributionAfterAddingPartitions(
        int numRacks,
        int brokersPerRack,
        short replicationFactor,
        int numExistingPartitions,
        int numTotalPartitions
    ) {
        int numBrokers = numRacks * brokersPerRack;
        List<UsableBroker> brokers = new ArrayList<>();
        for (int broker = 0; broker < numBrokers; broker++) {
            brokers.add(new UsableBroker(broker, Optional.of("rack" + (broker / brokersPerRack)), false));
        }
        for (int seed = 0; seed < 20; seed++) {
            StripedReplicaPlacer placer = new StripedReplicaPlacer(new Random(seed));
            List<PartitionAssignment> assignments = new ArrayList<>(
                place(placer, 0, numExistingPartitions, replicationFactor, brokers).assignments());
            int partitionZeroLeader = assignments.get(0).replicas().get(0);
            assignments.addAll(place(placer, new PlacementSpec(numExistingPartitions,
                numTotalPartitions - numExistingPartitions, replicationFactor,
                OptionalInt.of(partitionZeroLeader)), brokers).assignments());
            Map<Integer, Integer> leaderCounts = new HashMap<>();
            for (PartitionAssignment partitionAssignment : assignments) {
                assertEquals(replicationFactor, Set.copyOf(partitionAssignment.replicas()).size());
                leaderCounts.merge(partitionAssignment.replicas().get(0), 1, Integer::sum);
            }
            int minLeaders = numTotalPartitions / numBrokers;
            int maxLeaders = (numTotalPartitions + numBrokers - 1) / numBrokers;
            for (int broker = 0; broker < numBrokers; broker++) {
                int leaders = leaderCounts.getOrDefault(broker, 0);
                assertTrue(leaders >= minLeaders && leaders <= maxLeaders, "Broker " + broker +
                    " leads " + leaders + " partitions with seed " + seed + ", expected between " +
                    minLeaders + " and " + maxLeaders);
            }
        }
    }

    /**
     * Test that a new random position is used when the leader of partition 0 cannot be a
     * leader any more, for example because it is fenced or no longer registered.
     */
    @Test
    public void testAddingPartitionsWhenPartitionZeroLeaderIsNotUsable() {
        List<UsableBroker> brokers = List.of(
            new UsableBroker(0, Optional.of("1"), true),
            new UsableBroker(1, Optional.of("2"), false),
            new UsableBroker(2, Optional.of("3"), false));
        for (int partitionZeroLeader : List.of(0, 7)) {
            StripedReplicaPlacer placer = new StripedReplicaPlacer(new MockRandom());
            TopicAssignment topicAssignment = place(placer, new PlacementSpec(4, 4, (short) 3,
                OptionalInt.of(partitionZeroLeader)), brokers);
            Map<Integer, Integer> leaderCounts = new HashMap<>();
            for (PartitionAssignment partitionAssignment : topicAssignment.assignments()) {
                leaderCounts.merge(partitionAssignment.replicas().get(0), 1, Integer::sum);
            }
            assertEquals(Map.of(1, 2, 2, 2), leaderCounts);
        }
    }

    @Test
    public void testRackListAllBrokersFenced() {
        // ensure we can place N replicas on a rack when the rack has less than N brokers
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
                new UsableBroker(0, Optional.empty(), true),
                new UsableBroker(1, Optional.empty(), true),
                new UsableBroker(2, Optional.empty(), true)).iterator());
        assertEquals(3, rackList.numTotalBrokers());
        assertEquals(0, rackList.numUnfencedBrokers());
        assertEquals(List.of(Optional.empty()), rackList.rackNames());
        assertEquals("All brokers are currently fenced, or have all their log directories cordoned.",
                assertThrows(InvalidReplicationFactorException.class,
                        () -> rackList.place(3)).getMessage());
    }

    @Test
    public void testRackListNotEnoughBrokers() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
                new UsableBroker(11, Optional.of("1"), false),
                new UsableBroker(10, Optional.of("1"), false)).iterator());
        assertEquals("The target replication factor of 3 cannot be reached because only " +
                        "2 broker(s) are registered or some brokers have all their log directories cordoned.",
                assertThrows(InvalidReplicationFactorException.class,
                        () -> rackList.place(3)).getMessage());
    }

    @Test
    public void testRackListNonPositiveReplicationFactor() {
        MockRandom random = new MockRandom();
        RackList rackList = new RackList(random, List.of(
                new UsableBroker(11, Optional.of("1"), false),
                new UsableBroker(10, Optional.of("1"), false)).iterator());
        assertEquals("Invalid replication factor -1: the replication factor must be positive.",
                assertThrows(InvalidReplicationFactorException.class,
                        () -> rackList.place(-1)).getMessage());
    }
}
