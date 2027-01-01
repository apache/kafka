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
package org.apache.kafka.coordinator.group.assignor;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.server.common.TopicIdPartition;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AdaptiveQuotaPolicyTest {
    private static final Uuid TOPIC = Uuid.randomUuid();
    private static final long SAMPLE_MS = 5000;

    private final AdaptiveQuotaPolicy policy = new AdaptiveQuotaPolicy(30_000, 20);

    private static TopicIdPartition tp(int partition) {
        return new TopicIdPartition(TOPIC, partition);
    }

    private static Map<TopicIdPartition, Integer> counts(int... counts) {
        Map<TopicIdPartition, Integer> result = new HashMap<>();
        for (int partition = 0; partition < counts.length; partition++) {
            result.put(tp(partition), counts[partition]);
        }
        return result;
    }

    /**
     * Each holder has 10 acquired records.
     */
    private static PartitionLoad load(long acquirable, int holders) {
        return new PartitionLoad(acquirable, holders * 10L, holders);
    }

    /**
     * Ten partitions: partition 0 has the first load and the others have the second.
     */
    private static Map<TopicIdPartition, PartitionLoad> loads(PartitionLoad first, PartitionLoad others) {
        Map<TopicIdPartition, PartitionLoad> loads = new HashMap<>();
        loads.put(tp(0), first);
        for (int partition = 1; partition < 10; partition++) {
            loads.put(tp(partition), others);
        }
        return loads;
    }

    /**
     * Partition 0 has the given load; the others have one busy member and nothing waiting.
     */
    private static Map<TopicIdPartition, PartitionLoad> hotLoad(long acquirable, int holders) {
        return loads(load(acquirable, holders), load(0, 1));
    }

    private static List<Integer> ordered(Map<TopicIdPartition, Integer> counts) {
        List<Integer> result = new ArrayList<>();
        for (int partition = 0; partition < counts.size(); partition++) {
            result.add(counts.get(tp(partition)));
        }
        return result;
    }

    @Test
    public void testIdleMembersMoveWhereRecordsWait() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);

        AdaptiveQuotaPolicy.Decision first = policy.decide(current, hotLoad(1960, 4), state, 0);
        assertFalse(first.changed(), "one sample is not enough evidence");

        AdaptiveQuotaPolicy.Decision second = policy.decide(current, hotLoad(1960, 4), state, SAMPLE_MS);
        assertTrue(second.changed());
        assertEquals("help", second.rule());
        // 20% of 40 members move, one from each of the first eight idle partitions.
        assertEquals(8, second.moved());
        assertEquals(List.of(12, 3, 3, 3, 3, 3, 3, 3, 3, 4), ordered(second.counts()));
    }

    @Test
    public void testNextMoveNeedsFreshSamples() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        policy.decide(current, hotLoad(1960, 4), state, 0);
        Map<TopicIdPartition, Integer> next = policy.decide(current, hotLoad(1960, 4), state, SAMPLE_MS).counts();

        assertFalse(policy.decide(next, hotLoad(1960, 12), state, 2 * SAMPLE_MS).changed());
        AdaptiveQuotaPolicy.Decision again = policy.decide(next, hotLoad(1960, 12), state, 3 * SAMPLE_MS);
        assertTrue(again.changed());
        assertEquals(20, again.counts().get(tp(0)));
    }

    @Test
    public void testWindowBoundPartitionGetsNoMoreMembers() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        // The window is full, so nothing is acquirable even though records are behind.
        for (int sample = 0; sample < 20; sample++) {
            assertFalse(policy.decide(current, hotLoad(0, 4), state, sample * SAMPLE_MS).changed());
        }
    }

    @Test
    public void testFillingWindowWithLargeBatchesMovesNoMembers() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        // A hotspot starts and the four members take ever larger batches until the window is full.
        assertFalse(policy.decide(current, loads(new PartitionLoad(800, 1200, 4), load(0, 1)), state, 0).changed());
        assertFalse(policy.decide(current, loads(new PartitionLoad(100, 1900, 4), load(0, 1)), state, SAMPLE_MS).changed());
        for (int sample = 2; sample < 20; sample++) {
            assertFalse(policy.decide(current, loads(new PartitionLoad(0, 2000, 4), load(0, 1)), state, sample * SAMPLE_MS).changed());
        }
    }

    @Test
    public void testHelpAddsNoMoreMembersThanBatchesFit() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        // Each holder has 500 records. The window fits three more such batches, then two.
        policy.decide(current, loads(new PartitionLoad(1500, 2000, 4), load(0, 1)), state, 0);
        AdaptiveQuotaPolicy.Decision decision =
            policy.decide(current, loads(new PartitionLoad(1000, 2000, 4), load(0, 1)), state, SAMPLE_MS);
        assertEquals(2, decision.moved());
        assertEquals(List.of(6, 3, 3, 4, 4, 4, 4, 4, 4, 4), ordered(decision.counts()));
    }

    @Test
    public void testUsefulMembers() {
        assertEquals(0, AdaptiveQuotaPolicy.usefulMembers(new PartitionLoad(1000, 0, 0)));
        assertEquals(100, AdaptiveQuotaPolicy.usefulMembers(new PartitionLoad(1000, 40, 4)));
        assertEquals(0, AdaptiveQuotaPolicy.usefulMembers(new PartitionLoad(499, 2000, 4)));
        // The holders' average rounds up: 1999 / 4 counts as 500 records, not 499.
        assertEquals(1, AdaptiveQuotaPolicy.usefulMembers(new PartitionLoad(998, 1999, 4)));
    }

    @Test
    public void testWellServedHotPartitionKeepsItsMembers() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(22, 2, 2, 2, 2, 2, 2, 2, 2, 2);
        // All 22 members are busy and little waits: no partition is short of members or idle.
        for (int sample = 0; sample < 30; sample++) {
            assertFalse(policy.decide(current, hotLoad(5, 22), state, sample * SAMPLE_MS).changed());
        }
    }

    @Test
    public void testIdleMembersReturnTowardEqualShareAfterReductionDelay() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(22, 2, 2, 2, 2, 2, 2, 2, 2, 2);
        // The hotspot ended: partition 0 has one busy member left.
        for (int sample = 0; sample * SAMPLE_MS < 30_000; sample++) {
            assertFalse(policy.decide(current, hotLoad(0, 1), state, sample * SAMPLE_MS).changed());
        }
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, hotLoad(0, 1), state, 30_000);
        assertTrue(decision.changed());
        assertEquals("relax", decision.rule());
        assertEquals(List.of(14, 3, 3, 3, 3, 3, 3, 3, 3, 2), ordered(decision.counts()));
    }

    @Test
    public void testOneQuietSampleDoesNotRemoveMembers() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(22, 2, 2, 2, 2, 2, 2, 2, 2, 2);
        // Each cold partition keeps one member busy, but a sample can land between an acknowledgement and the next fetch.
        assertFalse(policy.decide(current, loads(load(1960, 22), load(0, 0)), state, 0).changed());
        assertFalse(policy.decide(current, loads(load(1960, 22), load(0, 1)), state, SAMPLE_MS).changed());

        assertFalse(policy.decide(current, loads(load(1960, 22), load(0, 0)), state, 2 * SAMPLE_MS).changed());
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, loads(load(1960, 22), load(0, 0)), state, 3 * SAMPLE_MS);
        assertEquals(List.of(30, 1, 1, 1, 1, 1, 1, 1, 1, 2), ordered(decision.counts()));
    }

    @Test
    public void testDonatesOnlyMembersIdleInEverySample() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        Map<TopicIdPartition, PartitionLoad> first = loads(load(1960, 4), load(0, 3));
        first.put(tp(1), load(0, 2));
        Map<TopicIdPartition, PartitionLoad> second = loads(load(1960, 4), load(0, 3));
        second.put(tp(1), load(0, 0));

        policy.decide(current, first, state, 0);
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, second, state, SAMPLE_MS);
        // Partition 1 had one idle member, then three: only one moves.
        assertEquals(List.of(5, 3, 4, 4, 4, 4, 4, 4, 4, 4), ordered(decision.counts()));
    }

    @Test
    public void testPartitionKeepsAtLeastOneMember() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(31, 1, 1, 1, 1, 1, 1, 1, 1, 1);
        Map<TopicIdPartition, PartitionLoad> loads = hotLoad(1960, 31);
        for (int partition = 1; partition < 10; partition++) {
            loads.put(tp(partition), load(0, 0));
        }
        for (int sample = 0; sample < 10; sample++) {
            assertFalse(policy.decide(current, loads, state, sample * SAMPLE_MS).changed());
        }
    }

    @Test
    public void testUnknownLoadMovesNothingUntilReductionDelay() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(22, 2, 2, 2, 2, 2, 2, 2, 2, 2);
        for (int sample = 0; sample * SAMPLE_MS < 30_000; sample++) {
            assertFalse(policy.decide(current, Map.of(), state, sample * SAMPLE_MS).changed());
        }
        // Without any load for the whole delay, the layout moves back toward an equal share.
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, Map.of(), state, 30_000);
        assertEquals("relax", decision.rule());
        assertEquals(8, decision.moved());
    }

    @Test
    public void testPartialLoadOnlyUsesKnownPartitions() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        Map<TopicIdPartition, PartitionLoad> loads = Map.of(tp(0), load(1960, 4), tp(1), load(0, 1));
        policy.decide(current, loads, state, 0);
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, loads, state, SAMPLE_MS);
        // Only partition 1 is known to have idle members, and it keeps one spare.
        assertEquals(List.of(6, 2, 4, 4, 4, 4, 4, 4, 4, 4), ordered(decision.counts()));
    }

    @Test
    public void testTwoWaitingPartitionsShareTheMovedMembers() {
        AdaptiveQuotaPolicy.State state = new AdaptiveQuotaPolicy.State();
        Map<TopicIdPartition, Integer> current = counts(4, 4, 4, 4, 4, 4, 4, 4, 4, 4);
        Map<TopicIdPartition, PartitionLoad> loads = hotLoad(1000, 4);
        loads.put(tp(1), load(1000, 4));
        policy.decide(current, loads, state, 0);
        AdaptiveQuotaPolicy.Decision decision = policy.decide(current, loads, state, SAMPLE_MS);
        assertEquals(8, decision.counts().get(tp(0)));
        assertEquals(8, decision.counts().get(tp(1)));
    }

    @Test
    public void testNormalize() {
        List<TopicIdPartition> partitions = List.of(tp(0), tp(1), tp(2));
        // A new member joins the partition with the fewest members.
        assertEquals(List.of(5, 3, 3), ordered(AdaptiveQuotaPolicy.normalize(partitions, counts(5, 2, 3), 11)));
        // A partition without members gets one, taken from the largest.
        assertEquals(List.of(4, 1, 1), ordered(AdaptiveQuotaPolicy.normalize(partitions, counts(5, 0, 1), 6)));
        // Members holding two partitions are reduced to one each.
        assertEquals(List.of(2, 2, 2), ordered(AdaptiveQuotaPolicy.normalize(partitions, counts(3, 3, 3), 6)));
        assertThrows(IllegalArgumentException.class, () -> AdaptiveQuotaPolicy.normalize(partitions, counts(1, 1, 0), 2));
    }

    @Test
    public void testEqualShares() {
        assertEquals(List.of(5, 5, 4), ordered(AdaptiveQuotaPolicy.equalShares(List.of(tp(2), tp(0), tp(1)), 14)));
    }
}
