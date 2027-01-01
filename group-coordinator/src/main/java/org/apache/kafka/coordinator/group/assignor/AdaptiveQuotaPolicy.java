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

import org.apache.kafka.server.common.TopicIdPartition;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * Decides how many members each share partition of a group should have, given the current counts
 * and the load reported by the partition leaders. Every member reads one partition.
 * <ul>
 *   <li>A partition is short of members when all its members hold records and the acquirable
 *       records would give at least one more member a batch as large as the holders' average.
 *       Its idle members are those beyond the record holders plus one spare.</li>
 *   <li>Help: idle members move to partitions that are short of members, at most one per such
 *       batch, so a partition whose in-flight window is nearly full gets no more members.</li>
 *   <li>Relax: when nothing waits, members that stay idle for the reduction delay move back toward
 *       an equal share, which is the simple assignor's layout.</li>
 * </ul>
 * Both conditions must hold in consecutive samples, and a partition gives away at most as many members
 * as were idle in every one of them, so it keeps its record holders plus one spare. The policy decides
 * counts only; the assignment builder picks which members move. Every partition keeps at least one
 * member, at most {@code maxMovementPercentage} of the members move per decision, and unknown load
 * never moves members.
 */
public final class AdaptiveQuotaPolicy {

    /** Consecutive samples for which a condition must hold before members move. */
    static final int SUSTAIN_SAMPLES = 2;

    static final Comparator<TopicIdPartition> PARTITION_ORDER =
        Comparator.comparing(TopicIdPartition::topicId).thenComparingInt(TopicIdPartition::partitionId);

    private final long reductionDelayMs;
    private final int maxMovementPercentage;

    public AdaptiveQuotaPolicy(long reductionDelayMs, int maxMovementPercentage) {
        if (reductionDelayMs < 0) {
            throw new IllegalArgumentException("reductionDelayMs must not be negative");
        }
        if (maxMovementPercentage < 1 || maxMovementPercentage > 100) {
            throw new IllegalArgumentException("maxMovementPercentage must be between 1 and 100");
        }
        this.reductionDelayMs = reductionDelayMs;
        this.maxMovementPercentage = maxMovementPercentage;
    }

    /**
     * @param counts Members per partition after the decision.
     * @param moved  Members moved. Zero means the counts are unchanged.
     * @param rule   "help", "relax" or "none".
     */
    public record Decision(Map<TopicIdPartition, Integer> counts, int moved, String rule) {
        public boolean changed() {
            return moved > 0;
        }
    }

    /**
     * Sample history of one group. It is only used by one thread at a time.
     */
    public static final class State {
        private final Map<TopicIdPartition, History> partitions = new HashMap<>();
        private long noLoadSinceMs = -1L;

        /**
         * Whether no partition has reported load for at least the delay.
         */
        private boolean blind(boolean anyLoad, long nowMs, long delayMs) {
            if (anyLoad) {
                noLoadSinceMs = -1L;
                return false;
            }
            if (noLoadSinceMs < 0) {
                noLoadSinceMs = nowMs;
            }
            return nowMs - noLoadSinceMs >= delayMs;
        }
    }

    private static final class History {
        private int waitingStreak;
        private int minUseful;
        private int idleStreak;
        private int minIdle;
        private long idleSinceMs = -1L;

        private void observe(int count, PartitionLoad load, long nowMs) {
            int idleMembers = Math.max(0, count - neededMembers(load.holders()));
            if (idleMembers > 0) {
                minIdle = idleStreak == 0 ? idleMembers : Math.min(minIdle, idleMembers);
                idleStreak++;
                idleSinceMs = idleSinceMs < 0 ? nowMs : idleSinceMs;
            } else {
                minIdle = 0;
                idleStreak = 0;
                idleSinceMs = -1L;
            }
            int useful = load.holders() >= count ? usefulMembers(load) : 0;
            if (useful > 0) {
                minUseful = waitingStreak == 0 ? useful : Math.min(minUseful, useful);
                waitingStreak++;
            } else {
                minUseful = 0;
                waitingStreak = 0;
            }
        }

        private void clear() {
            waitingStreak = 0;
            minUseful = 0;
            idleStreak = 0;
            minIdle = 0;
            idleSinceMs = -1L;
        }
    }

    /**
     * Updates the history with one load sample and returns the next member counts.
     *
     * @param counts Current members per partition. Each count is at least one.
     * @param loads  Load per partition. Missing partitions are unknown.
     * @param state  The group's sample history.
     * @param nowMs  The current time.
     */
    public Decision decide(
        Map<TopicIdPartition, Integer> counts,
        Map<TopicIdPartition, PartitionLoad> loads,
        State state,
        long nowMs
    ) {
        state.partitions.keySet().retainAll(counts.keySet());
        Map<TopicIdPartition, Integer> idle = new HashMap<>();
        Map<TopicIdPartition, Long> waiting = new HashMap<>();
        Map<TopicIdPartition, Integer> useful = new HashMap<>();
        boolean anyLoad = false;
        for (Map.Entry<TopicIdPartition, Integer> entry : counts.entrySet()) {
            TopicIdPartition partition = entry.getKey();
            History history = state.partitions.computeIfAbsent(partition, k -> new History());
            PartitionLoad load = loads.get(partition);
            if (load == null) {
                history.clear();
                continue;
            }
            anyLoad = true;
            history.observe(entry.getValue(), load, nowMs);
            if (history.idleStreak >= SUSTAIN_SAMPLES) {
                idle.put(partition, history.minIdle);
            }
            if (history.waitingStreak >= SUSTAIN_SAMPLES) {
                waiting.put(partition, load.acquirable());
                useful.put(partition, history.minUseful);
            }
        }
        boolean blind = state.blind(anyLoad, nowMs, reductionDelayMs);

        int members = total(counts);
        Map<TopicIdPartition, Integer> equal = equalShares(counts.keySet(), members);
        Map<TopicIdPartition, Integer> next = new HashMap<>(counts);
        int budget = Math.max(1, members * maxMovementPercentage / 100);
        boolean help = !waiting.isEmpty();
        int moved = help
            ? help(next, waiting, useful, idle, equal, budget)
            : relax(next, idle, state, equal, budget, nowMs, blind);
        if (moved == 0) {
            return new Decision(counts, 0, "none");
        }
        // Fresh samples must confirm the new layout before the next move.
        state.partitions.values().forEach(History::clear);
        return new Decision(next, moved, help ? "help" : "relax");
    }

    /**
     * Members a partition needs: the members holding records plus one spare.
     */
    static int neededMembers(int holders) {
        return holders + 1;
    }

    /**
     * More members that could each acquire a batch as large as the current holders' average. This is
     * zero when the in-flight window has no room for such a batch.
     */
    static int usefulMembers(PartitionLoad load) {
        if (load.holders() <= 0) {
            return 0;
        }
        long batch = Math.max(1, (load.acquired() + load.holders() - 1) / load.holders());
        return (int) Math.min(Integer.MAX_VALUE, load.acquirable() / batch);
    }

    private static int help(
        Map<TopicIdPartition, Integer> next,
        Map<TopicIdPartition, Long> waiting,
        Map<TopicIdPartition, Integer> useful,
        Map<TopicIdPartition, Integer> idle,
        Map<TopicIdPartition, Integer> equal,
        int budget
    ) {
        Map<TopicIdPartition, Integer> spare = new HashMap<>();
        idle.forEach((partition, idleMembers) -> {
            int canGive = Math.min(idleMembers, next.get(partition) - 1);
            if (canGive > 0 && !waiting.containsKey(partition)) {
                spare.put(partition, canGive);
            }
        });

        // The partition with the most waiting records per member receives the next member.
        PriorityQueue<TopicIdPartition> receivers = new PriorityQueue<>(
            Comparator.comparingDouble((TopicIdPartition p) -> -(double) waiting.get(p) / next.get(p))
                .thenComparing(PARTITION_ORDER));
        receivers.addAll(waiting.keySet());

        // Donate first from partitions furthest above an equal share, then from the most idle.
        PriorityQueue<TopicIdPartition> donors = new PriorityQueue<>(
            Comparator.comparingInt((TopicIdPartition p) -> -(next.get(p) - equal.get(p)))
                .thenComparingInt(p -> -spare.get(p))
                .thenComparing(PARTITION_ORDER));
        donors.addAll(spare.keySet());

        return transfer(next, receivers, donors, spare, useful, budget);
    }

    private int relax(
        Map<TopicIdPartition, Integer> next,
        Map<TopicIdPartition, Integer> idle,
        State state,
        Map<TopicIdPartition, Integer> equal,
        int budget,
        long nowMs,
        boolean blind
    ) {
        Map<TopicIdPartition, Integer> spare = new HashMap<>();
        next.forEach((partition, count) -> {
            int above = count - equal.get(partition);
            if (above <= 0) {
                return;
            }
            if (blind) {
                spare.put(partition, above);
                return;
            }
            History history = state.partitions.get(partition);
            Integer idleMembers = idle.get(partition);
            if (idleMembers != null && history.idleSinceMs >= 0 && nowMs - history.idleSinceMs >= reductionDelayMs) {
                spare.put(partition, Math.min(idleMembers, above));
            }
        });
        if (spare.isEmpty()) {
            return 0;
        }

        Map<TopicIdPartition, Integer> room = new HashMap<>();
        PriorityQueue<TopicIdPartition> receivers = new PriorityQueue<>(
            Comparator.comparingInt((TopicIdPartition p) -> next.get(p) - equal.get(p))
                .thenComparing(PARTITION_ORDER));
        next.forEach((partition, count) -> {
            if (count < equal.get(partition)) {
                room.put(partition, equal.get(partition) - count);
                receivers.add(partition);
            }
        });

        PriorityQueue<TopicIdPartition> donors = new PriorityQueue<>(
            Comparator.comparingInt((TopicIdPartition p) -> -spare.get(p)).thenComparing(PARTITION_ORDER));
        donors.addAll(spare.keySet());

        return transfer(next, receivers, donors, spare, room, budget);
    }

    /**
     * Moves one member at a time from the first donor to the first receiver.
     *
     * @param room Members each receiver may still take.
     */
    private static int transfer(
        Map<TopicIdPartition, Integer> next,
        PriorityQueue<TopicIdPartition> receivers,
        PriorityQueue<TopicIdPartition> donors,
        Map<TopicIdPartition, Integer> spare,
        Map<TopicIdPartition, Integer> room,
        int budget
    ) {
        int moved = 0;
        while (moved < budget && !receivers.isEmpty() && !donors.isEmpty()) {
            TopicIdPartition receiver = receivers.poll();
            TopicIdPartition donor = donors.poll();
            next.merge(donor, -1, Integer::sum);
            next.merge(receiver, 1, Integer::sum);
            spare.merge(donor, -1, Integer::sum);
            moved++;
            if (room.merge(receiver, -1, Integer::sum) > 0) {
                receivers.add(receiver);
            }
            if (spare.get(donor) > 0) {
                donors.add(donor);
            }
        }
        return moved;
    }

    /**
     * The simple assignor's layout: members split evenly, the first partitions in order get one more.
     */
    static Map<TopicIdPartition, Integer> equalShares(Collection<TopicIdPartition> partitions, int members) {
        List<TopicIdPartition> ordered = new ArrayList<>(partitions);
        ordered.sort(PARTITION_ORDER);
        Map<TopicIdPartition, Integer> shares = new HashMap<>();
        int base = members / ordered.size();
        int extra = members % ordered.size();
        for (int i = 0; i < ordered.size(); i++) {
            shares.put(ordered.get(i), base + (i < extra ? 1 : 0));
        }
        return shares;
    }

    /**
     * Turns the current counts into one member per member slot after membership changes: every
     * partition keeps at least one member, extra members go to the partitions with the fewest
     * members, and missing members are taken from the partitions with the most.
     *
     * @param partitions The assignable partitions. Requires {@code members >= partitions.size()}.
     * @param current    Current members per partition, possibly incomplete.
     * @param members    The number of members.
     */
    static Map<TopicIdPartition, Integer> normalize(
        Collection<TopicIdPartition> partitions,
        Map<TopicIdPartition, Integer> current,
        int members
    ) {
        if (members < partitions.size()) {
            throw new IllegalArgumentException("Needs at least one member per partition");
        }
        Map<TopicIdPartition, Integer> counts = new HashMap<>();
        int total = 0;
        for (TopicIdPartition partition : partitions) {
            int count = Math.max(1, current.getOrDefault(partition, 0));
            counts.put(partition, count);
            total += count;
        }

        PriorityQueue<TopicIdPartition> largest = new PriorityQueue<>(
            Comparator.comparingInt((TopicIdPartition p) -> -counts.get(p)).thenComparing(PARTITION_ORDER));
        largest.addAll(partitions);
        while (total > members) {
            TopicIdPartition partition = largest.poll();
            counts.merge(partition, -1, Integer::sum);
            total--;
            largest.add(partition);
        }

        PriorityQueue<TopicIdPartition> smallest = new PriorityQueue<>(
            Comparator.comparingInt((TopicIdPartition p) -> counts.get(p)).thenComparing(PARTITION_ORDER));
        smallest.addAll(partitions);
        while (total < members) {
            TopicIdPartition partition = smallest.poll();
            counts.merge(partition, 1, Integer::sum);
            total++;
            smallest.add(partition);
        }
        return counts;
    }

    static int total(Map<TopicIdPartition, Integer> counts) {
        int total = 0;
        for (int count : counts.values()) {
            total += count;
        }
        return total;
    }

    static boolean coversExactly(Map<TopicIdPartition, Integer> counts, Set<TopicIdPartition> partitions) {
        return counts.size() == partitions.size() && counts.keySet().containsAll(partitions);
    }
}
