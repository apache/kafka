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
import org.apache.kafka.coordinator.group.api.assignor.GroupAssignment;
import org.apache.kafka.coordinator.group.api.assignor.GroupSpec;
import org.apache.kafka.coordinator.group.api.assignor.MemberAssignment;
import org.apache.kafka.coordinator.group.api.assignor.PartitionAssignorException;
import org.apache.kafka.coordinator.group.api.assignor.ShareGroupPartitionAssignor;
import org.apache.kafka.coordinator.group.api.assignor.SubscribedTopicDescriber;
import org.apache.kafka.coordinator.group.api.assignor.SubscriptionType;
import org.apache.kafka.server.common.TopicIdPartition;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * A share group assignor that sizes each partition's members by load (KIP-1400 prototype).
 * <p>
 * It covers groups where all members subscribe to the same topics and there are at least as many
 * members as partitions. Each member gets one partition. Other groups, groups without load and
 * membership changes use the simple layout: an equal share of members per partition.
 * <pre>
 * heartbeat -> reassignmentDue -> sample load -> AdaptiveQuotaPolicy -> pending counts -> epoch bump
 *           -> assign -> SimpleHomogeneousAssignmentBuilder with the pending counts
 * </pre>
 */
public class AdaptiveShareAssignor implements ShareGroupPartitionAssignor {
    public static final String NAME = "adaptive";

    private static final Logger log = LoggerFactory.getLogger(AdaptiveShareAssignor.class);
    private static final long GROUP_STATE_EXPIRY_MS = 10 * 60 * 1000L;

    private final SimpleAssignor simpleAssignor = new SimpleAssignor();
    private final AdaptiveQuotaPolicy policy;
    private final long sampleIntervalMs;
    private final Map<String, GroupState> groups = new ConcurrentHashMap<>();
    private volatile ShareGroupLoadSource loadSource;
    private volatile long nextExpiryMs;

    public AdaptiveShareAssignor(long sampleIntervalMs, long reductionDelayMs, int maxMovementPercentage) {
        this.policy = new AdaptiveQuotaPolicy(reductionDelayMs, maxMovementPercentage);
        this.sampleIntervalMs = sampleIntervalMs;
    }

    private static final class GroupState {
        private final AdaptiveQuotaPolicy.State history = new AdaptiveQuotaPolicy.State();
        private final AtomicReference<Map<TopicIdPartition, Integer>> pending = new AtomicReference<>();
        private long nextSampleMs;
        private volatile long lastUsedMs;
    }

    /**
     * Sets where load comes from. Without a source the assignor keeps the simple layout.
     */
    public void loadSource(ShareGroupLoadSource loadSource) {
        this.loadSource = loadSource;
    }

    @Override
    public String name() {
        return NAME;
    }

    /**
     * Without a group id there is no load history, so this keeps an equal share per partition.
     */
    @Override
    public GroupAssignment assign(GroupSpec groupSpec, SubscribedTopicDescriber subscribedTopicDescriber) throws PartitionAssignorException {
        return assign(null, groupSpec, subscribedTopicDescriber);
    }

    /**
     * The assignor to run for one group, so that its load decision is used.
     */
    public ShareGroupPartitionAssignor forGroup(String groupId) {
        return new ShareGroupPartitionAssignor() {
            @Override
            public String name() {
                return NAME;
            }

            @Override
            public GroupAssignment assign(GroupSpec groupSpec, SubscribedTopicDescriber describer) throws PartitionAssignorException {
                return AdaptiveShareAssignor.this.assign(groupId, groupSpec, describer);
            }
        };
    }

    GroupAssignment assign(String groupId, GroupSpec groupSpec, SubscribedTopicDescriber describer) {
        if (groupSpec.memberIds().isEmpty()) {
            return new GroupAssignment(Map.of());
        }
        if (groupSpec.subscriptionType() != SubscriptionType.HOMOGENEOUS) {
            return simpleAssignor.assign(groupSpec, describer);
        }
        Set<Uuid> topicIds = groupSpec.memberSubscription(groupSpec.memberIds().iterator().next()).subscribedTopicIds();
        List<TopicIdPartition> targets = SimpleHomogeneousAssignmentBuilder.computeTargetPartitions(groupSpec, topicIds, describer);
        int members = groupSpec.memberIds().size();
        if (targets.isEmpty() || members < targets.size()) {
            return simpleAssignor.assign(groupSpec, describer);
        }

        Map<TopicIdPartition, Integer> quotas = null;
        GroupState state = groupId == null ? null : groups.get(groupId);
        if (state != null) {
            Map<TopicIdPartition, Integer> pending = state.pending.getAndSet(null);
            // A decision is only valid for the membership and partitions it was made for.
            if (pending != null && AdaptiveQuotaPolicy.total(pending) == members
                && AdaptiveQuotaPolicy.coversExactly(pending, new HashSet<>(targets))) {
                quotas = pending;
            }
        }
        if (quotas == null) {
            quotas = AdaptiveQuotaPolicy.normalize(targets, currentCounts(groupSpec, targets), members);
        }
        return new SimpleHomogeneousAssignmentBuilder(groupSpec, describer, quotas).build();
    }

    /**
     * Called on share group heartbeats while the target assignment is up to date. Samples load at
     * most once per sample interval and returns true when the members per partition should change,
     * in which case the caller bumps the group epoch.
     *
     * @param groupId           The share group.
     * @param targetAssignment  The current target assignment by member.
     * @param membersReconciled Whether every member has received the current target assignment.
     * @param nowMs             The current time.
     */
    public boolean reassignmentDue(
        String groupId,
        Map<String, ? extends MemberAssignment> targetAssignment,
        BooleanSupplier membersReconciled,
        long nowMs
    ) {
        ShareGroupLoadSource source = loadSource;
        if (source == null || targetAssignment.isEmpty()) {
            return false;
        }
        GroupState state = groups.computeIfAbsent(groupId, k -> new GroupState());
        state.lastUsedMs = nowMs;
        if (nowMs < state.nextSampleMs || state.pending.get() != null || !membersReconciled.getAsBoolean()) {
            return false;
        }
        state.nextSampleMs = nowMs + sampleIntervalMs;
        maybeExpireGroups(nowMs);

        Map<TopicIdPartition, Integer> counts = partitionCounts(targetAssignment);
        int members = targetAssignment.size();
        if (counts.isEmpty() || members < counts.size()) {
            return false;
        }
        if (AdaptiveQuotaPolicy.total(counts) != members) {
            // The layout came from another assignor; give every member one partition first.
            state.pending.set(AdaptiveQuotaPolicy.normalize(new ArrayList<>(counts.keySet()), counts, members));
            return true;
        }
        return sampleAndDecide(groupId, source, state, counts, nowMs);
    }

    private boolean sampleAndDecide(
        String groupId,
        ShareGroupLoadSource source,
        GroupState state,
        Map<TopicIdPartition, Integer> counts,
        long nowMs
    ) {
        long startNs = System.nanoTime();
        Map<TopicIdPartition, PartitionLoad> loads;
        try {
            loads = source.sample(groupId, counts.keySet());
        } catch (RuntimeException e) {
            log.warn("[GroupId {}] Failed to sample share partition load; keeping the current assignment.", groupId, e);
            loads = Map.of();
        }
        long sampledNs = System.nanoTime();
        AdaptiveQuotaPolicy.Decision decision = policy.decide(counts, loads, state.history, nowMs);
        long decidedNs = System.nanoTime();

        if (!decision.changed()) {
            log.debug("[GroupId {}] Adaptive assignment unchanged; sampled {} of {} partitions in {} us, decided in {} us.",
                groupId, loads.size(), counts.size(), (sampledNs - startNs) / 1000, (decidedNs - sampledNs) / 1000);
            return false;
        }
        state.pending.set(decision.counts());
        log.info("[GroupId {}] Adaptive assignment ({}) moves {} of {} members: {}. Sampled {} partitions in {} us, decided in {} us.",
            groupId, decision.rule(), decision.moved(), AdaptiveQuotaPolicy.total(counts),
            describeChanges(counts, decision.counts(), loads), loads.size(), (sampledNs - startNs) / 1000, (decidedNs - sampledNs) / 1000);
        return true;
    }

    private static Map<TopicIdPartition, Integer> partitionCounts(Map<String, ? extends MemberAssignment> targetAssignment) {
        Map<TopicIdPartition, Integer> counts = new HashMap<>();
        for (MemberAssignment assignment : targetAssignment.values()) {
            assignment.partitions().forEach((topicId, partitions) ->
                partitions.forEach(partition -> counts.merge(new TopicIdPartition(topicId, partition), 1, Integer::sum)));
        }
        return counts;
    }

    private static Map<TopicIdPartition, Integer> currentCounts(GroupSpec groupSpec, List<TopicIdPartition> targets) {
        Set<TopicIdPartition> targetSet = new HashSet<>(targets);
        Map<TopicIdPartition, Integer> counts = new HashMap<>();
        for (String memberId : groupSpec.memberIds()) {
            groupSpec.memberAssignment(memberId).partitions().forEach((topicId, partitions) ->
                partitions.forEach(partition -> {
                    TopicIdPartition topicPartition = new TopicIdPartition(topicId, partition);
                    if (targetSet.contains(topicPartition)) {
                        counts.merge(topicPartition, 1, Integer::sum);
                    }
                }));
        }
        return counts;
    }

    private static String describeChanges(
        Map<TopicIdPartition, Integer> before,
        Map<TopicIdPartition, Integer> after,
        Map<TopicIdPartition, PartitionLoad> loads
    ) {
        List<TopicIdPartition> changed = new ArrayList<>();
        after.forEach((partition, count) -> {
            if (!count.equals(before.get(partition))) {
                changed.add(partition);
            }
        });
        changed.sort(AdaptiveQuotaPolicy.PARTITION_ORDER);
        StringBuilder builder = new StringBuilder();
        for (TopicIdPartition partition : changed) {
            if (!builder.isEmpty()) {
                builder.append(", ");
            }
            builder.append(partition.topicId()).append('-').append(partition.partitionId())
                .append(' ').append(before.get(partition)).append("->").append(after.get(partition));
            PartitionLoad load = loads.get(partition);
            if (load != null) {
                builder.append(" (").append(load.holders()).append(" holding ").append(load.acquired())
                    .append(", ").append(load.acquirable()).append(" acquirable)");
            }
        }
        return builder.toString();
    }

    private void maybeExpireGroups(long nowMs) {
        if (nowMs < nextExpiryMs) {
            return;
        }
        nextExpiryMs = nowMs + GROUP_STATE_EXPIRY_MS / 10;
        groups.entrySet().removeIf(entry -> nowMs - entry.getValue().lastUsedMs > GROUP_STATE_EXPIRY_MS);
    }
}
