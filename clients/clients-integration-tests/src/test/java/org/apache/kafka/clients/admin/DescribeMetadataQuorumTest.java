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

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.test.TestUtils;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ClusterTestDefaults(types = {Type.KRAFT}, controllers = 3)
public class DescribeMetadataQuorumTest {

    @ClusterTest(brokers = 3)
    public void testDescribeQuorumRequestToBrokers(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin()) {
            assertVotersAndLeader(cluster.controllerIds(), admin.describeMetadataQuorum().quorumInfo().get());

            AtomicReference<List<QuorumInfo.ReplicaState>> currentVotersRef = new AtomicReference<>();
            TestUtils.waitForCondition(() -> {
                try {
                    List<QuorumInfo.ReplicaState> voters = admin.describeMetadataQuorum(new DescribeMetadataQuorumOptions())
                        .quorumInfo().get().voters();
                    currentVotersRef.set(voters);
                    return voters.stream().allMatch(voter ->
                        voter.logEndOffset() > 0
                            && voter.lastFetchTimestamp().isPresent()
                            && voter.lastCaughtUpTimestamp().isPresent()
                    );
                } catch (Exception e) {
                    return false;
                }
            }, () -> "At least one voter did not return the expected state within timeout. " +
                "The responses gathered for all the voters: " + currentVotersRef.get());

            AtomicReference<List<QuorumInfo.ReplicaState>> currentObserversRef = new AtomicReference<>();
            TestUtils.waitForCondition(() -> {
                try {
                    List<QuorumInfo.ReplicaState> observers = admin.describeMetadataQuorum(new DescribeMetadataQuorumOptions())
                        .quorumInfo().get().observers();
                    currentObserversRef.set(observers);
                    Set<Integer> brokerIds = cluster.brokerIds();
                    Set<Integer> observerIds = observers.stream()
                        .map(QuorumInfo.ReplicaState::replicaId)
                        .collect(Collectors.toSet());

                    boolean idsMatch = brokerIds.equals(observerIds);
                    boolean stateValid = observers.stream().allMatch(observer ->
                        observer.logEndOffset() > 0
                            && observer.lastFetchTimestamp().isPresent()
                            && observer.lastCaughtUpTimestamp().isPresent()
                    );
                    return idsMatch && stateValid;
                } catch (Exception e) {
                    return false;
                }
            }, () -> "At least one observer did not return the expected state within timeout. " +
                "The responses gathered for all the observers: " + currentObserversRef.get());
        }
    }

    @ClusterTest
    public void testDescribeQuorumRequestToControllers(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin(Map.of(), true)) {
            Set<Integer> controllerIds = cluster.controllerIds();
            QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
            assertVotersAndLeader(controllerIds, quorumInfo);

            // Force a leader election by shutting down the current leader.
            int oldLeaderId = quorumInfo.leaderId();
            cluster.controllers().get(oldLeaderId).shutdown();

            // Poll until the admin client observes the new leader. describeMetadataQuorum retries
            // through the NOT_LEADER_OR_FOLLOWER errors and re-resolves the active controller while
            // the election completes.
            AtomicReference<QuorumInfo> newQuorumInfoRef = new AtomicReference<>();
            TestUtils.waitForCondition(() -> {
                QuorumInfo currentQuorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
                newQuorumInfoRef.set(currentQuorumInfo);
                return currentQuorumInfo.leaderId() != oldLeaderId && controllerIds.contains(currentQuorumInfo.leaderId());
            }, "Timed out waiting for a new metadata quorum leader after shutting down node " + oldLeaderId);

            QuorumInfo newQuorumInfo = newQuorumInfoRef.get();
            assertNotEquals(oldLeaderId, newQuorumInfo.leaderId());
            assertVotersAndLeader(controllerIds, newQuorumInfo);
        }
    }

    private static void assertVotersAndLeader(Set<Integer> controllerIds, QuorumInfo quorumInfo) {
        Set<Integer> voterIds = quorumInfo.voters().stream()
            .map(QuorumInfo.ReplicaState::replicaId)
            .collect(Collectors.toSet());
        assertEquals(controllerIds, voterIds);
        assertTrue(controllerIds.contains(quorumInfo.leaderId()),
            "Leader ID " + quorumInfo.leaderId() + " was not a controller ID.");
    }
}
