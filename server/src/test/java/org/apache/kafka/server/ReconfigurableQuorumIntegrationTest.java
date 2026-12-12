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

package org.apache.kafka.server;

import org.apache.kafka.clients.admin.AddRaftVoterOptions;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.RaftVoterEndpoint;
import org.apache.kafka.clients.admin.RemoveRaftVoterOptions;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InconsistentClusterIdException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.raft.QuorumConfig;
import org.apache.kafka.server.common.KRaftVersion;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.kafka.test.TestUtils.assertFutureThrows;
import static org.apache.kafka.test.TestUtils.assertFutureThrowsWithMessageContaining;
import static org.apache.kafka.test.TestUtils.retryOnExceptionWithTimeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
public class ReconfigurableQuorumIntegrationTest {
    private static void checkKRaftVersions(Admin admin, short finalized) throws Exception {
        FeatureMetadata featureMetadata = admin.describeFeatures().featureMetadata().get();
        if (finalized > 0) {
            assertTrue(featureMetadata.finalizedFeatures().containsKey(KRaftVersion.FEATURE_NAME),
                "finalizedFeatures does not contain " + KRaftVersion.FEATURE_NAME + ", finalizedFeatures: " + featureMetadata.finalizedFeatures());
            assertEquals(finalized, featureMetadata.finalizedFeatures().
                    get(KRaftVersion.FEATURE_NAME).minVersionLevel());
            assertEquals(finalized, featureMetadata.finalizedFeatures().
                    get(KRaftVersion.FEATURE_NAME).maxVersionLevel());
        } else {
            assertFalse(featureMetadata.finalizedFeatures().containsKey(KRaftVersion.FEATURE_NAME));
        }
        assertEquals((short) 0, featureMetadata.supportedFeatures().
                get(KRaftVersion.FEATURE_NAME).minVersion());
        assertEquals((short) 1, featureMetadata.supportedFeatures().
                get(KRaftVersion.FEATURE_NAME).maxVersion());
    }

    @Test
    public void testCreateAndDestroyNonReconfigurableCluster() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder().
                setNumBrokerNodes(1).
                setNumControllerNodes(1).
                build()
        ).build()) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, () ->
                    checkKRaftVersions(admin, KRaftVersion.KRAFT_VERSION_0.featureLevel()));
            }
        }
    }

    @Test
    public void testCreateAndDestroyReconfigurableCluster() throws Exception {
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(
            new TestKitNodes.Builder().
                setNumBrokerNodes(1).
                setNumControllerNodes(1).
                build()
        ).setStandalone(true).build()) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, () ->
                    checkKRaftVersions(admin, KRaftVersion.KRAFT_VERSION_1.featureLevel()));
            }
        }
    }

    private static Map<Integer, Uuid> findVoterDirs(Admin admin) throws Exception {
        QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
        Map<Integer, Uuid> result = new TreeMap<>();
        quorumInfo.voters().forEach(v -> result.put(v.replicaId(), v.replicaDirectoryId()));
        return result;
    }

    @Test
    public void testRemoveController() throws Exception {
        final var nodes = new TestKitNodes.Builder().
            setNumBrokerNodes(1).
            setNumControllerNodes(3).
            build();

        final Map<Integer, Uuid> initialVoters = new HashMap<>();
        for (final var controllerNode : nodes.controllerNodes().values()) {
            initialVoters.put(
                controllerNode.id(),
                controllerNode.metadataDirectoryId()
            );
        }

        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(nodes).
            setInitialVoterSet(initialVoters).
            build()
        ) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3000, 3001, 3002), voters.keySet());
                    for (int replicaId : new int[] {3000, 3001, 3002}) {
                        assertNotEquals(Uuid.ZERO_UUID, voters.get(replicaId));
                    }
                });
                Uuid dirId = cluster.nodes().controllerNodes().get(3000).metadataDirectoryId();
                admin.removeRaftVoter(
                    3000,
                    new RemoveRaftVoterOptions().setVoterDirectoryId(Optional.of(dirId))
                ).all().get();
            }
        }
    }

    @Test
    public void testRemoveAndAddSameController() throws Exception {
        final var nodes = new TestKitNodes.Builder().
            setNumBrokerNodes(1).
            setNumControllerNodes(4).
            build();

        final Map<Integer, Uuid> initialVoters = new HashMap<>();
        for (final var controllerNode : nodes.controllerNodes().values()) {
            initialVoters.put(
                controllerNode.id(),
                controllerNode.metadataDirectoryId()
            );
        }

        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(nodes).
            setInitialVoterSet(initialVoters).
            build()
        ) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3000, 3001, 3002, 3003), voters.keySet());
                    for (int replicaId : new int[] {3000, 3001, 3002, 3003}) {
                        assertNotEquals(Uuid.ZERO_UUID, voters.get(replicaId));
                    }
                });
                Uuid dirId = cluster.nodes().controllerNodes().get(3000).metadataDirectoryId();
                int port = port(admin, 3000);
                admin.removeRaftVoter(
                    3000,
                    new RemoveRaftVoterOptions().setVoterDirectoryId(Optional.of(dirId))
                ).all().get();
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3001, 3002, 3003), voters.keySet());
                    for (int replicaId : new int[] {3001, 3002, 3003}) {
                        assertNotEquals(Uuid.ZERO_UUID, voters.get(replicaId));
                    }
                });

                retryOnExceptionWithTimeout(30_000, 1_000, () ->
                    admin.addRaftVoter(
                        3000,
                        new AddRaftVoterOptions()
                            .setVoterDirectoryId(Optional.of(dirId))
                            .setEndpoints(Set.of(
                                new RaftVoterEndpoint("CONTROLLER", "localhost", port)
                            ))
                    ).all().get());
            }
        }
    }

    @Test
    public void testControllersAutoJoinStandaloneVoter() throws Exception {
        final var nodes = new TestKitNodes.Builder().
            setNumBrokerNodes(1).
            setNumControllerNodes(3).
            build();
        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(nodes).
            setConfigProp(QuorumConfig.QUORUM_AUTO_JOIN_ENABLE_CONFIG, true).
            setStandalone(true).
            build()
        ) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3000, 3001, 3002), voters.keySet());
                    for (int replicaId : new int[] {3000, 3001, 3002}) {
                        assertEquals(nodes.controllerNodes().get(replicaId).metadataDirectoryId(), voters.get(replicaId));
                    }
                });
            }
        }
    }

    @Test
    public void testNewVoterAutoRemovesAndAdds() throws Exception {
        final var nodes = new TestKitNodes.Builder().
            setNumBrokerNodes(1).
            setNumControllerNodes(3).
            build();

        // Configure the initial voters with one voter having a different directory ID.
        // This simulates the case where the controller failed and is brought back up with a different directory ID.
        final Map<Integer, Uuid> initialVoters = new HashMap<>();
        final var oldDirectoryId = Uuid.randomUuid();
        for (final var controllerNode : nodes.controllerNodes().values()) {
            initialVoters.put(
                controllerNode.id(),
                controllerNode.id() == TestKitDefaults.CONTROLLER_ID_OFFSET ?
                    oldDirectoryId : controllerNode.metadataDirectoryId()
            );
        }

        try (KafkaClusterTestKit cluster = new KafkaClusterTestKit.Builder(nodes).
            setConfigProp(QuorumConfig.QUORUM_AUTO_JOIN_ENABLE_CONFIG, true).
            setInitialVoterSet(initialVoters).
            build()
        ) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3000, 3001, 3002), voters.keySet());
                    for (int replicaId : new int[] {3000, 3001, 3002}) {
                        assertEquals(nodes.controllerNodes().get(replicaId).metadataDirectoryId(), voters.get(replicaId));
                    }
                });
            }
        }
    }

    @Test
    public void testRemoveAndAddVoterWithValidClusterId() throws Exception {
        final var nodes = new TestKitNodes.Builder()
            .setClusterId("test-cluster")
            .setNumBrokerNodes(1)
            .setNumControllerNodes(3)
            .build();

        final Map<Integer, Uuid> initialVoters = new HashMap<>();
        for (final var controllerNode : nodes.controllerNodes().values()) {
            initialVoters.put(
                controllerNode.id(),
                controllerNode.metadataDirectoryId()
            );
        }

        try (var cluster = new KafkaClusterTestKit.Builder(nodes).setInitialVoterSet(initialVoters).build()) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3000, 3001, 3002), voters.keySet());
                    for (int replicaId : new int[] {3000, 3001, 3002}) {
                        assertNotEquals(Uuid.ZERO_UUID, voters.get(replicaId));
                    }
                });

                Uuid dirId = cluster.nodes().controllerNodes().get(3000).metadataDirectoryId();
                int port = port(admin, 3000);
                admin.removeRaftVoter(
                    3000,
                    new RemoveRaftVoterOptions()
                        .setVoterDirectoryId(Optional.of(dirId))
                        .setClusterId(Optional.of("test-cluster"))
                ).all().get();
                retryOnExceptionWithTimeout(30_000, 10, () -> {
                    Map<Integer, Uuid> voters = findVoterDirs(admin);
                    assertEquals(Set.of(3001, 3002), voters.keySet());
                    for (int replicaId : new int[] {3001, 3002}) {
                        assertNotEquals(Uuid.ZERO_UUID, voters.get(replicaId));
                    }
                });

                retryOnExceptionWithTimeout(30_000, 1_000, () ->
                    admin.addRaftVoter(
                        3000,
                        new AddRaftVoterOptions()
                            .setVoterDirectoryId(Optional.of(dirId))
                            .setEndpoints(Set.of(
                                new RaftVoterEndpoint("CONTROLLER", "localhost", port)
                            ))
                            .setClusterId(Optional.of("test-cluster"))
                    ).all().get());
            }
        }
    }

    @Test
    public void testRemoveAndAddVoterWithInconsistentClusterId() throws Exception {
        final var nodes = new TestKitNodes.Builder()
            .setClusterId("test-cluster")
            .setNumBrokerNodes(1)
            .setNumControllerNodes(3)
            .build();

        final Map<Integer, Uuid> initialVoters = new HashMap<>();
        for (final var controllerNode : nodes.controllerNodes().values()) {
            initialVoters.put(
                controllerNode.id(),
                controllerNode.metadataDirectoryId()
            );
        }

        try (var cluster = new KafkaClusterTestKit.Builder(nodes).setInitialVoterSet(initialVoters).build()) {
            cluster.format();
            cluster.startup();
            try (var admin = cluster.admin()) {
                Uuid dirId = cluster.nodes().controllerNodes().get(3000).metadataDirectoryId();
                var removeFuture = admin.removeRaftVoter(
                    3000,
                    new RemoveRaftVoterOptions()
                        .setVoterDirectoryId(Optional.of(dirId))
                        .setClusterId(Optional.of("inconsistent"))
                ).all();
                assertFutureThrows(InconsistentClusterIdException.class, removeFuture);

                var addFuture = admin.addRaftVoter(
                    3000,
                    new AddRaftVoterOptions()
                        .setVoterDirectoryId(Optional.of(dirId))
                        .setEndpoints(Set.of(
                            new RaftVoterEndpoint("CONTROLLER", "localhost", port(admin, 3000))
                        ))
                        .setClusterId(Optional.of("inconsistent"))
                ).all();
                assertFutureThrows(InconsistentClusterIdException.class, addFuture);
            }
        }
    }

    @ClusterTest(types = {Type.KRAFT}, controllers = 3, standalone = true)
    public void testAddAndRemoveVoterById(ClusterInstance clusterInstance) throws Exception {
        try (Admin admin = clusterInstance.admin(Map.of(), true)) {
            Set<Integer> initialVoters = voterIds(admin.describeMetadataQuorum().quorumInfo().get());
            int voterId = waitForControllerObserver(clusterInstance, admin).replicaId();

            Set<Integer> votersAfterAdd = new HashSet<>(initialVoters);
            votersAfterAdd.add(voterId);
            // Retry until the leader has seen the controller's registration, from which it
            // derives the endpoints.
            retryOnExceptionWithTimeout(30_000, 1_000, () ->
                admin.addRaftVoter(voterId).all().get());
            retryOnExceptionWithTimeout(30_000, () -> assertEquals(votersAfterAdd,
                voterIds(admin.describeMetadataQuorum().quorumInfo().get())));

            admin.removeRaftVoter(voterId).all().get();
            retryOnExceptionWithTimeout(30_000, () -> {
                QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
                assertEquals(initialVoters, voterIds(quorumInfo));
                assertTrue(quorumInfo.observers().stream().anyMatch(o -> o.replicaId() == voterId),
                    "Controller " + voterId + " has not yet transitioned back to observer state");
            });
        }
    }

    @ClusterTest(types = {Type.KRAFT}, controllers = 2, standalone = true)
    public void testAddVoterWithIncorrectEndpoint(ClusterInstance clusterInstance) throws Exception {
        try (Admin admin = clusterInstance.admin(Map.of(), true)) {
            QuorumInfo.ReplicaState observer = waitForControllerObserver(clusterInstance, admin);
            // The directory ID is derived, but the given endpoint must be used as-is rather than
            // replaced by the registered one. The leader sends API_VERSIONS to the unreachable
            // endpoint, so the add voter operation fails with BROKER_NOT_AVAILABLE.
            //
            // Retry because the directory ID is only derived for nodes with registered endpoints,
            // and the observer may be visible before the leader has seen its controller
            // registration. Until then the request fails with INVALID_REQUEST ("Could not derive
            // the directory ID of node ..."), regardless of the given endpoint.
            RaftVoterEndpoint wrongEndpoint = new RaftVoterEndpoint("CONTROLLER", "bar", 8000);
            retryOnExceptionWithTimeout(30_000, 1_000, () ->
                assertFutureThrowsWithMessageContaining(
                    TimeoutException.class,
                    admin.addRaftVoter(
                        observer.replicaId(),
                        new AddRaftVoterOptions().setEndpoints(Set.of(wrongEndpoint))
                    ).all(),
                    "API_VERSIONS returned an error BROKER_NOT_AVAILABLE"
                )
            );
        }
    }

    @ClusterTest(types = {Type.KRAFT}, brokers = 1, controllers = 1, standalone = true)
    public void testAddBrokerAsVoterWithoutDirectoryId(ClusterInstance clusterInstance)
        throws Exception {
        int brokerId = clusterInstance.brokerIds().iterator().next();
        try (Admin admin = clusterInstance.admin(Map.of(), true)) {
            // The broker replicates the metadata log as an observer, with its directory ID
            retryOnExceptionWithTimeout(30_000, () -> assertTrue(
                admin.describeMetadataQuorum().quorumInfo().get().observers().stream()
                    .anyMatch(replicaState -> replicaState.replicaId() == brokerId),
                "Broker " + brokerId + " is not an observer yet"));

            // The broker never registers as a controller, so its directory ID isn't derived,
            // even though the request includes the endpoints
            RaftVoterEndpoint endpoint = new RaftVoterEndpoint("CONTROLLER", "localhost", 8000);
            assertFutureThrowsWithMessageContaining(
                InvalidRequestException.class,
                admin.addRaftVoter(
                    brokerId,
                    new AddRaftVoterOptions().setEndpoints(Set.of(endpoint))
                ).all(),
                "Could not derive the directory ID of node " + brokerId
            );
            assertFalse(voterIds(admin.describeMetadataQuorum().quorumInfo().get())
                .contains(brokerId));
        }
    }

    private static QuorumInfo.ReplicaState waitForControllerObserver(
        ClusterInstance clusterInstance,
        Admin admin
    ) throws Exception {
        AtomicReference<QuorumInfo.ReplicaState> observer = new AtomicReference<>();
        retryOnExceptionWithTimeout(30_000, () -> {
            QuorumInfo quorumInfo = admin.describeMetadataQuorum().quorumInfo().get();
            observer.set(quorumInfo.observers().stream()
                .filter(replicaState -> clusterInstance.controllerIds().contains(replicaState.replicaId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Expected at least one controller observer in quorum info " + quorumInfo)));
        });
        return observer.get();
    }

    private static Set<Integer> voterIds(QuorumInfo quorumInfo) {
        return quorumInfo.voters().stream()
            .map(QuorumInfo.ReplicaState::replicaId)
            .collect(Collectors.toSet());
    }

    private static int port(Admin admin, int nodeId) throws Exception {
        return admin.describeMetadataQuorum().quorumInfo().get().nodes().get(nodeId).endpoints().stream()
            .findFirst().orElseThrow().port();
    }
}