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
package org.apache.kafka.server.controller;

import org.apache.kafka.clients.MockClient;
import org.apache.kafka.clients.NodeApiVersions;
import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.message.ControllerRegistrationResponseData;
import org.apache.kafka.common.metadata.FeatureLevelRecord;
import org.apache.kafka.common.metadata.RegisterControllerRecord;
import org.apache.kafka.common.metadata.UnregisterControllerRecord;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ControllerRegistrationRequest;
import org.apache.kafka.common.requests.ControllerRegistrationResponse;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.internals.ExponentialBackoff;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.image.loader.LoaderManifest;
import org.apache.kafka.image.loader.LogDeltaManifest;
import org.apache.kafka.image.loader.SnapshotManifest;
import org.apache.kafka.metadata.ListenerInfo;
import org.apache.kafka.metadata.RecordTestUtils;
import org.apache.kafka.metadata.VersionRange;
import org.apache.kafka.raft.LeaderAndEpoch;
import org.apache.kafka.server.ControllerInformation;
import org.apache.kafka.server.MockNodeToControllerChannelManager;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.util.MockTime;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(60)
public class ControllerRegistrationManagerTest {
    private static final Node CONTROLLER = new Node(1, "localhost", 7000);
    private static final ControllerInformation CONTROLLER_INFO = new ControllerInformation(
        Optional.of(CONTROLLER),
        ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT),
        SecurityProtocol.PLAINTEXT,
        SaslConfigs.DEFAULT_SASL_MECHANISM
    );

    private final MockTime time = new MockTime(1, 1);
    private final MockClient mockClient = new MockClient(time);

    private final NodeApiVersions nodeApiVersions = NodeApiVersions.create(
        ApiKeys.CONTROLLER_REGISTRATION.id,
        ApiKeys.CONTROLLER_REGISTRATION.oldestVersion(),
        ApiKeys.CONTROLLER_REGISTRATION.latestVersion());

    private final MockNodeToControllerChannelManager mockChannelManager = new MockNodeToControllerChannelManager(
        mockClient, time, () -> CONTROLLER_INFO, nodeApiVersions);

    private final ControllerRegistrationManager manager = new ControllerRegistrationManager(
        CONTROLLER.id(), time, "controller-registration-manager-test-",
        Map.of(MetadataVersion.FEATURE_NAME, VersionRange.of(MetadataVersion.MINIMUM_VERSION.featureLevel(), MetadataVersion.IBP_3_7_IV0.featureLevel())),
        RecordTestUtils.createTestControllerRegistration(CONTROLLER.id(), false).incarnationId(),
        ListenerInfo.create(List.of(new Endpoint("CONTROLLER", SecurityProtocol.PLAINTEXT, "localhost", 8001))),
        // Use a backoff with no jitter so we can reliably observe the intermediate
        // state after receiving error responses and before the scheduled retries.
        new ExponentialBackoff(1, 2, 100, 0)
    );

    @AfterEach
    public void tearDown() throws Exception {
        try {
            manager.close();
        } finally {
            mockClient.close();
        }
    }

    @Test
    public void testCreateAndClose() throws Exception {
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);
    }

    @Test
    public void testCreateStartAndClose() throws Exception {
        manager.start(mockChannelManager);
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);
    }

    @Test
    public void testNoRegistrationWithUnsupportedMetadataVersion() throws Exception {
        manager.start(mockChannelManager);
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);

        doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_6_IV0,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);
    }

    @Test
    public void testRegistration() throws Exception {
        manager.start(mockChannelManager);
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);

        MetadataImage image = doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        assertRpcStats(true, 0, 0);
        respond(new ControllerRegistrationResponseData());
        assertRpcStats(false, 1, 0);
        assertFalse(registeredInLog());

        doMetadataUpdate(image, MetadataVersion.IBP_3_7_IV0, Optional::of, ignored -> Optional.empty());
        assertTrue(registeredInLog());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class, names = {"IBP_4_4_IV2", "IBP_4_5_IV0"})
    public void testRequestVersionFollowsRequestHeaderVersion(MetadataVersion version) throws Exception {
        CompletableFuture<ControllerRegistrationRequest> capturedRequest = new CompletableFuture<>();
        mockClient.prepareResponseFrom(
            body -> capturedRequest.complete((ControllerRegistrationRequest) body),
            new ControllerRegistrationResponse(new ControllerRegistrationResponseData()), CONTROLLER);
        manager.start(mockChannelManager);

        doMetadataUpdate(MetadataImage.EMPTY, version,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        TestUtils.retryOnExceptionWithTimeout(30000, () -> {
            mockChannelManager.poll();
            assertTrue(capturedRequest.isDone());
        });

        short requestHeaderVersion = ApiKeys.CONTROLLER_REGISTRATION.requestHeaderVersion(version.isAtLeast(MetadataVersion.IBP_4_5_IV0)
                ? ApiKeys.CONTROLLER_REGISTRATION.latestVersion() : ApiKeys.CONTROLLER_REGISTRATION.oldestVersion());
        short requestVersion = capturedRequest.get().version();
        assertEquals(ApiKeys.CONTROLLER_REGISTRATION.latestVersionForRequestHeader(requestHeaderVersion), requestVersion);
        assertEquals(requestHeaderVersion, ApiKeys.CONTROLLER_REGISTRATION.requestHeaderVersion(requestVersion));
    }

    @Test
    public void testWrongIncarnationId() throws Exception {
        // We try to send an RPC, because the incarnation ID is wrong.
        doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> Optional.of(record.setIncarnationId(new Uuid(456, record.controllerId()))),
            ignored -> Optional.empty());
        manager.start(mockChannelManager);
        assertRpcStats(true, 0, 0);

        // Complete the RPC.
        respond(new ControllerRegistrationResponseData());
        assertRpcStats(false, 1, 0);

        // If the incarnation ID is still wrong, we'll resend again.
        doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> Optional.of(record.setIncarnationId(new Uuid(457, record.controllerId()))),
            ignored -> Optional.empty());
        TestUtils.retryOnExceptionWithTimeout(30000, () -> {
            mockChannelManager.poll();
            assertRpcStats(true, 1, 0);
        });
    }

    @Test
    public void testRetransmitRegistration() throws Exception {
        manager.start(mockChannelManager);

        // send a ControllerRegistrationRequest after learning the MV
        doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        assertRpcStats(true, 0, 0);

        // the first response will trigger a retry
        respond(new ControllerRegistrationResponseData()
            .setErrorCode(Errors.UNKNOWN_CONTROLLER_ID.code()).setErrorMessage("Unknown controller 1"));
        assertRpcStats(false, 0, 1);

        // the retried request will be sent after retryBackoffMs
        time.sleep(1);
        assertRpcStats(true, 0, 1);

        // the second response will complete the RPC successfully
        respond(new ControllerRegistrationResponseData());
        assertRpcStats(false, 1, 0);
    }

    @Test
    public void testRetransmitRegistrationAfterTimeout() throws Exception {
        manager.start(mockChannelManager);
        assertFalse(registeredInLog());
        assertRpcStats(false, 0, 0);

        // send a ControllerRegistrationRequest after learning the MV
        doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        assertRpcStats(true, 0, 0);
        assertEquals(1, mockChannelManager.unsentQueue().size());

        // time out the request before polling
        time.sleep(mockChannelManager.getTimeoutMs());
        // this will call the timeout callback
        mockChannelManager.poll();
        assertRpcStats(false, 0, 1);
        assertEquals(0, mockChannelManager.unsentQueue().size());

        // the retried request will be sent after retryBackoffMs
        time.sleep(1);
        assertRpcStats(true, 0, 1);
        assertEquals(1, mockChannelManager.unsentQueue().size());
    }

    @Test
    public void testReRegistrationAfterUnregister() throws Exception {
        manager.start(mockChannelManager);

        // initial state with controller registered in log
        MetadataImage image = doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_4_4_IV2,
            Optional::of,
            ignored -> Optional.empty());
        assertTrue(registeredInLog());

        // Now unregister the controller via an UnregisterControllerRecord.
        doMetadataUpdate(image, MetadataVersion.IBP_4_4_IV2,
            ignored -> Optional.empty(),
            record -> record.controllerId() == CONTROLLER.id() ? Optional.of(record) : Optional.empty());
        assertFalse(registeredInLog());

        // The local manager should send a new registration RPC.
        assertRpcStats(true, 0, 0);
    }

    @Test
    public void testReRegistrationAfterDifferentIncarnationId() throws Exception {
        manager.start(mockChannelManager);

        // Register the controller.
        MetadataImage image = doMetadataUpdate(MetadataImage.EMPTY, MetadataVersion.IBP_3_7_IV0,
            record -> record.controllerId() == CONTROLLER.id() ? Optional.empty() : Optional.of(record),
            ignored -> Optional.empty());
        assertRpcStats(true, 0, 0);
        respond(new ControllerRegistrationResponseData());
        assertRpcStats(false, 1, 0);
        assertFalse(registeredInLog());

        // Metadata update shows our registration is persisted.
        MetadataImage registered = doMetadataUpdate(image, MetadataVersion.IBP_3_7_IV0,
            Optional::of,
            ignored -> Optional.empty());
        assertTrue(registeredInLog());

        // Now a different incarnation registers with the same controller ID.
        doMetadataUpdate(registered, MetadataVersion.IBP_3_7_IV0,
            record -> Optional.of(record.controllerId() == CONTROLLER.id()
                ? record.setIncarnationId(new Uuid(999999L, CONTROLLER.id())) : record),
            ignored -> Optional.empty());

        // The manager should detect the wrong incarnation and set registeredInLog to false.
        assertFalse(registeredInLog());

        // It should send a new registration RPC to reclaim its registration.
        assertRpcStats(true, 1, 0);
    }

    // This method simulates a metadata update by applying the given registration
    // and unregistration modifiers to the previous image (e.g. an unregistration
    // modifier of `ignored -> Optional.empty()` means do not unregister any nodes), and then calling
    // manager.onMetadataUpdate() with the resulting delta and new image.
    private MetadataImage doMetadataUpdate(
        MetadataImage previousImage,
        MetadataVersion metadataVersion,
        Function<RegisterControllerRecord, Optional<RegisterControllerRecord>> registrationModifier,
        Function<UnregisterControllerRecord, Optional<UnregisterControllerRecord>> unregisterModifier
    ) {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(previousImage).build();
        boolean versionChanged = !previousImage.features().metadataVersion().equals(Optional.of(metadataVersion));
        if (versionChanged) {
            delta.replay(new FeatureLevelRecord().setName(MetadataVersion.FEATURE_NAME).setFeatureLevel(metadataVersion.featureLevel()));
        }
        if (metadataVersion.isControllerRegistrationSupported()) {
            for (int id = 1; id <= 3; id++) {
                registrationModifier.apply(RecordTestUtils.createTestControllerRegistration(id, false)).ifPresent(delta::replay);
            }
        }
        if (metadataVersion.isControllerUnregistrationSupported()) {
            for (int id = 1; id <= 3; id++) {
                unregisterModifier.apply(RecordTestUtils.createTestControllerUnregistration(id)).ifPresent(delta::replay);
            }
        }
        MetadataProvenance provenance = new MetadataProvenance(100, 200, 300, true);
        MetadataImage image = delta.apply(provenance);
        LoaderManifest manifest;
        if (versionChanged) {
            manifest = new SnapshotManifest(provenance, 1000);
        } else {
            manifest = LogDeltaManifest.newBuilder()
                .provenance(provenance)
                .leaderAndEpoch(new LeaderAndEpoch(OptionalInt.of(CONTROLLER.id()), 100))
                .numBatches(1)
                .elapsedNs(100)
                .numBytes(200)
                .build();
        }
        manager.onMetadataUpdate(delta, image, manifest);
        return image;
    }

    private record RpcStats(boolean pending, long successful, long failed) { }

    private <T> T onEventQueue(Supplier<T> action) throws Exception {
        CompletableFuture<T> future = new CompletableFuture<>();
        manager.eventQueue().append(() -> future.complete(action.get()));
        return future.get(30, TimeUnit.SECONDS);
    }

    private boolean registeredInLog() throws Exception {
        return onEventQueue(manager::registeredInLog);
    }

    private void assertRpcStats(boolean pending, long successful, long failed) throws Exception {
        assertEquals(new RpcStats(pending, successful, failed),
            onEventQueue(() -> new RpcStats(manager.pendingRpc(), manager.successfulRpcs(), manager.failedRpcs())));
    }

    private void respond(ControllerRegistrationResponseData data) {
        mockClient.prepareResponseFrom(new ControllerRegistrationResponse(data), CONTROLLER);
        mockChannelManager.poll();
    }
}
