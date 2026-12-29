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
package org.apache.kafka.clients.producer.internals;

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.BootstrapConfiguration;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.MetadataRecoveryStrategy;
import org.apache.kafka.clients.NetworkClient;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.network.NetworkReceive;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.MockSelector;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ProducerMetadataTest {
    private static final long METADATA_IDLE_MS = 60 * 1000;
    private static final long RECONNECT_BACKOFF_MS = 10;
    private final long refreshBackoffMs = 100;
    private final long refreshBackoffMaxMs = 1000;
    private final long metadataExpireMs = 1000;
    private final ProducerMetadata metadata = new ProducerMetadata(refreshBackoffMs, refreshBackoffMaxMs, metadataExpireMs, METADATA_IDLE_MS,
            new LogContext(), new ClusterResourceListeners());
    private final AtomicReference<Exception> backgroundError = new AtomicReference<>();

    @AfterEach
    public void tearDown() {
        assertNull(backgroundError.get(), "Exception in background thread : " + backgroundError.get());
    }

    @Test
    public void testMetadata() throws Exception {
        long time = Time.SYSTEM.milliseconds();
        String topic = "my-topic";
        metadata.add(topic, time);

        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.emptySet()), false, time);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed.");
        metadata.requestUpdate(true);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "Still no updated needed due to backoff");
        time += (long) (refreshBackoffMs * (1 + CommonClientConfigs.RETRY_BACKOFF_JITTER));
        assertEquals(0, metadata.timeToNextUpdate(time), "Update needed now that backoff time expired");
        Thread t1 = asyncFetch(topic, 500);
        Thread t2 = asyncFetch(topic, 500);
        assertTrue(t1.isAlive(), "Awaiting update");
        assertTrue(t2.isAlive(), "Awaiting update");
        // Perform metadata update when an update is requested on the async fetch thread
        // This simulates the metadata update sequence in KafkaProducer
        while (t1.isAlive() || t2.isAlive()) {
            if (metadata.timeToNextUpdate(time) == 0) {
                metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
                time += (long) (refreshBackoffMs * (1 + CommonClientConfigs.RETRY_BACKOFF_JITTER));
            }
            Thread.sleep(1);
        }
        t1.join();
        t2.join();
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed.");
        time += metadataExpireMs;
        assertEquals(0, metadata.timeToNextUpdate(time), "Update needed due to stale metadata.");
    }

    @Test
    public void testMetadataAwaitAfterClose() throws InterruptedException {
        long time = 0;
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed.");
        metadata.requestUpdate(true);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "Still no updated needed due to backoff");
        time += (long) (refreshBackoffMs * (1 + CommonClientConfigs.RETRY_BACKOFF_JITTER));
        assertEquals(0, metadata.timeToNextUpdate(time), "Update needed now that backoff time expired");
        String topic = "my-topic";
        metadata.close();
        Thread t1 = asyncFetch(topic, 500);
        t1.join();
        assertEquals(KafkaException.class, backgroundError.get().getClass());
        assertTrue(backgroundError.get().toString().contains("Requested metadata update after close"));
        clearBackgroundError();
    }

    @Test
    public void testMetadataEquivalentResponsesBackoff() throws InterruptedException {
        long time = 0;
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed");
        metadata.requestUpdate(false);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "Still no update needed due to backoff");
        time += (long) (refreshBackoffMs * (1 + CommonClientConfigs.RETRY_BACKOFF_JITTER));
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed after equivalent metadata response");
        metadata.requestUpdate(false);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "Still no update needed due to backoff");
        assertTrue(metadata.timeToNextUpdate(time + refreshBackoffMs) > 0, "Still no updated needed due to exponential backoff");
        time += (long) (refreshBackoffMs * CommonClientConfigs.RETRY_BACKOFF_EXP_BASE * (1 + CommonClientConfigs.RETRY_BACKOFF_JITTER));
        assertEquals(0, metadata.timeToNextUpdate(time), "Update needed now that backoff time expired");
        String topic = "my-topic";
        metadata.close();
        Thread t1 = asyncFetch(topic, 500);
        t1.join();
        assertEquals(KafkaException.class, backgroundError.get().getClass());
        assertTrue(backgroundError.get().toString().contains("Requested metadata update after close"));
        clearBackgroundError();
    }

    /**
     * Tests that {@link org.apache.kafka.clients.producer.internals.ProducerMetadata#awaitUpdate(int, org.apache.kafka.common.utils.Timer)} doesn't
     * wait forever with a max timeout value of 0
     *
     * @throws Exception
     * @see <a href=https://issues.apache.org/jira/browse/KAFKA-1836>KAFKA-1836</a>
     */
    @Test
    public void testMetadataUpdateWaitTime() throws Exception {
        long time = 0;
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.timeToNextUpdate(time) > 0, "No update needed.");
        // first try with a max wait time of 0 and ensure that this returns back without waiting forever
        assertThrows(TimeoutException.class, () -> metadata.awaitUpdate(metadata.requestUpdate(true), Time.SYSTEM.timer(0)), "Wait on metadata update was expected to timeout, but it didn't");
        // now try with a higher timeout value once
        final long twoSecondWait = 2000;
        assertThrows(TimeoutException.class, () -> metadata.awaitUpdate(metadata.requestUpdate(true), Time.SYSTEM.timer(twoSecondWait)), "Wait on metadata update was expected to timeout, but it didn't");
    }

    @Test
    public void testTimeToNextUpdateOverwriteBackoff() {
        long now = 10000;

        // New topic added to fetch set and update requested. It should allow immediate update.
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, now);
        metadata.add("new-topic", now);
        assertEquals(0, metadata.timeToNextUpdate(now));

        // Even though add is called, immediate update isn't necessary if the new topic set isn't
        // containing a new topic,
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, now);
        metadata.add("new-topic", now);
        assertEquals(metadataExpireMs, metadata.timeToNextUpdate(now));

        // If the new set of topics containing a new topic then it should allow immediate update.
        metadata.add("another-new-topic", now);
        assertEquals(0, metadata.timeToNextUpdate(now));
    }

    @Test
    public void testTopicExpiry() {
        // Test that topic is expired if not used within the expiry interval
        long time = 0;
        final String topic1 = "topic1";
        metadata.add(topic1, time);
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.containsTopic(topic1));

        time += METADATA_IDLE_MS;
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertFalse(metadata.containsTopic(topic1), "Unused topic not expired");

        // Test that topic is not expired if used within the expiry interval
        final String topic2 = "topic2";
        metadata.add(topic2, time);
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        for (int i = 0; i < 3; i++) {
            time += METADATA_IDLE_MS / 2;
            metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
            assertTrue(metadata.containsTopic(topic2), "Topic expired even though in use");
            metadata.add(topic2, time);
        }

        // Add a new topic, but update its metadata after the expiry would have occurred.
        // The topic should still be retained.
        final String topic3 = "topic3";
        metadata.add(topic3, time);
        time += METADATA_IDLE_MS * 2;
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, time);
        assertTrue(metadata.containsTopic(topic3), "Topic expired while awaiting metadata");
    }

    @Test
    public void testMetadataWaitAbortedOnFatalException() {
        metadata.fatalError(new AuthenticationException("Fatal exception from test"));
        assertThrows(AuthenticationException.class, () -> metadata.awaitUpdate(0, Time.SYSTEM.timer(1000)));
    }

    @Test
    public void testAuthenticationExceptionClearedBySuccessfulUpdate() throws InterruptedException {
        metadata.fatalError(new AuthenticationException("Fatal exception from test"));
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, Time.SYSTEM.milliseconds());

        // A later send to a new or idle topic must not throw the earlier authentication error
        metadata.recheckOrRequestUpdate("new-topic", null, Time.SYSTEM.milliseconds());
        metadata.awaitUpdate(0, Time.SYSTEM.timer(1000));
    }

    @Test
    public void testNonAuthenticationFatalExceptionNotClearedBySuccessfulUpdate() {
        metadata.fatalError(new UnsupportedVersionException("Fatal exception from test"));
        metadata.updateWithCurrentRequestVersion(responseWithCurrentTopics(), false, Time.SYSTEM.milliseconds());

        assertThrows(UnsupportedVersionException.class, () -> metadata.awaitUpdate(0, Time.SYSTEM.timer(1000)));
    }

    @Test
    public void testAuthenticationFailureClearedAfterReconnectAndMetadataUpdate() throws InterruptedException {
        MockTime time = new MockTime();
        MockSelector selector = new MockSelector(time);
        NetworkClient client = networkClient(selector, time);
        MetadataResponse response = RequestTestUtils.metadataUpdateWith(1, Collections.emptyMap());
        metadata.updateWithCurrentRequestVersion(response, false, time.milliseconds());
        Node node = metadata.fetch().nodes().get(0);

        failAuthentication(client, selector, time, node);

        // The failure itself requests a metadata update, so polling is enough to reconnect and fetch metadata
        assertEquals(node.idString(), completeMetadataUpdate(client, selector, time, response));
        assertNull(client.authenticationException(node));

        metadata.awaitUpdate(0, time.timer(0));
    }

    @Test
    public void testAuthenticationFailureClearedByMetadataUpdateFromAnotherBroker() throws InterruptedException {
        MockTime time = new MockTime();
        MockSelector selector = new MockSelector(time);
        NetworkClient client = networkClient(selector, time);
        MetadataResponse response = RequestTestUtils.metadataUpdateWith(2, Collections.emptyMap());
        metadata.updateWithCurrentRequestVersion(response, false, time.milliseconds());
        Node healthyNode = metadata.fetch().nodes().get(0);
        Node failingNode = metadata.fetch().nodes().get(1);

        assertFalse(client.ready(healthyNode, time.milliseconds()));
        client.poll(0, time.milliseconds());
        assertTrue(client.isReady(healthyNode, time.milliseconds()));

        // The error is thrown if the producer waits for metadata before the next successful update
        failAuthentication(client, selector, time, failingNode);
        assertThrows(AuthenticationException.class, () -> metadata.awaitUpdate(0, time.timer(0)));

        // A successful update from the healthy broker clears the error, although the other broker is still failing
        failAuthentication(client, selector, time, failingNode);
        assertEquals(healthyNode.idString(), completeMetadataUpdate(client, selector, time, response));
        assertNotNull(client.authenticationException(failingNode));
        metadata.awaitUpdate(0, time.timer(0));

        // A failure after that update is recorded again
        failAuthentication(client, selector, time, failingNode);
        assertThrows(AuthenticationException.class, () -> metadata.awaitUpdate(0, time.timer(0)));
    }

    @Test
    public void testMetadataPartialUpdate() {
        long now = 10000;

        // Add a new topic and fetch its metadata in a partial update.
        final String topic1 = "topic-one";
        metadata.add(topic1, now);
        assertTrue(metadata.updateRequested());
        assertEquals(0, metadata.timeToNextUpdate(now));
        assertEquals(metadata.topics(), Collections.singleton(topic1));
        assertEquals(metadata.newTopics(), Collections.singleton(topic1));

        // Perform the partial update. Verify the topic is no longer considered "new".
        now += 1000;
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.singleton(topic1)), true, now);
        assertFalse(metadata.updateRequested());
        assertEquals(metadata.topics(), Collections.singleton(topic1));
        assertEquals(metadata.newTopics(), Collections.emptySet());

        // Add the topic again. It should not be considered "new".
        metadata.add(topic1, now);
        assertFalse(metadata.updateRequested());
        assertTrue(metadata.timeToNextUpdate(now) > 0);
        assertEquals(metadata.topics(), Collections.singleton(topic1));
        assertEquals(metadata.newTopics(), Collections.emptySet());

        // Add two new topics. However, we'll only apply a partial update for one of them.
        now += 1000;
        final String topic2 = "topic-two";
        metadata.add(topic2, now);

        now += 1000;
        final String topic3 = "topic-three";
        metadata.add(topic3, now);

        assertTrue(metadata.updateRequested());
        assertEquals(0, metadata.timeToNextUpdate(now));
        assertEquals(metadata.topics(), Set.of(topic1, topic2, topic3));
        assertEquals(metadata.newTopics(), Set.of(topic2, topic3));

        // Perform the partial update for a subset of the new topics.
        now += 1000;
        assertTrue(metadata.updateRequested());
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.singleton(topic2)), true, now);
        assertEquals(metadata.topics(), Set.of(topic1, topic2, topic3));
        assertEquals(metadata.newTopics(), Collections.singleton(topic3));
    }

    @Test
    public void testRequestUpdateForTopic() {
        long now = 10000;

        final String topic1 = "topic-1";
        final String topic2 = "topic-2";

        // Add the topics to the metadata.
        metadata.add(topic1, now);
        metadata.add(topic2, now);
        assertTrue(metadata.updateRequested());

        // Request an update for topic1. Since the topic is considered new, it should not trigger
        // the metadata to require a full update.
        metadata.requestUpdateForTopic(topic1);
        assertTrue(metadata.updateRequested());

        // Perform the partial update. Verify no additional (full) updates are requested.
        now += 1000;
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.singleton(topic1)), true, now);
        assertFalse(metadata.updateRequested());

        // Request an update for topic1 again. Such a request may occur when the leader
        // changes, which may affect many topics, and should therefore request a full update.
        metadata.requestUpdateForTopic(topic1);
        assertTrue(metadata.updateRequested());

        // Perform a partial update for the topic. This should not clear the full update.
        now += 1000;
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.singleton(topic1)), true, now);
        assertTrue(metadata.updateRequested());

        // Perform the full update. This should clear the update request.
        now += 1000;
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Set.of(topic1, topic2)), false, now);
        assertFalse(metadata.updateRequested());
    }

    @Test
    public void testRecheckOrRequestUpdate() {
        long now = 10000;
        String topic = "topic-1";

        // No metadata yet: an update is requested and a wait version is returned.
        ProducerMetadata.RecheckResult result = metadata.recheckOrRequestUpdate(topic, null, now);
        assertFalse(result.isUsable());
        assertNull(result.cluster());
        assertNull(result.partitionsCount());
        assertTrue(metadata.updateRequested());
        assertEquals(metadata.updateVersion(), result.version());

        // Once metadata arrives, the recheck returns the usable cluster and does not
        // request another update.
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Collections.singleton(topic)), false, now);
        assertFalse(metadata.updateRequested());
        result = metadata.recheckOrRequestUpdate(topic, null, now);
        assertTrue(result.isUsable());
        assertEquals(1, result.partitionsCount());
        assertEquals(1, result.cluster().partitionCountForTopic(topic));
        assertFalse(metadata.updateRequested());

        // A partition beyond the known count is not usable, so an update is requested.
        result = metadata.recheckOrRequestUpdate(topic, 1, now);
        assertFalse(result.isUsable());
        assertEquals(1, result.partitionsCount());
        assertTrue(metadata.updateRequested());
        assertEquals(metadata.updateVersion(), result.version());
    }

    @Test
    public void testRetainTopic() {
        final String unknownTopic = "unknown-topic";
        final String newTopic = "new-topic";
        final String activeTopic = "active-topic";

        // A topic that was never added isn't retained.
        assertFalse(metadata.retainTopic(unknownTopic, false, 0));

        // A "new" topic (added but not yet resolved by an update) is retained even past its
        // nominal expiry, since it hasn't had a chance to be fetched yet.
        metadata.add(newTopic, 0);
        assertTrue(metadata.newTopics().contains(newTopic));
        assertTrue(metadata.retainTopic(newTopic, false, METADATA_IDLE_MS * 10));

        // Once resolved (no longer "new"), a topic that hasn't reached its idle expiry is retained.
        metadata.add(activeTopic, 0);
        metadata.updateWithCurrentRequestVersion(responseWithTopics(Set.of(newTopic, activeTopic)), true, 0);
        assertFalse(metadata.newTopics().contains(activeTopic));
        assertTrue(metadata.retainTopic(activeTopic, false, METADATA_IDLE_MS - 1));

        // Past its idle expiry, the topic is evicted: retainTopic() returns false and actually
        // removes the topic, so a subsequent call also returns false.
        assertFalse(metadata.retainTopic(activeTopic, false, METADATA_IDLE_MS));
        assertFalse(metadata.containsTopic(activeTopic));
        assertFalse(metadata.retainTopic(activeTopic, false, METADATA_IDLE_MS));
    }

    private MetadataResponse responseWithCurrentTopics() {
        return responseWithTopics(metadata.topics());
    }

    private MetadataResponse responseWithTopics(Set<String> topics) {
        Map<String, Integer> partitionCounts = new HashMap<>();
        for (String topic : topics)
            partitionCounts.put(topic, 1);
        return RequestTestUtils.metadataUpdateWith(1, partitionCounts);
    }

    private NetworkClient networkClient(MockSelector selector, Time time) {
        return new NetworkClient(selector, metadata, "mock", Integer.MAX_VALUE,
                RECONNECT_BACKOFF_MS, RECONNECT_BACKOFF_MS, 64 * 1024, 64 * 1024, 1000, 10 * 1000, 127 * 1000,
                time, false, new ApiVersions(), new LogContext(),
                MetadataRecoveryStrategy.NONE, BootstrapConfiguration.DISABLED, false);
    }

    /**
     * Connect to the node and fail authentication, without reaching the time of the next metadata update.
     */
    private void failAuthentication(NetworkClient client, MockSelector selector, Time time, Node node) {
        time.sleep(2 * RECONNECT_BACKOFF_MS);
        assertFalse(client.ready(node, time.milliseconds()));
        selector.serverAuthenticationFailed(node.idString());
        client.poll(0, time.milliseconds());
        selector.clear();
        assertNotNull(client.authenticationException(node));
    }

    /**
     * Poll until the client sends a metadata request, then complete it with the given response.
     *
     * @return the id of the node that the request was sent to
     */
    private String completeMetadataUpdate(NetworkClient client, MockSelector selector, Time time,
                                          MetadataResponse response) throws InterruptedException {
        int updateVersion = metadata.updateVersion();
        time.sleep(2 * refreshBackoffMaxMs);
        TestUtils.waitForCondition(() -> {
            client.poll(0, time.milliseconds());
            return !selector.completedSends().isEmpty();
        }, "Client did not send a metadata request");

        String nodeId = selector.completedSends().get(0).destinationId();
        ByteBuffer request = selector.completedSendBuffers().get(0).buffer();
        request.getInt(); // skip size
        RequestHeader header = RequestHeader.parse(request.slice());
        assertEquals(ApiKeys.METADATA, header.apiKey());
        selector.clear();

        selector.completeReceive(new NetworkReceive(nodeId,
                RequestTestUtils.serializeResponseWithHeader(response, header.apiVersion(), header.correlationId())));
        client.poll(0, time.milliseconds());
        selector.clear();
        assertEquals(updateVersion + 1, metadata.updateVersion());
        return nodeId;
    }

    private void clearBackgroundError() {
        backgroundError.set(null);
    }

    private Thread asyncFetch(final String topic, final long maxWaitMs) {
        Thread thread = new Thread(() -> {
            try {
                while (metadata.fetch().partitionsForTopic(topic).isEmpty())
                    metadata.awaitUpdate(metadata.requestUpdate(false), Time.SYSTEM.timer(maxWaitMs));
            } catch (Exception e) {
                backgroundError.set(e);
            }
        });
        thread.start();
        return thread;
    }

}
