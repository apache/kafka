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
package org.apache.kafka.server.log.remote.storage;

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.metrics.JmxReporter;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.Sanitizer;
import org.apache.kafka.server.storage.log.RemoteFetchRequester;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RemoteFetchPrincipalMetricsTest {
    private static final long TTL_MS = 3_600_000L;
    private Metrics metrics;

    @BeforeEach
    public void setUp() {
        metrics = new Metrics();
    }

    @AfterEach
    public void tearDown() {
        metrics.close();
    }

    private RemoteFetchPrincipalMetrics create(boolean topic, boolean clientId, long ttlMs, int maxKeys) {
        return new RemoteFetchPrincipalMetrics(metrics, topic, clientId, ttlMs, maxKeys, new MockTime(), false);
    }

    private static Optional<RemoteFetchRequester> client(String user, String clientId) {
        return Optional.of(new RemoteFetchRequester(new KafkaPrincipal(KafkaPrincipal.USER_TYPE, user), clientId));
    }

    private Double total(String name, Map<String, String> tags) {
        KafkaMetric metric = metrics.metric(new MetricName(name, RemoteFetchPrincipalMetrics.GROUP, "", tags));
        return metric == null ? null : (Double) metric.metricValue();
    }

    private long metricCount() {
        return metrics.metrics().keySet().stream().filter(n -> n.group().equals(RemoteFetchPrincipalMetrics.GROUP)).count();
    }

    @Test
    public void testMetricsAreCreatedLazilyAndTaggedByUserOnlyByDefault() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 1000);
        assertEquals(0, metricCount());

        m.recordRequest("t1", client("alice", "c1"), 1000);
        m.recordBytes("t1", client("alice", "c1"), 100, 1000);
        m.recordBytes("t2", client("alice", "c2"), 50, 1000);
        m.recordBytes("t1", client("bob", "c1"), 7, 1000);

        Map<String, String> alice = Map.of("user", "alice");
        Map<String, String> bob = Map.of("user", "bob");
        assertEquals(150.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, alice));
        assertEquals(1.0, total(RemoteFetchPrincipalMetrics.REQUEST_TOTAL, alice));
        assertEquals(7.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, bob));
        assertEquals(0.0, total(RemoteFetchPrincipalMetrics.REQUEST_TOTAL, bob));
        assertEquals(2, m.trackedKeys());
        assertEquals(8, metricCount());
    }

    @Test
    public void testTopicTagIsOnlyPresentWhenEnabled() {
        RemoteFetchPrincipalMetrics m = create(true, false, TTL_MS, 1000);
        m.recordBytes("t1", client("alice", "c1"), 10, 1000);
        m.recordBytes("t2", client("alice", "c1"), 20, 1000);

        assertEquals(10.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "topic", "t1")));
        assertEquals(20.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "topic", "t2")));
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice")));
    }

    @Test
    public void testClientIdTagIsOnlyPresentWhenEnabled() {
        RemoteFetchPrincipalMetrics m = create(true, true, TTL_MS, 1000);
        m.recordBytes("t1", client("alice", "c1"), 10, 1000);
        m.recordBytes("t1", client("alice", "c2"), 20, 1000);

        assertEquals(10.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "topic", "t1", "client-id", "c1")));
        assertEquals(20.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "topic", "t1", "client-id", "c2")));
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "topic", "t1")));
    }

    @Test
    public void testFetchesWithoutUsableIdentityAreNotRecorded() {
        RemoteFetchPrincipalMetrics m = create(true, true, TTL_MS, 1000);
        m.recordBytes("t1", Optional.empty(), 10, 1000);
        m.recordBytes("t1", client(" ", "c1"), 10, 1000);
        m.recordBytes(null, client("alice", "c1"), 10, 1000);
        assertEquals(0, m.trackedKeys());
        assertEquals(0, metricCount());
    }

    @Test
    public void testBlankClientIdIsKeptAsEmptyTagAndAttributedToTheUser() {
        RemoteFetchPrincipalMetrics m = create(false, true, TTL_MS, 1000);
        m.recordBytes("t1", client("alice", ""), 10, 1000);
        m.recordBytes("t1", client("alice", " "), 20, 1000);
        m.recordBytes("t1", client("alice", null), 30, 1000);

        assertEquals(60.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice", "client-id", "")));
        assertEquals(1, m.trackedKeys());
    }

    @Test
    public void testOnlyTheUserIsSanitized() {
        RemoteFetchPrincipalMetrics m = create(true, true, TTL_MS, 1000);
        m.recordBytes("topic.a-1_b", client("CN=alice,O=x", "my client,id"), 10, 1000);

        Map<String, String> tags = Map.of("user", Sanitizer.sanitize("CN=alice,O=x"), "topic", "topic.a-1_b", "client-id", "my client,id");
        assertEquals(10.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, tags));
    }

    @Test
    public void testIdleKeyIsRemovedAfterTtlAndRestartsFromZero() {
        RemoteFetchPrincipalMetrics m = create(false, false, 1000, 1000);
        m.recordBytes("t1", client("a", "c"), 5, 0);
        m.recordBytes("t1", client("b", "c"), 7, 900);
        assertEquals(2, m.trackedKeys());

        // a has been idle for 1000 ms, b only for 100 ms
        m.expireIdleKeys(1000);
        m.recordBytes("t1", client("b", "c"), 1, 1000);
        assertEquals(1, m.trackedKeys());
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
        assertEquals(8.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "b")));

        m.recordBytes("t1", client("a", "c"), 2, 1100);
        assertEquals(2.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
    }

    @Test
    public void testActiveKeyIsNotRemoved() {
        RemoteFetchPrincipalMetrics m = create(false, false, 1000, 1000);
        for (long now = 0; now <= 5000; now += 500) {
            m.recordBytes("t1", client("a", "c"), 1, now);
        }
        assertEquals(11.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
    }

    @Test
    public void testDisableRemovesMetricsAndBlocksReinsertionByAReaderThatAlreadyStarted() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 1000);
        RemoteFetchPrincipalMetrics.Recorder inFlight = m.recordRequest("t1", client("alice", "c1"), 1000);
        assertEquals(1, m.trackedKeys());

        m.setEnabled(false);
        assertEquals(0, metricCount());
        assertEquals(0, m.trackedKeys());

        // a read that started before the disable finishes: its bytes must not bring a key back
        inFlight.recordBytes(100);
        assertEquals(0, metricCount());
        assertEquals(0, m.trackedKeys());

        // and no new key is admitted while disabled
        assertSame(RemoteFetchPrincipalMetrics.Recorder.NOOP, m.recordRequest("t1", client("bob", "c1"), 1000));
        assertEquals(0, metricCount());

        m.setEnabled(true);
        m.recordRequest("t1", client("bob", "c1"), 1000);
        assertEquals(1, m.trackedKeys());
    }

    @Test
    public void testReadRefusedAtCapacityNeverRecordsBytes() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 1);
        m.recordRequest("t1", client("alice", "c1"), 1000);
        RemoteFetchPrincipalMetrics.Recorder refused = m.recordRequest("t1", client("bob", "c1"), 1000);
        assertSame(RemoteFetchPrincipalMetrics.Recorder.NOOP, refused);

        // capacity frees up while the refused read is still running
        m.expireIdleKeys(1000 + TTL_MS);
        assertEquals(0, m.trackedKeys());
        refused.recordBytes(100);

        assertEquals(0, m.trackedKeys());
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "bob")));
    }

    @Test
    public void testBytesGoToTheKeyOfTheRequestEvenAfterItExpiredMidRead() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 1000);
        RemoteFetchPrincipalMetrics.Recorder recorder = m.recordRequest("t1", client("alice", "c1"), 1000);
        m.expireIdleKeys(1000 + TTL_MS);
        assertEquals(0, m.trackedKeys());

        // does not recreate the key, so it does not show bytes without the request that caused them
        recorder.recordBytes(100);
        assertEquals(0, m.trackedKeys());
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "alice")));
    }

    @Test
    public void testMBeanNameIsValidForTopicsAndClientIdsWithSpecialCharacters() throws Exception {
        String domain = "kafka.test." + System.nanoTime();
        MBeanServer server = ManagementFactory.getPlatformMBeanServer();
        try (Metrics jmxMetrics = new Metrics(new MetricConfig(), List.of(new JmxReporter()), Time.SYSTEM, new KafkaMetricsContext(domain))) {
            RemoteFetchPrincipalMetrics m = new RemoteFetchPrincipalMetrics(jmxMetrics, true, true, TTL_MS, 1000, new MockTime(), false);
            m.recordBytes("topic,=*?\"x", client("CN=alice,O=x", "client:,=\"*?id"), 10, 1000);
            m.recordBytes("topic,=*?\"x", client("CN=alice,O=x", ""), 5, 1000);

            Set<ObjectName> names = server.queryNames(new ObjectName(domain + ":type=" + RemoteFetchPrincipalMetrics.GROUP + ",*"), null);
            assertEquals(2, names.size());
            double bytes = 0;
            for (ObjectName name : names) {
                bytes += (Double) server.getAttribute(name, RemoteFetchPrincipalMetrics.BYTE_TOTAL);
            }
            assertEquals(15.0, bytes);
        }
    }

    @Test
    public void testDisablingWhileReadsAreBeingRecordedLeavesNoKeyBehind() throws Exception {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 100_000);
        int readers = 4;
        ExecutorService executor = Executors.newFixedThreadPool(readers + 1);
        try {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch running = new CountDownLatch(readers);
            for (int i = 0; i < readers; i++) {
                int id = i;
                executor.submit(() -> {
                    start.await();
                    running.countDown();
                    for (int n = 0; n < 20_000; n++) {
                        m.recordRequest("t1", client("user" + id + "-" + (n % 50), "c"), 1000).recordBytes(1);
                    }
                    return null;
                });
            }
            executor.submit(() -> {
                start.await();
                running.await();
                m.setEnabled(false);
                return null;
            });
            start.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));

            // whatever the interleaving, nothing may survive the disable
            assertEquals(0, m.trackedKeys());
            assertEquals(0, metricCount());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testClearRemovesAllMetrics() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 1000);
        m.recordBytes("t1", client("a", "c"), 1, 1000);
        m.clear();

        assertEquals(0, m.trackedKeys());
        assertEquals(0, metricCount());
        m.recordBytes("t1", client("a", "c"), 5, 2000);
        assertEquals(5.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
    }

    @Test
    public void testNewKeysAreNotRecordedAtCapacityButExistingKeysKeepCounting() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 2);
        m.recordBytes("t1", client("a", "c"), 1, 1000);
        m.recordBytes("t1", client("b", "c"), 1, 1000);
        m.recordBytes("t1", client("c", "c"), 1, 1000); // over the limit
        m.recordBytes("t1", client("a", "c"), 1, 1000);

        assertEquals(2, m.trackedKeys());
        assertEquals(2.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
        assertEquals(1.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "b")));
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "c")));
    }

    @Test
    public void testLoweringMaxKeysStopsAdmissionButNeverEvictsExistingKeys() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 3);
        m.recordBytes("t1", client("a", "c"), 1, 1000);
        m.recordBytes("t1", client("b", "c"), 1, 1000);

        m.updateMaxKeys(1);
        m.recordBytes("t1", client("c", "c"), 1, 1000);
        m.recordBytes("t1", client("a", "c"), 1, 1000);

        assertEquals(2, m.trackedKeys());
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "c")));
        assertEquals(2.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));

        m.updateMaxKeys(3);
        m.recordBytes("t1", client("c", "c"), 1, 1000);
        assertEquals(1.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "c")));
    }

    @Test
    public void testNewTtlAppliesToExistingKeysAtNextSweep() {
        RemoteFetchPrincipalMetrics m = create(false, false, TTL_MS, 10);
        m.recordBytes("t1", client("a", "c"), 1, 0);

        m.expireIdleKeys(1000);
        assertEquals(1, m.trackedKeys());

        m.updateTtlMs(1000);
        m.expireIdleKeys(1000);
        assertEquals(0, m.trackedKeys());
        assertEquals(0, metricCount());
    }

    @Test
    public void testCapacityIsFreedWhenIdleKeysExpire() {
        RemoteFetchPrincipalMetrics m = create(false, false, 1000, 1);
        m.recordBytes("t1", client("a", "c"), 1, 0);
        m.recordBytes("t1", client("b", "c"), 1, 500); // refused, a is not idle yet
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "b")));

        m.recordBytes("t1", client("b", "c"), 1, 1000); // a has expired
        assertNull(total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "a")));
        assertEquals(1.0, total(RemoteFetchPrincipalMetrics.BYTE_TOTAL, Map.of("user", "b")));
    }

    @Test
    public void testNoBackgroundSweepWhileDisabled() {
        try (RemoteFetchPrincipalMetrics m = new RemoteFetchPrincipalMetrics(metrics, false, false, false, TTL_MS, 10, Time.SYSTEM, 10, true)) {
            assertFalse(m.reaperRunning());
            m.setEnabled(true);
            assertTrue(m.reaperRunning());
            m.setEnabled(false);
            assertFalse(m.reaperRunning());
        }
    }

    @Test
    public void testIdleKeysAreRemovedWithoutFurtherReads() throws Exception {
        try (RemoteFetchPrincipalMetrics m = new RemoteFetchPrincipalMetrics(metrics, true, false, false, 100, 10, Time.SYSTEM, 10, true)) {
            m.recordBytes("t1", client("a", "c"), 1, Time.SYSTEM.milliseconds());
            assertEquals(1, m.trackedKeys());
            TestUtils.waitForCondition(() -> m.trackedKeys() == 0 && metricCount() == 0,
                "Idle key was not removed without new reads");
        }
    }
}
