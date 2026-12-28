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
package org.apache.kafka.clients;

import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class BootstrapResolverTest {
    private static final long RESOLVE_TIMEOUT_MS = 5000;
    private static final long RETRY_BACKOFF_MS = 100;
    private static final BootstrapConfiguration CONFIGURATION = BootstrapConfiguration.enabled(
        List.of("127.0.0.1:9092"), ClientDnsLookup.USE_ALL_DNS_IPS, RESOLVE_TIMEOUT_MS, RETRY_BACKOFF_MS);

    private final MockTime time = new MockTime(0, 0, 0);
    private final ExecutorService executor = mock(ExecutorService.class);

    @BeforeEach
    public void setUp() throws InterruptedException {
        when(executor.awaitTermination(1, TimeUnit.SECONDS)).thenReturn(true);
    }

    @Test
    public void testInterruptCancelsPendingResolutionAndPreservesInterruptFlag() {
        CompletableFuture<List<InetSocketAddress>> pending = new CompletableFuture<>();
        try (BootstrapResolver resolver = newResolver(() -> pending)) {
            Thread.currentThread().interrupt();
            try {
                assertThrows(InterruptException.class, () -> resolver.poll(time.milliseconds()));
                assertTrue(pending.isCancelled());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFailedResolutionRetriesAfterBackoff(boolean completesExceptionally) {
        CompletableFuture<List<InetSocketAddress>> initial = completesExceptionally
            ? CompletableFuture.failedFuture(new UnknownHostException("bootstrap"))
            : CompletableFuture.completedFuture(List.of());
        CompletableFuture<List<InetSocketAddress>> retry = new CompletableFuture<>();
        List<CompletableFuture<List<InetSocketAddress>>> attempts = List.of(initial, retry);
        AtomicInteger submissions = new AtomicInteger();

        try (BootstrapResolver resolver = newResolver(() -> attempts.get(submissions.getAndIncrement()))) {
            assertTrue(resolver.poll(time.milliseconds()).isEmpty());
            time.setCurrentTimeMs(RETRY_BACKOFF_MS - 1);
            assertTrue(resolver.poll(time.milliseconds()).isEmpty());
            assertEquals(1, submissions.get());

            time.setCurrentTimeMs(RETRY_BACKOFF_MS);
            assertTrue(resolver.poll(time.milliseconds()).isEmpty());
            assertEquals(2, submissions.get());

            List<InetSocketAddress> addresses = List.of(new InetSocketAddress(InetAddress.getLoopbackAddress(), 9092));
            retry.complete(addresses);
            BootstrapResolver.Result result = resolver.poll(time.milliseconds()).orElseThrow();
            assertEquals(addresses, result.addresses);
            assertNull(result.exception);
            assertEquals(2, submissions.get());
        }
    }

    @Test
    public void testResolveTimeoutStartsAtFirstPoll() {
        CompletableFuture<List<InetSocketAddress>> pending = new CompletableFuture<>();
        try (BootstrapResolver resolver = newResolver(() -> pending)) {
            long firstPollMs = RESOLVE_TIMEOUT_MS + 1;
            time.setCurrentTimeMs(firstPollMs);
            assertTrue(resolver.poll(time.milliseconds()).isEmpty());

            time.setCurrentTimeMs(firstPollMs + RESOLVE_TIMEOUT_MS - 1);
            assertTrue(resolver.poll(time.milliseconds()).isEmpty());

            time.setCurrentTimeMs(firstPollMs + RESOLVE_TIMEOUT_MS);
            BootstrapResolver.Result result = resolver.poll(time.milliseconds()).orElseThrow();
            assertNotNull(result.exception);
            assertNull(result.addresses);
        }
    }

    private BootstrapResolver newResolver(Supplier<CompletableFuture<List<InetSocketAddress>>> submitResolution) {
        return new BootstrapResolver(CONFIGURATION, time, new LogContext().logger(BootstrapResolver.class),
            executor, submitResolution);
    }
}
