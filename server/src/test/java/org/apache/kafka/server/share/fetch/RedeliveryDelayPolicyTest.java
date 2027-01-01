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
package org.apache.kafka.server.share.fetch;

import org.apache.kafka.coordinator.group.ShareGroupReleaseBackoffMode;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfigProvider.ReleaseBackoff;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RedeliveryDelayPolicyTest {

    @Test
    public void testNoDelayWithoutReleaseBackoff() {
        // No delay applies when the release backoff is not enabled: the mode is off, or a wait would be 0.
        List<ReleaseBackoff> releaseBackoffs = List.of(
            new ReleaseBackoff(ShareGroupReleaseBackoffMode.OFF, 1000, 60000),
            new ReleaseBackoff(ShareGroupReleaseBackoffMode.FIXED, 0, 60000),
            new ReleaseBackoff(ShareGroupReleaseBackoffMode.EXPONENTIAL, 0, 60000),
            new ReleaseBackoff(ShareGroupReleaseBackoffMode.EXPONENTIAL, 1000, 0));
        for (ReleaseBackoff releaseBackoff : releaseBackoffs) {
            RedeliveryDelayPolicy delayPolicy = new RedeliveryDelayPolicy(releaseBackoff);
            assertFalse(delayPolicy.isEnabled());
            assertEquals(0, delayPolicy.delayMs(3));
        }
    }

    @Test
    public void testDelayWithFixedReleaseBackoff() {
        // In the fixed mode, every delay is the release backoff, without jitter, and the maximum is not used.
        RedeliveryDelayPolicy delayPolicy = new RedeliveryDelayPolicy(new ReleaseBackoff(ShareGroupReleaseBackoffMode.FIXED, 1500, 1000));
        assertTrue(delayPolicy.isEnabled());
        for (int deliveryCount = 1; deliveryCount <= 5; deliveryCount++) {
            assertEquals(1500, delayPolicy.delayMs(deliveryCount));
        }
    }

    @Test
    public void testDelayWithExponentialReleaseBackoff() {
        RedeliveryDelayPolicy delayPolicy = new RedeliveryDelayPolicy(new ReleaseBackoff(ShareGroupReleaseBackoffMode.EXPONENTIAL, 1000, 8000));
        assertTrue(delayPolicy.isEnabled());
        // The delay before jitter doubles with each delivery attempt, up to the maximum.
        long[] backoffMs = {1000, 2000, 4000, 8000, 8000, 8000};
        for (int i = 0; i < 100; i++) {
            for (int deliveryCount = 1; deliveryCount <= backoffMs.length; deliveryCount++) {
                assertDelayWithinJitter(backoffMs[deliveryCount - 1], 8000, delayPolicy.delayMs(deliveryCount));
            }
        }
    }

    @Test
    public void testDelayWithExponentialReleaseBackoffAtLeastMaximum() {
        // If the release backoff is at least the maximum, every delay is the maximum, without jitter.
        for (int releaseBackoffMs : List.of(5000, 2000)) {
            RedeliveryDelayPolicy delayPolicy = new RedeliveryDelayPolicy(new ReleaseBackoff(ShareGroupReleaseBackoffMode.EXPONENTIAL, releaseBackoffMs, 2000));
            for (int deliveryCount = 1; deliveryCount <= 5; deliveryCount++) {
                assertEquals(2000, delayPolicy.delayMs(deliveryCount));
            }
        }
    }

    private static void assertDelayWithinJitter(long backoffMs, long maxBackoffMs, long delayMs) {
        // The jitter factor is between 0.8 and 1.2, and the delay never exceeds the maximum. When the delay is
        // capped, ExponentialBackoff computes it as base * 2^log2(max / base), which can come out slightly below
        // the maximum, so the cast to long can give 1 ms less than the lower bound.
        assertTrue(delayMs >= (long) (backoffMs * 0.8) - 1 && delayMs <= Math.min((long) (backoffMs * 1.2), maxBackoffMs),
            "Delay " + delayMs + " ms is not within the jitter range of " + backoffMs + " ms");
    }
}
