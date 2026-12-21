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
package org.apache.kafka.common.metrics.stats;

import org.apache.kafka.common.metrics.MetricConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class RateWindowTest {

    private final MetricConfig config = new MetricConfig().samples(2).timeWindow(1, SECONDS);
    private final Rate rate = new Rate();

    @ParameterizedTest
    @CsvSource({"1, 500", "2, 1500", "11, 10500", "100, 99500"})
    void testSnapshotReusedForForwardRecordings(int samples, long expectedWindowMs) {
        config.samples(samples);
        rate.record(config, 10, 0);
        rate.record(config, 20, 500);
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 500));
        assertEquals(expectedWindowMs, rate.windowSize(config, 500));
        SampledStat.WindowSnapshot snapshot = rate.stat.windowSnapshot();
        assertEquals(expectedWindowMs, RateWindow.tryWindowSize(rate, config, 500));

        rate.record(config, 1, 600);
        assertSame(snapshot, rate.stat.windowSnapshot(), "Forward recordings need no snapshot allocation");
        assertEquals(expectedWindowMs + 100, RateWindow.tryWindowSize(rate, config, 600));
    }

    @Test
    void testRotationInvalidatesSnapshotBeforeRecyclingSample() {
        rate.record(config, 10, 0);
        rate.record(config, 20, 999);
        rate.record(config, 5, 1000);
        rate.record(config, 1, 1999);
        rate.record(config, 1, 2000);
        assertEquals(2500, rate.windowSize(config, 2500));
        SampledStat.WindowSnapshot snapshot = rate.stat.windowSnapshot();

        rate.record(config, 1, 3000);
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 3000));
        assertEquals(0, snapshot.oldestStartTimeMs, "Recycling cannot change an already published snapshot");
        assertEquals(2000, rate.windowSize(config, 3000));
        assertEquals(2000, RateWindow.tryWindowSize(rate, config, 3000));
    }

    @Test
    void testExpiredSnapshotRequiresRefreshWithoutResettingSamples() {
        rate.record(config, 10, 0);
        assertEquals(1500, rate.windowSize(config, 1500));
        assertEquals(1999, RateWindow.tryWindowSize(rate, config, 1999));

        assertEquals(0, RateWindow.tryWindowSize(rate, config, 2000));
        assertEquals(10, rate.stat.samples.get(0).value, "Snapshot reads must not purge samples");
        assertEquals(1000, rate.windowSize(config, 2000));
        assertEquals(1500, RateWindow.tryWindowSize(rate, config, 2500));
    }

    @Test
    void testRefreshUsesLatestRecordedEvent() {
        rate.record(config, 10, 0);
        rate.windowSize(config, 0);
        rate.record(config, 20, 999);

        assertEquals(0, RateWindow.tryWindowSize(rate, config, 2000));
        assertEquals(2000, rate.windowSize(config, 2000));
        assertEquals(2998, RateWindow.tryWindowSize(rate, config, 2998));
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 2999));
        assertEquals(1000, rate.windowSize(config, 2999));
    }

    @Test
    void testEarlierRecordingInvalidatesSnapshot() {
        rate.record(config, 10, 2000);
        assertEquals(1500, rate.windowSize(config, 2500));
        rate.record(config, 20, 1000);

        assertEquals(0, RateWindow.tryWindowSize(rate, config, 3500));
        assertEquals(1000, rate.windowSize(config, 3500));
        assertEquals(1000, RateWindow.tryWindowSize(rate, config, 3500));
    }

    @Test
    void testSnapshotUsesCurrentConfiguration() {
        rate.record(config, 10, 0);
        assertEquals(1500, rate.windowSize(config, 500));

        config.samples(11);
        assertEquals(10500, RateWindow.tryWindowSize(rate, config, 500));
        config.timeWindow(2, SECONDS);
        assertEquals(20500, RateWindow.tryWindowSize(rate, config, 500));

        config.samples(1).timeWindow(250, MILLISECONDS);
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 500));
        assertEquals(1, rate.windowSize(config, 500));
        assertEquals(1, RateWindow.tryWindowSize(rate, config, 500));
    }

    @Test
    void testSnapshotWithExplicitWindow() {
        Rate rate = new Rate(MILLISECONDS, new WindowedSum(), 250);
        rate.record(config, 10, 0);
        assertEquals(250, rate.windowSize(config, 0));

        config.timeWindow(10, SECONDS);
        assertEquals(499, RateWindow.tryWindowSize(rate, config, 249));
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 500));
        assertEquals(250, rate.windowSize(config, 500));
        assertEquals(250, RateWindow.tryWindowSize(rate, config, 500));
    }

    @Test
    void testSnapshotForSimpleRate() {
        Rate rate = new SimpleRate();
        rate.record(config, 10, 0);
        assertEquals(1000, rate.windowSize(config, 0));
        assertEquals(1000, RateWindow.tryWindowSize(rate, config, 500));
        assertEquals(1500, RateWindow.tryWindowSize(rate, config, 1500));
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 2000));
        assertEquals(1000, rate.windowSize(config, 2000));
    }

    @Test
    void testSnapshotRequiresRefreshForEarlierReadTimestamp() {
        rate.record(config, 10, 2000);
        rate.windowSize(config, 2500);
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 1999));
    }

    @Test
    void testSnapshotRequiresRefreshForNegativeTimestampsAndOverflow() {
        rate.record(config, 10, -1000);
        rate.windowSize(config, -500);
        assertEquals(0, RateWindow.tryWindowSize(rate, config, -500));

        Rate overflowRate = new Rate();
        overflowRate.record(config, 10, Long.MAX_VALUE - 1000);
        overflowRate.windowSize(config, Long.MAX_VALUE);
        assertEquals(1000, RateWindow.tryWindowSize(overflowRate, config, Long.MAX_VALUE));
        assertEquals(0, RateWindow.tryWindowSize(overflowRate, config, Long.MIN_VALUE + 999));
    }

    @Test
    void testSnapshotDoesNotBypassCustomStat() {
        WindowedSum sum = new WindowedSum() {
            @Override
            public Sample oldest(long now) {
                super.oldest(now);
                return newSample(now - 123);
            }
        };
        Rate rate = new Rate(sum);
        rate.record(config, 10, 0);
        assertEquals(1123, rate.windowSize(config, 500));
        assertEquals(0, RateWindow.tryWindowSize(rate, config, 500));
    }
}
