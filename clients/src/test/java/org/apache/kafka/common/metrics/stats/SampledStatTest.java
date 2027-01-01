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
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class SampledStatTest {

    private SampledStat stat;
    private Time time;

    @BeforeEach
    public void setup() {
        stat = new SampleCount();
        time = new MockTime();
    }

    @Test
    public void testSampleIsPurgedIfDoesntOverlap() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);

        // Monitored window: 2s. Complete a sample and wait 2.5s after.
        completeSample(config);
        time.sleep(2500);

        double numSamples = stat.measure(config, time.milliseconds());
        assertEquals(0, numSamples, "Sample should be purged if doesn't overlap the window");
    }

    @Test
    public void testSampleIsKeptIfOverlaps() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);

        // Monitored window: 2s. Complete a sample and wait 1.5s after.
        completeSample(config);
        time.sleep(1500);

        double numSamples = stat.measure(config, time.milliseconds());
        assertEquals(1, numSamples, "Sample should be kept if overlaps the window");
    }

    @Test
    public void testSampleIsKeptIfOverlapsAndExtra() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);

        // Monitored window: 2s. Create 2 samples with gaps in between and
        // take a measurement at 2.2s from the start.
        completeSample(config);
        time.sleep(100);
        completeSample(config);
        time.sleep(100);
        stat.record(config, 1, time.milliseconds());

        double numSamples = stat.measure(config, time.milliseconds());
        assertEquals(3, numSamples, "Sample should be kept if overlaps the window and is n+1");
    }

    @Test
    public void testOldestAfterSampleRecycling() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, 0);
        SampledStat.Sample first = stat.oldest(0);
        stat.record(config, 1, 1000);
        SampledStat.Sample second = stat.current(1000);
        assertSame(first, stat.oldest(1000));
        stat.record(config, 1, 2000);
        SampledStat.Sample third = stat.current(2000);
        assertSame(first, stat.oldest(2000));

        stat.record(config, 1, 3000);
        assertSame(second, stat.oldest(3000));
        stat.record(config, 1, 4000);
        assertSame(third, stat.oldest(4000));
    }

    @Test
    public void testOldestAfterSampleExpiration() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, 0);
        SampledStat.Sample first = stat.oldest(0);
        stat.record(config, 1, 1000);
        SampledStat.Sample second = stat.current(1000);
        stat.record(config, 1, 2000);

        assertEquals(2, stat.measure(config, 2000));
        assertSame(second, stat.oldest(2000));
        assertEquals(0, stat.measure(config, 4000));
        // All samples now have the same start time; retain the original list-order tie break.
        assertSame(first, stat.oldest(4000));
    }

    @Test
    public void testExpirationUsesLastRecordedEvent() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, 0);
        assertEquals(1, stat.measure(config, 0));
        stat.record(config, 1, 999);

        assertEquals(1, stat.measure(config, 2000));
        assertEquals(1, stat.measure(config, 2998));
        assertEquals(0, stat.measure(config, 2999));
    }

    @Test
    public void testExpirationAfterRecordingEarlierTimestamp() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, 10000);
        assertEquals(1, stat.measure(config, 10000));
        stat.record(config, 1, 9500);

        assertEquals(1, stat.measure(config, 11499));
        assertEquals(0, stat.measure(config, 11500));
    }

    @Test
    public void testExpirationAfterOldestLookupWithOutOfOrderEvents() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, 1000);
        SampledStat.Sample first = stat.oldest(1000);
        stat.record(config, 1, 1900);
        stat.record(config, 1, 2000);
        stat.record(config, 1, 1100);

        // The oldest sample starts first, but the other sample has the earliest last event.
        assertSame(first, stat.oldest(2000));
        assertEquals(2, stat.measure(config, 3099));
        assertEquals(1, stat.measure(config, 3100));
        assertEquals(1, stat.measure(config, 3899));
        assertEquals(0, stat.measure(config, 3900));
    }

    @ParameterizedTest
    @CsvSource({
        "4, 1000, 2, 1000",
        "2, 2000, 2, 1000",
        "2, 1000, 4, 1000",
        "2, 1000, 2, 2000"
    })
    public void testExpirationAfterConfigChange(int initialSamples, long initialWindowMs,
                                               int updatedSamples, long updatedWindowMs) {
        MetricConfig config = new MetricConfig().samples(initialSamples)
            .timeWindow(initialWindowMs, MILLISECONDS);
        stat.record(config, 1, 100);
        assertEquals(1, stat.measure(config, 100));

        config.samples(updatedSamples).timeWindow(updatedWindowMs, MILLISECONDS);
        long expirationTimeMs = 100 + updatedSamples * updatedWindowMs;
        assertEquals(1, stat.measure(config, expirationTimeMs - 1));
        assertEquals(0, stat.measure(config, expirationTimeMs));
    }

    @Test
    public void testExpirationNearTimestampOverflow() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        stat.record(config, 1, Long.MAX_VALUE - 1000);
        assertEquals(1, stat.measure(config, Long.MAX_VALUE));
        assertEquals(0, stat.measure(config, Long.MIN_VALUE + 999));
    }

    // Creates a sample with events at the start and at the end. Positions clock at the end.
    private void completeSample(MetricConfig config) {
        stat.record(config, 1, time.milliseconds());
        time.sleep(config.timeWindowMs() - 1);
        stat.record(config, 1, time.milliseconds());
        time.sleep(1);
    }

    // measure() of this impl returns the number of samples
    static class SampleCount extends SampledStat {

        SampleCount() {
            super(0);
        }

        @Override
        protected void update(Sample sample, MetricConfig config, double value, long timeMs) {
            sample.value = 1;
        }

        @Override
        public double combine(List<Sample> samples, MetricConfig config, long now) {
            return samples.stream().mapToDouble(s -> s.value).sum();
        }
    }
}
