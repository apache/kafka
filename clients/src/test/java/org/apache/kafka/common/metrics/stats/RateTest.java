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
import org.apache.kafka.common.metrics.internals.MetricsUtils;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RateTest {
    private static final double EPS = 0.000001;
    private Rate rate;
    private Time time;

    @BeforeEach
    public void setup() {
        rate = new Rate();
        time = new MockTime();
    }

    // Tests the scenario where the recording and measurement is done before the window for first sample finishes
    // with no prior samples retained.
    @ParameterizedTest
    @CsvSource({"1,1", "1,11", "11,1", "11,11"})
    public void testRateWithNoPriorAvailableSamples(int numSample, int sampleWindowSizeSec) {
        final MetricConfig config = new MetricConfig().samples(numSample).timeWindow(sampleWindowSizeSec, TimeUnit.SECONDS);
        final double sampleValue = 50.0;
        // record at beginning of the window
        rate.record(config, sampleValue, time.milliseconds());
        // forward time till almost the end of window
        final long measurementTime = TimeUnit.SECONDS.toMillis(sampleWindowSizeSec) - 1;
        time.sleep(measurementTime);
        // calculate rate at almost the end of window
        final double observedRate = rate.measure(config, time.milliseconds());
        assertFalse(Double.isNaN(observedRate));

        // In a scenario where sufficient number of samples is not available yet, the rate calculation algorithm assumes
        // presence of N-1 (where N = numSample) prior samples with sample values of 0. Hence, the window size for rate
        // calculation accounts for N-1 prior samples
        final int dummyPriorSamplesAssumedByAlgorithm = numSample - 1;
        final double windowSize = MetricsUtils.convert(measurementTime, TimeUnit.SECONDS) + (dummyPriorSamplesAssumedByAlgorithm * sampleWindowSizeSec);
        double expectedRatePerSec = sampleValue / windowSize;
        assertEquals(expectedRatePerSec, observedRate, EPS);
    }

    // Record an event every 100 ms on average, moving some 1 ms back or forth for fine-grained 
    // window control. The expected rate, hence, is 10-11 events/sec depending on the moment of 
    // measurement. Start assertions from the second window. This test covers the case where a
    // sample window partially overlaps with the monitored window.
    @Test
    public void testRateIsConsistentAfterTheFirstWindow() {
        MetricConfig config = new MetricConfig().timeWindow(1, SECONDS).samples(2);
        List<Integer> steps = Arrays.asList(0, 99, 100, 100, 100, 100, 100, 100, 100, 100, 100);

        // start the first window and record events at 0,99,199,...,999 ms 
        for (int stepMs : steps) {
            time.sleep(stepMs);
            rate.record(config, 1, time.milliseconds());
        }

        // making a gap of 100 ms between windows
        time.sleep(101);

        // start the second window and record events at 0,99,199,...,999 ms
        for (int stepMs : steps) {
            time.sleep(stepMs);
            rate.record(config, 1, time.milliseconds());
            double observedRate = rate.measure(config, time.milliseconds());
            assertTrue(10 <= observedRate && observedRate <= 11);
            // make sure measurements are repeatable with the same timestamp
            double measuredAgain = rate.measure(config, time.milliseconds());
            assertEquals(observedRate, measuredAgain);
        }
    }

    @Test
    public void testLargeBurstAndLaterSmallWrite() {
        MetricConfig config = new MetricConfig().samples(11).timeWindow(1, SECONDS);
        rate.record(config, 600, 0);
        assertEquals(60, rate.measure(config, 0));
        rate.record(config, 1, 1000);
        assertEquals(60.1, rate.measure(config, 1000), EPS);
        // After 11 seconds we lost 600 value on timeMs = 0
        assertEquals(0.1, rate.measure(config, 11000), EPS);
        rate.record(config, 1, 290000);
        assertEquals(0.1, rate.measure(config, 290000), EPS);
    }

    // In this test we check windowSize after call purgeObsoleteSamples
    // numSamples = 1, expectedWindowMs = 1
    // it's special case "window size is being calculated at the exact beginning of the window with no prior samples" expectedWindowMs = Math.max(0, 1);
    // other cases expectedWindowMs = numSamples * 1000 - 1000(1 second)
    @ParameterizedTest
    @CsvSource({"1, 1", "2, 1000", "11, 10000", "100, 99000"})
    public void testRateWithNoRecordedValues(int numSamples, long expectedWindowMs) {
        MetricConfig config = new MetricConfig().samples(numSamples).timeWindow(1, SECONDS);
        assertEquals(0, rate.measure(config, 0));
        assertEquals(expectedWindowMs, rate.windowSize(config, 0));
        assertEquals(0, rate.measure(config, 1000000));
        assertEquals(expectedWindowMs, rate.windowSize(config, 1000000));
    }

    @ParameterizedTest
    @CsvSource({"1, 500, 1000", "2, 1500, 1000", "11, 10500, 10000", "100, 99500, 99000"})
    public void testRateAfterSampleRotationAndExpiration(int numSamples, long expectedPaddedWindowMs,
                                                        long expectedRotatedWindowMs) {
        MetricConfig config = new MetricConfig().samples(numSamples).timeWindow(1, SECONDS);
        rate.record(config, 10, 0);
        rate.record(config, 20, 500);
        //  expectedPaddedWindowMs = numSamples * 1000 - 500
        assertEquals(expectedPaddedWindowMs, rate.windowSize(config, 500));
        /*
            rate = total / window in seconds
                 = (10 + 20) / 0.5
                 = 60 units/second
         */
        assertEquals(30000.0 / expectedPaddedWindowMs, rate.measure(config, 500), EPS);

        rate.record(config, 5, 1000);
        assertEquals(expectedRotatedWindowMs, rate.windowSize(config, 1000));
        assertEquals(35000.0 / expectedRotatedWindowMs, rate.measure(config, 1000), EPS);

        // The first sample overlaps the retention interval until its last event at 500 ms expires.
        long retentionMs = numSamples * 1000L;
        assertEquals(retentionMs, rate.windowSize(config, retentionMs));
        assertEquals(35000.0 / retentionMs, rate.measure(config, retentionMs), EPS);
        assertEquals(expectedPaddedWindowMs, rate.windowSize(config, retentionMs + 500));
        double expectedRate = 5000.0 / expectedPaddedWindowMs;
        // Now after rotation we lost value = 10 and value = 20
        assertEquals(expectedRate, rate.measure(config, retentionMs + 500), EPS);
        // double that after call purgeObsoleteSamples we have the same result. Means don't delete smt else
        assertEquals(expectedRate, rate.measure(config, retentionMs + 500), EPS);
        assertEquals(0, rate.measure(config, retentionMs + 1000));
    }

    @Test
    public void testRateWithExplicitWindow() {
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, SECONDS);
        Rate rate = new Rate(MILLISECONDS, new WindowedSum(), 250);
        rate.record(config, 100, 0);
        assertEquals(250, rate.windowSize(config, 0));
        /*
            rate = total / window in seconds
                 = 100 / 250
                 = 0.4 units/second
         */
        assertEquals(0.4, rate.measure(config, 0), EPS);

        rate.record(config, 200, 250);
        assertEquals(1.2, rate.measure(config, 250), EPS);
        assertEquals(300.0 / 499, rate.measure(config, 499), EPS);
        assertEquals(250, rate.windowSize(config, 500));
        /*
         rate = total / window in seconds
                 = 200(cause first write 100 expired)/ 250 (now = 500 - oldest(250))
                 = 0.8 units/second
         */
        assertEquals(0.8, rate.measure(config, 500), EPS);
        assertEquals(0, rate.measure(config, 750));
        rate.record(config, 50, 5000);
        assertEquals(0.2, rate.measure(config, 5000), EPS);
    }

    @Test
    public void testRateUsesUpdatedSampleConfiguration() {
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, SECONDS);
        rate.record(config, 10, 0);
        assertEquals(1500, rate.windowSize(config, 500));
        assertEquals(10.0 / 1.5, rate.measure(config, 500), EPS);

        config.samples(11);
        assertEquals(10500, rate.windowSize(config, 500));
        assertEquals(10.0 / 10.5, rate.measure(config, 500), EPS);
        config.timeWindow(2, SECONDS);
        assertEquals(20500, rate.windowSize(config, 500));
        assertEquals(10.0 / 20.5, rate.measure(config, 500), EPS);
        assertEquals(10.0 / 21.999, rate.measure(config, 21999), EPS);
        assertEquals(0, rate.measure(config, 22000));
        assertEquals(20000, rate.windowSize(config, 22000));
    }

    @Test
    public void testRateAfterNegativeAdjustment() {
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, SECONDS);
        rate.record(config, 10, 0);
        rate.record(config, -4, 500);
        rate.record(config, -2, 1000);
        assertEquals(4, rate.measure(config, 1000));
        assertEquals(2, rate.measure(config, 2000));
        assertEquals(1500, rate.windowSize(config, 2500));
        assertEquals(-2.0 / 1.5, rate.measure(config, 2500), EPS);
        assertEquals(0, rate.measure(config, 3000));
    }

    @Test
    public void testRateAfterEventCountRollover() {
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, SECONDS).eventWindow(1);
        rate.record(config, 10, 1000);
        rate.record(config, 20, 1100);
        rate.record(config, 30, 1200);
        assertEquals(50, rate.measure(config, 1200), EPS);

        rate.record(config, 40, 1300);
        assertEquals(1200, rate.windowSize(config, 1300));
        assertEquals(75, rate.measure(config, 1300), EPS);
        assertEquals(75, rate.measure(config, 1300), EPS);
    }
}
