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
package org.apache.kafka.server.quota;

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Quota;
import org.apache.kafka.common.metrics.QuotaViolationException;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Rate;
import org.apache.kafka.common.metrics.stats.SimpleRate;
import org.apache.kafka.common.metrics.stats.Value;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class QuotaUtilsTest {

    private final Time time = new MockTime();
    private final int numSamples = 10;
    private final int maxThrottleTimeMs = 500;
    private final MetricName metricName = new MetricName("test-metric", "groupA", "testA", Map.of());

    @Test
    public void testThrottleTimeObservedRateEqualsQuota() {
        int numSamples = 10;
        double observedValue = 16.5;

        assertEquals(0, throttleTime(observedValue, observedValue, numSamples));

        // should be independent of window size
        assertEquals(0, throttleTime(observedValue, observedValue, numSamples + 1));
    }

    @Test
    public void testThrottleTimeObservedRateBelowQuota() {
        double observedValue = 16.5;
        double quota = 20.4;
        assertTrue(throttleTime(observedValue, quota, numSamples) < 0);

        // should be independent of window size
        assertTrue(throttleTime(observedValue, quota, numSamples + 1) < 0);
    }

    @Test
    public void testThrottleTimeObservedRateAboveQuota() {
        double quota = 50.0;
        double observedValue = 100.0;
        assertEquals(2000, throttleTime(observedValue, quota, 3));
    }

    @Test
    public void testBoundedThrottleTimeObservedRateEqualsQuota() {
        double observedValue = 18.2;
        assertEquals(0, boundedThrottleTime(observedValue, observedValue, numSamples, maxThrottleTimeMs));

        // should be independent of window size
        assertEquals(0, boundedThrottleTime(observedValue, observedValue, numSamples + 1, maxThrottleTimeMs));
    }

    @Test
    public void testBoundedThrottleTimeObservedRateBelowQuota() {
        double observedValue = 16.5;
        double quota = 22.4;

        assertTrue(boundedThrottleTime(observedValue, quota, numSamples, maxThrottleTimeMs) < 0);

        // should be independent of window size
        assertTrue(boundedThrottleTime(observedValue, quota, numSamples + 1, maxThrottleTimeMs) < 0);
    }

    @Test
    public void testBoundedThrottleTimeObservedRateAboveQuotaBelowLimit() {
        double quota = 50.0;
        double observedValue = 55.0;
        assertEquals(100, boundedThrottleTime(observedValue, quota, 2, maxThrottleTimeMs));
    }

    @Test
    public void testBoundedThrottleTimeObservedRateAboveQuotaAboveLimit() {
        double quota = 50.0;
        double observedValue = 100.0;
        assertEquals(maxThrottleTimeMs, boundedThrottleTime(observedValue, quota, numSamples, maxThrottleTimeMs));
    }

    @Test
    public void testThrottleTimeThrowsExceptionIfProvidedNonRateMetric() {
        KafkaMetric testMetric = new KafkaMetric(new Object(), metricName, new Value(), new MetricConfig(), time);

        assertThrows(IllegalArgumentException.class,
                () -> QuotaUtils.throttleTime(new QuotaViolationException(testMetric, 10.0, 20.0), time.milliseconds()));
    }

    @Test
    public void testBoundedThrottleTimeThrowsExceptionIfProvidedNonRateMetric() {
        KafkaMetric testMetric = new KafkaMetric(new Object(), metricName, new Value(), new MetricConfig(), time);

        assertThrows(IllegalArgumentException.class,
                () -> QuotaUtils.boundedThrottleTime(new QuotaViolationException(testMetric, 10.0, 20.0), maxThrottleTimeMs, time.milliseconds()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCustomRateWindowIsReadUnderMetricLock(boolean bounded) {
        Object lock = new Object();
        Rate rate = new Rate() {
            @Override
            public long windowSize(MetricConfig config, long now) {
                assertTrue(Thread.holdsLock(lock), "Throttle window must use the recording and measurement lock");
                return 2000;
            }
        };
        KafkaMetric metric = new KafkaMetric(lock, metricName, rate, new MetricConfig(), time);
        QuotaViolationException exception = new QuotaViolationException(metric, 100, 50);

        if (bounded) {
            assertEquals(maxThrottleTimeMs, QuotaUtils.boundedThrottleTime(exception, maxThrottleTimeMs, time.milliseconds()));
        } else {
            assertEquals(2000, QuotaUtils.throttleTime(exception, time.milliseconds()));
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testSnapshotReadsDoNotAcquireMetricLock(boolean simpleRate, boolean bounded) throws Exception {
        Object lock = new Object();
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, TimeUnit.SECONDS);
        Rate rate = simpleRate ? new SimpleRate() : new Rate();
        rate.record(config, 10, 0);
        long windowMs = rate.windowSize(config, 500);
        KafkaMetric metric = new KafkaMetric(lock, metricName, rate, config, time);
        QuotaViolationException exception = new QuotaViolationException(metric, 100, 50);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            // Every reader must finish while another thread owns the metric lock.
            synchronized (lock) {
                List<Future<Long>> readers = List.of(
                    executor.submit(() -> readThrottleTime(exception, bounded, 500)),
                    executor.submit(() -> readThrottleTime(exception, bounded, 500)),
                    executor.submit(() -> readThrottleTime(exception, bounded, 500))
                );
                long expected = bounded ? Math.min(windowMs, maxThrottleTimeMs) : windowMs;
                for (Future<Long> reader : readers) {
                    assertEquals(expected, reader.get(10, TimeUnit.SECONDS).longValue());
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testThrottleWindowRefreshesAfterExpirationAndConfigChange() {
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, TimeUnit.SECONDS);
        Rate rate = new Rate();
        rate.record(config, 10, 0);
        KafkaMetric metric = new KafkaMetric(new Object(), metricName, rate, config, time);
        QuotaViolationException exception = new QuotaViolationException(metric, 100, 50);

        assertEquals(1500, QuotaUtils.throttleTime(exception, 1500));
        assertEquals(1000, QuotaUtils.throttleTime(exception, 2000));
        assertEquals(1500, QuotaUtils.throttleTime(exception, 2500));

        metric.config(new MetricConfig().samples(11).timeWindow(2, TimeUnit.SECONDS));
        assertEquals(20500, QuotaUtils.throttleTime(exception, 2500));
        metric.config(new MetricConfig().samples(1).timeWindow(250, TimeUnit.MILLISECONDS));
        assertEquals(1, QuotaUtils.throttleTime(exception, 2500));
    }

    private long readThrottleTime(QuotaViolationException exception, boolean bounded, long now) {
        return bounded ? QuotaUtils.boundedThrottleTime(exception, maxThrottleTimeMs, now) : QuotaUtils.throttleTime(exception, now);
    }

    @Test
    public void testThrottleTimeWithConcurrentRecordingAndMeasurement() throws Exception {
        MockTime concurrentTime = new MockTime();
        MetricConfig config = new MetricConfig().samples(2).timeWindow(1, TimeUnit.MILLISECONDS);
        ExecutorService executor = Executors.newFixedThreadPool(3);
        CountDownLatch start = new CountDownLatch(1);
        try (Metrics metrics = new Metrics(config, concurrentTime)) {
            Sensor sensor = metrics.sensor("quota");
            sensor.add(metricName, new Rate());
            sensor.record(1, concurrentTime.milliseconds(), false);
            KafkaMetric metric = metrics.metric(metricName);
            QuotaViolationException exception = new QuotaViolationException(metric, 100, 50);
            int iterations = 10000;

            List<Future<?>> futures = List.of(
                executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < iterations; i++) {
                        concurrentTime.sleep(1);
                        sensor.record(1, concurrentTime.milliseconds(), false);
                    }
                    return null;
                }),
                executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < iterations; i++) {
                        assertTrue(Double.isFinite((double) metric.metricValue()));
                    }
                    return null;
                }),
                executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < iterations; i++) {
                        assertTrue(QuotaUtils.throttleTime(exception, concurrentTime.milliseconds()) > 0);
                        long bounded = QuotaUtils.boundedThrottleTime(exception, maxThrottleTimeMs, concurrentTime.milliseconds());
                        assertTrue(bounded > 0 && bounded <= maxThrottleTimeMs);
                    }
                    return null;
                })
            );
            start.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    // the `metric` passed into the returned QuotaViolationException will return windowSize = 'numSamples' - 1
    private QuotaViolationException quotaViolationException(double observedValue, double quota, int numSamples) {
        int sampleWindowSec = 1;
        MetricConfig metricConfig = new MetricConfig()
                .timeWindow(sampleWindowSec, TimeUnit.SECONDS)
                .samples(numSamples)
                .quota(new Quota(quota, true));
        KafkaMetric metric = new KafkaMetric(new Object(), metricName, new Rate(), metricConfig, time);
        return new QuotaViolationException(metric, observedValue, quota);
    }

    private long throttleTime(double observedValue, double quota, int numSamples) {
        QuotaViolationException e = quotaViolationException(observedValue, quota, numSamples);
        return QuotaUtils.throttleTime(e, time.milliseconds());
    }

    private long boundedThrottleTime(double observedValue, double quota, int numSamples, long maxThrottleTime) {
        QuotaViolationException e = quotaViolationException(observedValue, quota, numSamples);
        return QuotaUtils.boundedThrottleTime(e, maxThrottleTime, time.milliseconds());
    }
}
