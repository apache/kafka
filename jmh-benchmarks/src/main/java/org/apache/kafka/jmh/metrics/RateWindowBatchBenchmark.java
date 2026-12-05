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
package org.apache.kafka.jmh.metrics;

import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Quota;
import org.apache.kafka.common.metrics.QuotaViolationException;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Rate;
import org.apache.kafka.server.quota.QuotaUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * Measures a finite batch of quota checks on one sensor, with successful checks at the beginning and
 * quota violations at the end. {@code exceedPercent} selects the percentage of requests that violate
 * the quota: 0, 20, 50, or 100. Both implementations from {@link RateWindowBenchmark} receive the same
 * timestamps and recorded values, and the quota bound remains fixed throughout the batch.
 *
 * <p>A batch spans 100 simulated one-second windows at one request per millisecond:
 * {@code 100 * 1000 = 100000} requests. {@code sampleCount} independently controls the retained sample
 * history. Each benchmark invocation processes one request; JMH times all invocations in the batch
 * together using {@link Mode#SingleShotTime}. The reported milliseconds per operation cover the whole
 * batch. Divide the batch duration by {@link #REQUESTS_PER_BATCH} to obtain time per request.
 *
 * <p>{@link #setup()} creates and primes a fresh sensor before every warmup and measurement batch,
 * outside the timed section. {@link #recordAndCheckQuota1()} loads values from the prepared array.
 * {@link #recordAndCheckQuota(NextIndex)} reads a value prepared by an invocation-level fixture, which
 * also introduces JMH's per-invocation timing overhead. Large request values make the first request in
 * the final phase exceed quota immediately and keep subsequent requests above quota as samples expire.
 * {@link #tearDown()} verifies the request and violation
 * counts outside measurement. Warmup and measurement batch sizes must remain {@link #REQUESTS_PER_BATCH}.
 *
 * <p>For example:
 * <pre>
 * jmh-benchmarks/jmh.sh -p sampleCount=100 -p exceedPercent=0,20,50,100 RateWindowBatchBenchmark
 * </pre>
 */
@State(Scope.Thread)
@Fork(1)
@Warmup(iterations = 7, batchSize = RateWindowBatchBenchmark.REQUESTS_PER_BATCH)
@Measurement(iterations = 7, batchSize = RateWindowBatchBenchmark.REQUESTS_PER_BATCH)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class RateWindowBatchBenchmark {
    private static final int WINDOWS_PER_BATCH = 100;
    private static final int WINDOW_MS = 1000;
    public static final int REQUESTS_PER_BATCH = WINDOWS_PER_BATCH * WINDOW_MS;
    private static final double QUOTA_UNITS_PER_SECOND = 2000;
    private static final double WITHIN_QUOTA_VALUE = 1;

    @Param({"BEFORE","OPTIMIZED"})
    public RateWindowBenchmark.Implementation implementation;

    @Param({"2", "11", "100"})
    public int sampleCount;

    @Param({"0", "20", "50", "100"})
    public int exceedPercent;

    private final double[] requestValues = new double[REQUESTS_PER_BATCH];
    private Metrics metrics;
    private Sensor sensor;
    private long startTimeMs;
    private int requests;
    private int violations;

    /**
     * Fills all {@code sampleCount + 1} sample slots before each batch, then resets the request counters.
     * The successful phase records 1000 units per simulated second against a quota of 2000 units per
     * second. Each request in the final phase contains twice the quota budget for the sampled
     * denominator's upper bound, {@code (sampleCount + 1) * WINDOW_MS}, ensuring an immediate violation.
     * The reusable request array is filled here so choosing between the two values is outside timing.
     */
    @Setup(Level.Iteration)
    public void setup() {
        if (exceedPercent < 0 || exceedPercent > 100)
            throw new IllegalArgumentException("exceedPercent must be between 0 and 100");

        MetricConfig config = new MetricConfig().samples(sampleCount).timeWindow(WINDOW_MS, TimeUnit.MILLISECONDS)
            .quota(Quota.upperBound(QUOTA_UNITS_PER_SECOND));
        metrics = new Metrics(config);
        Rate rate = implementation.createRate();
        sensor = metrics.sensor("quota");
        sensor.add(metrics.metricName("rate", "rate-window-batch"), rate, config);
        for (int i = 0; i <= sampleCount; i++) {
            sensor.record(WITHIN_QUOTA_VALUE, (long) i * WINDOW_MS, false);
        }
        startTimeMs = (long) sampleCount * WINDOW_MS;
        rate.measure(config, startTimeMs);

        int firstExceededRequest = firstExceededRequest(exceedPercent);
        double exceededRequestValue = exceededRequestValue(sampleCount);
        Arrays.fill(requestValues, 0, firstExceededRequest, WITHIN_QUOTA_VALUE);
        Arrays.fill(requestValues, firstExceededRequest, REQUESTS_PER_BATCH, exceededRequestValue);
        requests = 0;
        violations = 0;
    }

    private static int firstExceededRequest(int exceedPercent) {
        return REQUESTS_PER_BATCH - REQUESTS_PER_BATCH * exceedPercent / 100;
    }

    private static double exceededRequestValue(int sampleCount) {
        return 2 * QUOTA_UNITS_PER_SECOND * (sampleCount + 1L) * WINDOW_MS / 1000.0;
    }

    /**
     * Prepares the next value before each benchmark invocation, using its own per-thread counter.
     * Configuration comes from JMH's benchmark parameters, avoiding a second benchmark state instance
     * as a fixture dependency. Primitive arguments such as an index cannot be injected into fixtures.
     */
    @State(Scope.Thread)
    public static class NextIndex {
        private int index;
        private int firstExceededRequest;
        private double exceededRequestValue;
        private double value;

        @Setup(Level.Iteration)
        public void setup(BenchmarkParams params) {
            firstExceededRequest = firstExceededRequest(Integer.parseInt(params.getParam("exceedPercent")));
            exceededRequestValue = exceededRequestValue(Integer.parseInt(params.getParam("sampleCount")));
            index = 0;
        }

        @Setup(Level.Invocation)
        public void prepare() {
            value = index++ < firstExceededRequest ? WITHIN_QUOTA_VALUE : exceededRequestValue;
        }

        public double next() {
            return value;
        }
    }

    @Benchmark
    public boolean recordAndCheckQuota(NextIndex nextIndex) {
        int index = requests++;
        long now = startTimeMs + index + 1;
        try {
            sensor.record(nextIndex.next(), now, true);
            return true;
        } catch (QuotaViolationException e) {
            violations++;
            return false;
        }
    }

    @Benchmark
    public boolean recordAndCheckQuota1() {
        int index = requests++;
        long now = startTimeMs + index + 1;
        try {
            sensor.record(requestValues[index], now, true);
            return true;
        } catch (QuotaViolationException e) {
            violations++;
            return false;
        }
    }

    @Benchmark
    public long recordAndCalculateThrottle() {
        int index = requests++;
        long now = startTimeMs + index + 1;
        try {
            sensor.record(requestValues[index], now, true);
            return 0;
        } catch (QuotaViolationException e) {
            violations++;
            return QuotaUtils.throttleTime(e, now);
        }
    }

    /**
     * Checks the actual outcomes outside the timed batch, including during warmup. Closing the metrics
     * registry and recreating it in the next setup prevents quota debt from leaking into the next batch.
     */
    @TearDown(Level.Iteration)
    public void tearDown() {
        try {
            if (requests != REQUESTS_PER_BATCH)
                throw new IllegalStateException("Expected " + REQUESTS_PER_BATCH + " requests, but processed " + requests);
            int expectedViolations = REQUESTS_PER_BATCH * exceedPercent / 100;
            if (violations != expectedViolations)
                throw new IllegalStateException("Expected " + expectedViolations + " quota violations, but observed " + violations);
        } finally {
            metrics.close();
        }
    }

    public static void main(String[] args) throws Exception {
        Options opt = new OptionsBuilder()
                .include(RateWindowBatchBenchmark.class.getSimpleName())
                .warmupIterations(7)
                .warmupTime(TimeValue.seconds(1))
                .measurementBatchSize(RateWindowBatchBenchmark.REQUESTS_PER_BATCH)
                .warmupBatchSize(RateWindowBatchBenchmark.REQUESTS_PER_BATCH)
                .measurementIterations(7)
                .measurementTime(TimeValue.seconds(1))
                .timeUnit(TimeUnit.MILLISECONDS)
                .forks(1)
                .build();
        try {
            new Runner(opt).run();
        } catch (RunnerException e) {
            e.printStackTrace();
        }
    }
}
