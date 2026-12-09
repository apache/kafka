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
import org.apache.kafka.common.metrics.stats.WindowedSum;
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
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.util.concurrent.TimeUnit;

/**
 * Measures sampled rates directly and through quota checks, including throttle calculation on violations.
 * The three cases measure:
 * <ul>
 *     <li>{@link #recordAndMeasure()}: recording one unit and reading the resulting rate.</li>
 *     <li>{@link #recordAndCheckQuota()}: recording one unit through a sensor with a quota that is not exceeded.</li>
 *     <li>{@link #recordAndCalculateThrottle()}: recording one unit through a sensor whose quota is exceeded,
 *         catching the violation, and calculating the throttle duration.</li>
 * </ul>
 *
 */
@State(Scope.Thread)
@Fork(1)
@Warmup(iterations = 7, time = 1)
@Measurement(iterations = 7, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class RateWindowBenchmark {

    @Param({"11", "100","1000"})
    public int sampleCount;

    @Param({"1", "1000"})
    public int recordsPerMs;

    private Metrics metrics;
    private MetricConfig config;
    private Rate rate;
    private Sensor allowed;
    private Sensor exceeded;
    private long now;
    private int recordsThisMs;

    /**
     * Creates each thread's metrics and sensors once per trial, outside the timed benchmark methods.
     * The allowed sensor uses the same {@link Rate} instance as {@link #recordAndMeasure()}, with a
     * quota of {@code 1e12} units per second. The exceeded sensor has a separate rate and a quota of
     * {@code 0.01} units per second, ensuring that its measured usage triggers a violation.
     *
     * <p>Records one unit at simulated times {@code 0, 1000, ..., sampleCount * 1000} milliseconds.
     * These {@code sampleCount + 1} records fill every slot, including the overlapping sample, so sample
     * allocation and list growth happen before measurement. Quota checks are disabled during this
     * priming step. A final measurement expires obsolete samples and prepares the allowed rate for reads.
     * The simulated clock starts the benchmark at {@code sampleCount * 1000} milliseconds.
     */
    @Setup(Level.Trial)
    public void setup() {
        config = new MetricConfig().samples(sampleCount).timeWindow(1, TimeUnit.SECONDS)
            .quota(Quota.upperBound(1e12));
        MetricConfig limitedConfig = new MetricConfig().samples(sampleCount).timeWindow(1, TimeUnit.SECONDS)
            .quota(Quota.upperBound(0.01));
        metrics = new Metrics(config);
        rate = new Rate();
        allowed = metrics.sensor("allowed");
        allowed.add(metrics.metricName("rate", "allowed"), rate, config);
        exceeded = metrics.sensor("exceeded");
        Rate exceededRate = new Rate();
        exceeded.add(metrics.metricName("rate", "exceeded"), exceededRate, limitedConfig);
        for (int i = 0; i <= sampleCount; i++) {
            now = 1000L * i;
            allowed.record(1, now, false);
            exceeded.record(1, now, false);
        }
        rate.measure(config, now);
    }

    /**
     * Returns the simulated timestamp for one benchmark invocation, advancing it by one millisecond
     * on every {@code recordsPerMs}-th call. With {@code recordsPerMs = 1}, every call advances time;
     * with {@code recordsPerMs = 1000}, the first 999 calls keep the setup timestamp and the 1000th
     * advances it by one millisecond. No sleeping or wall-clock reading is involved.
     *
     * <p>A one-second sample duration is crossed every {@code 1000 * recordsPerMs} invocations,
     * allowing repeated operations within a sample as well as periodic expiration and recycling.
     *
     * @return the simulated timestamp in milliseconds
     */
    private long nextTime() {
        if (++recordsThisMs == recordsPerMs) {
            recordsThisMs = 0;
            now++;
        }
        return now;
    }

    @Benchmark
    public double recordAndMeasure() {
        long timestamp = nextTime();
        rate.record(config, 1, timestamp);
        return rate.measure(config, timestamp);
    }

    @Benchmark
    public void recordAndCheckQuota() {
        allowed.record(1, nextTime(), true);
    }

    @Benchmark
    public long recordAndCalculateThrottle() {
        long timestamp = nextTime();
        try {
            exceeded.record(1, timestamp, true);
            return 0;
        } catch (QuotaViolationException e) {
            return QuotaUtils.throttleTime(e, timestamp);
        }
    }

    @TearDown(Level.Trial)
    public void close() {
        metrics.close();
    }

    public static void main(String[] args) throws Exception {
        Options opt = new OptionsBuilder()
                .include(RateWindowBenchmark.class.getSimpleName())
                .warmupIterations(7)
                .warmupTime(TimeValue.seconds(1))
                .measurementIterations(7)
                .measurementTime(TimeValue.seconds(1))
                .timeUnit(TimeUnit.NANOSECONDS)
                .forks(1)
                .build();
        try {
            new Runner(opt).run();
        } catch (RunnerException e) {
            e.printStackTrace();
        }
    }
}
