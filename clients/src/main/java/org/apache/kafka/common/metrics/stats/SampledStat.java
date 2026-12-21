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

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.metrics.MeasurableStat;
import org.apache.kafka.common.metrics.MetricConfig;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * A SampledStat records a single scalar value measured over one or more samples. Each sample is recorded over a
 * configurable window. The window can be defined by number of events or elapsed time (or both, if both are given the
 * window is complete when <i>either</i> the event count or elapsed time criterion is met).
 * <p>
 * All the samples are combined to produce the measurement. When a window is complete the oldest sample is cleared and
 * recycled to begin recording the next sample.
 * 
 * Subclasses of this class define different statistics measured using this basic pattern.
 * <p>
 * Recording, measurement, and sample access require external synchronization. Unsynchronized
 * readers access only the immutable window snapshot, never the mutable samples or cache fields.
 */
@InterfaceAudience.Public
public abstract class SampledStat implements MeasurableStat {

    private final double initialValue;
    private int current = 0;
    private long timeWindowMs = -1;
    private Sample oldestSample;
    // A lower bound: recording can move a sample's last event forward without updating this value.
    private long oldestLastEventMs = Long.MIN_VALUE;
    private volatile WindowSnapshot windowSnapshot;
    protected List<Sample> samples;

    public SampledStat(double initialValue) {
        this.initialValue = initialValue;
        // keep one extra placeholder for "overlapping sample" (see purgeObsoleteSamples() logic)
        this.samples = new ArrayList<>(MetricConfig.DEFAULT_NUM_SAMPLES + 1);
    }

    @Override
    public void record(MetricConfig config, double value, long timeMs) {
        Sample sample = current(timeMs);
        if (sample.isComplete(timeMs, config))
            sample = advance(config, timeMs);
        if (timeMs < oldestLastEventMs) {
            windowSnapshot = null;
            oldestLastEventMs = timeMs;
        }
        update(sample, config, value, timeMs);
        sample.eventCount += 1;
        sample.lastEventMs = timeMs;
    }

    private Sample advance(MetricConfig config, long timeMs) {
        windowSnapshot = null;
        // keep one extra placeholder for "overlapping sample" (see purgeObsoleteSamples() logic)
        int maxSamples = config.samples() + 1;
        this.current = (this.current + 1) % maxSamples;
        oldestSample = null;
        Sample sample;
        if (this.current >= samples.size()) {
            sample = newSample(timeMs);
            this.samples.add(sample);
        } else {
            sample = current(timeMs);
            sample.reset(timeMs);
        }
        return sample;
    }

    protected Sample newSample(long timeMs) {
        return this.timeWindowMs > 0 ? new Sample(this.initialValue, timeMs, this.timeWindowMs) : new Sample(this.initialValue, timeMs);
    }

    @Override
    public double measure(MetricConfig config, long now) {
        purgeObsoleteSamples(config, now);
        return combine(this.samples, config, now);
    }

    public Sample current(long timeMs) {
        if (samples.isEmpty()) {
            windowSnapshot = null;
            Sample sample = newSample(timeMs);
            this.samples.add(sample);
            oldestSample = sample;
            oldestLastEventMs = sample.lastEventMs;
        }
        return this.samples.get(this.current);
    }

    public Sample oldest(long now) {
        if (samples.isEmpty()) {
            windowSnapshot = null;
            Sample sample = newSample(now);
            this.samples.add(sample);
            oldestSample = sample;
            oldestLastEventMs = sample.lastEventMs;
        }
        Sample oldest = oldestSample;
        if (oldest == null) {
            oldest = this.samples.get(0);
            long oldestEventMs = oldest.lastEventMs;
            for (int i = 1; i < this.samples.size(); i++) {
                Sample sample = this.samples.get(i);
                if (sample.startTimeMs < oldest.startTimeMs)
                    oldest = sample;
                oldestEventMs = Math.min(oldestEventMs, sample.lastEventMs);
            }
            oldestSample = oldest;
            oldestLastEventMs = oldestEventMs;
        }
        if (windowSnapshot == null)
            windowSnapshot = new WindowSnapshot(oldest.startTimeMs, oldestLastEventMs, timeWindowMs);
        return oldest;
    }

    WindowSnapshot windowSnapshot() {
        return windowSnapshot;
    }

    /**
     * Allow configuring the time window for this sampled stat.
     *
     * @param window the time window.
     * @param unit   the time unit for the window.
     */
    protected void withTimeWindow(long window, TimeUnit unit) {
        windowSnapshot = null;
        this.timeWindowMs = TimeUnit.MILLISECONDS.convert(window, unit);
    }

    @Override
    public String toString() {
        return "SampledStat(" +
            "initialValue=" + initialValue +
            ", current=" + current +
            ", samples=" + samples +
            ')';
    }

    protected abstract void update(Sample sample, MetricConfig config, double value, long timeMs);

    public abstract double combine(List<Sample> samples, MetricConfig config, long now);

    // purge any samples that lack observed events within the monitored window
    protected void purgeObsoleteSamples(MetricConfig config, long now) {
        long windowMs = this.timeWindowMs > 0 ? this.timeWindowMs : config.timeWindowMs();
        long expireAge = config.samples() * windowMs;
        // Use the current expiration interval so configuration changes take effect immediately.
        // Nonnegative, ordered timestamps make the subtraction safe even near Long.MAX_VALUE.
        if (oldestLastEventMs >= 0 && now >= oldestLastEventMs && now - oldestLastEventMs < expireAge)
            return;

        windowSnapshot = null;
        Sample oldest = null;
        long oldestEventMs = Long.MAX_VALUE;
        for (Sample sample : samples) {
            // samples overlapping the monitored window are kept,
            // even if they started before it
            if (now - sample.lastEventMs >= expireAge) {
                sample.reset(now);
            }
            if (oldest == null || sample.startTimeMs < oldest.startTimeMs)
                oldest = sample;
            oldestEventMs = Math.min(oldestEventMs, sample.lastEventMs);
        }
        oldestSample = oldest;
        oldestLastEventMs = oldestEventMs;
    }

    // Published under the metric lock. The last-event timestamp is a conservative lower bound,
    // allowing forward recordings to reuse the snapshot without allocating or publishing another one.
    static final class WindowSnapshot {
        final long oldestStartTimeMs;
        final long oldestLastEventMs;
        final long timeWindowMs;

        WindowSnapshot(long oldestStartTimeMs, long oldestLastEventMs, long timeWindowMs) {
            this.oldestStartTimeMs = oldestStartTimeMs;
            this.oldestLastEventMs = oldestLastEventMs;
            this.timeWindowMs = timeWindowMs;
        }
    }

    protected static class Sample {
        public double initialValue;
        public long eventCount;
        public long startTimeMs;
        public long lastEventMs;
        public double value;
        public long timeWindowMs;

        public Sample(double initialValue, long now) {
            this.initialValue = initialValue;
            this.eventCount = 0;
            this.startTimeMs = now;
            this.lastEventMs = now;
            this.value = initialValue;
            this.timeWindowMs = -1;
        }

        public Sample(double initialValue, long now, long timeWindowMs) {
            this.initialValue = initialValue;
            this.eventCount = 0;
            this.startTimeMs = now;
            this.lastEventMs = now;
            this.value = initialValue;
            this.timeWindowMs = timeWindowMs;
        }

        public void reset(long now) {
            this.eventCount = 0;
            this.startTimeMs = now;
            this.lastEventMs = now;
            this.value = initialValue;
        }

        public boolean isComplete(long timeMs, MetricConfig config) {
            long windowMs = timeWindowMs > 0 ? timeWindowMs : config.timeWindowMs();
            return timeMs - startTimeMs >= windowMs || eventCount >= config.eventWindow();
        }

        @Override
        public String toString() {
            return "Sample(" +
                "value=" + value +
                ", eventCount=" + eventCount +
                ", startTimeMs=" + startTimeMs +
                ", lastEventMs=" + lastEventMs +
                ", initialValue=" + initialValue +
                ", timeWindowMs=" + timeWindowMs +
                ')';
        }
    }

}
