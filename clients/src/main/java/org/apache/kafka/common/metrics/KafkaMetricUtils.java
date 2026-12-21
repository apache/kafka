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
package org.apache.kafka.common.metrics;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.metrics.stats.Rate;
import org.apache.kafka.common.metrics.stats.RateWindow;

@InterfaceAudience.Private
public final class KafkaMetricUtils {

    private KafkaMetricUtils() {
    }

    /**
     * Reads a rate window from an immutable snapshot, refreshing it under the recording and
     * measurement lock when samples may have changed or expired.
     *
     * @param metric the metric whose state is accessed
     * @param timeMs the measurement timestamp in milliseconds
     * @return the rate window in milliseconds
     * @throws IllegalArgumentException if the metric is not a rate
     */
    public static long rateWindowSize(KafkaMetric metric, long timeMs) {
        Measurable measurable = metric.measurable();
        if (!(measurable instanceof Rate))
            throw new IllegalArgumentException("Metric " + metric.metricName() + " is not a Rate metric, value " + measurable);

        Rate rate = (Rate) measurable;
        MetricConfig config = metric.config();
        long windowMs = RateWindow.tryWindowSize(rate, config, timeMs);
        // Retry under the lock if the configuration was replaced during the snapshot read.
        if (windowMs > 0 && config == metric.config())
            return windowMs;

        return metric.withLock(() -> {
            MetricConfig currentConfig = metric.config();
            long currentWindowMs = RateWindow.tryWindowSize(rate, currentConfig, timeMs);
            return currentWindowMs > 0 ? currentWindowMs : rate.windowSize(currentConfig, timeMs);
        });
    }
}
