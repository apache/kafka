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
package org.apache.kafka.clients.consumer.internals.metrics;

import org.apache.kafka.common.MetricNameTemplate;
import org.apache.kafka.common.metrics.Metrics;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class MetricsLedgerTest {

    private static final String GROUP = "consumer-fetch-manager-metrics";
    private static final MetricNameTemplate LAG = new MetricNameTemplate("records-lag", GROUP, "lag", "topic", "partition");
    private static final MetricNameTemplate LAG_MAX = new MetricNameTemplate("records-lag-max", GROUP, "max lag", "topic", "partition");
    private static final MetricNameTemplate LAG_AVG = new MetricNameTemplate("records-lag-avg", GROUP, "avg lag", "topic", "partition");

    private static void partitionSensor(MetricsLedger ledger, String topic, int partition) {
        String name = topic + "-" + partition + ".records-lag";
        new SensorBuilder(ledger, name, () -> Map.of("topic", topic, "partition", String.valueOf(partition)))
            .withValue(LAG)
            .withMax(LAG_MAX)
            .withAvg(LAG_AVG)
            .build();
    }

    @Test
    public void testRemoveSensorForgetsItsMetricNames() {
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                partitionSensor(ledger, "topic-a", 0);
                // Sensor-owned names are not tracked by the ledger; the sensor owns them.
                assertEquals(0, ledger.trackedMetricNameCount());
                assertEquals(baseline + 3, metrics.metrics().size());

                ledger.removeSensor("topic-a-0.records-lag");

                // Both the registry and the ledger's own bookkeeping are cleaned up.
                assertEquals(0, ledger.trackedMetricNameCount());
                assertEquals(baseline, metrics.metrics().size());
            }
        }
    }

    @Test
    public void testRemovingManySensorsDoesNotAccumulateMetricNames() {
        // Simulates a long-lived consumer whose assignment keeps moving to new topics.
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                for (int topic = 0; topic < 100; topic++) {
                    for (int partition = 0; partition < 10; partition++)
                        partitionSensor(ledger, "topic-" + topic, partition);

                    for (int partition = 0; partition < 10; partition++)
                        ledger.removeSensor("topic-" + topic + "-" + partition + ".records-lag");
                }

                assertEquals(0, ledger.trackedMetricNameCount());
                assertEquals(baseline, metrics.metrics().size());
            }
        }
    }

    @Test
    public void testRemoveSensorLeavesOtherSensorsAlone() {
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                partitionSensor(ledger, "topic-a", 0);
                partitionSensor(ledger, "topic-a", 1);

                ledger.removeSensor("topic-a-0.records-lag");

                assertEquals(0, ledger.trackedMetricNameCount());
                assertEquals(baseline + 3, metrics.metrics().size());
            }

            // close() removes what is left.
            assertEquals(baseline, metrics.metrics().size());
        }
    }

    @Test
    public void testRemoveSensorThatDoesNotExist() {
        try (Metrics metrics = new Metrics(); MetricsLedger ledger = new MetricsLedger(metrics)) {
            ledger.removeSensor("no-such-sensor");

            assertEquals(0, ledger.trackedMetricNameCount());
            assertNull(metrics.getSensor("no-such-sensor"));
        }
    }

    @Test
    public void testCloseRemovesEverything() {
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                partitionSensor(ledger, "topic-a", 0);
                partitionSensor(ledger, "topic-b", 0);
                ledger.addMetric(metrics.metricName("standalone", GROUP), (config, now) -> 1.0);
                assertEquals(1, ledger.trackedMetricNameCount());
            }

            assertEquals(baseline, metrics.metrics().size());
        }
    }
}
