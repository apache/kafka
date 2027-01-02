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

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.MetricNameTemplate;
import org.apache.kafka.common.metrics.Metrics;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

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
    public void testRemoveSensorRemovesItsMetrics() {
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                partitionSensor(ledger, "topic-a", 0);
                assertEquals(baseline + 3, metrics.metrics().size());

                ledger.removeSensor("topic-a-0.records-lag");

                assertEquals(baseline, metrics.metrics().size());
            }
        }
    }

    @Test
    public void testSensorMetricsAreNotTrackedByName() {
        // Metrics that belong to a sensor are removed along with it, so the ledger must not hold on to their names:
        // in a long-lived consumer whose assignment keeps changing, that would grow without bound until close().
        try (Metrics metrics = spy(new Metrics())) {
            int baseline = metrics.metrics().size();

            MetricsLedger ledger = new MetricsLedger(metrics);

            for (int topic = 0; topic < 100; topic++) {
                for (int partition = 0; partition < 10; partition++)
                    partitionSensor(ledger, "topic-" + topic, partition);

                for (int partition = 0; partition < 10; partition++)
                    ledger.removeSensor("topic-" + topic + "-" + partition + ".records-lag");
            }

            assertEquals(baseline, metrics.metrics().size());

            // Metrics.removeSensor() itself calls removeMetric(), so only look at what close() does.
            clearInvocations(metrics);
            ledger.close();

            // Nothing was registered outside a sensor, so close() has no individual metrics left to remove.
            verify(metrics, never()).removeMetric(any(MetricName.class));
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

            assertNull(metrics.getSensor("no-such-sensor"));
        }
    }

    @Test
    public void testCloseRemovesSensorsAndDirectlyAddedMetrics() {
        try (Metrics metrics = new Metrics()) {
            int baseline = metrics.metrics().size();

            try (MetricsLedger ledger = new MetricsLedger(metrics)) {
                partitionSensor(ledger, "topic-a", 0);
                partitionSensor(ledger, "topic-b", 0);
                ledger.addMetric(metrics.metricName("standalone", GROUP), (config, now) -> 1.0);
                assertEquals(baseline + 7, metrics.metrics().size());
            }

            assertEquals(baseline, metrics.metrics().size());
        }
    }

    @Test
    public void testDirectlyAddedMetricsAreTracked() {
        try (Metrics metrics = spy(new Metrics())) {
            MetricsLedger ledger = new MetricsLedger(metrics);
            MetricName kept = ledger.metricName("kept", GROUP, "removed on close");
            MetricName removed = ledger.metricName("removed", GROUP, "removed explicitly");
            ledger.addMetric(kept, (config, now) -> 1.0);
            ledger.addMetric(removed, (config, now) -> 2.0);

            ledger.removeMetric(removed);
            ledger.close();

            // Only the still-tracked metric is removed by close(); the explicitly removed one is forgotten.
            verify(metrics, times(1)).removeMetric(kept);
            verify(metrics, times(1)).removeMetric(removed);
        }
    }
}
