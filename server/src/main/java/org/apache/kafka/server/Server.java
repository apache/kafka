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
package org.apache.kafka.server;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.config.AbstractKafkaConfig;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Helpers to create the metrics used by a Kafka server.
 */
public final class Server {

    public static final String METRICS_PREFIX = "kafka.server";
    public static final String CLUSTER_ID_LABEL = "kafka.cluster.id";
    public static final String NODE_ID_LABEL = "kafka.node.id";

    private Server() {
    }

    public static Metrics initializeMetrics(AbstractKafkaConfig config, Time time, String clusterId) {
        KafkaMetricsContext metricsContext = createKafkaMetricsContext(config, clusterId);
        return buildMetrics(config, time, metricsContext);
    }

    private static Metrics buildMetrics(AbstractKafkaConfig config, Time time, KafkaMetricsContext metricsContext) {
        MetricConfig metricConfig = buildMetricsConfig(config);
        return new Metrics(metricConfig, new ArrayList<>(), time, true, metricsContext);
    }

    public static MetricConfig buildMetricsConfig(AbstractKafkaConfig kafkaConfig) {
        return new MetricConfig()
            .samples(kafkaConfig.metricNumSamples())
            .recordLevel(Sensor.RecordingLevel.forName(kafkaConfig.metricRecordingLevel()))
            .timeWindow(kafkaConfig.metricSampleWindowMs(), TimeUnit.MILLISECONDS);
    }

    public static KafkaMetricsContext createKafkaMetricsContext(AbstractKafkaConfig config, String clusterId) {
        Map<String, Object> contextLabels = new HashMap<>();
        contextLabels.put(CLUSTER_ID_LABEL, clusterId);
        contextLabels.put(NODE_ID_LABEL, String.valueOf(config.nodeId()));
        contextLabels.putAll(config.originalsWithPrefix(CommonClientConfigs.METRICS_CONTEXT_PREFIX));
        return new KafkaMetricsContext(METRICS_PREFIX, contextLabels);
    }
}
