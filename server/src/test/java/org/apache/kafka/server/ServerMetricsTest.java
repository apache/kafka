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

import org.apache.kafka.common.metrics.MetricConfig;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.server.config.AbstractKafkaConfig;
import org.apache.kafka.server.metrics.MetricConfigs;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ServerMetricsTest {

    @Test
    public void testMetricsConfig() {
        List<Sensor.RecordingLevel> recordingLevels = List.of(Sensor.RecordingLevel.DEBUG, Sensor.RecordingLevel.INFO);
        List<String> illegalNames = List.of("IllegalName", "");
        Properties props = new Properties();
        props.put(KRaftConfigs.PROCESS_ROLES_CONFIG, "broker");
        props.put(KRaftConfigs.NODE_ID_CONFIG, "0");
        props.put(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, "CONTROLLER");

        for (Sensor.RecordingLevel recordingLevel : recordingLevels) {
            props.put(MetricConfigs.METRIC_RECORDING_LEVEL_CONFIG, recordingLevel.name);
            AbstractKafkaConfig config = new AbstractKafkaConfig(AbstractKafkaConfig.CONFIG_DEF, props, Map.of(), false) { };
            MetricConfig metricConfig = Server.buildMetricsConfig(config);
            assertEquals(recordingLevel, metricConfig.recordLevel());
        }

        for (String illegalName : illegalNames) {
            props.put(MetricConfigs.METRIC_RECORDING_LEVEL_CONFIG, illegalName);
            AbstractKafkaConfig config = new AbstractKafkaConfig(AbstractKafkaConfig.CONFIG_DEF, props, Map.of(), false) { };
            assertThrows(IllegalArgumentException.class, () -> Server.buildMetricsConfig(config));
        }
    }
}
