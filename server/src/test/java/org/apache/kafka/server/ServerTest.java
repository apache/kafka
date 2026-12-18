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

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metrics.KafkaMetricsContext;
import org.apache.kafka.common.metrics.MetricsContext;
import org.apache.kafka.raft.KRaftConfigs;
import org.apache.kafka.raft.QuorumConfig;
import org.apache.kafka.server.config.AbstractKafkaConfig;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ServerTest {

    @Test
    public void testCreateKafkaMetricsContext() {
        int nodeId = 0;
        String clusterId = Uuid.randomUuid().toString();

        Properties props = new Properties();
        props.put(KRaftConfigs.PROCESS_ROLES_CONFIG, "broker");
        props.put(KRaftConfigs.NODE_ID_CONFIG, String.valueOf(nodeId));
        props.put(QuorumConfig.QUORUM_VOTERS_CONFIG, (nodeId + 1) + "@localhost:9093");
        props.put(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, "SSL");
        AbstractKafkaConfig config = new AbstractKafkaConfig(AbstractKafkaConfig.CONFIG_DEF, props, Map.of(), false) { };

        KafkaMetricsContext context = Server.createKafkaMetricsContext(config, clusterId);
        assertEquals(Map.of(
            MetricsContext.NAMESPACE, Server.METRICS_PREFIX,
            Server.CLUSTER_ID_LABEL, clusterId,
            Server.NODE_ID_LABEL, String.valueOf(nodeId)
        ), context.contextLabels());
    }
}
