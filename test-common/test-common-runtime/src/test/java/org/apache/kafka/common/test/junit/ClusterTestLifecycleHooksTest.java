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
package org.apache.kafka.common.test.junit;

import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.AfterClusterStop;
import org.apache.kafka.common.test.api.BeforeClusterStart;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.ClusterTestDefaults;
import org.apache.kafka.common.test.api.Type;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

@ClusterTestDefaults(types = {Type.KRAFT})
public class ClusterTestLifecycleHooksTest {
    private static final String CONFIG = "log.retention.ms";
    private static final String VALUE = "123456";

    private final List<String> events = new ArrayList<>();

    private final ClusterInstance cluster;

    ClusterTestLifecycleHooksTest(ClusterInstance cluster) {
        this.cluster = cluster;
    }

    @BeforeClusterStart
    Map<String, String> beforeClusterStart() {
        events.add("beforeClusterStart");
        return Map.of(CONFIG, VALUE);
    }

    @BeforeEach
    void beforeEach() {
        events.add("beforeEach");
    }

    @AfterEach
    void afterEach() {
        events.add("afterEach");
    }

    @AfterClusterStop
    void afterClusterStop() {
        // A failure here fails the test invocation
        assertEquals(List.of("beforeClusterStart", "beforeEach", "test", "afterEach"), events);
    }

    @ClusterTest(serverProperties = @ClusterConfigProperty(key = CONFIG, value = "1000"))
    void testConfigsFromBeforeClusterStart() {
        events.add("test");
        assertEquals(VALUE, cluster.config().serverProperties().get(CONFIG));
        cluster.brokers().values().forEach(broker -> assertEquals(VALUE, broker.config().originals().get(CONFIG)));
        cluster.controllers().values().forEach(controller -> assertEquals(VALUE, controller.config().originals().get(CONFIG)));
    }
}
