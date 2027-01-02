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
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.platform.launcher.core.LauncherConfig;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;

@Tag("integration")
@Timeout(120)
public class ClusterTestLifecycleHooksTest {
    private static final String CONFIG = "log.retention.ms";
    private static final String VALUE = "123456";

    private static final List<String> EVENTS = new CopyOnWriteArrayList<>();

    @Test
    public void testLifecycleHooksOrder() {
        EVENTS.clear();
        var launcherWithoutTestCatalogFilter = LauncherFactory.create(LauncherConfig.builder()
            .enablePostDiscoveryFilterAutoRegistration(false)
            .build());
        var listener = new SummaryGeneratingListener();

        launcherWithoutTestCatalogFilter.execute(request()
            .selectors(selectClass(LifecycleHooks.class))
            .configurationParameter("junit.jupiter.conditions.deactivate", "org.junit.*DisabledCondition")
            .build(), listener);

        var summary = listener.getSummary();
        assertEquals(List.of(), summary.getFailures().stream().map(failure -> failure.getException().toString()).toList());
        assertTrue(summary.getTestsSucceededCount() > 0, "The test should run");
        // Each invocation of the test, which may be repeated, records the whole sequence once.
        var sequence = List.of("beforeClusterStart", "beforeEach", "test", "afterEach", "afterClusterStop");
        assertEquals(summary.getTestsSucceededCount() * sequence.size(), EVENTS.size(), EVENTS.toString());
        for (int i = 0; i < EVENTS.size(); i += sequence.size()) {
            assertEquals(sequence, EVENTS.subList(i, i + sequence.size()));
        }
    }

    @Disabled
    @ClusterTestDefaults(types = {Type.KRAFT})
    static class LifecycleHooks {
        private final ClusterInstance cluster;

        LifecycleHooks(ClusterInstance cluster) {
            this.cluster = cluster;
            assertThrows(IllegalStateException.class, cluster::config);
        }

        @BeforeClusterStart
        Map<String, String> beforeClusterStart() {
            EVENTS.add("beforeClusterStart");
            // The config does not include the configs returned here until the cluster starts
            assertThrows(IllegalStateException.class, cluster::config);
            return Map.of(CONFIG, VALUE);
        }

        @BeforeEach
        void beforeEach() {
            EVENTS.add("beforeEach");
        }

        @AfterEach
        void afterEach() {
            EVENTS.add("afterEach");
        }

        @AfterClusterStop
        void afterClusterStop() {
            EVENTS.add(cluster.aliveBrokers().isEmpty() ? "afterClusterStop" : "afterClusterStop with alive brokers");
        }

        @ClusterTest(serverProperties = @ClusterConfigProperty(key = CONFIG, value = "1000"))
        void testConfigsFromBeforeClusterStart() {
            EVENTS.add("test");
            assertEquals(VALUE, cluster.config().serverProperties().get(CONFIG));
            cluster.brokers().values().forEach(broker -> assertEquals(VALUE, broker.config().originals().get(CONFIG)));
            cluster.controllers().values().forEach(controller -> assertEquals(VALUE, controller.config().originals().get(CONFIG)));
        }
    }
}
