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
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.metadata.BrokerState;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

public class ClusterTestBeforeEachFailureTest {

    @Test
    void testClusterIsClosedWhenBeforeEachFails() {
        LauncherDiscoveryRequest request = LauncherDiscoveryRequestBuilder.request()
            .selectors(selectClass(FailingBeforeEachTest.class))
            .build();
        FailingBeforeEachTest.afterEachInvoked = false;
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        Launcher launcher = LauncherFactory.create();
        launcher.registerTestExecutionListeners(listener);
        launcher.execute(request);

        var summary = listener.getSummary();
        assertTrue(summary.getTestsFailedCount() > 0);
        assertTrue(summary.getFailures().stream()
            .allMatch(failure -> "Failing beforeEach hook".equals(failure.getException().getMessage())));
        assertTrue(FailingBeforeEachTest.afterEachInvoked);
        ClusterInstance clusterInstance = FailingBeforeEachTest.clusterInstance;
        assertNotNull(clusterInstance);
        assertTrue(clusterInstance.brokers().values().stream().allMatch(broker -> broker.isShutdown()));
    }

    public static class FailingBeforeEachTest {
        private static ClusterInstance clusterInstance;
        private static volatile boolean afterEachInvoked;

        FailingBeforeEachTest(ClusterInstance clusterInstance) {
            FailingBeforeEachTest.clusterInstance = clusterInstance;
        }

        @BeforeEach
        void beforeFails() {
            throw new RuntimeException("Failing beforeEach hook");
        }

        @AfterEach
        void after() {
            assertNotNull(clusterInstance);
            assertTrue(clusterInstance.brokers().values().stream()
                .allMatch(broker -> broker.brokerState() == BrokerState.RUNNING));
            afterEachInvoked = true;
        }

        @ClusterTest(types = {Type.KRAFT}, brokers = 1, controllers = 1)
        void test() {
            throw new AssertionError("The test should not run when beforeEach fails");
        }
    }
}
