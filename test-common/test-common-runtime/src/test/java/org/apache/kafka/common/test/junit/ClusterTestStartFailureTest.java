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

import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.DetectThreadLeak;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.config.ServerConfigs;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.platform.launcher.core.LauncherConfig;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;

@Tag("integration")
@Timeout(120)
public class ClusterTestStartFailureTest {

    @Test
    public void testClusterIsClosedWhenStartFails() {
        var testKitThreads = DetectThreadLeak.of(thread -> thread.getName().startsWith("kafka-cluster-test-kit-"));
        var launcherWithoutTestCatalogFilter = LauncherFactory.create(LauncherConfig.builder()
            .enablePostDiscoveryFilterAutoRegistration(false)
            .build());
        var listener = new SummaryGeneratingListener();

        launcherWithoutTestCatalogFilter.execute(request()
            .selectors(selectClass(StartFailure.class))
            .configurationParameter("junit.jupiter.conditions.deactivate", "org.junit.*DisabledCondition")
            .build(), listener);

        var failures = listener.getSummary().getFailures();
        assertFalse(failures.isEmpty(), "The cluster start should fail");
        failures.forEach(failure -> assertEquals(
            "java.lang.IllegalStateException: test authorizer exception", failure.getException().getMessage()));
        assertEquals(List.of(), testKitThreads.newThreads(), "The cluster is not closed");
    }

    @Disabled
    static class StartFailure {

        @ClusterTest(types = {Type.KRAFT}, serverProperties = {
            @ClusterConfigProperty(key = ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, value = "org.apache.kafka.common.test.KafkaClusterTestKitTest$BadAuthorizer"),
        })
        void test() {
        }
    }
}
