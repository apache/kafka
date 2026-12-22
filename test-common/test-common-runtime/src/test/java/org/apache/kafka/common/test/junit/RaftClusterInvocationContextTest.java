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

import org.apache.kafka.common.test.api.AfterClusterStop;
import org.apache.kafka.common.test.api.BeforeClusterStart;
import org.apache.kafka.common.test.api.ClusterConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

public class RaftClusterInvocationContextTest {

    static class BeforeClusterStartFails {
        final List<String> events = new ArrayList<>();

        @BeforeClusterStart
        Map<String, String> beforeClusterStart() {
            events.add("beforeClusterStart");
            throw new IllegalStateException("before cluster start");
        }

        @AfterClusterStop
        void afterClusterStop() {
            events.add("afterClusterStop");
        }
    }

    @Test
    void testAfterClusterStopRunsWhenBeforeClusterStartFails() throws Exception {
        BeforeClusterStartFails testInstance = new BeforeClusterStartFails();
        ExtensionContext context = mock(ExtensionContext.class);
        doReturn(BeforeClusterStartFails.class).when(context).getRequiredTestClass();
        doReturn(testInstance).when(context).getRequiredTestInstance();

        List<Extension> extensions = new RaftClusterInvocationContext("test", ClusterConfig.defaultBuilder().build(), false)
            .getAdditionalExtensions();

        // JUnit still runs the AfterEachCallback when the BeforeEachCallback fails
        assertThrows(IllegalStateException.class, () -> find(extensions, BeforeEachCallback.class).beforeEach(context));
        find(extensions, AfterEachCallback.class).afterEach(context);
        assertEquals(List.of("beforeClusterStart", "afterClusterStop"), testInstance.events);
    }

    private static <T> T find(List<Extension> extensions, Class<T> type) {
        return extensions.stream().filter(type::isInstance).map(type::cast).findFirst().orElseThrow();
    }
}
