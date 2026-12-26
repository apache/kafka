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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClusterLifecycleHooksTest {

    static class TwoConfigHooks {
        @BeforeClusterStart
        Map<String, String> configs() {
            return Map.of("a", "1");
        }

        @BeforeClusterStart
        Map<String, String> moreConfigs() {
            return Map.of("b", "2");
        }
    }

    @Test
    void testBeforeClusterStartMergesConfigs() {
        assertEquals(Map.of("a", "1", "b", "2"),
            ClusterLifecycleHooks.beforeClusterStart(TwoConfigHooks.class, new TwoConfigHooks()));
    }

    static class SuperConfigHooks {
        @BeforeClusterStart
        Map<String, String> superConfigs() {
            return Map.of("a", "super", "b", "super");
        }
    }

    static class SubConfigHooks extends SuperConfigHooks {
        @BeforeClusterStart
        Map<String, String> subConfigs() {
            return Map.of("b", "sub");
        }
    }

    @Test
    void testBeforeClusterStartRunsSuperclassFirst() {
        // The subclass method runs last, so its configs override the ones of the superclass
        assertEquals(Map.of("a", "super", "b", "sub"),
            ClusterLifecycleHooks.beforeClusterStart(SubConfigHooks.class, new SubConfigHooks()));
    }

    static class NullConfigHook {
        @BeforeClusterStart
        Map<String, String> configs() {
            return null;
        }
    }

    @Test
    void testRejectNullConfigs() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(NullConfigHook.class, new NullConfigHook()));
        assertTrue(e.getMessage().contains("configs()"), e.getMessage());
    }

    static class SuperFailingStop {
        final List<String> stopped = new ArrayList<>();

        @AfterClusterStop
        void stopSuper() {
            stopped.add("super");
            throw new IllegalArgumentException("super");
        }
    }

    static class SubFailingStop extends SuperFailingStop {
        @AfterClusterStop
        void stopSub() {
            stopped.add("sub");
            throw new IllegalStateException("sub");
        }
    }

    @Test
    void testAfterClusterStopRunsAllMethodsWhenOneFails() {
        SubFailingStop hooks = new SubFailingStop();
        Exception e = assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.afterClusterStop(SubFailingStop.class, hooks));
        // The subclass method runs first and fails, but the superclass method still runs
        assertEquals(List.of("sub", "super"), hooks.stopped);
        assertEquals("sub", e.getMessage());
        assertEquals(1, e.getSuppressed().length);
        assertInstanceOf(IllegalArgumentException.class, e.getSuppressed()[0]);
    }

    static class ThrowableStop {
        @AfterClusterStop
        void stop() throws Throwable {
            throw new Throwable("stop");
        }
    }

    @Test
    void testAfterClusterStopRethrowsThrowable() {
        RuntimeException e = assertThrows(RuntimeException.class,
            () -> ClusterLifecycleHooks.afterClusterStop(ThrowableStop.class, new ThrowableStop()));
        assertEquals("stop", e.getCause().getMessage());
    }

    static class StaticHook {
        @BeforeClusterStart
        static Map<String, String> start() {
            return Map.of();
        }

        @AfterClusterStop
        static void stop() {
        }
    }

    @Test
    void testRejectStaticMethod() {
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(StaticHook.class, new StaticHook()));
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.afterClusterStop(StaticHook.class, new StaticHook()));
    }

    static class HookWithArguments {
        @BeforeClusterStart
        Map<String, String> start(String ignored) {
            return Map.of();
        }

        @AfterClusterStop
        void stop(String ignored) {
        }
    }

    @Test
    void testRejectArguments() {
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(HookWithArguments.class, new HookWithArguments()));
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.afterClusterStop(HookWithArguments.class, new HookWithArguments()));
    }

    static class WrongReturnTypeHook {
        boolean started = false;

        @BeforeClusterStart
        Map<String, String> start() {
            started = true;
            return Map.of();
        }

        @BeforeClusterStart
        String configs() {
            return "";
        }
    }

    @Test
    void testRejectWrongReturnType() {
        WrongReturnTypeHook hook = new WrongReturnTypeHook();
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(WrongReturnTypeHook.class, hook));
        // No method runs if one of them is invalid
        assertFalse(hook.started);
    }

    static class InvalidAfterClusterStop {
        boolean started = false;

        @BeforeClusterStart
        Map<String, String> start() {
            started = true;
            return Map.of();
        }

        @AfterClusterStop
        static void stop() {
        }
    }

    @Test
    void testRejectInvalidAfterClusterStopBeforeAnyMethodRuns() {
        InvalidAfterClusterStop hook = new InvalidAfterClusterStop();
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(InvalidAfterClusterStop.class, hook));
        // The service is not started, since the invalid method could not stop it
        assertFalse(hook.started);
    }

    static class NonVoidAfterClusterStop {
        @AfterClusterStop
        String stop() {
            return "";
        }
    }

    @Test
    void testRejectNonVoidAfterClusterStop() {
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(NonVoidAfterClusterStop.class, new NonVoidAfterClusterStop()));
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.afterClusterStop(NonVoidAfterClusterStop.class, new NonVoidAfterClusterStop()));
    }

    static class NonStringConfig {
        boolean called = false;

        @BeforeClusterStart
        Map<String, Object> configs() {
            called = true;
            return Map.of("a", 1);
        }
    }

    @Test
    void testRejectNonStringMapReturnType() {
        NonStringConfig hook = new NonStringConfig();
        IllegalStateException e = assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(NonStringConfig.class, hook));
        assertTrue(e.getMessage().contains("configs()"), e.getMessage());
        // The return type is checked before the method runs
        assertFalse(hook.called);
    }

    static class SameConfigHooks {
        @BeforeClusterStart
        Map<String, String> configs() {
            return Map.of("a", "1");
        }

        @BeforeClusterStart
        Map<String, String> moreConfigs() {
            return Map.of("a", "2");
        }
    }

    @Test
    void testRejectSameConfigInSameClass() {
        assertThrows(IllegalStateException.class,
            () -> ClusterLifecycleHooks.beforeClusterStart(SameConfigHooks.class, new SameConfigHooks()));
    }
}
