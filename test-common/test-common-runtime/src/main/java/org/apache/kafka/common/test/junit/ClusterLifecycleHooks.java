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

import org.junit.platform.commons.support.AnnotationSupport;
import org.junit.platform.commons.support.HierarchyTraversalMode;
import org.junit.platform.commons.support.ModifierSupport;
import org.junit.platform.commons.support.ReflectionSupport;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Invokes the {@link BeforeClusterStart} and {@link AfterClusterStop} methods of a test class.
 */
final class ClusterLifecycleHooks {

    private ClusterLifecycleHooks() {
    }

    /**
     * Invoke the {@link BeforeClusterStart} methods and return the server properties they return, merged.
     */
    @SuppressWarnings("unchecked")
    static Map<String, String> beforeClusterStart(Class<?> testClass, Object testInstance) {
        // Like @BeforeEach, the methods of a superclass run first
        List<Method> methods = findMethods(testClass, BeforeClusterStart.class, HierarchyTraversalMode.TOP_DOWN);
        // Validate all methods first, so that none of them starts a service if one is invalid
        for (Method method : methods) {
            Class<?> returnType = method.getReturnType();
            if (returnType != void.class && !Map.class.isAssignableFrom(returnType)) {
                throw new IllegalStateException("@BeforeClusterStart method " + method +
                    " must return void or Map<String, String>");
            }
        }
        Map<String, String> serverProperties = new HashMap<>();
        for (Method method : methods) {
            Object result = ReflectionSupport.invokeMethod(method, testInstance);
            if (result != null) {
                serverProperties.putAll((Map<String, String>) result);
            }
        }
        return serverProperties;
    }

    /**
     * Invoke every {@link AfterClusterStop} method, even if an earlier one fails, and rethrow the first failure.
     */
    static void afterClusterStop(Class<?> testClass, Object testInstance) throws Exception {
        Throwable firstError = null;
        // Like @AfterEach, the methods of a subclass run first
        for (Method method : findMethods(testClass, AfterClusterStop.class, HierarchyTraversalMode.BOTTOM_UP)) {
            try {
                ReflectionSupport.invokeMethod(method, testInstance);
            } catch (Throwable e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
        }
        if (firstError instanceof Exception e) {
            throw e;
        }
        if (firstError instanceof Error e) {
            throw e;
        }
    }

    private static List<Method> findMethods(Class<?> testClass, Class<? extends Annotation> annotation,
                                            HierarchyTraversalMode traversalMode) {
        List<Method> methods = AnnotationSupport.findAnnotatedMethods(testClass, annotation, traversalMode);
        for (Method method : methods) {
            if (ModifierSupport.isStatic(method)) {
                throw new IllegalStateException("@" + annotation.getSimpleName() + " method " + method +
                    " must not be static");
            }
            if (method.getParameterCount() != 0) {
                throw new IllegalStateException("@" + annotation.getSimpleName() + " method " + method +
                    " must not take any arguments");
            }
        }
        return methods;
    }
}
