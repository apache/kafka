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
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Arrays;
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
    static Map<String, String> beforeClusterStart(Class<?> testClass, Object testInstance) {
        List<Method> methods = findMethods(testClass, BeforeClusterStart.class, HierarchyTraversalMode.TOP_DOWN);
        // Validate the @AfterClusterStop methods too, so that no service is started if one of them is invalid
        findMethods(testClass, AfterClusterStop.class, HierarchyTraversalMode.BOTTOM_UP);
        Map<String, String> serverProperties = new HashMap<>();
        Map<String, Method> methodsByConfig = new HashMap<>();
        for (Method method : methods) {
            @SuppressWarnings("unchecked")
            Map<String, String> configs = (Map<String, String>) ReflectionSupport.invokeMethod(method, testInstance);
            if (configs == null) {
                throw new IllegalStateException("@BeforeClusterStart method " + method + " must not return null");
            }
            for (String config : configs.keySet()) {
                Method previous = methodsByConfig.put(config, method);
                if (previous != null && previous.getDeclaringClass() == method.getDeclaringClass()) {
                    throw new IllegalStateException("@BeforeClusterStart methods " + previous + " and " + method +
                        " both return " + config);
                }
            }
            serverProperties.putAll(configs);
        }
        return serverProperties;
    }

    /**
     * Invoke every {@link AfterClusterStop} method, even if an earlier one fails, and rethrow the first failure.
     */
    static void afterClusterStop(Class<?> testClass, Object testInstance) throws Exception {
        Throwable firstError = null;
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
        if (firstError != null) {
            throw new RuntimeException(firstError);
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
            Type returnType = method.getGenericReturnType();
            if (annotation == BeforeClusterStart.class) {
                if (!(returnType instanceof ParameterizedType type
                        && type.getRawType() == Map.class
                        && Arrays.equals(type.getActualTypeArguments(), new Type[] {String.class, String.class}))) {
                    throw new IllegalStateException("@BeforeClusterStart method " + method +
                        " must return Map<String, String>");
                }
            } else if (returnType != void.class) {
                throw new IllegalStateException("@AfterClusterStop method " + method + " must return void");
            }
        }
        return methods;
    }
}
