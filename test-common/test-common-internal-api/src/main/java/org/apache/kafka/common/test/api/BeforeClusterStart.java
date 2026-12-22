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
package org.apache.kafka.common.test.api;

import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.METHOD;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

/**
 * Marks a method that runs before the cluster of each cluster test invocation starts. It can start a service that
 * the cluster depends on, such as a mock OAuth server.
 *
 * The method must not be static, takes no arguments and returns a {@code Map<String, String>}. The
 * methods, and the {@link AfterClusterStop} ones, are checked before any of them runs. It runs
 * on the test instance of the invocation, before the cluster is created, so it must not use the
 * {@code ClusterInstance}. The returned configs are added to the server properties of every node and are visible
 * through {@code ClusterInstance#config()}. They override the server properties given by the cluster config, but not
 * the per-server properties.
 *
 * The methods of a superclass run before the ones of a subclass, so a subclass can override a config returned by a
 * superclass. The order of the methods in the same class is not guaranteed, so two of them must not return the same
 * config. The methods of the enclosing class of a {@code @Nested} test class are not called.
 *
 * <pre>{@code
 * private ExternalService service; // a placeholder for a service the cluster depends on
 *
 * @BeforeClusterStart
 * Map<String, String> startService() {
 *     service = ExternalService.start();
 *     return Map.of("listener.name.external.oauthbearer.sasl.oauthbearer.jwks.endpoint.url", service.url());
 * }
 *
 * @AfterClusterStop
 * void stopService() throws Exception {
 *     // close() must return after the threads of the service have ended
 *     if (service != null) service.close();
 * }
 * }</pre>
 *
 * @see AfterClusterStop
 */
@Documented
@Target({METHOD})
@Retention(RUNTIME)
public @interface BeforeClusterStart {
}
