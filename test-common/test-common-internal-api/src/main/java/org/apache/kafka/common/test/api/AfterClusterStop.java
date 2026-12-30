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
 * Marks a method that runs after the cluster of each cluster test invocation stops, after the {@code @AfterEach}
 * methods. It can stop a service started by a {@link BeforeClusterStart} method. The service must be stopped here,
 * and its threads must end before the method returns, or the thread leak check of the cluster test reports them.
 *
 * The method must not be static, takes no arguments and returns void. It is checked before any
 * {@link BeforeClusterStart} method runs. It also runs when the setup fails, for example when a
 * {@link BeforeClusterStart} method throws or the cluster fails to start, so it should handle a service that was never
 * started.
 *
 * The methods of a subclass run before the ones of a superclass. The order of the methods in the same class is not
 * guaranteed. The methods of the enclosing class of a {@code @Nested} test class are not called.
 *
 * @see BeforeClusterStart
 */
@Documented
@Target({METHOD})
@Retention(RUNTIME)
public @interface AfterClusterStop {
}
