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
package org.apache.kafka.common.security.ssl;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.InvalidConfigurationException;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;

import javax.net.ssl.SSLParameters;

public final class SslNamedGroupsUtils {
    // Resolve the Java 20 API reflectively so Kafka can still build and run on older JDKs.
    private static final Method SET_NAMED_GROUPS_METHOD = findSetNamedGroupsMethod();

    private SslNamedGroupsUtils() {
    }

    public static boolean supportsNamedGroups() {
        return SET_NAMED_GROUPS_METHOD != null;
    }

    public static void validate(List<?> namedGroups) {
        if (namedGroups != null && !namedGroups.isEmpty() && !supportsNamedGroups()) {
            throw unsupportedRuntime(namedGroups);
        }
    }

    public static void apply(SSLParameters sslParameters, String[] namedGroups) {
        if (namedGroups == null || namedGroups.length == 0) {
            return;
        }
        if (SET_NAMED_GROUPS_METHOD == null) {
            throw unsupportedRuntime(List.of(namedGroups));
        }
        try {
            SET_NAMED_GROUPS_METHOD.invoke(sslParameters, (Object) namedGroups);
        } catch (IllegalAccessException e) {
            throw new InvalidConfigurationException(
                    "Unable to configure " + SslConfigs.SSL_NAMED_GROUPS_CONFIG, e);
        } catch (InvocationTargetException e) {
            throw new InvalidConfigurationException(
                    "Invalid value for " + SslConfigs.SSL_NAMED_GROUPS_CONFIG, e.getCause());
        }
    }

    private static ConfigException unsupportedRuntime(List<?> namedGroups) {
        return new ConfigException(SslConfigs.SSL_NAMED_GROUPS_CONFIG, namedGroups,
                "Requires a JVM that supports SSLParameters.setNamedGroups()");
    }

    private static Method findSetNamedGroupsMethod() {
        try {
            return SSLParameters.class.getMethod("setNamedGroups", String[].class);
        } catch (NoSuchMethodException e) {
            return null;
        }
    }
}
