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
package org.apache.kafka.clients.security;

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.authenticator.LoginManager;
import org.apache.kafka.common.test.api.TestKitDefaults;
import org.apache.kafka.security.JaasTestUtils;
import org.apache.kafka.security.minikdc.MiniKdc;
import org.apache.kafka.test.TestUtils;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

import static org.apache.kafka.security.JaasTestUtils.KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME;
import static org.apache.kafka.security.JaasTestUtils.KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME_2;
import static org.apache.kafka.security.JaasTestUtils.KAFKA_SERVER_PRINCIPAL_UNQUALIFIED_NAME;

public class GssapiKdc {

    private static final String MECHANISM = "GSSAPI";
    private static final Pattern UUID_PATTERN = Pattern.compile("\\p{XDigit}{8}(-\\p{XDigit}{4}){3}-\\p{XDigit}{12}");

    private MiniKdc kdc;
    private File clientKeytabFile;

    public Map<String, String> start() throws Exception {
        // Important if tests leak consumers, producers or brokers
        LoginManager.closeAll();
        File serverKeytabFile = TestUtils.tempFile();
        clientKeytabFile = TestUtils.tempFile();
        kdc = new MiniKdc(MiniKdc.createConfig(), TestUtils.tempDirectory());
        kdc.start();
        kdc.createPrincipal(
            serverKeytabFile,
            List.of(KAFKA_SERVER_PRINCIPAL_UNQUALIFIED_NAME + "/localhost")
        );
        kdc.createPrincipal(
            clientKeytabFile,
            List.of(KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME, KAFKA_CLIENT_PRINCIPAL_UNQUALIFIED_NAME_2)
        );
        // The cluster configures sasl.jaas.config only for PLAIN, so the GSSAPI login module, which needs
        // the keytab created above, is passed to the brokers as a server property
        String prefix = ListenerName.normalised(TestKitDefaults.DEFAULT_BROKER_LISTENER_NAME).saslMechanismConfigPrefix(MECHANISM);
        return Map.of(
            prefix + SaslConfigs.SASL_JAAS_CONFIG,
            JaasTestUtils.kafkaServerSection(
                JaasTestUtils.KAFKA_SERVER_CONTEXT_NAME,
                List.of(MECHANISM),
                Optional.of(serverKeytabFile)
            ).getModules().get(0).toString()
        );
    }

    /**
     * Returns the GSSAPI login module of the clients. The cluster configures sasl.jaas.config only for PLAIN, so a
     * client which uses GSSAPI has to set it to this value.
     */
    public String clientLoginModule() {
        if (clientKeytabFile == null)
            throw new IllegalStateException("The KDC has not been started");
        return JaasTestUtils.clientLoginModule(MECHANISM, Optional.of(clientKeytabFile));
    }

    public void stop() throws InterruptedException {
        if (kdc != null)
            kdc.stop();
        // Important if tests leak consumers, producers or brokers
        LoginManager.closeAll();
        // The cluster test fails if a thread started by the test is still alive, so wait for the threads of the KDC
        // to end.
        // TODO: remove this wait once KAFKA-21902 adds a grace period to the thread leak detection
        TestUtils.waitForCondition(() -> kdcThreads().isEmpty(),
            () -> "The threads of the KDC should end, but these are alive: " + kdcThreads());
    }

    private static List<String> kdcThreads() {
        // The cache manager is named after a random UUID. Its timer thread has the same name, and its other threads
        // are named "Statistics Thread-<name>-<n>" and "<cache>.data".
        return Thread.getAllStackTraces().keySet().stream()
            .map(Thread::getName)
            .filter(name -> UUID_PATTERN.matcher(name).matches()
                || name.startsWith("Statistics Thread-")
                || name.endsWith(".data"))
            .toList();
    }
}
