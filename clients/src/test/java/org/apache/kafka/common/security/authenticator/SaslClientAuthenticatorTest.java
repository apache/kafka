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
package org.apache.kafka.common.security.authenticator;

import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerSaslClient;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerSaslClientCallbackHandler;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerSaslClientProvider;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.security.Provider;
import java.security.Security;
import java.util.Collections;
import java.util.Map;

import javax.security.auth.Subject;
import javax.security.auth.callback.CallbackHandler;
import javax.security.sasl.Sasl;
import javax.security.sasl.SaslClient;
import javax.security.sasl.SaslClientFactory;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

public class SaslClientAuthenticatorTest {
    private static final String OAUTHBEARER = OAuthBearerLoginModule.OAUTHBEARER_MECHANISM;
    private static final String DISABLED_MECHANISMS = "jdk.sasl.disabledMechanisms";
    private static final SaslClient CUSTOM_CLIENT = mock(SaslClient.class);

    @BeforeEach
    public void setUp() {
        OAuthBearerSaslClientProvider.initialize();
    }

    @AfterEach
    public void tearDown() {
        Security.removeProvider(CustomProvider.NAME);
        Security.removeProvider(OAuthBearerSaslClientProvider.NAME);
        OAuthBearerSaslClientProvider.initialize();
    }

    @Test
    public void testProviderFromThisClassLoader() {
        assertInstanceOf(OAuthBearerSaslClient.class, authenticator().createSaslClient());
    }

    @Test
    public void testProviderFromAnotherClassLoader() throws Exception {
        try (ClosableClassLoader loader = new ClosableClassLoader()) {
            registerProvider(loader);
            assertInstanceOf(OAuthBearerSaslClient.class, authenticator().createSaslClient());
        }
    }

    @Test
    public void testProviderFromClosedClassLoader() throws Exception {
        try (ClosableClassLoader loader = new ClosableClassLoader()) {
            registerProvider(loader);
            loader.close();
            assertInstanceOf(OAuthBearerSaslClient.class, authenticator().createSaslClient());
        }
    }

    @Test
    public void testNoProvider() {
        Security.removeProvider(OAuthBearerSaslClientProvider.NAME);
        assertThrows(SaslAuthenticationException.class, () -> authenticator().createSaslClient());
    }

    @Test
    public void testConfiguredProviderTakesPrecedence() throws Exception {
        try (ClosableClassLoader loader = new ClosableClassLoader()) {
            registerProvider(loader);
            Security.insertProviderAt(new CustomProvider(), 1);
            assertSame(CUSTOM_CLIENT, authenticator().createSaslClient());
        }
    }

    @Test
    public void testDisabledMechanism() throws Exception {
        // Sasl reads the property only once, when the class is initialized.
        Sasl.getSaslClientFactories();
        String previous = Security.getProperty(DISABLED_MECHANISMS);
        Security.setProperty(DISABLED_MECHANISMS, OAUTHBEARER);
        try (ClosableClassLoader loader = new ClosableClassLoader()) {
            registerProvider(loader);
            assertThrows(SaslAuthenticationException.class, () -> authenticator().createSaslClient());
        } finally {
            Security.setProperty(DISABLED_MECHANISMS, previous == null ? "" : previous);
        }
    }

    private static SaslClientAuthenticator authenticator() {
        return new SaslClientAuthenticator(Collections.emptyMap(), new OAuthBearerSaslClientCallbackHandler(),
                "node", null, new Subject(), "kafka", "host", OAUTHBEARER, null, null, new LogContext());
    }

    private static void registerProvider(ClassLoader loader) throws Exception {
        Security.removeProvider(OAuthBearerSaslClientProvider.NAME);
        loader.loadClass(OAuthBearerSaslClientProvider.class.getName()).getMethod("initialize").invoke(null);
    }

    public static class CustomProvider extends Provider {
        static final String NAME = "Custom OAUTHBEARER Provider";

        public CustomProvider() {
            super(NAME, "1.0", NAME);
            put("SaslClientFactory." + OAUTHBEARER, CustomFactory.class.getName());
        }
    }

    public static class CustomFactory implements SaslClientFactory {
        @Override
        public SaslClient createSaslClient(String[] mechanisms, String authorizationId, String protocol,
                String serverName, Map<String, ?> props, CallbackHandler cbh) {
            return CUSTOM_CLIENT;
        }

        @Override
        public String[] getMechanismNames(Map<String, ?> props) {
            return new String[] {OAUTHBEARER};
        }
    }

    /**
     * Rejects loadClass once closed, as the class loaders of Flink and Tomcat do.
     */
    private static class ClosableClassLoader extends URLClassLoader {
        private volatile boolean closed;

        ClosableClassLoader() {
            super(new URL[] {OAuthBearerSaslClientProvider.class.getProtectionDomain().getCodeSource().getLocation()},
                    ClassLoader.getPlatformClassLoader());
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (closed)
                throw new IllegalStateException("Trying to access closed classloader");
            return super.loadClass(name, resolve);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
