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
package org.apache.kafka.common.security.oauthbearer.internals;

import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;

import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginContext;
import javax.security.auth.login.LoginException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OAuthBearerRefreshingLoginTest {
    private static final String CONTEXT_NAME = "KafkaClient";

    @Test
    void testLoginPublishesTokenAndStartsRefreshScheduler() throws Exception {
        long startMs = System.currentTimeMillis();
        OAuthBearerToken token = mock(OAuthBearerToken.class);
        when(token.startTimeMs()).thenReturn(startMs);
        when(token.lifetimeMs()).thenReturn(startMs + Duration.ofHours(1).toMillis());
        when(token.principalName()).thenReturn("test-user");

        AuthenticateCallbackHandler handler = mock(AuthenticateCallbackHandler.class);
        doAnswer(invocation -> {
            for (Callback callback : invocation.<Callback[]>getArgument(0)) {
                if (callback instanceof OAuthBearerTokenCallback) {
                    ((OAuthBearerTokenCallback) callback).token(token);
                } else if (!(callback instanceof SaslExtensionsCallback)) {
                    throw new UnsupportedCallbackException(callback);
                }
            }
            return null;
        }).when(handler).handle(any(Callback[].class));

        // The next refresh is far in the future; the refresher still computes its schedule immediately.
        OAuthBearerRefreshingLogin login = new OAuthBearerRefreshingLogin();
        try {
            configure(login, handler);
            LoginContext context = login.login();

            assertSame(context.getSubject(), login.subject());
            assertEquals(Set.of(token), login.subject().getPrivateCredentials(OAuthBearerToken.class));
            assertEquals("kafka", login.serviceName());
            verify(token, timeout(Duration.ofSeconds(10).toMillis()).atLeastOnce()).startTimeMs();
        } finally {
            login.close();
        }
    }

    @Test
    void testLoginDoesNotPublishSubjectWhenTokenAcquisitionFails() throws Exception {
        AuthenticateCallbackHandler handler = mock(AuthenticateCallbackHandler.class);
        IOException callbackFailure = new IOException("test token unavailable");
        doThrow(callbackFailure).when(handler).handle(any(Callback[].class));

        OAuthBearerRefreshingLogin login = new OAuthBearerRefreshingLogin();
        try {
            configure(login, handler);

            LoginException failure = assertThrows(LoginException.class, login::login);
            assertSame(callbackFailure, failure.getCause());
            assertNull(login.subject());
        } finally {
            login.close();
        }
    }

    @Test
    void testLoginRequiresConfiguration() {
        OAuthBearerRefreshingLogin login = new OAuthBearerRefreshingLogin();
        assertThrows(LoginException.class, login::login);
        assertNull(login.subject());
        assertNull(login.serviceName());
        login.close();
    }

    private static void configure(OAuthBearerRefreshingLogin login, AuthenticateCallbackHandler handler) {
        Configuration configuration = new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                if (!CONTEXT_NAME.equals(name)) {
                    return null;
                }
                return new AppConfigurationEntry[] {new AppConfigurationEntry(
                    OAuthBearerLoginModule.class.getName(),
                    AppConfigurationEntry.LoginModuleControlFlag.REQUIRED,
                    Map.of()
                )};
            }
        };
        login.configure(Map.of(
            SaslConfigs.SASL_LOGIN_REFRESH_WINDOW_FACTOR, SaslConfigs.DEFAULT_LOGIN_REFRESH_WINDOW_FACTOR,
            SaslConfigs.SASL_LOGIN_REFRESH_WINDOW_JITTER, 0.0,
            SaslConfigs.SASL_LOGIN_REFRESH_MIN_PERIOD_SECONDS, SaslConfigs.DEFAULT_LOGIN_REFRESH_MIN_PERIOD_SECONDS,
            SaslConfigs.SASL_LOGIN_REFRESH_BUFFER_SECONDS, SaslConfigs.DEFAULT_LOGIN_REFRESH_BUFFER_SECONDS
        ), CONTEXT_NAME, configuration, handler);
    }
}
