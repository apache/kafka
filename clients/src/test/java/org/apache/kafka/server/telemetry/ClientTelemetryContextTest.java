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

package org.apache.kafka.server.telemetry;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ClientTelemetryContextTest {

    @Test
    public void testDefaultMethods() throws Exception {
        AuthorizableRequestContext requestContext = mock(AuthorizableRequestContext.class);
        when(requestContext.clientId()).thenReturn("client-id");
        when(requestContext.clientAddress()).thenReturn(InetAddress.getByAddress(new byte[] {10, 1, 2, 3}));

        // An implementation which predates the addition of the client information methods
        ClientTelemetryContext context = new ClientTelemetryContext() {
            @Override
            public int pushIntervalMs() {
                return 1000;
            }

            @Override
            public AuthorizableRequestContext authorizableRequestContext() {
                return requestContext;
            }
        };

        assertEquals("client-id", context.clientId());
        assertEquals(Uuid.ZERO_UUID, context.clientInstanceId());
        assertEquals("unknown", context.clientSoftwareName());
        assertEquals("unknown", context.clientSoftwareVersion());
        assertEquals(Optional.empty(), context.clientFrameworkName());
        assertEquals(Optional.empty(), context.clientFrameworkVersion());
        assertEquals(Optional.empty(), context.clientFrameworkId());
        assertEquals("10.1.2.3", context.clientSourceAddress());
        assertEquals(0, context.clientSourcePort());
        assertEquals(-1, context.nodeId());
    }
}
