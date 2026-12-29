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

package org.apache.kafka.common.security.oauthbearer.internals.secured;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.utils.Time;

import org.jose4j.jwk.HttpsJwks;
import org.jose4j.jws.JsonWebSignature;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule.OAUTHBEARER_MECHANISM;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class RefreshingHttpsJwksVerificationKeyResolverTest {

    @Test
    public void testResolveKeyAfterFailedConfigure() {
        var httpsJwks = new HttpsJwks("https://www.example.com");
        httpsJwks.setSimpleHttpGet(location -> {
            throw new IOException("The JWKS endpoint is unreachable");
        });

        try (var resolver = new RefreshingHttpsJwksVerificationKeyResolver(
                new RefreshingHttpsJwks(Time.SYSTEM, httpsJwks, 5000, 50, 2000))) {
            assertThrows(KafkaException.class, () -> resolver.configure(Map.of(), OAUTHBEARER_MECHANISM, List.of()));
            assertThrows(IllegalStateException.class, () -> resolver.resolveKey(new JsonWebSignature(), List.of()));
        }
    }
}
