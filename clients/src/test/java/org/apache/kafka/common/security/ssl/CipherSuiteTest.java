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

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import javax.net.ssl.SSLContext;

import static java.util.function.Predicate.not;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CipherSuiteTest {

    @Test
    public void testAllCipherSuitesSupportedByJdkAreKnown() throws Exception {
        for (String protocol : List.of("TLS", "TLSv1.2", "TLSv1.3")) {
            SSLContext context = SSLContext.getInstance(protocol);
            context.init(null, null, null);
            List<String> unknown = Arrays.stream(context.getSupportedSSLParameters().getCipherSuites())
                .filter(not(CipherSuite::isKnown))
                .collect(Collectors.toList());
            assertEquals(List.of(), unknown,
                "Cipher suites supported by the JDK (" + protocol + ") but missing from the IANA list");
        }
    }

    @Test
    public void testRegisteredNamesAreKnown() {
        assertTrue(CipherSuite.isKnown("TLS_AES_128_GCM_SHA256"));
        assertTrue(CipherSuite.isKnown("TLS_AES_128_CCM_SHA256"));
        assertTrue(CipherSuite.isKnown("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"));
        assertTrue(CipherSuite.isKnown("TLS_DH_anon_WITH_AES_128_CBC_SHA"));
        assertTrue(CipherSuite.isKnown("TLS_EMPTY_RENEGOTIATION_INFO_SCSV"));
        assertTrue(CipherSuite.isKnown("TLS_FALLBACK_SCSV"));
    }

    @Test
    public void testLegacySslPrefixIsKnown() {
        assertTrue(CipherSuite.isKnown("SSL_RSA_WITH_3DES_EDE_CBC_SHA"));
        assertTrue(CipherSuite.isKnown("SSL_RSA_WITH_RC4_128_MD5"));
        assertTrue(CipherSuite.isKnown("SSL_DH_anon_EXPORT_WITH_DES40_CBC_SHA"));
    }

    @Test
    public void testInvalidNamesAreNotKnown() {
        assertFalse(CipherSuite.isKnown(null));
        assertFalse(CipherSuite.isKnown(""));
        // misspelled hash
        assertFalse(CipherSuite.isKnown("TLS_AES_128_GCM_SHA265"));
        // valid components, but not a registered combination
        assertFalse(CipherSuite.isKnown("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA384"));
        // names are case-sensitive
        assertFalse(CipherSuite.isKnown("tls_aes_128_gcm_sha256"));
        assertFalse(CipherSuite.isKnown("TLS_DH_ANON_WITH_AES_128_CBC_SHA"));
        // OpenSSL-style name
        assertFalse(CipherSuite.isKnown("ECDHE-RSA-AES128-GCM-SHA256"));
        // SSL_ prefix of an unregistered name
        assertFalse(CipherSuite.isKnown("SSL_AES_128_GCM_SHA265"));
    }
}
