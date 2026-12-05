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

package org.apache.kafka.common.security.oauthbearer;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.security.oauthbearer.internals.secured.AccessTokenBuilder;
import org.apache.kafka.common.security.oauthbearer.internals.secured.CloseableVerificationKeyResolver;
import org.apache.kafka.common.security.oauthbearer.internals.secured.VerificationKeyResolverFactory;
import org.apache.kafka.common.utils.LogCaptureAppender;

import org.apache.logging.log4j.Level;
import org.jose4j.jwk.PublicJsonWebKey;
import org.jose4j.jws.AlgorithmIdentifiers;
import org.jose4j.lang.InvalidAlgorithmException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.security.auth.login.AppConfigurationEntry;

import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_EXPECTED_ISSUER;
import static org.apache.kafka.common.config.internals.BrokerSecurityConfigs.ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG;
import static org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule.OAUTHBEARER_MECHANISM;
import static org.apache.kafka.test.TestUtils.tempFile;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class BrokerJwtValidatorTest extends JwtValidatorTest {

    private static final String ATTACKER_ISSUER = "https://evil.example/";

    private static final String EXPECTED_ISSUER = "https://legit.example/";

    private static final String ATTACKER_AUDIENCE = "https://evil.example/other-service";

    private static final String EXPECTED_AUDIENCE = "https://legit.example/other-service";

    @AfterEach
    public void tearDown() {
        System.clearProperty(ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG);
    }

    @Override
    protected JwtValidator createJwtValidator(AccessTokenBuilder builder) {
        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> builder.jwk().getKey();
        return createBrokerJwtValidator(resolver);
    }

    private static BrokerJwtValidator createBrokerJwtValidator(CloseableVerificationKeyResolver resolver) {
        return new BrokerJwtValidator() {
            @Override
            CloseableVerificationKeyResolver createCloseableVerificationKeyResolver(Map<String, ?> configs,
                                                                                   String saslMechanism,
                                                                                   List<AppConfigurationEntry> jaasConfigEntries) {
                return resolver;
            }
        };
    }

    @Test
    public void testCloseReleasesFactoryCreatedVerificationKeyResolver() throws Exception {
        String file = tempFile("{\"keys\":[]}").toURI().toString();
        System.setProperty(ALLOWED_SASL_OAUTHBEARER_URLS_CONFIG, file);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SaslConfigs.SASL_OAUTHBEARER_JWKS_ENDPOINT_URL, file,
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));

        BrokerJwtValidator validator = new BrokerJwtValidator();
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        CloseableVerificationKeyResolver shared = VerificationKeyResolverFactory.get(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());
        shared.close();

        // The validator still holds its reference, so the resolver stays cached.
        try (CloseableVerificationKeyResolver resolver = VerificationKeyResolverFactory.get(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries())) {
            assertSame(shared, resolver);
        }

        validator.close();

        // Closing the validator releases the last reference. The factory should return a new resolver.
        try (CloseableVerificationKeyResolver resolver = VerificationKeyResolverFactory.get(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries())) {
            assertNotSame(shared, resolver);
        }
    }

    @Test
    public void testCloseReleasesVerificationKeyResolverOnlyOnce() throws Exception {
        CloseableVerificationKeyResolver resolver = mock(CloseableVerificationKeyResolver.class);
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        validator.configure(getSaslConfigs(Map.of(
                        SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                        SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE))),
                OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        validator.close();
        validator.close();

        // Releasing the shared resolver twice would close it while other validators still use it.
        verify(resolver, times(1)).close();
    }

    @Test
    public void testCloseReleasesVerificationKeyResolverAfterConfigureFails() throws Exception {
        CloseableVerificationKeyResolver resolver = mock(CloseableVerificationKeyResolver.class);
        KafkaException error = new KafkaException("Could not refresh JWKS");
        doThrow(error).when(resolver).configure(any(), any(), any());
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));

        assertSame(error, assertThrows(KafkaException.class,
                () -> validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries())));

        // The caller closes the validator after configure() fails, which must release the resolver.
        validator.close();
        verify(resolver, times(1)).close();
    }

    @Test
    public void testRsaEncryptionAlgorithm() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        testEncryptionAlgorithm(jwk, AlgorithmIdentifiers.RSA_USING_SHA256);
    }

    @Test
    public void testEcdsaEncryptionAlgorithm() throws Exception {
        PublicJsonWebKey jwk = createEcJwk();
        testEncryptionAlgorithm(jwk, AlgorithmIdentifiers.ECDSA_USING_P256_CURVE_AND_SHA256);
    }

    @Test
    public void testInvalidEncryptionAlgorithm() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();

        assertThrowsWithMessage(InvalidAlgorithmException.class,
            () -> testEncryptionAlgorithm(jwk, "fake"),
            "fake is an unknown, unsupported or unavailable alg algorithm");
    }

    @Test
    public void testMissingSubShouldBeValid() throws Exception {
        String subClaimName = "client_id";
        String subject = "otherSub";
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder tokenBuilder = new AccessTokenBuilder()
            .jwk(jwk)
            .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
            .addCustomClaim(subClaimName, subject)
            .addCustomClaim("iss", EXPECTED_ISSUER)
            .audience(EXPECTED_AUDIENCE)
            .subjectClaimName(subClaimName)
            .subject(null);
        JwtValidator validator = createJwtValidator(tokenBuilder);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
            SaslConfigs.SASL_OAUTHBEARER_SUB_CLAIM_NAME, subClaimName,
            SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
            SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        // Validation should succeed (e.g. signature verification) even if sub claim is missing
        OAuthBearerToken token = validator.validate(tokenBuilder.build());

        assertEquals(subject, token.principalName());
    }

    @Test
    public void testRejectMissingIssuerClaimWhenExpectedIssuerSet() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .audience(EXPECTED_AUDIENCE);   // valid audience, but no iss claim is set
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        // With an expected issuer configured, jose4j requires the "iss" claim to be present; a token without it
        // must be rejected at validation time rather than silently accepted.
        JwtValidatorException e = assertThrows(JwtValidatorException.class,
                () -> validator.validate(accessToken));
        assertErrorMessageContains(e.getMessage(), EXPECTED_ISSUER);
    }

    @Test
    public void testConfigureFailsWhenExpectedIssuerUnset() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        assertThrowsWithMessage(ConfigException.class,
                () -> validator.configure(
                        getSaslConfigs(SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)),
                        OAUTHBEARER_MECHANISM, getJaasConfigEntries()),
                SASL_OAUTHBEARER_EXPECTED_ISSUER);
    }

    @Test
    public void testExpectedIssuerSet() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .addCustomClaim("iss", ATTACKER_ISSUER)
                .audience(EXPECTED_AUDIENCE);
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        JwtValidatorException e = assertThrows(JwtValidatorException.class,
                () -> validator.validate(accessToken));
        // jose4j reports the issuer mismatch; the message includes the offending issuer value
        assertErrorMessageContains(e.getMessage(), ATTACKER_ISSUER);
    }

    @Test
    public void testConfigureFailsWhenExpectedAudienceUnset() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        assertThrowsWithMessage(ConfigException.class,
                () -> validator.configure(
                        getSaslConfigs(SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER),
                        OAUTHBEARER_MECHANISM, getJaasConfigEntries()),
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE);
    }

    @Test
    public void testRejectWrongAudienceWhenExpectedAudienceSet() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .addCustomClaim("iss", EXPECTED_ISSUER)
                .audience(ATTACKER_AUDIENCE);
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE)));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        JwtValidatorException e = assertThrows(JwtValidatorException.class,
                () -> validator.validate(accessToken));
        // jose4j reports the audience mismatch; the message includes the offending audience value
        assertErrorMessageContains(e.getMessage(), ATTACKER_AUDIENCE);
    }

    @Test
    public void testAllowUnverifiedAudience() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .addCustomClaim("iss", EXPECTED_ISSUER)
                .audience(ATTACKER_AUDIENCE);   // an audience that matches no expected audience
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE, true));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        OAuthBearerToken token = validator.validate(accessToken);
        assertEquals(builder.subject(), token.principalName());
    }

    @Test
    public void testAllowUnverifiedIssuer() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .addCustomClaim("iss", ATTACKER_ISSUER)   // an issuer that matches no expected issuer
                .audience(EXPECTED_AUDIENCE);
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE),
                SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER, true));
        validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        OAuthBearerToken token = validator.validate(accessToken);
        assertEquals(builder.subject(), token.principalName());
    }

    @Test
    public void testAllowUnverifiedIssuerAndAudience() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder builder = new AccessTokenBuilder()
                .jwk(jwk)
                .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
                .addCustomClaim("iss", ATTACKER_ISSUER)   // neither the issuer nor the audience matches anything expected
                .audience(ATTACKER_AUDIENCE);
        String accessToken = builder.build();

        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        // Neither expected.issuer nor expected.audience is set; both opt-outs are enabled so configuration succeeds.
        Map<String, ?> saslConfigs = getSaslConfigs(Map.of(
                SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER, true,
                SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE, true));

        try (LogCaptureAppender appender = LogCaptureAppender.createAndRegister(BrokerJwtValidator.class)) {
            appender.setClassLogger(BrokerJwtValidator.class, Level.WARN);
            validator.configure(saslConfigs, OAUTHBEARER_MECHANISM, getJaasConfigEntries());

            // Each opt-out path must log a WARN naming the config that disabled the check, so the weakened
            // posture is visible in the broker logs.
            List<String> warnings = appender.getMessages(Level.WARN);
            assertTrue(warnings.stream().anyMatch(m -> m.contains(SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER)),
                    "Expected a WARN mentioning " + SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER + ", got " + warnings);
            assertTrue(warnings.stream().anyMatch(m -> m.contains(SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE)),
                    "Expected a WARN mentioning " + SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE + ", got " + warnings);
        }

        // With both opt-outs in effect, a token whose issuer and audience match nothing configured is still accepted.
        OAuthBearerToken token = validator.validate(accessToken);
        assertEquals(builder.subject(), token.principalName());
    }

    @Test
    public void testConfigureFailsWhenNeitherExpectedSet() throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        CloseableVerificationKeyResolver resolver = (jws, nestingContext) -> jwk.getKey();
        BrokerJwtValidator validator = createBrokerJwtValidator(resolver);
        // With neither expected value set and no opt-out, configuration must fail fast. The audience guard runs
        // first, so its message is the one that surfaces.
        assertThrowsWithMessage(ConfigException.class,
                () -> validator.configure(getSaslConfigs(), OAUTHBEARER_MECHANISM, getJaasConfigEntries()),
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE);
    }

    @Test
    public void testSpaceDelimitedStringScopesProcessedAccordingToRfc6749() throws Exception {
        OAuthBearerToken token = validateTokenWithScope("email profile phone address");

        assertEquals(Set.of("email", "profile", "phone", "address"), token.scope());
    }

    @Test
    public void testSpaceDelimitedStringScopesTrimmedAndCollapsed() throws Exception {
        OAuthBearerToken token = validateTokenWithScope("   email   profile   phone   ");

        assertEquals(Set.of("email", "profile", "phone"), token.scope());
    }

    @Test
    public void testSpaceDelimitedStringScopesProcessedWithConfiguredScopeClaimName() throws Exception {
        OAuthBearerToken token = validateTokenWithCustomScopeClaimName("scp", "email profile phone");

        assertEquals(Set.of("email", "profile", "phone"), token.scope());
    }

    @Test
    public void testDuplicateSpaceDelimitedStringScopesRejected() {
        JwtValidatorException exception = assertThrows(JwtValidatorException.class,
            () -> validateTokenWithScope("email profile email"));

        assertErrorMessageContains(exception.getMessage(), "scope value must not contain duplicates");
    }

    @Test
    public void testBlankSpaceDelimitedStringScopesProduceEmptySet() throws Exception {
        OAuthBearerToken token = validateTokenWithScope("   ");

        assertEquals(Set.of(), token.scope());
    }

    @Test
    public void testCollectionScopesStillProcessed() throws Exception {
        OAuthBearerToken token = validateTokenWithScope(List.of("email", "profile", "phone"));

        assertEquals(Set.of("email", "profile", "phone"), token.scope());
    }

    private void testEncryptionAlgorithm(PublicJsonWebKey jwk, String alg) throws Exception {
        AccessTokenBuilder builder = new AccessTokenBuilder().jwk(jwk).alg(alg)
                .addCustomClaim("iss", EXPECTED_ISSUER).audience(EXPECTED_AUDIENCE);
        JwtValidator validator = createJwtValidator(builder);
        validator.configure(getSaslConfigs(Map.of(
                        SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                        SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE))),
                OAUTHBEARER_MECHANISM, getJaasConfigEntries());
        String accessToken = builder.build();
        OAuthBearerToken token = validator.validate(accessToken);

        assertEquals(builder.subject(), token.principalName());
        assertEquals(builder.issuedAtSeconds() * 1000, token.startTimeMs());
        assertEquals(builder.expirationSeconds() * 1000, token.lifetimeMs());
        assertEquals(1, token.scope().size());
    }

    private OAuthBearerToken validateTokenWithScope(Object scope) throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder tokenBuilder = new AccessTokenBuilder()
            .jwk(jwk)
            .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
            .addCustomClaim("iss", EXPECTED_ISSUER)
            .audience(EXPECTED_AUDIENCE)
            .scope(scope);
        JwtValidator validator = createJwtValidator(tokenBuilder);
        validator.configure(getSaslConfigs(Map.of(
            SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
            SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE))),
            OAUTHBEARER_MECHANISM, getJaasConfigEntries());

        return validator.validate(tokenBuilder.build());
    }

    private OAuthBearerToken validateTokenWithCustomScopeClaimName(String scopeClaimName, String scope) throws Exception {
        PublicJsonWebKey jwk = createRsaJwk();
        AccessTokenBuilder tokenBuilder = new AccessTokenBuilder()
            .jwk(jwk)
            .alg(AlgorithmIdentifiers.RSA_USING_SHA256)
            .addCustomClaim("iss", EXPECTED_ISSUER)
            .audience(EXPECTED_AUDIENCE)
            .scope("engineering")
            .addCustomClaim(scopeClaimName, scope);
        JwtValidator validator = createJwtValidator(tokenBuilder);
        validator.configure(
            getSaslConfigs(Map.of(
                SaslConfigs.SASL_OAUTHBEARER_SCOPE_CLAIM_NAME, scopeClaimName,
                SASL_OAUTHBEARER_EXPECTED_ISSUER, EXPECTED_ISSUER,
                SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE, List.of(EXPECTED_AUDIENCE))),
            OAUTHBEARER_MECHANISM,
            getJaasConfigEntries()
        );

        return validator.validate(tokenBuilder.build());
    }

}
