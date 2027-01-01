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

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.security.oauthbearer.internals.OAuthBearerScopeClaimUtils;
import org.apache.kafka.common.security.oauthbearer.internals.secured.BasicOAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.internals.secured.ClaimValidationUtils;
import org.apache.kafka.common.security.oauthbearer.internals.secured.CloseableVerificationKeyResolver;
import org.apache.kafka.common.security.oauthbearer.internals.secured.ConfigurationUtils;
import org.apache.kafka.common.security.oauthbearer.internals.secured.SerializedJwt;
import org.apache.kafka.common.security.oauthbearer.internals.secured.VerificationKeyResolverFactory;
import org.apache.kafka.common.utils.Utils;

import org.jose4j.jwt.JwtClaims;
import org.jose4j.jwt.MalformedClaimException;
import org.jose4j.jwt.NumericDate;
import org.jose4j.jwt.ReservedClaimNames;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.jose4j.jwt.consumer.JwtConsumer;
import org.jose4j.jwt.consumer.JwtConsumerBuilder;
import org.jose4j.jwt.consumer.JwtContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.security.auth.login.AppConfigurationEntry;

import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_CLOCK_SKEW_SECONDS;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_EXPECTED_AUDIENCE;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_EXPECTED_ISSUER;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_SCOPE_CLAIM_NAME;
import static org.apache.kafka.common.config.SaslConfigs.SASL_OAUTHBEARER_SUB_CLAIM_NAME;
import static org.jose4j.jwa.AlgorithmConstraints.DISALLOW_NONE;

/**
 * {@code BrokerJwtValidator} is an implementation of {@link JwtValidator} that is used
 * by the broker to perform more extensive validation of the JWT access token that is received
 * from the client, but ultimately from posting the client credentials to the OAuth/OIDC provider's
 * token endpoint.
 *
 * The validation steps performed (primarily by the jose4j library) are:
 *
 * <ol>
 *     <li>
 *         Basic structural validation of the <code>b64token</code> value as defined in
 *         <a href="https://tools.ietf.org/html/rfc6750#section-2.1">RFC 6750 Section 2.1</a>
 *     </li>
 *     <li>
 *         Basic conversion of the token into an in-memory data structure
 *     </li>
 *     <li>
 *         Presence of <code>scope</code>, <code>exp</code>, <code>subject</code>, <code>iss</code>, and
 *         <code>iat</code> claims
 *     </li>
 *     <li>
 *         Signature matching validation against the <code>kid</code> and those provided by
 *         the OAuth/OIDC provider's JWKS
 *     </li>
 *     <li>
 *         Validation of the <code>aud</code> (audience) claim. The broker must be configured with
 *         {@code sasl.oauthbearer.expected.audience}; the token's <code>aud</code> claim is matched
 *         against those values. If no expected audience is configured, the audience cannot be
 *         verified, so configuration fails fast (the broker refuses to start) unless
 *         {@code sasl.oauthbearer.allow.unverified.audience} is set to {@code true}.
 *     </li>
 *     <li>
 *         Validation of the <code>iss</code> (issuer) claim. The broker must be configured with
 *         {@code sasl.oauthbearer.expected.issuer}; the token's <code>iss</code> claim is matched
 *         exactly against that value. If the expected issuer is not configured, the issuer cannot be
 *         verified, so configuration fails fast (the broker refuses to start) unless
 *         {@code sasl.oauthbearer.allow.unverified.issuer} is set to {@code true}.
 *     </li>
 * </ol>
 */
@InterfaceAudience.Public
public class BrokerJwtValidator implements JwtValidator {

    private static final Logger log = LoggerFactory.getLogger(BrokerJwtValidator.class);

    private CloseableVerificationKeyResolver verificationKeyResolver;

    private JwtConsumer jwtConsumer;

    private String scopeClaimName;

    private String subClaimName;

    /**
     * A public, no-args constructor is necessary for instantiation via configuration.
     */
    public BrokerJwtValidator() {
    }

    @Override
    public void configure(Map<String, ?> configs, String saslMechanism, List<AppConfigurationEntry> jaasConfigEntries) {
        ConfigurationUtils cu = new ConfigurationUtils(configs, saslMechanism);
        Set<String> expectedAudiences = Set.copyOf(cu.get(SASL_OAUTHBEARER_EXPECTED_AUDIENCE));
        Integer clockSkew = cu.validateInteger(SASL_OAUTHBEARER_CLOCK_SKEW_SECONDS, false);
        String expectedIssuer = cu.validateString(SASL_OAUTHBEARER_EXPECTED_ISSUER, false);
        String scopeClaimName = cu.validateString(SASL_OAUTHBEARER_SCOPE_CLAIM_NAME);
        String subClaimName = cu.validateString(SASL_OAUTHBEARER_SUB_CLAIM_NAME);
        boolean allowUnverifiedAudience = Boolean.TRUE.equals(cu.validateBoolean(SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE, false));
        boolean allowUnverifiedIssuer = Boolean.TRUE.equals(cu.validateBoolean(SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER, false));

        // The broker must be configured with at least one expected audience so it can verify that the token was minted
        // for this cluster. Without it, a token issued for any other service by the same provider would be accepted.
        // Fail fast at configuration time unless the operator has explicitly opted out.
        if (expectedAudiences.isEmpty() && !allowUnverifiedAudience) {
            throw new ConfigException(String.format(
                "The OAuth validator for the broker requires \"%s\" to be configured so that the token's audience" +
                " (\"aud\") claim can be verified, but it was not set. Set \"%s\" to the audience(s) that identify this" +
                " cluster, or set \"%s\" to true to accept tokens regardless of their audience.",
                SASL_OAUTHBEARER_EXPECTED_AUDIENCE, SASL_OAUTHBEARER_EXPECTED_AUDIENCE, SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE));
        }

        // The broker must be configured with an expected issuer. Without it, jose4j accepts a token bearing any (or no)
        // "iss" claim, so the issuer cannot be verified. Fail fast at configuration time unless the operator has
        // explicitly opted out.
        if (expectedIssuer == null && !allowUnverifiedIssuer) {
            throw new ConfigException(String.format(
                "The OAuth validator for the broker requires \"%s\" to be configured so that the token's issuer" +
                " (\"iss\") claim can be verified, but it was not set. Set \"%s\" to the issuer URL of the OAuth/OIDC" +
                " provider that signs the tokens, or set \"%s\" to true to accept tokens regardless of their issuer.",
                SASL_OAUTHBEARER_EXPECTED_ISSUER, SASL_OAUTHBEARER_EXPECTED_ISSUER, SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER));
        }

        // This validator owns the resolver, so it configures the resolver here and releases it in close().
        // Otherwise its resources (e.g. the background JWKS refresh thread) would leak.
        this.verificationKeyResolver = createCloseableVerificationKeyResolver(configs, saslMechanism, jaasConfigEntries);
        this.verificationKeyResolver.configure(configs, saslMechanism, jaasConfigEntries);

        final JwtConsumerBuilder jwtConsumerBuilder = new JwtConsumerBuilder();

        if (clockSkew != null)
            jwtConsumerBuilder.setAllowedClockSkewInSeconds(clockSkew);

        if (!expectedAudiences.isEmpty()) {
            jwtConsumerBuilder.setExpectedAudience(expectedAudiences.toArray(new String[0]));
        } else {
            // Reached only when the audience opt-out is enabled (otherwise configuration fails fast above). jose4j
            // otherwise rejects any token that carries an "aud" claim when no expected audience is set, so skip its
            // default audience validation entirely.
            log.warn("The OAuth broker validator is configured with a JWKS endpoint but without \"{}\", and \"{}\" is" +
                " set to true, so it will accept a JWT regardless of its \"aud\" (audience) claim.",
                SASL_OAUTHBEARER_EXPECTED_AUDIENCE, SASL_OAUTHBEARER_ALLOW_UNVERIFIED_AUDIENCE);
            jwtConsumerBuilder.setSkipDefaultAudienceValidation();
        }

        if (expectedIssuer != null) {
            jwtConsumerBuilder.setExpectedIssuer(expectedIssuer);
        } else {
            // Reached only when the issuer opt-out is enabled (otherwise configuration fails fast above).
            log.warn("The OAuth broker validator is configured with a JWKS endpoint but without \"{}\", and \"{}\" is" +
                " set to true, so it will accept a JWT bearing any (or no) \"iss\" (issuer) claim.",
                SASL_OAUTHBEARER_EXPECTED_ISSUER, SASL_OAUTHBEARER_ALLOW_UNVERIFIED_ISSUER);
        }

        this.jwtConsumer = jwtConsumerBuilder
            .setJwsAlgorithmConstraints(DISALLOW_NONE)
            .setRequireExpirationTime()
            .setRequireIssuedAt()
            .setVerificationKeyResolver(verificationKeyResolver)
            .build();
        this.scopeClaimName = scopeClaimName;
        this.subClaimName = subClaimName;
    }

    /*
     * Package-visible so that DefaultJwtValidator and tests can supply a different resolver.
     */
    CloseableVerificationKeyResolver createCloseableVerificationKeyResolver(Map<String, ?> configs,
                                                                           String saslMechanism,
                                                                           List<AppConfigurationEntry> jaasConfigEntries) {
        return VerificationKeyResolverFactory.get(configs, saslMechanism, jaasConfigEntries);
    }

    @Override
    public void close() throws IOException {
        // Clear the field first, so that calling close() again does not release the shared resolver twice.
        CloseableVerificationKeyResolver resolver = verificationKeyResolver;
        verificationKeyResolver = null;
        Utils.closeQuietly(resolver, "JWT validator verification key resolver");
    }

    /**
     * Accepts an OAuth JWT access token in base-64 encoded format, validates, and returns an
     * OAuthBearerToken.
     *
     * @param accessToken Non-<code>null</code> JWT access token
     * @return {@link OAuthBearerToken}
     * @throws JwtValidatorException Thrown on errors performing validation of given token
     */

    @SuppressWarnings("unchecked")
    @Override
    public OAuthBearerToken validate(String accessToken) throws JwtValidatorException {
        SerializedJwt serializedJwt = new SerializedJwt(accessToken);

        JwtContext jwt;

        try {
            jwt = jwtConsumer.process(serializedJwt.getToken());
        } catch (InvalidJwtException e) {
            throw new JwtValidatorException(String.format("Could not validate the access token: %s", e.getMessage()), e);
        }

        JwtClaims claims = jwt.getJwtClaims();

        Object scopeRaw = getClaim(() -> claims.getClaimValue(scopeClaimName), scopeClaimName);
        Collection<String> scopeRawCollection;

        if (scopeRaw instanceof String) {
            String scopeRawString = (String) scopeRaw;
            scopeRawCollection = scopeRawString.trim().isEmpty()
                ? List.of()
                : OAuthBearerScopeClaimUtils.parseSpaceDelimitedScopeClaim(scopeRawString);
        } else if (scopeRaw instanceof Collection)
            scopeRawCollection = (Collection<String>) scopeRaw;
        else
            scopeRawCollection = Set.of();

        NumericDate expirationRaw = getClaim(claims::getExpirationTime, ReservedClaimNames.EXPIRATION_TIME);
        String subRaw = getClaim(() -> claims.getStringClaimValue(subClaimName), subClaimName);
        NumericDate issuedAtRaw = getClaim(claims::getIssuedAt, ReservedClaimNames.ISSUED_AT);

        Set<String> scopes = ClaimValidationUtils.validateScopes(scopeClaimName, scopeRawCollection);
        long expiration = ClaimValidationUtils.validateExpiration(ReservedClaimNames.EXPIRATION_TIME,
            expirationRaw != null ? expirationRaw.getValueInMillis() : null);
        String sub = ClaimValidationUtils.validateSubject(subClaimName, subRaw);
        Long issuedAt = ClaimValidationUtils.validateIssuedAt(ReservedClaimNames.ISSUED_AT,
            issuedAtRaw != null ? issuedAtRaw.getValueInMillis() : null);

        return new BasicOAuthBearerToken(accessToken,
            scopes,
            expiration,
            sub,
            issuedAt);
    }

    private <T> T getClaim(ClaimSupplier<T> supplier, String claimName) throws JwtValidatorException {
        try {
            T value = supplier.get();
            log.debug("getClaim - {}: {}", claimName, value);
            return value;
        } catch (MalformedClaimException e) {
            throw new JwtValidatorException(String.format("Could not extract the '%s' claim from the access token", claimName), e);
        }
    }

    public interface ClaimSupplier<T> {

        T get() throws MalformedClaimException;

    }
}
