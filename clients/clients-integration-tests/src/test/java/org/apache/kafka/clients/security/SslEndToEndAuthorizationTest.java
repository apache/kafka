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

import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.common.config.internals.BrokerSecurityConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.network.ConnectionMode;
import org.apache.kafka.common.security.auth.AuthenticationContext;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.security.auth.SslAuthenticationContext;
import org.apache.kafka.common.security.authenticator.DefaultKafkaPrincipalBuilder;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfig;
import org.apache.kafka.common.test.api.ClusterTemplate;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.metadata.authorizer.StandardAuthorizer;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestSslUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.BeforeEach;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.kafka.clients.security.BaseEndToEndAuthorizationTestcase.BROKER_COUNT;

public class SslEndToEndAuthorizationTest {
    // Other end-to-end tests also enable SSL, so this one explicitly runs with TLSv1.3.
    private static final String TLS_PROTOCOL = "TLSv1.3";
    private static final String SUPERUSER_CN = "super-user";
    // Escaped characters in DN attribute values, from http://www.ietf.org/rfc/rfc2253.txt:
    // - a space or "#" character occurring at the beginning of the string
    // - a space character occurring at the end of the string
    // - one of the characters ",", "+", """, "\", "<", ">" or ";"
    //
    // Leading and trailing spaces in a Kafka principal don't work with ACLs, but a principal
    // builder that removes or replaces them can be used as a workaround.
    private static final String CLIENT_CN = "\\#A client with special chars in CN : (\\, \\+ \\\" \\\\ \\< \\> \\; ')";

    // The brokers load their trust store on startup, so the client certificates have to be
    // generated before the cluster is created.
    private static final Map<String, Object> SERVER_SSL_CONFIG;
    private static final Map<String, Object> CLIENT_SSL_CONFIG;
    private static final Map<String, Object> SUPERUSER_SSL_CONFIG;

    static {
        try {
            File trustStore = TestUtils.tempFile("truststore", ".jks");
            SERVER_SSL_CONFIG = sslConfig(ConnectionMode.SERVER, trustStore, "server", "localhost");
            CLIENT_SSL_CONFIG = sslConfig(ConnectionMode.CLIENT, trustStore, "client", CLIENT_CN);
            SUPERUSER_SSL_CONFIG = sslConfig(ConnectionMode.CLIENT, trustStore, "superuser", SUPERUSER_CN);
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final EndToEndAuthorizationTestContext context;

    public static class TestPrincipalBuilder extends DefaultKafkaPrincipalBuilder {
        private static final Pattern DN_PATTERN = Pattern.compile("O=A (.*?),CN=(.*?)");

        public TestPrincipalBuilder() {
            super(null, null);
        }

        // Use the full DN as the client principal to test special characters in the principal, and
        // a field of the DN as the server principal to test a custom principal builder.
        @Override
        public KafkaPrincipal build(AuthenticationContext context) {
            try {
                String peerPrincipal = ((SslAuthenticationContext) context).session().getPeerPrincipal().getName();
                Matcher matcher = DN_PATTERN.matcher(peerPrincipal);
                if (!matcher.matches()) {
                    return KafkaPrincipal.ANONYMOUS;
                }
                boolean isServer = matcher.group(1).equals("server") || matcher.group(2).equals(SUPERUSER_CN);
                return new KafkaPrincipal(KafkaPrincipal.USER_TYPE, isServer ? "server" : peerPrincipal);
            } catch (IOException e) {
                return KafkaPrincipal.ANONYMOUS;
            }
        }
    }

    public SslEndToEndAuthorizationTest(ClusterInstance cluster) {
        // This test doesn't care about matching a certificate to a particular principal, so the
        // superuser is derived from the CN of its certificate.
        this.context = new EndToEndAuthorizationTestContext(
            cluster,
            new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "O=A client,CN=" + CLIENT_CN),
            CLIENT_SSL_CONFIG,
            SUPERUSER_SSL_CONFIG
        );
    }

    private static Map<String, Object> sslConfig(
        ConnectionMode mode,
        File trustStore,
        String certAlias,
        String cn
    ) throws Exception {
        // The certificate is added to the trust store shared by the brokers and the clients.
        return new TestSslUtils.SslConfigsBuilder(mode)
            .tlsProtocol(TLS_PROTOCOL)
            .createNewTrustStore(trustStore)
            .useClientCert(true)
            .certAlias(certAlias)
            .cn(cn)
            .build();
    }

    private static List<ClusterConfig> sslCluster() {
        Map<String, String> serverProperties = new HashMap<>();
        SERVER_SSL_CONFIG.forEach((key, value) -> {
            if (value instanceof Password password) {
                serverProperties.put(key, password.value());
            } else if (value instanceof List<?> list) {
                if (!list.isEmpty()) {
                    serverProperties.put(key, list.stream().map(Object::toString).collect(Collectors.joining(",")));
                }
            } else {
                serverProperties.put(key, value.toString());
            }
        });
        serverProperties.put(BrokerSecurityConfigs.SSL_CLIENT_AUTH_CONFIG, "required");
        serverProperties.put(BrokerSecurityConfigs.PRINCIPAL_BUILDER_CLASS_CONFIG, TestPrincipalBuilder.class.getName());
        serverProperties.put(ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, StandardAuthorizer.class.getName());
        serverProperties.put(StandardAuthorizer.SUPER_USERS_CONFIG, "User:server");
        serverProperties.put(GroupCoordinatorConfig.OFFSETS_TOPIC_PARTITIONS_CONFIG, "1");
        serverProperties.put(GroupCoordinatorConfig.OFFSETS_TOPIC_REPLICATION_FACTOR_CONFIG, "1");
        return List.of(ClusterConfig.defaultBuilder()
            .setTypes(Set.of(Type.KRAFT))
            .setBrokers(BROKER_COUNT)
            .setBrokerSecurityProtocol(SecurityProtocol.SSL)
            .setControllerSecurityProtocol(SecurityProtocol.SSL)
            .setServerProperties(serverProperties)
            .build());
    }

    @BeforeEach
    public void setUp() throws Exception {
        BaseEndToEndAuthorizationTestcase.createTopicAsSuperuser(context);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicProduceConsumeViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerProduceConsumeViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicProduceConsumeViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerProduceConsumeViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicProduceConsumeWithWildcardAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithWildcardAcls(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerProduceConsumeWithWildcardAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithWildcardAcls(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicProduceConsumeWithPrefixedAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithPrefixedAcls(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerProduceConsumeWithPrefixedAcls() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeWithPrefixedAcls(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicProduceConsumeTopicAutoCreateTopicCreateAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeTopicAutoCreateTopicCreateAcl(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerProduceConsumeTopicAutoCreateTopicCreateAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testProduceConsumeTopicAutoCreateTopicCreateAcl(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testNoDescribeProduceOrConsumeWithoutTopicDescribeAclWithIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl(context, GroupProtocol.CLASSIC, true);
    }

    @ClusterTemplate("sslCluster")
    public void testNoDescribeProduceOrConsumeWithoutTopicDescribeAclWithoutIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoDescribeProduceOrConsumeWithoutTopicDescribeAcl(context, GroupProtocol.CLASSIC, false);
    }

    @ClusterTemplate("sslCluster")
    public void testNoProduceWithDescribeAclWithIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoProduceWithDescribeAcl(context, true);
    }

    @ClusterTemplate("sslCluster")
    public void testNoProduceWithDescribeAclWithoutIdempotence() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoProduceWithDescribeAcl(context, false);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicNoConsumeWithoutDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerNoConsumeWithoutDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicNoConsumeWithoutDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerNoConsumeWithoutDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithoutDescribeAclViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicNoConsumeWithDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaAssign(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerNoConsumeWithDescribeAclViaAssign() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaAssign(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicNoConsumeWithDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaSubscribe(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerNoConsumeWithDescribeAclViaSubscribe() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoConsumeWithDescribeAclViaSubscribe(context, GroupProtocol.CONSUMER);
    }

    @ClusterTemplate("sslCluster")
    public void testClassicNoGroupAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoGroupAcl(context, GroupProtocol.CLASSIC);
    }

    @ClusterTemplate("sslCluster")
    public void testConsumerNoGroupAcl() throws Exception {
        BaseEndToEndAuthorizationTestcase.testNoGroupAcl(context, GroupProtocol.CONSUMER);
    }
}
