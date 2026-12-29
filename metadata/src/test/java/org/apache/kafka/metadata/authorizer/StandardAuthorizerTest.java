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

package org.apache.kafka.metadata.authorizer;

import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.errors.AuthorizerNotReadyException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.internals.PluginMetricsImpl;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.authorizer.AuthorizationResult;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.common.acl.AclOperation.ALL;
import static org.apache.kafka.common.acl.AclOperation.ALTER;
import static org.apache.kafka.common.acl.AclOperation.ALTER_CONFIGS;
import static org.apache.kafka.common.acl.AclOperation.CREATE;
import static org.apache.kafka.common.acl.AclOperation.DELETE;
import static org.apache.kafka.common.acl.AclOperation.DESCRIBE;
import static org.apache.kafka.common.acl.AclOperation.DESCRIBE_CONFIGS;
import static org.apache.kafka.common.acl.AclOperation.READ;
import static org.apache.kafka.common.acl.AclOperation.WRITE;
import static org.apache.kafka.common.acl.AclPermissionType.ALLOW;
import static org.apache.kafka.common.acl.AclPermissionType.DENY;
import static org.apache.kafka.common.resource.PatternType.LITERAL;
import static org.apache.kafka.common.resource.PatternType.PREFIXED;
import static org.apache.kafka.common.resource.ResourceType.CLUSTER_MIRROR;
import static org.apache.kafka.common.resource.ResourceType.GROUP;
import static org.apache.kafka.common.resource.ResourceType.TOPIC;
import static org.apache.kafka.common.resource.ResourceType.TRANSACTIONAL_ID;
import static org.apache.kafka.common.security.auth.KafkaPrincipal.USER_TYPE;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizer.ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizer.SUPER_USERS_CONFIG;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizer.getConfiguredSuperUsers;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizer.getDefaultResult;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizerData.WILDCARD;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizerData.WILDCARD_PRINCIPAL;
import static org.apache.kafka.metadata.authorizer.StandardAuthorizerData.findResult;
import static org.apache.kafka.server.authorizer.AuthorizationResult.ALLOWED;
import static org.apache.kafka.server.authorizer.AuthorizationResult.DENIED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;


@Timeout(value = 40)
public class StandardAuthorizerTest {
    public static final Endpoint PLAINTEXT = new Endpoint("PLAINTEXT",
        SecurityProtocol.PLAINTEXT,
        "127.0.0.1",
        9020);

    public static final Endpoint CONTROLLER = new Endpoint("CONTROLLER",
        SecurityProtocol.PLAINTEXT,
        "127.0.0.1",
        9020);

    private final Metrics metrics = new Metrics();

    @Test
    public void testGetConfiguredSuperUsers() {
        assertEquals(Set.of(),
            getConfiguredSuperUsers(Map.of()));
        assertEquals(Set.of(),
            getConfiguredSuperUsers(Map.of(SUPER_USERS_CONFIG, " ")));
        assertEquals(Set.of("User:bob", "User:alice"),
            getConfiguredSuperUsers(Map.of(SUPER_USERS_CONFIG, "User:bob;User:alice ")));
        assertEquals(Set.of("User:bob", "User:alice"),
            getConfiguredSuperUsers(Map.of(SUPER_USERS_CONFIG, ";  User:bob  ;  User:alice ")));
        assertEquals("expected a string in format principalType:principalName but got bob",
            assertThrows(IllegalArgumentException.class, () -> getConfiguredSuperUsers(
                Map.of(SUPER_USERS_CONFIG, "bob;:alice"))).getMessage());
    }

    @Test
    public void testGetDefaultResult() {
        assertEquals(DENIED, getDefaultResult(Map.of()));
        assertEquals(ALLOWED, getDefaultResult(Map.of(
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "true")));
        assertEquals(DENIED, getDefaultResult(Map.of(
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "false")));
    }

    @Test
    public void testAllowEveryoneIfNoAclFoundConfigEnabled() throws Exception {
        Map<String, Object> configs = Map.of(
            SUPER_USERS_CONFIG, "User:alice;User:chris",
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "true");
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer(configs);

        List<StandardAclWithId> acls = List.of(
                withId(new StandardAcl(TOPIC, "topic1", LITERAL, "User:Alice", WILDCARD, READ, ALLOW))
        );
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        assertEquals(List.of(DENIED),
                authorizer.authorize(
                        new MockAuthorizableRequestContext.Builder()
                                .setPrincipal(new KafkaPrincipal(USER_TYPE, "Bob"))
                                .build(),
                        List.of(newAction(READ, TOPIC, "topic1"))
                ));
        assertEquals(List.of(ALLOWED),
                authorizer.authorize(
                        new MockAuthorizableRequestContext.Builder()
                                .setPrincipal(new KafkaPrincipal(USER_TYPE, "Bob"))
                                .build(),
                        List.of(newAction(READ, TOPIC, "topic2"))
                ));
    }

    @Test
    public void testAllowEveryoneIfNoAclFoundConfigDisabled() throws Exception {
        Map<String, Object> configs = Map.of(
            SUPER_USERS_CONFIG, "User:alice;User:chris",
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "false");
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer(configs);

        List<StandardAclWithId> acls = List.of(
                withId(new StandardAcl(TOPIC, "topic1", LITERAL, "User:Alice", WILDCARD, READ, ALLOW))
        );
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        assertEquals(List.of(DENIED),
                authorizer.authorize(
                        new MockAuthorizableRequestContext.Builder()
                                .setPrincipal(new KafkaPrincipal(USER_TYPE, "Bob"))
                                .build(),
                        List.of(newAction(READ, TOPIC, "topic1"))
                ));
        assertEquals(List.of(DENIED),
                authorizer.authorize(
                        new MockAuthorizableRequestContext.Builder()
                                .setPrincipal(new KafkaPrincipal(USER_TYPE, "Bob"))
                                .build(),
                        List.of(newAction(READ, TOPIC, "topic2"))
                ));
    }

    @Test
    public void testWildcardDenyAppliesToResourceNamesStartingWithAsterisk() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAclWithId> acls = List.of(
            withId(new StandardAcl(GROUP, "*test", LITERAL, "User:alice", WILDCARD, READ, ALLOW)),
            withId(new StandardAcl(GROUP, "*pre", PREFIXED, "User:alice", WILDCARD, READ, ALLOW)),
            withId(new StandardAcl(GROUP, WILDCARD, LITERAL, "User:alice", WILDCARD, ALL, DENY))
        );
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        assertEquals(List.of(DENIED, DENIED, DENIED),
            authorizer.authorize(
                new MockAuthorizableRequestContext.Builder()
                    .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
                    .build(),
                List.of(newAction(READ, GROUP, "*test"),
                    newAction(READ, GROUP, "*pre-x"),
                    newAction(READ, GROUP, "test"))));
    }

    @Test
    public void testWildcardDenyWithAllowEveryoneIfNoAclFound() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer(Map.of(
            SUPER_USERS_CONFIG, "User:superman",
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "true"));
        List<StandardAclWithId> acls = List.of(
            withId(new StandardAcl(GROUP, WILDCARD, LITERAL, "User:alice", WILDCARD, ALL, DENY)),
            withId(new StandardAcl(TRANSACTIONAL_ID, WILDCARD, LITERAL, "User:alice", WILDCARD, ALL, DENY))
        );
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        assertEquals(List.of(DENIED, DENIED, DENIED, DENIED),
            authorizer.authorize(newRequestContext("alice"),
                List.of(newAction(READ, GROUP, "*group"),
                    newAction(READ, GROUP, "group"),
                    newAction(WRITE, TRANSACTIONAL_ID, "*txn"),
                    newAction(WRITE, TRANSACTIONAL_ID, "txn"))));
    }

    @Test
    public void testWildcardAllowAppliesToResourceNamesStartingWithAsterisk() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        StandardAclWithId acl = withId(new StandardAcl(GROUP, WILDCARD, LITERAL, "User:bob", WILDCARD, READ, ALLOW));
        authorizer.addAcl(acl.id(), acl.acl());
        assertEquals(List.of(ALLOWED, ALLOWED),
            authorizer.authorize(newRequestContext("bob"),
                List.of(newAction(READ, GROUP, "*group"),
                    newAction(READ, GROUP, "group"))));
    }

    @Test
    public void testResourceNamesSortingBeforeWildcard() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAclWithId> acls = List.of(
            withId(new StandardAcl(GROUP, "$group", LITERAL, "User:bob", WILDCARD, READ, ALLOW)),
            withId(new StandardAcl(GROUP, "!", PREFIXED, "User:bob", WILDCARD, READ, ALLOW))
        );
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        AuthorizableRequestContext context = newRequestContext("bob");
        assertEquals(List.of(DENIED, DENIED, ALLOWED, ALLOWED),
            assertTimeoutPreemptively(Duration.ofSeconds(10), () -> authorizer.authorize(context,
                List.of(newAction(READ, GROUP, "$gx"),
                    newAction(READ, GROUP, "$x"),
                    newAction(READ, GROUP, "$group"),
                    newAction(READ, GROUP, "!x")))));
    }

    @Test
    public void testConfigure() {
        Map<String, Object> configs = Map.of(
            SUPER_USERS_CONFIG, "User:alice;User:chris",
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "true");
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer(configs);
        assertEquals(Set.of("User:alice", "User:chris"), authorizer.superUsers());
        assertEquals(ALLOWED, authorizer.defaultResult());
    }

    private static Action newAction(AclOperation aclOperation,
                            ResourceType resourceType,
                            String resourceName) {
        return new Action(aclOperation,
            new ResourcePattern(resourceType, resourceName, LITERAL), 1, false, false);
    }

    private StandardAuthorizer createAndInitializeStandardAuthorizer() {
        return createAndInitializeStandardAuthorizer(Map.of(SUPER_USERS_CONFIG, "User:superman"));
    }

    private StandardAuthorizer createAndInitializeStandardAuthorizer(Map<String, Object> configs) {
        return createAndInitializeStandardAuthorizer(configs, metrics);
    }

    private StandardAuthorizer createAndInitializeStandardAuthorizer(Map<String, Object> configs, Metrics metrics) {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.configure(configs);
        authorizer.withPluginMetrics(new PluginMetricsImpl(metrics, Map.of()));
        authorizer.start(new AuthorizerTestServerInfo(List.of(PLAINTEXT)));
        authorizer.completeInitialLoad();
        return authorizer;
    }

    private static StandardAcl newFooAcl(AclOperation op, AclPermissionType permission) {
        return new StandardAcl(
            TOPIC,
            "foo_",
            PREFIXED,
            "User:bob",
            WILDCARD,
            op,
            permission);
    }

    private static StandardAclWithId withId(StandardAcl acl) {
        return new StandardAclWithId(new Uuid(acl.hashCode(), acl.hashCode()), acl);
    }

    @Test
    public void testFindResultImplication() throws Exception {
        // These permissions all imply DESCRIBE.
        for (AclOperation op : List.of(DESCRIBE, READ, WRITE, DELETE, ALTER)) {
            assertEquals(ALLOWED, findResult(newAction(DESCRIBE, TOPIC, "foo_bar"),
                new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                newFooAcl(op, ALLOW)));
        }
        // CREATE does not imply DESCRIBE
        assertNull(findResult(newAction(DESCRIBE, TOPIC, "foo_bar"),
                new MockAuthorizableRequestContext.Builder().
                        setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                newFooAcl(CREATE, ALLOW)));
        // Deny ACLs don't do "implication".
        for (AclOperation op : List.of(READ, WRITE, DELETE, ALTER)) {
            assertNull(findResult(newAction(DESCRIBE, TOPIC, "foo_bar"),
                    new MockAuthorizableRequestContext.Builder().
                            setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                    newFooAcl(op, DENY)));
        }
        // Exact match
        assertEquals(DENIED, findResult(newAction(DESCRIBE, TOPIC, "foo_bar"),
            new MockAuthorizableRequestContext.Builder().
                setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
            newFooAcl(DESCRIBE, DENY)));
        // These permissions all imply DESCRIBE_CONFIGS.
        for (AclOperation op : List.of(DESCRIBE_CONFIGS, ALTER_CONFIGS)) {
            assertEquals(ALLOWED, findResult(newAction(DESCRIBE_CONFIGS, TOPIC, "foo_bar"),
                new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                newFooAcl(op, ALLOW)));
        }
        // Deny ACLs don't do "implication".
        assertNull(findResult(newAction(DESCRIBE_CONFIGS, TOPIC, "foo_bar"),
                new MockAuthorizableRequestContext.Builder().
                        setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                newFooAcl(ALTER_CONFIGS, DENY)));
        // Exact match
        assertEquals(DENIED, findResult(newAction(ALTER_CONFIGS, TOPIC, "foo_bar"),
            new MockAuthorizableRequestContext.Builder().
                setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
            newFooAcl(ALTER_CONFIGS, DENY)));
    }

    private static StandardAcl newBarAcl(AclOperation op, AclPermissionType permission) {
        return new StandardAcl(
            GROUP,
            "bar",
            LITERAL,
            WILDCARD_PRINCIPAL,
            WILDCARD,
            op,
            permission);
    }

    @Test
    public void testFindResultPrincipalMatching() throws Exception {
        assertEquals(ALLOWED, findResult(newAction(READ, TOPIC, "foo_bar"),
            new MockAuthorizableRequestContext.Builder().
                setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
            newFooAcl(READ, ALLOW)));
        // Principal does not match.
        assertNull(findResult(newAction(READ, TOPIC, "foo_bar"),
                new MockAuthorizableRequestContext.Builder().
                        setPrincipal(new KafkaPrincipal(USER_TYPE, "alice")).build(),
                newFooAcl(READ, ALLOW)));
        // Wildcard principal matches anything.
        assertEquals(DENIED, findResult(newAction(READ, GROUP, "bar"),
            new MockAuthorizableRequestContext.Builder().
                setPrincipal(new KafkaPrincipal(USER_TYPE, "alice")).build(),
            newBarAcl(READ, DENY)));
    }

    private static void assertContains(Iterable<AclBinding> iterable, StandardAcl... acls) {
        Iterator<AclBinding> iterator = iterable.iterator();
        for (int i = 0; iterator.hasNext(); i++) {
            AclBinding acl = iterator.next();
            assertTrue(i < acls.length, "Only expected " + i + " element(s)");
            assertEquals(acls[i].toBinding(), acl, "Unexpected element " + i);
        }
        assertFalse(iterator.hasNext(), "Expected only " + acls.length + " element(s)");
    }

    @Test
    public void testListAcls() {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAclWithId> fooAcls = List.of(
            withId(newFooAcl(READ, ALLOW)),
            withId(newFooAcl(WRITE, ALLOW)));
        List<StandardAclWithId> barAcls = List.of(
            withId(newBarAcl(DESCRIBE_CONFIGS, DENY)),
            withId(newBarAcl(ALTER_CONFIGS, DENY)));
        fooAcls.forEach(a -> authorizer.addAcl(a.id(), a.acl()));
        barAcls.forEach(a -> authorizer.addAcl(a.id(), a.acl()));
        assertContains(authorizer.acls(AclBindingFilter.ANY),
            fooAcls.get(0).acl(), fooAcls.get(1).acl(), barAcls.get(0).acl(), barAcls.get(1).acl());
        authorizer.removeAcl(fooAcls.get(1).id());
        assertContains(authorizer.acls(AclBindingFilter.ANY),
            fooAcls.get(0).acl(), barAcls.get(0).acl(), barAcls.get(1).acl());
        assertContains(authorizer.acls(new AclBindingFilter(new ResourcePatternFilter(
            TOPIC, null, PatternType.ANY), AccessControlEntryFilter.ANY)),
                fooAcls.get(0).acl());
    }

    @Test
    public void testSimpleAuthorizations() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAclWithId> fooAcls = List.of(
            withId(newFooAcl(READ, ALLOW)),
            withId(newFooAcl(WRITE, ALLOW)));
        List<StandardAclWithId> barAcls = List.of(
            withId(newBarAcl(DESCRIBE_CONFIGS, ALLOW)),
            withId(newBarAcl(ALTER_CONFIGS, ALLOW)));
        fooAcls.forEach(a -> authorizer.addAcl(a.id(), a.acl()));
        barAcls.forEach(a -> authorizer.addAcl(a.id(), a.acl()));
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                    List.of(newAction(READ, TOPIC, "foo_"))));
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "fred")).build(),
                List.of(newAction(ALTER_CONFIGS, GROUP, "bar"))));
    }

    @Test
    public void testDenyPrecedenceWithOperationAll() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAcl> acls = List.of(
            new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", "*", ALL, DENY),
            new StandardAcl(TOPIC, "foo", PREFIXED, "User:alice", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "foo", LITERAL, "User:*", "*", ALL, DENY),
            new StandardAcl(TOPIC, "foo", PREFIXED, "User:*", "*", DESCRIBE, ALLOW)
        );
        acls.forEach(acl -> {
            StandardAclWithId aclWithId = withId(acl);
            authorizer.addAcl(aclWithId.id(), aclWithId.acl());
        });
        assertEquals(List.of(DENIED, DENIED, DENIED, ALLOWED), authorizer.authorize(
            newRequestContext("alice"),
            List.of(
                newAction(WRITE, TOPIC, "foo"),
                newAction(READ, TOPIC, "foo"),
                newAction(DESCRIBE, TOPIC, "foo"),
                newAction(READ, TOPIC, "foobar"))));
        assertEquals(List.of(DENIED, DENIED, DENIED, ALLOWED, DENIED), authorizer.authorize(
            newRequestContext("bob"),
            List.of(
                newAction(DESCRIBE, TOPIC, "foo"),
                newAction(READ, TOPIC, "foo"),
                newAction(WRITE, TOPIC, "foo"),
                newAction(DESCRIBE, TOPIC, "foobaz"),
                newAction(READ, TOPIC, "foobaz"))));
    }

    @Test
    public void testTopicAclWithOperationAll() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAcl> acls = List.of(
            new StandardAcl(TOPIC, "foo", LITERAL, "User:*", "*", ALL, ALLOW),
            new StandardAcl(TOPIC, "bar", PREFIXED, "User:alice", "*", ALL, ALLOW),
            new StandardAcl(TOPIC, "baz", LITERAL, "User:bob", "*", ALL, ALLOW)
        );
        acls.forEach(acl -> {
            StandardAclWithId aclWithId = withId(acl);
            authorizer.addAcl(aclWithId.id(), aclWithId.acl());
        });
        assertEquals(List.of(ALLOWED, ALLOWED, DENIED), authorizer.authorize(
            newRequestContext("alice"),
            List.of(
                newAction(WRITE, TOPIC, "foo"),
                newAction(DESCRIBE_CONFIGS, TOPIC, "bar"),
                newAction(DESCRIBE, TOPIC, "baz"))));

        assertEquals(List.of(ALLOWED, DENIED, ALLOWED), authorizer.authorize(
            newRequestContext("bob"),
            List.of(
                newAction(WRITE, TOPIC, "foo"),
                newAction(READ, TOPIC, "bar"),
                newAction(DESCRIBE, TOPIC, "baz"))));

        assertEquals(List.of(ALLOWED, DENIED, DENIED), authorizer.authorize(
            newRequestContext("malory"),
            List.of(
                newAction(DESCRIBE, TOPIC, "foo"),
                newAction(WRITE, TOPIC, "bar"),
                newAction(READ, TOPIC, "baz"))));
    }

    @Test
    public void testClusterMirrorAcl() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        StandardAclWithId aclWithId = withId(new StandardAcl(CLUSTER_MIRROR, "a-to-b", LITERAL, "User:bob", "*", CREATE, ALLOW));
        authorizer.addAcl(aclWithId.id(), aclWithId.acl());

        assertEquals(List.of(ALLOWED, DENIED, DENIED), authorizer.authorize(
            newRequestContext("bob"),
            List.of(
                newAction(CREATE, CLUSTER_MIRROR, "a-to-b"),
                newAction(CREATE, CLUSTER_MIRROR, "b-to-c"),
                // an ACL on a cluster mirror does not apply to a topic with the same name
                newAction(CREATE, TOPIC, "a-to-b"))));

        assertEquals(List.of(DENIED), authorizer.authorize(
            newRequestContext("alice"),
            List.of(newAction(CREATE, CLUSTER_MIRROR, "a-to-b"))));
    }

    private AuthorizableRequestContext newRequestContext(String principal) throws Exception {
        return new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, principal))
            .build();
    }

    @Test
    public void testHostAddressAclValidation() throws Exception {
        InetAddress host1 = InetAddress.getByName("192.168.1.1");
        InetAddress host2 = InetAddress.getByName("192.168.1.2");

        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAcl> acls = List.of(
            new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", host1.getHostAddress(), READ, DENY),
            new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "bar", LITERAL, "User:bob", host2.getHostAddress(), READ, ALLOW),
            new StandardAcl(TOPIC, "bar", LITERAL, "User:*", InetAddress.getLocalHost().getHostAddress(), DESCRIBE, ALLOW)
        );

        acls.forEach(acl -> {
            StandardAclWithId aclWithId = withId(acl);
            authorizer.addAcl(aclWithId.id(), aclWithId.acl());
        });

        List<Action> actions = List.of(
            newAction(READ, TOPIC, "foo"),
            newAction(READ, TOPIC, "bar"),
            newAction(DESCRIBE, TOPIC, "bar")
        );

        assertEquals(List.of(ALLOWED, DENIED, ALLOWED), authorizer.authorize(
            newRequestContext("alice", InetAddress.getLocalHost()), actions));

        assertEquals(List.of(DENIED, DENIED, DENIED), authorizer.authorize(
            newRequestContext("alice", host1), actions));

        assertEquals(List.of(ALLOWED, DENIED, DENIED), authorizer.authorize(
            newRequestContext("alice", host2), actions));

        assertEquals(List.of(DENIED, DENIED, ALLOWED), authorizer.authorize(
            newRequestContext("bob", InetAddress.getLocalHost()), actions));

        assertEquals(List.of(DENIED, DENIED, DENIED), authorizer.authorize(
            newRequestContext("bob", host1), actions));

        assertEquals(List.of(DENIED, ALLOWED, ALLOWED), authorizer.authorize(
            newRequestContext("bob", host2), actions));
    }

    private AuthorizableRequestContext newRequestContext(String principal, InetAddress clientAddress) throws Exception {
        return new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, principal))
            .setClientAddress(clientAddress)
            .build();
    }

    private static void addManyAcls(StandardAuthorizer authorizer) {
        List<StandardAcl> acls = List.of(
            new StandardAcl(TOPIC, "green2", LITERAL, "User:*", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "green", PREFIXED, "User:bob", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "betamax4", LITERAL, "User:bob", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "betamax", LITERAL, "User:bob", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "beta", PREFIXED, "User:*", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "alpha", PREFIXED, "User:*", "*", READ, ALLOW),
            new StandardAcl(TOPIC, "alp", PREFIXED, "User:bob", "*", READ, DENY),
            new StandardAcl(GROUP, "*", LITERAL, "User:bob", "*", WRITE, ALLOW),
            new StandardAcl(GROUP, "wheel", LITERAL, "User:*", "*", WRITE, DENY)
        );
        acls.forEach(acl -> {
            StandardAclWithId aclWithId = withId(acl);
            authorizer.addAcl(aclWithId.id(), aclWithId.acl());
        });
    }

    @Test
    public void testAuthorizationWithManyAcls() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        addManyAcls(authorizer);
        assertEquals(List.of(ALLOWED, DENIED),
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                List.of(newAction(READ, TOPIC, "green1"),
                    newAction(WRITE, GROUP, "wheel"))));
        assertEquals(List.of(DENIED, ALLOWED, DENIED),
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                List.of(newAction(READ, TOPIC, "alpha"),
                    newAction(WRITE, GROUP, "arbitrary"),
                    newAction(READ, TOPIC, "ala"))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testDenyAuditLogging(boolean logIfDenied) throws Exception {
        try (MockedStatic<LoggerFactory> mockedLoggerFactory = Mockito.mockStatic(LoggerFactory.class)) {
            Logger otherLog = Mockito.mock(Logger.class);
            Logger auditLog = Mockito.mock(Logger.class);
            mockedLoggerFactory
                .when(() -> LoggerFactory.getLogger("kafka.authorizer.logger"))
                .thenReturn(auditLog);

            mockedLoggerFactory
                .when(() -> LoggerFactory.getLogger(Mockito.any(Class.class)))
                .thenReturn(otherLog);

            Mockito.when(auditLog.isDebugEnabled()).thenReturn(true);
            Mockito.when(auditLog.isTraceEnabled()).thenReturn(true);

            StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
            addManyAcls(authorizer);
            ResourcePattern topicResource = new ResourcePattern(TOPIC, "alpha", LITERAL);
            Action action = new Action(READ, topicResource, 1, false, logIfDenied);
            MockAuthorizableRequestContext requestContext = new MockAuthorizableRequestContext.Builder()
                .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                .setClientAddress(InetAddress.getByName("127.0.0.1"))
                .build();

            assertEquals(List.of(DENIED), authorizer.authorize(requestContext, List.of(action)));

            String expectedAuditLog = "Principal = User:bob is Denied operation = READ " +
                "from host = 127.0.0.1 on resource = Topic:LITERAL:alpha for request = Fetch " +
                "with resourceRefCount = 1 based on rule MatchingAcl(acl=StandardAcl[resourceType=TOPIC, " +
                "resourceName=alp, patternType=PREFIXED, principal=User:bob, host=*, operation=READ, " +
                "permissionType=DENY])";

            if (logIfDenied) {
                Mockito.verify(auditLog).info(expectedAuditLog);
            } else {
                Mockito.verify(auditLog).trace(expectedAuditLog);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testAllowAuditLogging(boolean logIfAllowed) throws Exception {
        try (MockedStatic<LoggerFactory> mockedLoggerFactory = Mockito.mockStatic(LoggerFactory.class)) {
            Logger otherLog = Mockito.mock(Logger.class);
            Logger auditLog = Mockito.mock(Logger.class);
            mockedLoggerFactory
                .when(() -> LoggerFactory.getLogger("kafka.authorizer.logger"))
                .thenReturn(auditLog);

            mockedLoggerFactory
                .when(() -> LoggerFactory.getLogger(Mockito.any(Class.class)))
                .thenReturn(otherLog);

            Mockito.when(auditLog.isDebugEnabled()).thenReturn(true);
            Mockito.when(auditLog.isTraceEnabled()).thenReturn(true);

            StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
            addManyAcls(authorizer);
            ResourcePattern topicResource = new ResourcePattern(TOPIC, "green1", LITERAL);
            Action action = new Action(READ, topicResource, 1, logIfAllowed, false);
            MockAuthorizableRequestContext requestContext = new MockAuthorizableRequestContext.Builder()
                .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                .setClientAddress(InetAddress.getByName("127.0.0.1"))
                .build();

            assertEquals(List.of(ALLOWED), authorizer.authorize(requestContext, List.of(action)));

            String expectedAuditLog = "Principal = User:bob is Allowed operation = READ " +
                "from host = 127.0.0.1 on resource = Topic:LITERAL:green1 for request = Fetch " +
                "with resourceRefCount = 1 based on rule MatchingAcl(acl=StandardAcl[resourceType=TOPIC, " +
                "resourceName=green, patternType=PREFIXED, principal=User:bob, host=*, operation=READ, " +
                "permissionType=ALLOW])";

            if (logIfAllowed) {
                Mockito.verify(auditLog).debug(expectedAuditLog);
            } else {
                Mockito.verify(auditLog).trace(expectedAuditLog);
            }
        }
    }

    /**
     * Test that StandardAuthorizer#start returns a completed future for early start
     * listeners.
     */
    @Test
    public void testStartWithEarlyStartListeners() {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.configure(Map.of(SUPER_USERS_CONFIG, "User:superman"));
        Map<Endpoint, ? extends CompletionStage<Void>> futures2 = authorizer.
            start(new AuthorizerTestServerInfo(List.of(PLAINTEXT, CONTROLLER)));
        assertEquals(Set.of(PLAINTEXT, CONTROLLER), futures2.keySet());
        assertFalse(futures2.get(PLAINTEXT).toCompletableFuture().isDone());
        assertTrue(futures2.get(CONTROLLER).toCompletableFuture().isDone());
    }

    /**
     * Test attempts to authorize prior to completeInitialLoad. During this time, only
     * superusers can be authorized. Other users will get an AuthorizerNotReadyException
     * exception. Not even an authorization result, just an exception thrown for the whole
     * batch.
     */
    @Test
    public void testAuthorizationPriorToCompleteInitialLoad() throws Exception {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.configure(Map.of(SUPER_USERS_CONFIG, "User:superman"));
        authorizer.withPluginMetrics(new PluginMetricsImpl(new Metrics(), Map.of()));
        assertThrows(AuthorizerNotReadyException.class, () ->
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "bob")).build(),
                List.of(newAction(READ, TOPIC, "green1"),
                    newAction(READ, TOPIC, "green2"))));
        assertEquals(List.of(ALLOWED, ALLOWED),
            authorizer.authorize(new MockAuthorizableRequestContext.Builder().
                    setPrincipal(new KafkaPrincipal(USER_TYPE, "superman")).build(),
                List.of(newAction(READ, TOPIC, "green1"),
                    newAction(WRITE, GROUP, "wheel"))));
    }

    @Test
    public void testCompleteInitialLoad() {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.configure(Map.of(SUPER_USERS_CONFIG, "User:superman"));
        Map<Endpoint, ? extends CompletionStage<Void>> futures = authorizer.
            start(new AuthorizerTestServerInfo(Set.of(PLAINTEXT)));
        assertEquals(Set.of(PLAINTEXT), futures.keySet());
        assertFalse(futures.get(PLAINTEXT).toCompletableFuture().isDone());
        authorizer.completeInitialLoad();
        assertTrue(futures.get(PLAINTEXT).toCompletableFuture().isDone());
        assertFalse(futures.get(PLAINTEXT).toCompletableFuture().isCompletedExceptionally());
    }

    @Test
    public void testCompleteInitialLoadWithException() {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.configure(Map.of(SUPER_USERS_CONFIG, "User:superman"));
        Map<Endpoint, ? extends CompletionStage<Void>> futures = authorizer.
            start(new AuthorizerTestServerInfo(List.of(PLAINTEXT, CONTROLLER)));
        assertEquals(Set.of(PLAINTEXT, CONTROLLER), futures.keySet());
        assertFalse(futures.get(PLAINTEXT).toCompletableFuture().isDone());
        assertTrue(futures.get(CONTROLLER).toCompletableFuture().isDone());
        authorizer.completeInitialLoad(new TimeoutException("timed out"));
        assertTrue(futures.get(PLAINTEXT).toCompletableFuture().isDone());
        assertTrue(futures.get(PLAINTEXT).toCompletableFuture().isCompletedExceptionally());
        assertTrue(futures.get(CONTROLLER).toCompletableFuture().isDone());
        assertFalse(futures.get(CONTROLLER).toCompletableFuture().isCompletedExceptionally());
    }

    @Test
    public void testPrefixAcls() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        List<StandardAcl> acls = List.of(
                new StandardAcl(TOPIC, "fooa", PREFIXED, "User:alice", "*", ALL, ALLOW),
                new StandardAcl(TOPIC, "foobar", LITERAL, "User:bob", "*", ALL, ALLOW),
                new StandardAcl(TOPIC, "f", PREFIXED, "User:bob", "*", ALL, ALLOW)
        );
        acls.forEach(acl -> {
            StandardAclWithId aclWithId = withId(acl);
            authorizer.addAcl(aclWithId.id(), aclWithId.acl());
        });
        assertEquals(List.of(ALLOWED, DENIED, ALLOWED), authorizer.authorize(
                newRequestContext("bob"),
                List.of(
                        newAction(WRITE, TOPIC, "foobarr"),
                        newAction(READ, TOPIC, "goobar"),
                        newAction(READ, TOPIC, "fooa"))));

        assertEquals(List.of(ALLOWED, DENIED, DENIED), authorizer.authorize(
                newRequestContext("alice"),
                List.of(
                        newAction(DESCRIBE, TOPIC, "fooa"),
                        newAction(WRITE, TOPIC, "bar"),
                        newAction(READ, TOPIC, "baz"))));
    }

    @Test
    public void testAuthorizerMetrics() throws Exception {
        // There's always 1 metrics by default, the metrics count
        assertEquals(1, metrics.metrics().size());
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        assertEquals(List.of(ALLOWED), authorizer.authorize(
                new MockAuthorizableRequestContext.Builder().setPrincipal(new KafkaPrincipal(USER_TYPE, "superman")).build(),
                List.of(newAction(READ, TOPIC, "green"))));
        // StandardAuthorizer has 4 metrics
        assertEquals(5, metrics.metrics().size());
    }

    @Test
    public void testAuthorizationRateMetrics() throws Exception {
        MockTime time = new MockTime();
        try (Metrics rateMetrics = new Metrics(time)) {
            StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer(Map.of(), rateMetrics);
            KafkaMetric allowedRate = rateMetrics.metric(rateMetrics.metricName("authorization-allowed-rate-per-minute", "plugins", "", Map.of()));
            KafkaMetric deniedRate = rateMetrics.metric(rateMetrics.metricName("authorization-denied-rate-per-minute", "plugins", "", Map.of()));
            KafkaMetric requestRate = rateMetrics.metric(rateMetrics.metricName("authorization-request-rate-per-minute", "plugins", "", Map.of()));
            assertEquals(0.0, allowedRate.metricValue());
            assertEquals(0.0, deniedRate.metricValue());
            assertEquals(0.0, requestRate.metricValue());

            List<StandardAclWithId> acls = List.of(
                withId(new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", "*", ALL, ALLOW)),
                withId(new StandardAcl(TOPIC, "bar", LITERAL, "User:alice", "*", READ, DENY)));

            acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));

            assertEquals(List.of(ALLOWED, DENIED, ALLOWED), authorizer.authorize(
                newRequestContext("alice"),
                List.of(
                    newAction(READ, TOPIC, "foo"),
                    newAction(READ, TOPIC, "bar"),
                    newAction(WRITE, TOPIC, "foo"))));

            // The initial rate window is 30 seconds, so each action contributes 2 per minute.
            assertEquals(4.0, allowedRate.metricValue());
            assertEquals(2.0, deniedRate.metricValue());
            assertEquals(6.0, requestRate.metricValue());

            // All samples expire after two 30-second windows without new authorizations.
            time.sleep(TimeUnit.MINUTES.toMillis(1));
            assertEquals(0.0, allowedRate.metricValue());
            assertEquals(0.0, deniedRate.metricValue());
            assertEquals(0.0, requestRate.metricValue());
        }
    }

    @Test
    public void testAclsTotalCountMetric() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        KafkaMetric aclsTotalCount = metrics.metric(metrics.metricName("acls-total-count", "plugins", "", Map.of()));
        assertEquals(0, aclsTotalCount.metricValue());

        List<StandardAclWithId> acls = List.of(
                withId(new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", "*", READ, ALLOW)),
                withId(new StandardAcl(TOPIC, "bar", LITERAL, "User:bob", "*", READ, ALLOW)),
                withId(new StandardAcl(TOPIC, "baz", LITERAL, "User:alice", "*", WRITE, ALLOW)));
        acls.forEach(acl -> authorizer.addAcl(acl.id(), acl.acl()));
        assertEquals(3, aclsTotalCount.metricValue());

        authorizer.removeAcl(acls.get(0).id());
        assertEquals(2, aclsTotalCount.metricValue());
    }

    @Test
    public void testAclWithCidrHost() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAcl cidrAcl = new StandardAcl(
            TOPIC, "test-topic", LITERAL, "User:bob",
            "192.168.1.0/24", READ, ALLOW);
        StandardAclWithId aclWithId = withId(cidrAcl);
        authorizer.addAcl(aclWithId.id(), aclWithId.acl());

        // Boundary IPs inside the /24 range
        for (String ip : List.of("192.168.1.0", "192.168.1.1", "192.168.1.128", "192.168.1.255")) {
            assertEquals(List.of(ALLOWED),
                authorizer.authorize(
                    new MockAuthorizableRequestContext.Builder()
                        .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                        .setClientAddress(InetAddress.getByName(ip))
                        .build(),
                    List.of(newAction(READ, TOPIC, "test-topic"))),
                "IP " + ip + " should be allowed within 192.168.1.0/24");
        }

        // IPs just outside the range
        for (String ip : List.of("192.168.0.255", "192.168.2.0")) {
            assertEquals(List.of(DENIED),
                authorizer.authorize(
                    new MockAuthorizableRequestContext.Builder()
                        .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                        .setClientAddress(InetAddress.getByName(ip))
                        .build(),
                    List.of(newAction(READ, TOPIC, "test-topic"))),
                "IP " + ip + " should be denied outside 192.168.1.0/24");
        }
    }

    @Test
    public void testAclWithIpv6CidrHost() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAcl cidrAcl = new StandardAcl(
            TOPIC, "test-topic", LITERAL, "User:bob",
            "2001:db8::/120", READ, ALLOW);
        StandardAclWithId aclWithId = withId(cidrAcl);
        authorizer.addAcl(aclWithId.id(), aclWithId.acl());

        // Boundary IPs inside the /120 range
        for (String ip : List.of("2001:db8::0", "2001:db8::1", "2001:db8::80", "2001:db8::ff")) {
            assertEquals(List.of(ALLOWED),
                authorizer.authorize(
                    new MockAuthorizableRequestContext.Builder()
                        .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                        .setClientAddress(InetAddress.getByName(ip))
                        .build(),
                    List.of(newAction(READ, TOPIC, "test-topic"))),
                "IP " + ip + " should be allowed within 2001:db8::/120");
        }

        // IPs just outside the range
        for (String ip : List.of("2001:db8::100", "2001:db7::1")) {
            assertEquals(List.of(DENIED),
                authorizer.authorize(
                    new MockAuthorizableRequestContext.Builder()
                        .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
                        .setClientAddress(InetAddress.getByName(ip))
                        .build(),
                    List.of(newAction(READ, TOPIC, "test-topic"))),
                "IP " + ip + " should be denied outside 2001:db8::/120");
        }
    }

    @Test
    public void testOverlappingCidrDenyNarrowAllowWide() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAclWithId allowAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.0.0/8", READ, ALLOW));
        StandardAclWithId denyAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.1.0/24", READ, DENY));
        authorizer.addAcl(allowAcl.id(), allowAcl.acl());
        authorizer.addAcl(denyAcl.id(), denyAcl.acl());

        AuthorizableRequestContext aliceInDenyRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.1.5"))
            .build();
        assertEquals(List.of(DENIED),
            authorizer.authorize(aliceInDenyRange, List.of(newAction(READ, TOPIC, "foo"))),
            "Client in overlapping DENY /24 inside ALLOW /8 must be denied");

        AuthorizableRequestContext aliceOutsideDenyRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.2.1"))
            .build();
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(aliceOutsideDenyRange, List.of(newAction(READ, TOPIC, "foo"))),
            "Client in ALLOW /8 but outside DENY /24 must be allowed");
    }

    @Test
    public void testOverlappingCidrAllowNarrowDenyWide() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAclWithId denyAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.0.0/8", READ, DENY));
        StandardAclWithId allowAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.1.0/24", READ, ALLOW));
        authorizer.addAcl(denyAcl.id(), denyAcl.acl());
        authorizer.addAcl(allowAcl.id(), allowAcl.acl());

        AuthorizableRequestContext aliceInBothRanges = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.1.5"))
            .build();
        assertEquals(List.of(DENIED),
            authorizer.authorize(aliceInBothRanges, List.of(newAction(READ, TOPIC, "foo"))),
            "Narrow ALLOW /24 cannot override broad DENY /8 — DENY always wins");

        AuthorizableRequestContext aliceOnlyInDenyRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.2.1"))
            .build();
        assertEquals(List.of(DENIED),
            authorizer.authorize(aliceOnlyInDenyRange, List.of(newAction(READ, TOPIC, "foo"))),
            "Client in DENY /8 range must be denied");
    }

    @ParameterizedTest
    @CsvSource({
        "2001:db8::1, DENY, 2001:db8::1, DENIED",
        "2001:DB8::1, DENY, 2001:db8::1, DENIED",
        "2001:0db8:0000:0000:0000:0000:0000:0001, DENY, 2001:db8::1, DENIED",
        "::ffff:10.0.0.1, DENY, 10.0.0.1, DENIED",
        "010.0.0.1, DENY, 10.0.0.1, DENIED",
        "fe80::1, DENY, fe80::1%2, DENIED",
        "fe80::1%eth0, DENY, fe80::1%2, DENIED",
        "2001:db8::2, DENY, 2001:db8::1, ALLOWED",
        "::1, ALLOW, ::1, ALLOWED",
        "2001:DB8::1%eth0, ALLOW, 2001:db8::1, ALLOWED",
        "010.0.0.1, ALLOW, 10.0.0.1, ALLOWED",
        "fe80::1, ALLOW, fe80::1%2, ALLOWED",
        "2001:db8::2, ALLOW, 2001:db8::1, DENIED"
    })
    public void testAclHostMatchesAnySpellingOfClientAddress(String aclHost, AclPermissionType permission,
                                                             String clientAddress, AuthorizationResult expected) throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAcl hostAcl = new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", aclHost, READ, permission);
        StandardAclWithId hostAclWithId = withId(hostAcl);
        authorizer.addAcl(hostAclWithId.id(), hostAcl);
        if (permission == DENY) {
            StandardAcl allowAcl = new StandardAcl(TOPIC, "foo", LITERAL, "User:alice", WILDCARD, READ, ALLOW);
            StandardAclWithId allowAclWithId = withId(allowAcl);
            authorizer.addAcl(allowAclWithId.id(), allowAcl);
            assertContains(authorizer.acls(AclBindingFilter.ANY), allowAcl, hostAcl);
        } else {
            assertContains(authorizer.acls(AclBindingFilter.ANY), hostAcl);
        }
        assertEquals(aclHost, hostAcl.toBinding().entry().host());

        AuthorizableRequestContext alice = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName(clientAddress))
            .build();
        assertEquals(List.of(expected), authorizer.authorize(alice, List.of(newAction(READ, TOPIC, "foo"))));
        assertEquals(expected, authorizer.authorizeByResourceType(alice, READ, TOPIC));
    }

    @Test
    public void testOverlappingCidrWithWildcardAllow() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAclWithId allowAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "*", READ, ALLOW));
        StandardAclWithId denyAcl = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.1.0/24", READ, DENY));
        authorizer.addAcl(allowAcl.id(), allowAcl.acl());
        authorizer.addAcl(denyAcl.id(), denyAcl.acl());

        AuthorizableRequestContext aliceInDenyRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.1.100"))
            .build();
        assertEquals(List.of(DENIED),
            authorizer.authorize(aliceInDenyRange, List.of(newAction(READ, TOPIC, "foo"))),
            "DENY CIDR must override wildcard ALLOW");

        AuthorizableRequestContext aliceOutsideDenyRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.2.100"))
            .build();
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(aliceOutsideDenyRange, List.of(newAction(READ, TOPIC, "foo"))),
            "Client outside DENY CIDR with wildcard ALLOW must be allowed");
    }

    @Test
    public void testOverlappingCidrSamePermissionBothAllow() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAclWithId broadAllow = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.0.0/8", READ, ALLOW));
        StandardAclWithId narrowAllow = withId(new StandardAcl(
            TOPIC, "foo", LITERAL, "User:alice", "10.0.1.0/24", READ, ALLOW));
        authorizer.addAcl(broadAllow.id(), broadAllow.acl());
        authorizer.addAcl(narrowAllow.id(), narrowAllow.acl());

        AuthorizableRequestContext aliceInBothRanges = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.1.5"))
            .build();
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(aliceInBothRanges, List.of(newAction(READ, TOPIC, "foo"))),
            "Overlapping ALLOW CIDRs should both result in ALLOWED");

        AuthorizableRequestContext aliceInBroadOnly = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "alice"))
            .setClientAddress(InetAddress.getByName("10.0.2.1"))
            .build();
        assertEquals(List.of(ALLOWED),
            authorizer.authorize(aliceInBroadOnly, List.of(newAction(READ, TOPIC, "foo"))),
            "Client in only the broad ALLOW /8 should be allowed");
    }

    @Test
    public void testAuthorizeByResourceTypeWithCidrHost() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();

        StandardAclWithId cidrAcl = withId(new StandardAcl(
            TOPIC, "test-topic", LITERAL, "User:bob",
            "192.168.1.0/24", WRITE, ALLOW));
        authorizer.addAcl(cidrAcl.id(), cidrAcl.acl());

        // Client within the CIDR range should be allowed
        AuthorizableRequestContext bobInRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
            .setClientAddress(InetAddress.getByName("192.168.1.50"))
            .build();
        assertEquals(ALLOWED,
            authorizer.authorizeByResourceType(bobInRange, WRITE, TOPIC),
            "Client within CIDR range should be allowed by authorizeByResourceType");

        // Client outside the CIDR range should be denied
        AuthorizableRequestContext bobOutOfRange = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(new KafkaPrincipal(USER_TYPE, "bob"))
            .setClientAddress(InetAddress.getByName("10.0.0.1"))
            .build();
        assertEquals(DENIED,
            authorizer.authorizeByResourceType(bobOutOfRange, WRITE, TOPIC),
            "Client outside CIDR range should be denied by authorizeByResourceType");
    }

    @Test
    public void testMatchesPrincipalEdgeCases() {
        KafkaPrincipal alice = new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "alice");
        assertTrue(StandardAuthorizerData.matchesPrincipal("User:alice", alice));
        assertTrue(StandardAuthorizerData.matchesPrincipal("User:*", alice));
        assertFalse(StandardAuthorizerData.matchesPrincipal("User:alic", alice));
        assertFalse(StandardAuthorizerData.matchesPrincipal("User:alice2", alice));
        assertFalse(StandardAuthorizerData.matchesPrincipal("Group:alice", alice));
        assertFalse(StandardAuthorizerData.matchesPrincipal("User:carol", alice));
        assertFalse(StandardAuthorizerData.matchesPrincipal("Role:alice", alice));

        KafkaPrincipal colonInName = new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "cn=a:b");
        assertTrue(StandardAuthorizerData.matchesPrincipal("User:cn=a:b", colonInName));
        assertFalse(StandardAuthorizerData.matchesPrincipal("User:cn=a", colonInName));

        KafkaPrincipal colonInType = new KafkaPrincipal("a:b", "c");
        assertFalse(StandardAuthorizerData.matchesPrincipal("a:b:c", colonInType));

        assertThrows(IllegalStateException.class,
            () -> StandardAuthorizerData.matchesPrincipal("malformedPrincipal", alice));
    }

    @Test
    public void testWildcardAclAddAndRemoveTracking() throws Exception {
        StandardAuthorizer authorizer = createAndInitializeStandardAuthorizer();
        Uuid wildcardId = Uuid.randomUuid();
        authorizer.addAcl(wildcardId, new StandardAcl(TOPIC, "*", LITERAL, "User:alice", "*", READ, ALLOW));

        List<Action> actions = List.of(
            newAction(READ, TOPIC, "topic-a"),
            newAction(READ, TOPIC, "topic-b")
        );
        assertEquals(List.of(ALLOWED, ALLOWED), authorizer.authorize(newRequestContext("alice"), actions));
        assertEquals(List.of(DENIED, DENIED), authorizer.authorize(newRequestContext("bob"), actions));

        authorizer.removeAcl(wildcardId);
        assertEquals(List.of(DENIED, DENIED), authorizer.authorize(newRequestContext("alice"), actions));
    }

    @Test
    public void testBatchAuthorizeEmptyAndSuperUserSubclass() throws Exception {
        StandardAuthorizer authorizer = new StandardAuthorizer();
        authorizer.withPluginMetrics(new PluginMetricsImpl(new Metrics(), Map.of()));
        authorizer.configure(Map.of(
            SUPER_USERS_CONFIG, "User:super1",
            ALLOW_EVERYONE_IF_NO_ACL_IS_FOUND_CONFIG, "false"
        ));
        // Empty actions should succeed even before initial load completes.
        assertEquals(List.of(), authorizer.authorize(newRequestContext("alice"), List.of()));

        // Custom KafkaPrincipal subclass matching a configured superuser should be allowed.
        KafkaPrincipal customSuper = new KafkaPrincipal(KafkaPrincipal.USER_TYPE, "super1") { };
        AuthorizableRequestContext superCtx = new MockAuthorizableRequestContext.Builder()
            .setPrincipal(customSuper)
            .setClientAddress(InetAddress.getByName("127.0.0.1"))
            .build();
        List<Action> actions = List.of(
            newAction(WRITE, TOPIC, "t1"),
            newAction(READ, GROUP, "g1")
        );
        assertEquals(List.of(ALLOWED, ALLOWED), authorizer.authorize(superCtx, actions));
    }
}
