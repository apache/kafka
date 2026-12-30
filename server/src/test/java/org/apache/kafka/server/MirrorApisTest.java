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
package org.apache.kafka.server;

import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.ClusterMirrorAuthorizationException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.Plugin;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.network.Request;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.common.FinalizedFeatures;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.common.MirrorVersion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class MirrorApisTest {
    private static final String MIRROR_NAME = "mirror-a";

    private MirrorApis mirrorApis(Authorizer authorizer, boolean enabled) {
        short level = enabled ? MirrorVersion.MV_1.featureLevel() : MirrorVersion.MV_0.featureLevel();
        FinalizedFeatures features = FinalizedFeatures.of(MetadataVersion.latestTesting(),
            Map.of(MirrorVersion.FEATURE_NAME, level), 0);
        Optional<Plugin<Authorizer>> plugin = Optional.ofNullable(authorizer)
            .map(a -> Plugin.wrapInstance(a, null, "authorizer.class.name"));
        return new MirrorApis(new AuthHelper(plugin), () -> features, ProcessRole.ControllerRole, 1);
    }

    private Request request(boolean forwarded) {
        Request request = mock(Request.class);
        when(request.isForwarded()).thenReturn(forwarded);
        when(request.header()).thenReturn(new RequestHeader(ApiKeys.UPDATE_FEATURES, (short) 0, "client", 0));
        return request;
    }

    private List<Action> mirrorAction(AclOperation operation) {
        return List.of(new Action(operation,
            new ResourcePattern(ResourceType.CLUSTER_MIRROR, MIRROR_NAME, PatternType.LITERAL), 1, true, true));
    }

    private Authorizer authorizer(AclOperation operation, AuthorizationResult result) {
        Authorizer authorizer = mock(Authorizer.class);
        when(authorizer.authorize(any(), eq(mirrorAction(operation)))).thenReturn(List.of(result));
        return authorizer;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDisabledError(boolean enabled) {
        Optional<ApiError> error = mirrorApis(null, enabled).disabledError(request(true));
        assertEquals(enabled, error.isEmpty());
        if (!enabled) {
            assertEquals(Errors.UNSUPPORTED_VERSION, error.get().error());
            assertEquals("Cluster Mirroring requires mirror.version >= 1.", error.get().message());
        }
    }

    @ParameterizedTest
    @EnumSource(value = AclOperation.class, names = {"ALTER", "CREATE", "DESCRIBE"})
    public void testAuthorizeMirrorRequestPasses(AclOperation operation) {
        Authorizer authorizer = authorizer(operation, AuthorizationResult.ALLOWED);
        mirrorApis(authorizer, true).authorizeMirrorRequest(request(true), operation, MIRROR_NAME);
        verify(authorizer).authorize(any(), eq(mirrorAction(operation)));
        verifyNoMoreInteractions(authorizer);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAuthorizeMirrorRequestChecksAuthorizationBeforeFeature(boolean enabled) {
        Request request = request(true);
        ClusterMirrorAuthorizationException error = assertThrows(ClusterMirrorAuthorizationException.class,
            () -> mirrorApis(authorizer(AclOperation.CREATE, AuthorizationResult.DENIED), enabled)
                .authorizeMirrorRequest(request, AclOperation.CREATE, MIRROR_NAME));
        assertEquals("Request " + request + " needs CREATE permission on ClusterMirror:" + MIRROR_NAME + ".",
            error.getMessage());
    }

    @Test
    public void testAuthorizeMirrorRequestDisabled() {
        UnsupportedVersionException error = assertThrows(UnsupportedVersionException.class,
            () -> mirrorApis(authorizer(AclOperation.ALTER, AuthorizationResult.ALLOWED), false).authorizeMirrorRequest(request(true), AclOperation.ALTER, MIRROR_NAME));
        assertEquals("Cluster Mirroring requires mirror.version >= 1.", error.getMessage());
    }

    @Test
    public void testAuthorizeMirrorRequestChecksFeatureBeforeForwarding() {
        assertThrows(UnsupportedVersionException.class,
            () -> mirrorApis(authorizer(AclOperation.ALTER, AuthorizationResult.ALLOWED), false).authorizeMirrorRequest(request(false), AclOperation.ALTER, MIRROR_NAME));
    }

    @Test
    public void testAuthorizeMirrorRequestNotForwarded() {
        InvalidRequestException error = assertThrows(InvalidRequestException.class,
            () -> mirrorApis(null, true).authorizeMirrorRequest(request(false), AclOperation.ALTER, MIRROR_NAME));
        assertEquals("This request must be sent to a broker, not directly to the controller.", error.getMessage());
    }

    @ParameterizedTest
    @EnumSource(value = AclOperation.class, names = {"ALTER_CONFIGS", "DESCRIBE_CONFIGS"})
    public void testAuthorizedTopicsBatchesIntoOneCall(AclOperation operation) {
        Authorizer authorizer = mock(Authorizer.class);
        when(authorizer.authorize(any(), anyList())).thenAnswer(invocation -> {
            List<Action> actions = invocation.getArgument(1);
            return actions.stream()
                .map(action -> action.resourcePattern().name().equals("topic-b")
                    ? AuthorizationResult.DENIED : AuthorizationResult.ALLOWED)
                .toList();
        });
        Set<String> authorized = mirrorApis(authorizer, true)
            .authorizedTopics(request(true), operation, List.of("topic-a", "topic-b"), name -> name);
        assertEquals(Set.of("topic-a"), authorized);
        // One authorize call for the whole batch rather than one per topic.
        ArgumentCaptor<List<Action>> actions = ArgumentCaptor.captor();
        verify(authorizer, times(1)).authorize(any(), actions.capture());
        assertEquals(List.of(operation, operation),
            actions.getValue().stream().map(Action::operation).toList());
    }

    @Test
    public void testAuthorizedTopicsWithoutAuthorizer() {
        assertEquals(Set.of("topic-a", "topic-b"), mirrorApis(null, true)
            .authorizedTopics(request(true), AclOperation.ALTER_CONFIGS, List.of("topic-a", "topic-b"), name -> name));
    }
}
