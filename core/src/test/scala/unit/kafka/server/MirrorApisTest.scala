/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.server

import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.errors.{ClusterMirrorAuthorizationException, InvalidRequestException, UnsupportedVersionException}
import org.apache.kafka.common.internals.Plugin
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.requests.RequestHeader
import org.apache.kafka.common.resource.{PatternType, ResourcePattern, ResourceType}
import org.apache.kafka.network.Request
import org.apache.kafka.server.{AuthHelper, ProcessRole}
import org.apache.kafka.server.authorizer.{Action, AuthorizationResult, Authorizer}
import org.apache.kafka.network.SocketServerConfigs
import org.apache.kafka.raft.{KRaftConfigs, QuorumConfig}
import org.apache.kafka.server.common.{FinalizedFeatures, MetadataVersion, MirrorVersion}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, verify, verifyNoMoreInteractions, when}
import org.mockito.{ArgumentMatchers, Mockito}

import java.util
import java.util.Properties
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters.RichOption

class MirrorApisTest {
  private val nodeId = 1
  private val mirrorName = "mirror-a"

  private def features(enabled: Boolean): FinalizedFeatures =
    FinalizedFeatures.of(MetadataVersion.latestTesting(),
      util.Map.of(MirrorVersion.FEATURE_NAME,
        Short.box(if (enabled) MirrorVersion.MV_1.featureLevel() else MirrorVersion.MV_0.featureLevel())),
      0)

  private def config: KafkaConfig = {
    val props = new Properties()
    props.put(KRaftConfigs.NODE_ID_CONFIG, nodeId: java.lang.Integer)
    props.put(KRaftConfigs.PROCESS_ROLES_CONFIG, "controller")
    props.put(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, "CONTROLLER")
    props.put(SocketServerConfigs.LISTENERS_CONFIG, "CONTROLLER://:9092")
    props.put(QuorumConfig.QUORUM_VOTERS_CONFIG, s"$nodeId@localhost:9092")
    new KafkaConfig(props)
  }

  private def mirrorApis(authorizer: Option[Authorizer], enabled: Boolean): MirrorApis =
    new MirrorApis(
      new AuthHelper(authorizer.map(Plugin.wrapInstance(_, null, "authorizer.class.name")).toJava),
      () => features(enabled),
      ProcessRole.ControllerRole,
      config)

  private def forwardedRequest(forwarded: Boolean = true): Request = {
    val request = mock(classOf[Request])
    when(request.isForwarded).thenReturn(forwarded)
    when(request.header).thenReturn(new RequestHeader(ApiKeys.UPDATE_FEATURES, 0, "client", 0))
    request
  }

  private def mirrorAction(): util.List[Action] = util.List.of(new Action(AclOperation.ALTER,
    new ResourcePattern(ResourceType.CLUSTER_MIRROR, mirrorName, PatternType.LITERAL), 1, true, true))

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testDisabledError(enabled: Boolean): Unit = {
    val error = mirrorApis(None, enabled).disabledError(forwardedRequest())
    assertEquals(enabled, error.isEmpty)
    if (!enabled) {
      assertEquals(Errors.UNSUPPORTED_VERSION, error.get.error)
      assertEquals("Cluster Mirroring requires mirror.version >= 1.", error.get.message)
    }
  }

  @Test
  def testAuthorizeMirrorRequestPasses(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(), ArgumentMatchers.eq(mirrorAction())))
      .thenReturn(util.List.of(AuthorizationResult.ALLOWED))
    val request = forwardedRequest()
    mirrorApis(Some(authorizer), enabled = true).authorizeMirrorRequest(request, mirrorName)
    verify(authorizer).authorize(any(), ArgumentMatchers.eq(mirrorAction()))
    verifyNoMoreInteractions(authorizer)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(false, true))
  def testAuthorizeMirrorRequestChecksAuthorizationBeforeFeature(enabled: Boolean): Unit = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(), ArgumentMatchers.eq(mirrorAction())))
      .thenReturn(util.List.of(AuthorizationResult.DENIED))
    val request = forwardedRequest()
    val error = assertThrows(classOf[ClusterMirrorAuthorizationException],
      () => mirrorApis(Some(authorizer), enabled).authorizeMirrorRequest(request, mirrorName))
    assertEquals(s"Request $request needs ALTER permission on ClusterMirror:$mirrorName.", error.getMessage)
  }

  @Test
  def testAuthorizeMirrorRequestDisabled(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(), ArgumentMatchers.eq(mirrorAction())))
      .thenReturn(util.List.of(AuthorizationResult.ALLOWED))
    val error = assertThrows(classOf[UnsupportedVersionException],
      () => mirrorApis(Some(authorizer), enabled = false).authorizeMirrorRequest(forwardedRequest(), mirrorName))
    assertEquals("Cluster Mirroring requires mirror.version >= 1.", error.getMessage)
  }

  @Test
  def testAuthorizeMirrorRequestChecksFeatureBeforeForwarding(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(), ArgumentMatchers.eq(mirrorAction())))
      .thenReturn(util.List.of(AuthorizationResult.ALLOWED))
    assertThrows(classOf[UnsupportedVersionException],
      () => mirrorApis(Some(authorizer), enabled = false)
        .authorizeMirrorRequest(forwardedRequest(forwarded = false), mirrorName))
  }

  @Test
  def testAuthorizeMirrorRequestNotForwarded(): Unit = {
    val error = assertThrows(classOf[InvalidRequestException],
      () => mirrorApis(None, enabled = true).authorizeMirrorRequest(forwardedRequest(forwarded = false), mirrorName))
    assertEquals("This request must be sent to a broker, not directly to the controller.", error.getMessage)
  }

  @Test
  def testAuthorizedTopicsBatchesIntoOneCall(): Unit = {
    val authorizer = mock(classOf[Authorizer])
    when(authorizer.authorize(any(), any[util.List[Action]]())).thenAnswer { invocation =>
      invocation.getArgument(1).asInstanceOf[util.List[Action]].asScala.map { action =>
        if (action.resourcePattern.name == "topic-b") AuthorizationResult.DENIED else AuthorizationResult.ALLOWED
      }.asJava
    }
    val authorized = mirrorApis(Some(authorizer), enabled = true)
      .authorizedTopics(forwardedRequest(), util.List.of("topic-a", "topic-b"), (name: String) => name)
    assertEquals(util.Set.of("topic-a"), authorized)
    // One authorize call for the whole batch rather than one per topic.
    verify(authorizer, Mockito.times(1)).authorize(any(), any[util.List[Action]]())
  }

  @Test
  def testAuthorizedTopicsWithoutAuthorizer(): Unit = {
    val authorized = mirrorApis(None, enabled = true)
      .authorizedTopics(forwardedRequest(), util.List.of("topic-a", "topic-b"), (name: String) => name)
    assertEquals(util.Set.of("topic-a", "topic-b"), authorized)
  }
}
