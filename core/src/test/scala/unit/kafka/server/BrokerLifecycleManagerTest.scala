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

import java.io.File
import java.util
import java.util.{Collections, OptionalLong, Properties}
import kafka.utils.TestUtils
import org.apache.kafka.common.Node
import org.apache.kafka.common.Uuid
import org.apache.kafka.common.message.{BrokerHeartbeatResponseData, BrokerRegistrationResponseData}
import org.apache.kafka.common.protocol.{ApiKeys, Errors}
import org.apache.kafka.common.requests.{AbstractRequest, AbstractResponse, BrokerHeartbeatRequest, BrokerHeartbeatResponse, BrokerRegistrationRequest, BrokerRegistrationResponse}
import org.apache.kafka.metadata.BrokerState
import org.apache.kafka.raft.{KRaftConfigs, QuorumConfig}
import org.apache.kafka.server.config.ServerLogConfigs
import org.apache.kafka.server.BrokerLifecycleManager
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{AfterEach, Test, Timeout}

import java.util.concurrent.{CompletableFuture, Future}
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters._

@Timeout(value = 12)
class BrokerLifecycleManagerTest {
  private var manager: BrokerLifecycleManager = null
  private val logDirs: util.Map[String, Uuid] = util.Map.of(
    "/var/data",
    Uuid.fromString("oFoTeS9QT0aAyCyH41v45A")
  )
  private val oldestRegistrationRequestHeaderVersion =
    ApiKeys.BROKER_REGISTRATION.requestHeaderVersion(ApiKeys.BROKER_REGISTRATION.oldestVersion)
  private val latestRegistrationRequestHeaderVersion =
    ApiKeys.BROKER_REGISTRATION.requestHeaderVersion(ApiKeys.BROKER_REGISTRATION.latestVersion)
  private val oldestHeartbeatRequestHeaderVersion =
    ApiKeys.BROKER_HEARTBEAT.requestHeaderVersion(ApiKeys.BROKER_HEARTBEAT.oldestVersion)
  private val latestHeartbeatRequestHeaderVersion =
    ApiKeys.BROKER_HEARTBEAT.requestHeaderVersion(ApiKeys.BROKER_HEARTBEAT.latestVersion)

  @AfterEach
  def tearDown(): Unit = {
    if (manager != null) {
      manager.close()
    }
  }

  def configProperties = {
    val properties = new Properties()
    properties.setProperty(ServerLogConfigs.LOG_DIRS_CONFIG, "/tmp/foo")
    properties.setProperty(KRaftConfigs.PROCESS_ROLES_CONFIG, "broker")
    properties.setProperty(KRaftConfigs.NODE_ID_CONFIG, "1")
    properties.setProperty(QuorumConfig.QUORUM_VOTERS_CONFIG, s"2@localhost:9093")
    properties.setProperty(KRaftConfigs.CONTROLLER_LISTENER_NAMES_CONFIG, "SSL")
    properties.setProperty(KRaftConfigs.INITIAL_BROKER_REGISTRATION_TIMEOUT_MS_CONFIG, "300000")
    properties.setProperty(KRaftConfigs.BROKER_HEARTBEAT_INTERVAL_MS_CONFIG, "100")
    properties
  }

  @Test
  def testCreateAndClose(): Unit = {
    val context = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(context.config, context.time, "create-and-close-", logDirs)
    manager.close()
  }

  @Test
  def testCreateStartAndClose(): Unit = {
    val context = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(context.config, context.time, "create-start-and-close-", logDirs)
    assertEquals(BrokerState.NOT_RUNNING, manager.state)
    manager.start(() => context.highestMetadataOffset.get(),
      context.mockChannelManager, context.clusterId, context.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    TestUtils.retry(60000) {
      assertEquals(BrokerState.STARTING, manager.state)
    }
    manager.close()
    assertEquals(BrokerState.SHUTTING_DOWN, manager.state)
  }

  @Test
  def testSuccessfulRegistration(): Unit = {
    val context = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(context.config, context.time, "successful-registration-", logDirs)
    val controllerNode = new Node(3000, "localhost", 8021)
    context.controllerNodeProvider.node.set(controllerNode)
    manager.start(() => context.highestMetadataOffset.get(),
      context.mockChannelManager, context.clusterId, context.advertisedListeners,
      Collections.emptyMap(), OptionalLong.of(10L))
    TestUtils.retry(60000) {
      assertEquals(1, context.mockChannelManager.unsentQueue.size)
      assertEquals(10L, context.mockChannelManager.unsentQueue.getFirst.request.build().asInstanceOf[BrokerRegistrationRequest].data().previousBrokerEpoch())
    }
    context.mockClient.prepareResponseFrom(new BrokerRegistrationResponse(
      new BrokerRegistrationResponseData().setBrokerEpoch(1000)), controllerNode)
    TestUtils.retry(10000) {
      context.poll()
      assertEquals(1000L, manager.brokerEpoch)
    }
  }

  @Test
  def testRegistrationTimeout(): Unit = {
    val context = new RegistrationTestContext(configProperties)
    val controllerNode = new Node(3000, "localhost", 8021)
    manager = new BrokerLifecycleManager(context.config, context.time, "registration-timeout-", logDirs)
    context.controllerNodeProvider.node.set(controllerNode)
    def newDuplicateRegistrationResponse(): Unit = {
      context.mockClient.prepareResponseFrom(new BrokerRegistrationResponse(
        new BrokerRegistrationResponseData().
          setErrorCode(Errors.DUPLICATE_BROKER_REGISTRATION.code())), controllerNode)
      context.mockChannelManager.poll()
    }
    newDuplicateRegistrationResponse()
    assertEquals(1, context.mockClient.futureResponses().size)
    manager.start(() => context.highestMetadataOffset.get(),
      context.mockChannelManager, context.clusterId, context.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    // We should send the first registration request and get a failure immediately
    TestUtils.retry(60000) {
      context.poll()
      assertEquals(0, context.mockClient.futureResponses().size)
    }
    // Verify that we resend the registration request.
    newDuplicateRegistrationResponse()
    TestUtils.retry(60000) {
      context.time.sleep(100)
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(0, context.mockClient.futureResponses().size)
    }
    // Verify that we time out eventually.
    context.time.sleep(300000)
    TestUtils.retry(60000) {
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(BrokerState.SHUTTING_DOWN, manager.state)
      assertTrue(manager.initialCatchUpFuture.isCompletedExceptionally)
      assertEquals(-1L, manager.brokerEpoch)
    }
  }

  @Test
  def testControlledShutdown(): Unit = {
    val context = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(context.config, context.time, "controlled-shutdown-", logDirs)
    val controllerNode = new Node(3000, "localhost", 8021)
    context.controllerNodeProvider.node.set(controllerNode)
    context.mockClient.prepareResponseFrom(new BrokerRegistrationResponse(
      new BrokerRegistrationResponseData().setBrokerEpoch(1000)), controllerNode)
    context.mockClient.prepareResponseFrom(new BrokerHeartbeatResponse(
      new BrokerHeartbeatResponseData().setIsCaughtUp(true)), controllerNode)
    manager.start(() => context.highestMetadataOffset.get(),
      context.mockChannelManager, context.clusterId, context.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    TestUtils.retry(10000) {
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(BrokerState.RECOVERY, manager.state)
    }
    context.mockClient.prepareResponseFrom(new BrokerHeartbeatResponse(
      new BrokerHeartbeatResponseData().setIsFenced(false)), controllerNode)
    context.time.sleep(20)
    TestUtils.retry(10000) {
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(BrokerState.RUNNING, manager.state)
    }
    manager.beginControlledShutdown()
    TestUtils.retry(10000) {
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(BrokerState.PENDING_CONTROLLED_SHUTDOWN, manager.state)
      assertTrue(context.mockClient.hasInFlightRequests)
    }

    context.mockClient.respond(
      (body: AbstractRequest) => {
        body match {
          case heartbeatRequest: BrokerHeartbeatRequest =>
            assertTrue(heartbeatRequest.data.wantShutDown)
            true
          case _ =>
            false
        }
      },
      new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData().setShouldShutDown(true))
    )

    TestUtils.retry(10000) {
      context.poll()
      manager.eventQueue.wakeup()
      assertEquals(BrokerState.SHUTTING_DOWN, manager.state)
    }
    manager.controlledShutdownFuture.get()
  }

  def prepareResponse[T<:AbstractRequest](ctx: RegistrationTestContext, response: AbstractResponse): Future[T] = {
    val result = new CompletableFuture[T]()
    ctx.mockClient.prepareResponseFrom(
      (body: AbstractRequest) => result.complete(body.asInstanceOf[T]),
      response,
      ctx.controllerNodeProvider.node.get
    )
    result
  }

  def poll[T](ctx: RegistrationTestContext, manager: BrokerLifecycleManager, future: Future[T]): T = {
    while (ctx.mockChannelManager.unsentQueue.isEmpty) {
      // Cancel a potential timeout event, so it doesn't get activated if we advance the clock too much
      manager.eventQueue.cancelDeferred("initialRegistrationTimeout")

      // If the manager is idling until scheduled events we need to advance the clock
      if (manager.eventQueue.firstDeferredIfIdling().isPresent)
        ctx.time.sleep(5)
      manager.eventQueue.wakeup()
    }
    while (!future.isDone) {
      ctx.poll()
    }
    future.get
  }

  @Test
  def testAlwaysSendsAccumulatedOfflineDirs(): Unit = {
    val ctx = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "offline-dirs-sent-in-heartbeat-", logDirs)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val registration = prepareResponse(ctx, new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(1000)))
    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    poll(ctx, manager, registration)

    def nextHeartbeatDirs(): Set[String] =
      poll(ctx, manager, prepareResponse[BrokerHeartbeatRequest](ctx, new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData())))
        .data().offlineLogDirs().asScala.map(_.toString).toSet
    assertEquals(Set.empty, nextHeartbeatDirs())
    manager.propagateDirectoryFailure(Uuid.fromString("h3sC4Yk-Q9-fd0ntJTocCA"), Integer.MAX_VALUE)
    assertEquals(Set("h3sC4Yk-Q9-fd0ntJTocCA"), nextHeartbeatDirs())
    manager.propagateDirectoryFailure(Uuid.fromString("ej8Q9_d2Ri6FXNiTxKFiow"), Integer.MAX_VALUE)
    assertEquals(Set("h3sC4Yk-Q9-fd0ntJTocCA", "ej8Q9_d2Ri6FXNiTxKFiow"), nextHeartbeatDirs())
    manager.propagateDirectoryFailure(Uuid.fromString("1iF76HVNRPqC7Y4r6647eg"), Integer.MAX_VALUE)
    assertEquals(Set("h3sC4Yk-Q9-fd0ntJTocCA", "ej8Q9_d2Ri6FXNiTxKFiow", "1iF76HVNRPqC7Y4r6647eg"), nextHeartbeatDirs())
  }

  @Test
  def testRegistrationIncludesDirs(): Unit = {
    val dirs = util.Map.of("/dir1", Uuid.fromString("ad5FLIeCTnaQdai5vOjeng"), "/dir2", Uuid.fromString("ybdzUKmYSLK6oiIpI6CPlw"))
    val ctx = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "registration-includes-dirs-", dirs)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val registration = prepareResponse(ctx, new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(1000)))

    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    val request = poll(ctx, manager, registration).asInstanceOf[BrokerRegistrationRequest]

    assertEquals(new util.HashSet(dirs.values()), new util.HashSet(request.data.logDirs()))
  }

  @Test
  def testKraftJBODMetadataVersionUpdateEvent(): Unit = {
    val ctx = new RegistrationTestContext(configProperties)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "jbod-metadata-version-update", logDirs)

    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.of(10L))

    def doPoll[T<:AbstractRequest](response: AbstractResponse) = poll(ctx, manager, prepareResponse[T](ctx, response))
    def nextHeartbeatRequest() = doPoll[AbstractRequest](new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData()))
    def nextRegistrationRequest(epoch: Long) =
      doPoll[BrokerRegistrationRequest](new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(epoch)))

    // Broker registers and response sets epoch to 1000L
    assertEquals(10L, nextRegistrationRequest(1000L).data().previousBrokerEpoch())

    nextHeartbeatRequest() // poll for next request as way to synchronize with the new value into brokerEpoch
    assertEquals(1000L, manager.brokerEpoch)

    // Trigger JBOD MV update
    manager.resendBrokerRegistration()

    // Accept new registration, response sets epoch to 1200
    nextRegistrationRequest(1200L)

    nextHeartbeatRequest()
    assertEquals(1200L, manager.brokerEpoch)
  }

  @Test
  def testRelativeCordonedLogDirsIncludedInHeartbeatAfterInitialCatchUp(): Unit = {
    val relativeLogDir = "relative-log-dir"
    val logDirId = Uuid.fromString("ad5FLIeCTnaQdai5vOjeng")
    val props = configProperties
    props.setProperty(ServerLogConfigs.LOG_DIRS_CONFIG, relativeLogDir)
    props.setProperty(ServerLogConfigs.CORDONED_LOG_DIRS_CONFIG, relativeLogDir)

    val ctx = new RegistrationTestContext(props)
    val logDirIdsByAbsolutePath = util.Map.of(new File(relativeLogDir).getAbsolutePath, logDirId)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "relative-cordoned-dirs-sent-in-heartbeat-",
      logDirIdsByAbsolutePath, () => {}, () => true,
      () => latestRegistrationRequestHeaderVersion, () => latestHeartbeatRequestHeaderVersion)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val registration = prepareResponse(ctx, new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(1000)))
    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    poll(ctx, manager, registration)

    // This request is created before the response indicating catch-up is processed.
    val beforeCatchUp = poll(ctx, manager, prepareResponse[BrokerHeartbeatRequest](ctx,
      new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData().setIsCaughtUp(true))))
    assertNull(beforeCatchUp.data().cordonedLogDirs())

    // The next request reflects the broker having processed the catch-up response.
    val afterCatchUp = poll(ctx, manager, prepareResponse[BrokerHeartbeatRequest](ctx,
      new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData())))
    assertEquals(Set(logDirId), afterCatchUp.data().cordonedLogDirs().asScala.toSet)
  }

  @Test
  def testCordonedLogDirs(): Unit = {
    val ctx = new RegistrationTestContext(configProperties)
    var enabled = false
    def cordonedLogDirsEnabled(): Boolean  = {
      enabled
    }
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "cordoned-dirs-sent-in-heartbeat-", logDirs,
      () => {}, () => cordonedLogDirsEnabled(),
      () => latestRegistrationRequestHeaderVersion, () => latestHeartbeatRequestHeaderVersion)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val registration = prepareResponse(ctx, new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(1000)))
    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    poll(ctx, manager, registration)

    def nextHeartbeatDirs(): Set[Uuid] =
      nextRequest().data().cordonedLogDirs().asScala.toSet

    def nextRequest(): BrokerHeartbeatRequest =
      poll(ctx, manager, prepareResponse[BrokerHeartbeatRequest](ctx, new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData().setIsCaughtUp(true))))

    while (!manager.initialCatchUpFuture().isDone) {
      nextRequest()
    }
    assertNull(nextRequest().data().cordonedLogDirs())

    val dir1 = Uuid.randomUuid()
    val dir2 = Uuid.randomUuid()
    manager.propagateDirectoryCordoned(util.Set.of(dir1))
    assertNull(nextRequest().data().cordonedLogDirs())

    enabled = true
    manager.propagateDirectoryCordoned(util.Set.of(dir1))
    assertEquals(Set(dir1), nextHeartbeatDirs())
    manager.propagateDirectoryCordoned(util.Set.of(dir2))
    assertEquals(Set(dir2), nextHeartbeatDirs())
    manager.propagateDirectoryCordoned(util.Set.of(dir1, dir2))
    assertEquals(Set(dir1, dir2), nextHeartbeatDirs())
    manager.propagateDirectoryCordoned(util.Set.of())
    assertEquals(Set(), nextHeartbeatDirs())
  }

  @Test
  def testBrokerRegistrationRequestVersionFollowsRequestHeaderVersionChange(): Unit = {
    val ctx = new RegistrationTestContext(configProperties)
    val requestHeaderVersion = new AtomicReference[java.lang.Short](oldestRegistrationRequestHeaderVersion)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "registration-request-header-version-", logDirs,
      () => {}, () => false, () => requestHeaderVersion.get, () => latestHeartbeatRequestHeaderVersion)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val failedRegistration = prepareResponse[BrokerRegistrationRequest](ctx, new BrokerRegistrationResponse(
      new BrokerRegistrationResponseData().setErrorCode(Errors.DUPLICATE_BROKER_REGISTRATION.code())))
    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    var requestVersion = poll(ctx, manager, failedRegistration).version
    assertEquals(ApiKeys.BROKER_REGISTRATION.latestVersionForRequestHeader(oldestRegistrationRequestHeaderVersion), requestVersion)
    assertEquals(oldestRegistrationRequestHeaderVersion, ApiKeys.BROKER_REGISTRATION.requestHeaderVersion(requestVersion))

    // The registration failed, so it is retried
    requestHeaderVersion.set(latestRegistrationRequestHeaderVersion)
    val registration = prepareResponse[BrokerRegistrationRequest](ctx, new BrokerRegistrationResponse(
      new BrokerRegistrationResponseData().setBrokerEpoch(1000)))
    requestVersion = poll(ctx, manager, registration).version
    assertEquals(ApiKeys.BROKER_REGISTRATION.latestVersionForRequestHeader(latestRegistrationRequestHeaderVersion), requestVersion)
    assertEquals(latestRegistrationRequestHeaderVersion, ApiKeys.BROKER_REGISTRATION.requestHeaderVersion(requestVersion))
  }

  @Test
  def testBrokerHeartbeatRequestVersionFollowsRequestHeaderVersionChange(): Unit = {
    val ctx = new RegistrationTestContext(configProperties)
    val requestHeaderVersion = new AtomicReference[java.lang.Short](oldestHeartbeatRequestHeaderVersion)
    manager = new BrokerLifecycleManager(ctx.config, ctx.time, "heartbeat-request-header-version-", logDirs,
      () => {}, () => false, () => latestRegistrationRequestHeaderVersion, () => requestHeaderVersion.get)
    val controllerNode = new Node(3000, "localhost", 8021)
    ctx.controllerNodeProvider.node.set(controllerNode)

    val registration = prepareResponse(ctx, new BrokerRegistrationResponse(new BrokerRegistrationResponseData().setBrokerEpoch(1000)))
    manager.start(() => ctx.highestMetadataOffset.get(),
      ctx.mockChannelManager, ctx.clusterId, ctx.advertisedListeners,
      Collections.emptyMap(), OptionalLong.empty())
    poll(ctx, manager, registration)

    def nextHeartbeatVersion(): Short =
      poll(ctx, manager, prepareResponse[BrokerHeartbeatRequest](ctx, new BrokerHeartbeatResponse(new BrokerHeartbeatResponseData()))).version

    var requestVersion = nextHeartbeatVersion()
    assertEquals(ApiKeys.BROKER_HEARTBEAT.latestVersionForRequestHeader(oldestHeartbeatRequestHeaderVersion), requestVersion)
    assertEquals(oldestHeartbeatRequestHeaderVersion, ApiKeys.BROKER_HEARTBEAT.requestHeaderVersion(requestVersion))

    requestHeaderVersion.set(latestHeartbeatRequestHeaderVersion)
    requestVersion = nextHeartbeatVersion()
    assertEquals(ApiKeys.BROKER_HEARTBEAT.latestVersionForRequestHeader(latestHeartbeatRequestHeaderVersion), requestVersion)
    assertEquals(latestHeartbeatRequestHeaderVersion, ApiKeys.BROKER_HEARTBEAT.requestHeaderVersion(requestVersion))
  }
}
