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

import kafka.utils.Logging
import org.apache.kafka.common.acl.AclOperation.{ALTER, ALTER_CONFIGS}
import org.apache.kafka.common.errors.{ClusterMirrorAuthorizationException, InvalidRequestException, UnsupportedVersionException}
import org.apache.kafka.common.protocol.Errors.UNSUPPORTED_VERSION
import org.apache.kafka.common.requests.ApiError
import org.apache.kafka.common.resource.ResourceType.{CLUSTER_MIRROR, TOPIC}
import org.apache.kafka.network.Request
import org.apache.kafka.server.{AuthHelper, ProcessRole}
import org.apache.kafka.server.common.{FinalizedFeatures, MirrorVersion}

import java.util
import java.util.function.Supplier

/**
 * Setup shared by the cluster mirroring requests of KIP-1279.
 */
class MirrorApis(authHelper: AuthHelper,
                 finalizedFeatures: Supplier[FinalizedFeatures],
                 role: ProcessRole,
                 config: KafkaConfig) extends Logging {
  this.logIdent = "[MirrorApis-%s-%s] ".format(role, config.nodeId)

  def mirroringEnabled: Boolean =
    MirrorVersion.isEnabled(finalizedFeatures.get.finalizedFeatures)

  def disabledError(request: Request): Option[ApiError] = {
    if (mirroringEnabled) {
      None
    } else {
      info(s"Cluster Mirroring is disabled (mirror.version=0), rejecting ${request.header.apiKey}")
      Some(MirrorApis.MIRRORING_DISABLED)
    }
  }

  /**
   * Checks that the caller may alter the named mirror, that mirroring is enabled, and that a broker
   * forwarded the request. Brokers resolve topic patterns into topic names before forwarding, so a
   * request arriving straight at the controller has not been through that resolution.
   *
   * @throws ClusterMirrorAuthorizationException if the caller lacks ALTER on the mirror.
   * @throws UnsupportedVersionException if mirroring is disabled.
   * @throws InvalidRequestException if the request was sent straight to the controller.
   */
  def authorizeMirrorRequest(request: Request, mirrorName: String): Unit = {
    if (!authHelper.authorize(request.context, ALTER, CLUSTER_MIRROR, mirrorName)) {
      throw new ClusterMirrorAuthorizationException(
        s"Request $request needs ALTER permission on ClusterMirror:$mirrorName.")
    }
    if (!mirroringEnabled) {
      throw new UnsupportedVersionException(MirrorApis.MIRRORING_DISABLED.message)
    }
    if (!request.isForwarded) {
      throw new InvalidRequestException("This request must be sent to a broker, not directly to the controller.")
    }
  }

  def authorizedTopics[T](request: Request,
                          topics: util.Collection[T],
                          topicName: T => String): util.Set[String] =
    authHelper.filterByAuthorized(request.context, ALTER_CONFIGS, TOPIC, topics, topicName(_))
}

object MirrorApis {
  private[server] val MIRRORING_DISABLED: ApiError =
    new ApiError(UNSUPPORTED_VERSION, "Cluster Mirroring requires mirror.version >= 1.")
}
