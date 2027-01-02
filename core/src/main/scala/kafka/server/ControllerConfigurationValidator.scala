/*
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

import java.util
import java.util.Properties
import org.apache.kafka.common.config.{AbstractConfig, ConfigResource, ConfigTransformer}
import org.apache.kafka.common.config.ConfigResource.Type.{BROKER, CLIENT_METRICS, GROUP, TOPIC}
import org.apache.kafka.controller.ConfigurationValidator
import org.apache.kafka.common.errors.{InvalidConfigurationException, InvalidRequestException}
import org.apache.kafka.common.internals.Topic
import org.apache.kafka.coordinator.group.GroupConfig
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig
import org.apache.kafka.server.config.{DynamicBrokerConfig => JDynamicBrokerConfig}
import org.apache.kafka.server.metrics.ClientMetricsConfigs
import org.apache.kafka.storage.internals.log.LogConfig

import scala.collection.mutable

/**
 * The validator that the controller uses for dynamic configuration changes.
 * It performs the generic validation, which can't be bypassed. If an AlterConfigPolicy
 * is configured, the controller will check that after verifying that this passes.
 *
 * For changes to BROKER resources, the forwarding broker performs an extra validation step
 * in {@link kafka.server.ConfigAdminManager#preprocess()} before sending the change to
 * the controller. Changes sent directly to the controller are only validated here.
 *
 * This validator does not handle changes to BROKER_LOGGER resources. Despite being bundled
 * in the same RPC, BROKER_LOGGER is not really a dynamic configuration in the same sense
 * as the others. It is not persisted to the metadata log.
 *
 * @param kafkaConfig      The broker config. It is used to validate topic configs and, through the group
 *                         coordinator config, group configs. On a dedicated controller, the dynamic broker
 *                         configs are not applied to it.
 * @param shareGroupConfig The share group config of the controller. It is used to validate the share group
 *                         configs.
 */
class ControllerConfigurationValidator(
  kafkaConfig: KafkaConfig,
  shareGroupConfig: ShareGroupConfig
) extends ConfigurationValidator {
  private def validateTopicName(
    name: String
  ): Unit = {
    if (name.isEmpty) {
      throw new InvalidRequestException("Default topic resources are not allowed.")
    }
    Topic.validate(name)
  }

  private def validateBrokerName(
    name: String
  ): Unit = {
    if (name.nonEmpty) {
      val brokerId = try {
        Integer.valueOf(name)
      } catch {
        case _: NumberFormatException =>
          throw new InvalidRequestException("Unable to parse broker name as a base 10 number.")
      }
      if (brokerId < 0) {
        throw new InvalidRequestException("Invalid negative broker ID.")
      }
    }
  }

  /**
   * Validate the names and values of the dynamic broker configs that are added or changed. Configs that are already
   * stored are not validated again, so that an invalid stored value does not block other changes.
   */
  private def validateBrokerConfigs(
    name: String,
    newConfigs: util.Map[String, String],
    oldConfigs: util.Map[String, String]
  ): Unit = {
    // The controller may not have access to what a config provider reads, for example a file on the broker.
    val hasConfigProviders = newConfigs.containsKey(AbstractConfig.CONFIG_PROVIDERS_CONFIG)
    val changedConfigs = new Properties()
    newConfigs.forEach((key, value) => {
      val resolvedByProvider = hasConfigProviders && ConfigTransformer.DEFAULT_PATTERN.matcher(value).find()
      if (value != oldConfigs.get(key) && !resolvedByProvider) {
        changedConfigs.put(key, value)
      }
    })
    JDynamicBrokerConfig.validateConfigs(changedConfigs, changedConfigs, name.nonEmpty)
  }

  private def validateGroupName(
    name: String
  ): Unit = {
    if (name.isEmpty) {
      throw new InvalidRequestException("Default group resources are not allowed.")
    }
  }

  private def filterAndValidateNullConfigs(
    newConfigs: util.Map[String, String],
    resourceTypeName: String
  ): util.HashMap[String, String] = {
    val filteredConfigs = new util.HashMap[String, String]()
    val nullConfigs = new mutable.ArrayBuffer[String]()

    newConfigs.forEach((key, value) => {
      if (value == null) {
        nullConfigs += key
      } else {
        filteredConfigs.put(key, value)
      }
    })
    if (nullConfigs.nonEmpty) {
      throw new InvalidConfigurationException(s"Null value not supported for $resourceTypeName configs: " +
        nullConfigs.mkString(","))
    }

    filteredConfigs
  }

  private def throwExceptionForUnknownResourceType(
    resource: ConfigResource
  ): Unit = {
    // Note: we should never handle BROKER_LOGGER resources here, since changes to
    // those resources are not persisted in the metadata.
    throw new InvalidRequestException(s"Unknown resource type ${resource.`type`}")
  }

  override def validate(
    resource: ConfigResource
  ): Unit = {
    resource.`type`() match {
      case TOPIC => validateTopicName(resource.name())
      case BROKER => validateBrokerName(resource.name())
      case _ => throwExceptionForUnknownResourceType(resource)
    }
  }

  override def validate(
    resource: ConfigResource,
    newConfigs: util.Map[String, String],
    oldConfigs: util.Map[String, String]
  ): Unit = {
    resource.`type`() match {
      case TOPIC =>
        validateTopicName(resource.name())
        val filteredConfigs = filterAndValidateNullConfigs(newConfigs, "topic")
        LogConfig.validate(oldConfigs, filteredConfigs, kafkaConfig.extractLogConfigMap,
          kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled())
      case BROKER =>
        validateBrokerName(resource.name())
        validateBrokerConfigs(resource.name(), newConfigs, oldConfigs)
      case CLIENT_METRICS =>
        val filteredConfigs = filterAndValidateNullConfigs(newConfigs, "client metrics")
        ClientMetricsConfigs.validate(resource.name(), filteredConfigs)
      case GROUP =>
        validateGroupName(resource.name())
        val filteredConfigs = filterAndValidateNullConfigs(newConfigs, "group")
        // The share group config comes from the controller's config, not from kafkaConfig. The release backoffs of
        // share groups are validated against group.share.max.release.backoff.ms, which is a dynamic cluster-wide
        // config, and on a dedicated controller only the controller's config receives the dynamic broker configs.
        GroupConfig.validate(filteredConfigs, oldConfigs, kafkaConfig.groupCoordinatorConfig, shareGroupConfig)
      case _ => throwExceptionForUnknownResourceType(resource)
    }
  }
}
