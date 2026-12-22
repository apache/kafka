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
package org.apache.kafka.clients.admin;

import kafka.server.KafkaConfig;

import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.coordinator.group.modern.share.ShareGroupConfig;
import org.apache.kafka.network.SocketServerConfigs;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestUtils;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DynamicBrokerConfigTest {

    @ClusterTest(types = {Type.KRAFT})
    public void testIncreaseNumIoThreads(ClusterInstance cluster) throws Exception {
        try (Admin admin = cluster.admin()) {
            admin.incrementalAlterConfigs(Map.of(
                new ConfigResource(ConfigResource.Type.BROKER, ""),
                List.of(new AlterConfigOp(
                    new ConfigEntry(ServerConfigs.NUM_IO_THREADS_CONFIG, Integer.toString(ServerConfigs.NUM_IO_THREADS_DEFAULT + 1)),
                    AlterConfigOp.OpType.SET))
            )).all().get();

            // KAFKA-16649 introduced this coverage as a safeguard against future deadlocks.
            // Verify that the broker continues serving requests after resizing the I/O thread pool.
            cluster.createTopic("test-topic", 1, (short) 1);
        }
    }

    @ClusterTest(types = {Type.KRAFT},
        brokerSecurityProtocol = SecurityProtocol.SASL_PLAINTEXT,
        serverProperties = @ClusterConfigProperty(key = SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG, value = "4"))
    public void testChannelBuildersRemovedOnNetworkThreadShrink(ClusterInstance cluster) throws Exception {
        var brokerConfig = cluster.brokers().get(0).config();
        LongSupplier channelBuilderCount = () -> brokerConfig.dynamicConfig().reconfigurables().stream()
            .filter(r -> r instanceof ChannelBuilder).count();
        // Other broker components also register builders, so expect one fewer SASL builder per removed processor.
        long expectedAfterShrink = channelBuilderCount.getAsLong() - 2;

        try (Admin admin = cluster.admin()) {
            admin.incrementalAlterConfigs(Map.of(
                new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(brokerConfig.brokerId())),
                List.of(new AlterConfigOp(new ConfigEntry(SocketServerConfigs.NUM_NETWORK_THREADS_CONFIG, "2"), AlterConfigOp.OpType.SET))
            )).all().get();
        }
        TestUtils.waitForCondition(() -> channelBuilderCount.getAsLong() == expectedAfterShrink,
            () -> "Expected " + expectedAfterShrink + " registered channel builders after shrink, found " + channelBuilderCount.getAsLong());
    }

    @ClusterTest(types = {Type.KRAFT})
    public void testShareGroupMaxReleaseBackoffCannotBeAlteredForSingleBroker(ClusterInstance cluster) throws Exception {
        List<AlterConfigOp> ops = List.of(new AlterConfigOp(
            new ConfigEntry(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG, "10000"), AlterConfigOp.OpType.SET));
        String brokerId = Integer.toString(cluster.brokerIds().iterator().next());
        try (Admin admin = cluster.admin()) {
            ExecutionException e = assertThrows(ExecutionException.class, () -> admin.incrementalAlterConfigs(
                Map.of(new ConfigResource(ConfigResource.Type.BROKER, brokerId), ops)).all().get());
            assertInstanceOf(InvalidRequestException.class, e.getCause());
            assertTrue(e.getCause().getMessage().contains(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG));

            // It can be altered as a cluster-wide default.
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.BROKER, ""), ops)).all().get();
        }
    }

    @ClusterTest(types = {Type.KRAFT})
    public void testShareGroupMaxReleaseBackoffForSingleNodeIgnoredWhenStoredThroughController(ClusterInstance cluster) throws Exception {
        Map<Integer, KafkaConfig> nodeConfigs = new HashMap<>();
        cluster.brokers().forEach((id, broker) -> nodeConfigs.put(id, broker.config()));
        cluster.controllers().forEach((id, controller) -> nodeConfigs.put(id, controller.config()));
        int numIoThreads = ServerConfigs.NUM_IO_THREADS_DEFAULT + 1;

        // The controller doesn't validate broker configs, so it stores a value for each node.
        Map<ConfigResource, Collection<AlterConfigOp>> alters = new HashMap<>();
        nodeConfigs.keySet().forEach(id -> alters.put(new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(id)), List.of(
            new AlterConfigOp(new ConfigEntry(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_CONFIG, "10000"), AlterConfigOp.OpType.SET),
            new AlterConfigOp(new ConfigEntry(ServerConfigs.NUM_IO_THREADS_CONFIG, Integer.toString(numIoThreads)), AlterConfigOp.OpType.SET))));
        try (Admin admin = cluster.admin(Map.of(), true)) {
            admin.incrementalAlterConfigs(alters).all().get();
        }

        // Each node applies the other config, but ignores its value for the maximum.
        for (Map.Entry<Integer, KafkaConfig> entry : nodeConfigs.entrySet()) {
            KafkaConfig config = entry.getValue();
            TestUtils.waitForCondition(() -> config.getInt(ServerConfigs.NUM_IO_THREADS_CONFIG) == numIoThreads,
                () -> "Node " + entry.getKey() + " did not apply " + ServerConfigs.NUM_IO_THREADS_CONFIG);
            assertEquals(ShareGroupConfig.SHARE_GROUP_MAX_RELEASE_BACKOFF_MS_DEFAULT, config.shareGroupConfig().shareGroupMaxReleaseBackoffMs());
        }
    }
}
