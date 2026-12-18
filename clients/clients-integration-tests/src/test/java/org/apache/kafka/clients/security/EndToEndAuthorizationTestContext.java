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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.GroupProtocol;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.test.ClusterInstance;

import java.util.HashMap;
import java.util.Map;

import static org.apache.kafka.common.acl.AclPermissionType.ALLOW;

public record EndToEndAuthorizationTestContext(
    ClusterInstance cluster,
    KafkaPrincipal clientPrincipal,
    Map<String, Object> clientConfig,
    Map<String, Object> superuserConfig
) {
    public EndToEndAuthorizationTestContext {
        clientConfig = Map.copyOf(clientConfig);
        superuserConfig = Map.copyOf(superuserConfig);
    }

    Producer<byte[], byte[]> producer() {
        return producer(Map.of());
    }

    Producer<byte[], byte[]> producer(Map<String, Object> overrides) {
        Map<String, Object> props = new HashMap<>(clientConfig);
        props.putAll(overrides);
        return cluster.producer(props);
    }

    Consumer<byte[], byte[]> consumer(GroupProtocol groupProtocol) {
        Map<String, Object> props = new HashMap<>(clientConfig);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, BaseEndToEndAuthorizationTestcase.GROUP_ID);
        props.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, groupProtocol.name());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "1500");
        return cluster.consumer(props);
    }

    Admin admin() {
        return cluster.admin(clientConfig);
    }

    Admin superuserAdmin() {
        return cluster.admin(superuserConfig);
    }

    AclBinding acl(ResourcePattern resource, AclOperation operation) {
        return new AclBinding(resource, new AccessControlEntry(clientPrincipal.toString(), "*", operation, ALLOW));
    }
}
