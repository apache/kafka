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
package org.apache.kafka.server.requests;

import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData;
import org.apache.kafka.common.message.DescribeUserScramCredentialsRequestData.UserName;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.DescribeUserScramCredentialsRequest;
import org.apache.kafka.common.requests.DescribeUserScramCredentialsResponse;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterConfigProperty;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.server.IntegrationTestUtils;
import org.apache.kafka.server.config.ServerConfigs;
import org.apache.kafka.test.TestUtils;

import java.io.IOException;
import java.net.Socket;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class DescribeUserScramCredentialsRequestNotAuthorizedTest {

    @ClusterTest(
        types = Type.KRAFT,
        serverProperties = {
            @ClusterConfigProperty(
                id = 0,
                key = ServerConfigs.AUTHORIZER_CLASS_NAME_CONFIG, value = "org.apache.kafka.metadata.authorizer.StandardAuthorizer"
            )
        }
    )
    public void testDescribeNotAuthorized(ClusterInstance cluster) throws IOException {
        try (Socket socket = IntegrationTestUtils.connect(cluster.brokerBoundPorts().get(0))) {
            socket.setSoTimeout((int) TestUtils.DEFAULT_MAX_WAIT_MS);
            for (var data : List.of(
                new DescribeUserScramCredentialsRequestData().setUsers(null),
                new DescribeUserScramCredentialsRequestData().setUsers(List.of()),
                new DescribeUserScramCredentialsRequestData().setUsers(List.of(
                    new UserName().setName("user1"), new UserName().setName("user2")))
            )) {
                var request = new DescribeUserScramCredentialsRequest.Builder(data).build();
                DescribeUserScramCredentialsResponse response = IntegrationTestUtils.sendAndReceive(request, socket);
                assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), response.data().errorCode());

                int expectedResults = data.users() == null ? 0 : data.users().size();
                assertEquals(expectedResults, response.data().results().size());
                for (var result : response.data().results()) {
                    assertEquals(Errors.CLUSTER_AUTHORIZATION_FAILED.code(), result.errorCode());
                }
            }
        }
    }
}
