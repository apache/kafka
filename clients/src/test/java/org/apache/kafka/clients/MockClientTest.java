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
package org.apache.kafka.clients;

import org.apache.kafka.common.Node;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.utils.MockTime;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MockClientTest {

    @Test
    public void testTimedOutRequestDoesNotDropRequestToAnotherNode() {
        MockTime time = new MockTime();
        Node node0 = new Node(0, "localhost", 9092);
        Node node1 = new Node(1, "localhost", 9093);
        MockClient client = new MockClient(time, List.of(node0, node1));
        assertTrue(client.ready(node0, time.milliseconds()));
        assertTrue(client.ready(node1, time.milliseconds()));

        MetadataRequest.Builder builder = new MetadataRequest.Builder(new MetadataRequestData());
        ClientRequest toNode0 = client.newClientRequest("0", builder, time.milliseconds(), true, 100, null);
        client.send(toNode0, time.milliseconds());
        time.sleep(50);
        ClientRequest toNode1 = client.newClientRequest("1", builder, time.milliseconds(), true, 1000, null);
        client.send(toNode1, time.milliseconds());

        // Only the request to node 0 has timed out.
        time.sleep(100);
        List<ClientResponse> responses = client.poll(0, time.milliseconds());

        assertEquals(1, responses.size());
        assertEquals("0", responses.get(0).destination());
        assertTrue(responses.get(0).wasDisconnected());
        assertEquals(1, client.requests().size(), "request to node 1 dropped with no response");
        assertEquals(toNode1, client.requests().peek());

        // The request to node 1 still completes when its own timeout expires.
        time.sleep(1000);
        responses = client.poll(0, time.milliseconds());

        assertEquals(1, responses.size());
        assertEquals("1", responses.get(0).destination());
        assertTrue(responses.get(0).wasDisconnected());
        assertTrue(client.requests().isEmpty());
    }
}
