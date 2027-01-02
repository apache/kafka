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
package org.apache.kafka.common.test;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class PreboundSocketFactoryManagerTest {
    @Test
    public void testReopenSocket() throws Exception {
        var listener = "EXTERNAL";
        try (var manager = new PreboundSocketFactoryManager()) {
            int port0 = manager.getOrCreatePortForListener(0, listener);
            int port1 = manager.getOrCreatePortForListener(1, listener);
            // A broker closes its socket when it shuts down.
            manager.getSocketForListenerAndMarkAsUsed(0, listener).close();
            manager.getSocketForListenerAndMarkAsUsed(1, listener).close();

            var factory = manager.getOrCreateSocketFactory(0);
            try (var channel = factory.openServerSocket(listener, new InetSocketAddress("localhost", 0), -1, -1)) {
                assertEquals(port0, channel.socket().getLocalPort());
            }
            try (var channel = factory.openServerSocket(listener, new InetSocketAddress("localhost", port1), -1, -1)) {
                assertEquals(port1, channel.socket().getLocalPort());
            }
        }
    }

    @Test
    public void testOpenSocketWithNonZeroPortOnFirstStart() throws Exception {
        var listener = "EXTERNAL";
        try (var manager = new PreboundSocketFactoryManager()) {
            manager.getOrCreatePortForListener(0, listener);
            int port1 = manager.getOrCreatePortForListener(1, listener);
            manager.getSocketForListenerAndMarkAsUsed(1, listener).close();

            // Node 0 has not started yet, so its prebound socket is still open.
            var factory = manager.getOrCreateSocketFactory(0);
            try (var channel = factory.openServerSocket(listener, new InetSocketAddress("localhost", port1), -1, -1)) {
                assertEquals(port1, channel.socket().getLocalPort());
            }
        }
    }
}
