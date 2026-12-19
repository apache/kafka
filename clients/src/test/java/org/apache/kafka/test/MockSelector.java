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
package org.apache.kafka.test;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.network.ChannelState;
import org.apache.kafka.common.network.NetworkReceive;
import org.apache.kafka.common.network.NetworkSend;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.requests.ByteBufferChannel;
import org.apache.kafka.common.utils.Time;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * A fake selector to use for testing
 */
public class MockSelector implements Selectable {

    private final Time time;
    private final List<NetworkSend> initiatedSends = new ArrayList<>();
    private final List<NetworkSend> completedSends = new ArrayList<>();
    private final List<ByteBufferChannel> completedSendBuffers = new ArrayList<>();
    private final List<NetworkReceive> completedReceives = new ArrayList<>();
    private final Map<String, ChannelState> disconnected = new HashMap<>();
    private final List<String> connected = new ArrayList<>();
    private final List<DelayedReceive> delayedReceives = new ArrayList<>();
    private final Predicate<InetSocketAddress> canConnect;
    private final Set<String> ready = new HashSet<>();
    private final Map<String, Uuid> clientInstanceIds = new HashMap<>();

    public MockSelector(Time time) {
        this(time, null);
    }

    public MockSelector(Time time, Predicate<InetSocketAddress> canConnect) {
        this.time = time;
        this.canConnect = canConnect;
    }

    @Override
    public void connect(String id, InetSocketAddress address, int sendBufferSize, int receiveBufferSize,
                        Uuid clientInstanceId) throws IOException {
        clientInstanceIds.put(id, clientInstanceId);
        if (canConnect == null || canConnect.test(address)) {
            this.connected.add(id);
            this.ready.add(id);
        }
    }

    @Override
    public void wakeup() {
    }

    @Override
    public void close() {
    }

    @Override
    public void close(String id) {
        // Note that there are no notifications for client-side disconnects

        removeSendsForNode(id, completedSends);
        removeSendsForNode(id, initiatedSends);
        ready.remove(id);

        for (int i = 0; i < this.connected.size(); i++) {
            if (this.connected.get(i).equals(id)) {
                this.connected.remove(i);
                break;
            }
        }
    }

    /**
     * Since MockSelector.connect will always succeed and add the
     * connection id to the Set connected, we can only simulate
     * that the connection is still pending by removing the connection
     * id from the Set connected.
     *
     * @param id connection id
     */
    public void serverConnectionBlocked(String id) {
        this.connected.remove(id);
    }

    /**
     * Simulate a server disconnect. This id will be present in {@link #disconnected()} on
     * the next {@link #poll(long)}.
     */
    public void serverDisconnect(String id) {
        this.disconnected.put(id, ChannelState.READY);
        close(id);
    }

    /**
     * Simulate a refused connection, reported by {@link #disconnected()} as
     * {@link ChannelState#NOT_CONNECTED} on the next {@link #poll(long)}.
     */
    public void serverConnectionRefused(String id) {
        this.disconnected.put(id, ChannelState.NOT_CONNECTED);
        close(id);
    }

    public void serverAuthenticationFailed(String id) {
        ChannelState authFailed = new ChannelState(ChannelState.State.AUTHENTICATION_FAILED,
                new AuthenticationException("Authentication failed"), null);
        this.disconnected.put(id, authFailed);
        close(id);
    }

    private void removeSendsForNode(String id, Collection<NetworkSend> sends) {
        sends.removeIf(send -> id.equals(send.destinationId()));
    }

    public void clear() {
        this.completedSends.clear();
        this.completedReceives.clear();
        this.completedSendBuffers.clear();
        this.disconnected.clear();
        this.connected.clear();
    }

    @Override
    public void send(NetworkSend send) {
        this.initiatedSends.add(send);
    }

    @Override
    public void poll(long timeout) throws IOException {
        completeInitiatedSends();
        completeDelayedReceives();
        time.sleep(timeout);
    }

    private void completeInitiatedSends() throws IOException {
        for (NetworkSend send : initiatedSends) {
            completeSend(send);
        }
        this.initiatedSends.clear();
    }

    private void completeSend(NetworkSend send) throws IOException {
        // Consume the send so that we will be able to send more requests to the destination
        try (ByteBufferChannel discardChannel = new ByteBufferChannel(send.size())) {
            while (!send.completed()) {
                send.writeTo(discardChannel);
            }
            completedSends.add(send);
            completedSendBuffers.add(discardChannel);
        }
    }

    private void completeDelayedReceives() {
        for (NetworkSend completedSend : completedSends) {
            Iterator<DelayedReceive> delayedReceiveIterator = delayedReceives.iterator();
            while (delayedReceiveIterator.hasNext()) {
                DelayedReceive delayedReceive = delayedReceiveIterator.next();
                if (delayedReceive.source().equals(completedSend.destinationId())) {
                    completedReceives.add(delayedReceive.receive());
                    delayedReceiveIterator.remove();
                }
            }
        }
    }

    @Override
    public List<NetworkSend> completedSends() {
        return completedSends;
    }

    public List<ByteBufferChannel> completedSendBuffers() {
        return completedSendBuffers;
    }

    @Override
    public List<NetworkReceive> completedReceives() {
        return completedReceives;
    }

    public void completeReceive(NetworkReceive receive) {
        this.completedReceives.add(receive);
    }

    public void delayedReceive(DelayedReceive receive) {
        this.delayedReceives.add(receive);
    }

    @Override
    public Map<String, ChannelState> disconnected() {
        return disconnected;
    }

    @Override
    public List<String> connected() {
        List<String> currentConnected = new ArrayList<>(connected);
        connected.clear();
        return currentConnected;
    }

    @Override
    public void mute(String id) {
    }

    @Override
    public void unmute(String id) {
    }

    @Override
    public void muteAll() {
    }

    @Override
    public void unmuteAll() {
    }

    public void channelNotReady(String id) {
        ready.remove(id);
    }

    @Override
    public boolean isChannelReady(String id) {
        return ready.contains(id);
    }

    public Uuid clientInstanceId(String id) {
        return clientInstanceIds.get(id);
    }

    public void reset() {
        clear();
        initiatedSends.clear();
        delayedReceives.clear();
    }
}
