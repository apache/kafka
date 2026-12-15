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
package org.apache.kafka.common.network;

import org.apache.kafka.common.utils.ByteUtils;

import org.slf4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.function.IntSupplier;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.Status;
import javax.net.ssl.SSLException;

/**
 * The TLS records {@link SslTransportLayer} has wrapped but not yet sent.
 *
 * <p>Most records are wrapped into an empty buffer, with {@link #wrap(SSLEngine, ByteBuffer)}, and sent before the
 * next one. TLSv1.3 post-handshake messages that the engine produces while reading, such as KeyUpdates it starts and
 * replies to the peer's KeyUpdates, are instead wrapped behind the unsent bytes, with
 * {@link #wrapPostHandshakeMessage(SSLEngine)}, and sent together once the read has unwrapped what it read.
 *
 * <p>The engine needs room for a whole packet to wrap even a small message, and returns BUFFER_OVERFLOW otherwise. The
 * buffer then grows to two packets: a batch of unsent messages and the free packet the engine needs. The batch is
 * full once it holds more than a packet, about 390 KeyUpdates, and is then sent rather than the buffer grow past two
 * packets. The buffer grows further, up to {@code ssl.max.net.write.buffer.bytes}, only if the socket doesn't take the
 * bytes, and shrinks back to one record at the end of the read that sends them.
 *
 * <p>This class never writes to the socket on its own. {@link SslTransportLayer} asks {@link #isBatchFull()} and
 * {@link #shouldSendAfterRead()}, and calls {@link #writeTo(WritableByteChannel)}.
 */
final class SslNetWriteBuffer {
    private final IntSupplier packetSize;
    private final SslTransportLayer.Limits limits;
    private final Logger log;

    // In read mode between calls: its position to its limit are the unsent bytes.
    private ByteBuffer buffer;
    // The largest packet size read from the engine, which is the capacity one record needs. The buffer grows past it
    // only for post-handshake messages.
    private int currentPacketSize;
    // Whether post-handshake messages are unsent, which are sent once the read ends.
    private boolean hasPostHandshakeMessages;

    /**
     * @param packetSize the engine's current packet buffer size, which may grow after the handshake
     */
    SslNetWriteBuffer(IntSupplier packetSize, SslTransportLayer.Limits limits, Logger log) {
        this.packetSize = packetSize;
        this.limits = limits;
        this.log = log;
        this.currentPacketSize = packetSize.getAsInt();
        this.buffer = emptyBuffer(currentPacketSize);
    }

    /**
     * Reads the engine's packet size into {@link #currentPacketSize}, which only grows, so the buffer shrinks back to
     * the size a record needs now.
     *
     * @return the current packet size
     */
    private int refreshCurrentPacketSize() {
        currentPacketSize = Math.max(currentPacketSize, packetSize.getAsInt());
        return currentPacketSize;
    }

    private static ByteBuffer emptyBuffer(int capacity) {
        ByteBuffer buffer = ByteBuffer.allocate(capacity);
        buffer.flip();
        return buffer;
    }

    boolean hasRemaining() {
        return buffer.hasRemaining();
    }

    int remaining() {
        return buffer.remaining();
    }

    int position() {
        return buffer.position();
    }

    // Visible for testing
    int capacity() {
        return buffer.capacity();
    }

    /**
     * Writes the unsent bytes to {@code channel}, non blocking.
     *
     * @return true if every byte was sent
     */
    boolean writeTo(WritableByteChannel channel) throws IOException {
        int remaining = buffer.remaining();
        if (remaining > 0 && channel.write(buffer) < remaining) {
            return false;
        }
        hasPostHandshakeMessages = false;
        return true;
    }

    /**
     * Shrinks a buffer grown for post-handshake messages back to one record once every byte was sent, so a
     * connection doesn't keep the room it needed for them. Called once a read ends rather than on every send, so a
     * read that sends several batches reuses the buffer.
     */
    void shrinkIfSent() {
        if (!buffer.hasRemaining() && buffer.capacity() > currentPacketSize) {
            buffer = emptyBuffer(currentPacketSize);
        }
    }

    /**
     * Drops the unsent bytes, for a channel that is closing and cannot send them, such as after the peer has
     * disconnected or a write failed.
     */
    void discard() {
        if (buffer.hasRemaining()) {
            log.debug("Discarding write buffer {} since it cannot be sent", buffer);
        }
        buffer.position(0);
        buffer.limit(0);
        hasPostHandshakeMessages = false;
    }

    /**
     * Wraps {@code src} into a record. Every byte must have been sent.
     */
    SSLEngineResult wrap(SSLEngine engine, ByteBuffer src) throws SSLException {
        if (buffer.hasRemaining()) {
            throw new IllegalStateException("Wrapping a record with " + buffer.remaining() + " bytes unsent");
        }
        buffer.clear();
        try {
            return engine.wrap(src, buffer);
        } finally {
            // Even if the wrap failed, the wrapped bytes become unsent bytes.
            buffer.flip();
        }
    }

    /**
     * Wraps a post-handshake message the engine needs to send, such as a KeyUpdate, behind the unsent bytes. The
     * engine returns BUFFER_OVERFLOW, leaving the buffer as it was, if they leave less than a packet free.
     */
    SSLEngineResult wrapPostHandshakeMessage(SSLEngine engine) throws SSLException {
        toWriteMode();
        SSLEngineResult result;
        try {
            result = engine.wrap(ByteUtils.EMPTY_BUF, buffer);
        } finally {
            buffer.flip();
        }
        if (result.getStatus() == Status.OK && result.bytesProduced() > 0) {
            hasPostHandshakeMessages = true;
        }
        return result;
    }

    /**
     * Leaves the buffer in write mode behind the unsent bytes. A partial send leaves them further in, so they are moved
     * to the start, where the flip after the wrap expects them.
     */
    private void toWriteMode() {
        if (buffer.position() > 0) {
            buffer.compact();
        } else {
            // Same as compact(), without copying the unsent bytes onto themselves on every wrap while a batch builds up.
            buffer.position(buffer.limit()).limit(buffer.capacity());
        }
    }

    /**
     * Whether more than a packet is unsent, so the buffer holds a full batch of post-handshake messages, which is sent
     * rather than the buffer grow past two packets. Asked after the engine found less than a packet free to wrap the
     * next one. The buffer then holds two packets: the batch, a packet of unsent bytes or about 390 KeyUpdates of 43
     * bytes, and the free packet the engine needs. One read can fill the batch, since it may unwrap any number of
     * records. The batch is also full once the buffer cannot grow to fit another packet, so it is sent before the
     * connection closes at {@code ssl.max.net.write.buffer.bytes}, which may hold less than two packets once the packet
     * size grew.
     */
    boolean isBatchFull() {
        int packetSize = refreshCurrentPacketSize();
        int unsentBytes = buffer.remaining();
        return unsentBytes > packetSize || unsentBytes + packetSize > limits.maxNetWriteBufferBytes;
    }

    /**
     * Grows the buffer, doubling up to {@code ssl.max.net.write.buffer.bytes}, if the unsent bytes leave less than a
     * packet free. Copies only the unsent bytes, so it also drops what a partial send already sent.
     *
     * @return whether it grew
     * @throws SSLException if a packet does not fit even at {@code ssl.max.net.write.buffer.bytes}, which closes the
     *                      connection. The buffer is left as it was.
     */
    boolean growIfNoRoom() throws SSLException {
        int unsentBytes = buffer.remaining();
        int required = unsentBytes + refreshCurrentPacketSize();
        if (required <= buffer.capacity()) {
            // Compacting alone frees enough room, which the next wrap does.
            return false;
        }
        if (required > limits.maxNetWriteBufferBytes) {
            log.info("Closing channel since {} bytes are unsent along with TLS post-handshake messages", unsentBytes);
            throw new SSLException(SslTransportLayer.UNSENT_POST_HANDSHAKE_MESSAGES_MESSAGE);
        }
        // Doubling keeps the copies few.
        int newCapacity = Math.min(Math.max(required, 2 * buffer.capacity()), limits.maxNetWriteBufferBytes);
        ByteBuffer grown = ByteBuffer.allocate(newCapacity).put(buffer);
        grown.flip();
        buffer = grown;
        return true;
    }

    /**
     * After the engine returned BUFFER_OVERFLOW wrapping into an empty buffer, because its packet size grew, grows the
     * buffer to the new packet size so the wrap can be retried.
     *
     * @return whether it grew. If not, the buffer already had a packet free, so retrying the wrap would overflow again.
     */
    boolean growForRecord() {
        if (buffer.hasRemaining()) {
            throw new IllegalStateException("Buffer overflow with " + buffer.remaining() + " bytes unsent");
        }
        int size = refreshCurrentPacketSize();
        if (buffer.capacity() >= size) {
            return false;
        }
        buffer = emptyBuffer(size);
        return true;
    }

    /**
     * Whether to send once the read has unwrapped what it read: it wrapped post-handshake messages that are unsent.
     */
    boolean shouldSendAfterRead() {
        return hasPostHandshakeMessages;
    }

    @Override
    public String toString() {
        return buffer.toString();
    }
}
