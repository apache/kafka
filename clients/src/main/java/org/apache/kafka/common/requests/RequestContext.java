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
package org.apache.kafka.common.requests;

import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.ApiVersionsRequestData;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.network.Send;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.KafkaPrincipalSerde;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.kafka.common.protocol.ApiKeys.API_VERSIONS;

public class RequestContext implements AuthorizableRequestContext {
    /**
     * The original header from the client request. For an unsupported {@link ApiVersionsRequest},
     * use {@link #effectiveApiVersion()} to get the actual parsed API version.
     */
    public final RequestHeader header;
    public final String connectionId;
    public final InetAddress clientAddress;
    public final Optional<Integer> clientPort;
    public final KafkaPrincipal principal;
    public final ListenerName listenerName;
    public final SecurityProtocol securityProtocol;
    private ClientInformation clientInformation;
    private final AtomicBoolean hasUpdatedClientInformation = new AtomicBoolean(false);
    public final boolean fromPrivilegedListener;
    public final Optional<KafkaPrincipalSerde> principalSerde;
    private final boolean enableUnstableLastVersion;

    public RequestContext(RequestHeader header,
                          String connectionId,
                          InetAddress clientAddress,
                          KafkaPrincipal principal,
                          ListenerName listenerName,
                          SecurityProtocol securityProtocol,
                          ClientInformation clientInformation,
                          boolean fromPrivilegedListener) {
        this(header,
            connectionId,
            clientAddress,
            Optional.empty(),
            principal,
            listenerName,
            securityProtocol,
            clientInformation,
            fromPrivilegedListener,
            Optional.empty());
    }

    public RequestContext(RequestHeader header,
                          String connectionId,
                          InetAddress clientAddress,
                          Optional<Integer> clientPort,
                          KafkaPrincipal principal,
                          ListenerName listenerName,
                          SecurityProtocol securityProtocol,
                          ClientInformation clientInformation,
                          boolean fromPrivilegedListener) {
        this(header,
            connectionId,
            clientAddress,
            clientPort,
            principal,
            listenerName,
            securityProtocol,
            clientInformation,
            fromPrivilegedListener,
            Optional.empty());
    }

    public RequestContext(RequestHeader header,
                          String connectionId,
                          InetAddress clientAddress,
                          Optional<Integer> clientPort,
                          KafkaPrincipal principal,
                          ListenerName listenerName,
                          SecurityProtocol securityProtocol,
                          ClientInformation clientInformation,
                          boolean fromPrivilegedListener,
                          Optional<KafkaPrincipalSerde> principalSerde) {
        this(header,
            connectionId,
            clientAddress,
            clientPort,
            principal,
            listenerName,
            securityProtocol,
            clientInformation,
            fromPrivilegedListener,
            principalSerde,
            true);
    }

    /**
     * @param header                    the request header
     * @param connectionId              the ID of the connection on which the request was received
     * @param clientAddress             the address of the client
     * @param clientPort                the port of the client, if known
     * @param principal                 the authenticated principal of the client
     * @param listenerName              the name of the listener on which the request was received
     * @param securityProtocol          the security protocol of the listener
     * @param clientInformation         the software name and version of the client
     * @param fromPrivilegedListener    whether the request was received on a privileged listener
     * @param principalSerde            the serde used to serialize the principal when forwarding the request, if any
     * @param enableUnstableLastVersion whether an unstable last version of {@link ApiVersionsRequest} is enabled.
     *                                  If false, a request with such a version is treated like any other unsupported
     *                                  {@link ApiVersionsRequest}, and the range of supported versions returned in
     *                                  the UNSUPPORTED_VERSION error response does not include it.
     */
    public RequestContext(RequestHeader header,
                          String connectionId,
                          InetAddress clientAddress,
                          Optional<Integer> clientPort,
                          KafkaPrincipal principal,
                          ListenerName listenerName,
                          SecurityProtocol securityProtocol,
                          ClientInformation clientInformation,
                          boolean fromPrivilegedListener,
                          Optional<KafkaPrincipalSerde> principalSerde,
                          boolean enableUnstableLastVersion) {
        this.header = header;
        this.connectionId = connectionId;
        this.clientAddress = clientAddress;
        this.clientPort = clientPort;
        this.principal = principal;
        this.listenerName = listenerName;
        this.securityProtocol = securityProtocol;
        this.clientInformation = clientInformation;
        this.fromPrivilegedListener = fromPrivilegedListener;
        this.principalSerde = principalSerde;
        this.enableUnstableLastVersion = enableUnstableLastVersion;
    }

    /**
     * Parses the request body from the given buffer, which must be positioned at the start of the request body.
     * If the header indicates the request version is unsupported, the request body is not parsed. For all unsupported
     * requests other than {@link ApiVersionsRequest}, an UnsupportedVersionException is thrown. An unsupported
     * {@link ApiVersionsRequest} could come from new clients and is treated specially as a v0 request. The broker
     * responds with a v0 {@link ApiVersionsResponse} including the supported versions of {@link ApiVersionsRequest}.
     * If the client can't parse the response with the version in the original request it sent, it falls back to
     * parsing the response as v0. This allows the new client to discover the version of {@link ApiVersionsRequest}
     * supported by the broker.
     *
     * @param buffer the buffer containing the request body
     * @return the parsed request and its size
     * @throws UnsupportedVersionException if the request api version is not supported, except for {@link ApiVersionsRequest}
     * @throws InvalidRequestException if the request body cannot be parsed
     */
    public RequestAndSize parseRequest(ByteBuffer buffer) {
        if (isUnsupportedApiVersionsRequest()) {
            // Unsupported ApiVersion requests are treated as FALLBACK_VERSION requests and are not parsed
            ApiVersionsRequest apiVersionsRequest = new ApiVersionsRequest(new ApiVersionsRequestData(),
                ApiVersionsRequest.FALLBACK_VERSION, header.apiVersion(), enableUnstableLastVersion);
            return new RequestAndSize(apiVersionsRequest, 0);
        } else if (!header.isApiVersionSupported()) {
            // The request header is only partially parsed for unsupported versions (see RequestHeader#parse),
            // so the buffer is not positioned at the start of the request body and must not be parsed.
            throw new UnsupportedVersionException("Unsupported version " + header.apiVersion() + " for apiKey: " +
                    header.apiKey() + ", connectionId: " + connectionId + ", listenerName: " + listenerName +
                    ", principal: " + principal);
        } else {
            ApiKeys apiKey = header.apiKey();
            try {
                short apiVersion = header.apiVersion();
                return AbstractRequest.parseRequest(apiKey, apiVersion, new ByteBufferAccessor(buffer));
            } catch (Throwable ex) {
                throw new InvalidRequestException("Error getting request for apiKey: " + apiKey +
                        ", apiVersion: " + header.apiVersion() +
                        ", connectionId: " + connectionId +
                        ", listenerName: " + listenerName +
                        ", principal: " + principal, ex);
            }
        }
    }

    /**
     * Build a {@link Send} for direct transmission of the provided response
     * over the network.
     */
    public Send buildResponseSend(AbstractResponse body) {
        short version = effectiveApiVersion();
        return body.toSend(responseHeader(version), version);
    }

    /**
     * Serialize a response into a {@link ByteBuffer}. This is used when the response
     * will be encapsulated in an {@link EnvelopeResponse}. The buffer will contain
     * both the serialized {@link ResponseHeader} as well as the bytes from the response.
     * There is no `size` prefix unlike the output from {@link #buildResponseSend(AbstractResponse)}.
     *
     * Note that envelope requests are reserved only for APIs which have set the
     * {@link ApiKeys#forwardable} flag. Notably the `Fetch` API cannot be forwarded,
     * so we do not lose the benefit of "zero copy" transfers from disk.
     */
    public ByteBuffer buildResponseEnvelopePayload(AbstractResponse body) {
        short version = effectiveApiVersion();
        return body.serializeWithHeader(responseHeader(version), version);
    }

    private ResponseHeader responseHeader(short responseVersion) {
        return new ResponseHeader(header.correlationId(), header.apiKey().responseHeaderVersion(responseVersion));
    }

    private boolean isUnsupportedApiVersionsRequest() {
        // An unstable last version is only supported if unstable versions are enabled.
        // ApiKeys.isVersionEnabled cannot be used here because it accepts all versions of ApiVersionsRequest.
        return header.apiKey() == API_VERSIONS &&
            (!header.isApiVersionSupported() || header.apiVersion() > API_VERSIONS.latestVersion(enableUnstableLastVersion));
    }

    /**
     * Returns the API version parsed by the server. This is usually the API version in the original client request.
     * The only exception is an unsupported {@link ApiVersionsRequest}, whose API version is set to
     * {@link ApiVersionsRequest#FALLBACK_VERSION} after parsing.
     * The response should be sent and serialized using this version.
     * <p>
     * To retrieve the API version in the original client request, use {@link #requestVersion()} instead.
     */
    public short effectiveApiVersion() {
        // Use FALLBACK_VERSION when serializing an unhandled ApiVersion response
        if (isUnsupportedApiVersionsRequest())
            return ApiVersionsRequest.FALLBACK_VERSION;
        return header.apiVersion();
    }

    public String connectionId() {
        return connectionId;
    }

    public void setClientInformation(ClientInformation clientInformation) {
        // We only allow updating the client information once, and only if the
        // current client information is UNKNOWN. This ensures that a malicious
        // client cannot override a well-known client information with an
        // arbitrary one.
        if (hasUpdatedClientInformation.compareAndSet(false, true)) {
            if (this.clientInformation == ClientInformation.EMPTY) {
                this.clientInformation = clientInformation;
            }
        }
    }

    public ClientInformation clientInformation() {
        return clientInformation;
    }

    @Override
    public String listenerName() {
        return listenerName.value();
    }

    @Override
    public SecurityProtocol securityProtocol() {
        return securityProtocol;
    }

    @Override
    public KafkaPrincipal principal() {
        return principal;
    }

    @Override
    public InetAddress clientAddress() {
        return clientAddress;
    }

    @Override
    public int requestType() {
        return header.apiKey().id;
    }

    /**
     * Returns the original API version sent by the client in the request header. This can differ from
     * {@link #effectiveApiVersion()} for an unsupported {@link ApiVersionsRequest}. Use this when the original
     * version is needed, such as checking whether the requested API version is enabled.
     */
    @Override
    public int requestVersion() {
        return header.apiVersion();
    }

    @Override
    public String clientId() {
        return header.clientId();
    }

    @Override
    public int correlationId() {
        return header.correlationId();
    }

    @Override
    public String toString() {
        return "RequestContext(" +
            "header=" + header +
            ", connectionId='" + connectionId + '\'' +
            ", clientAddress=" + clientAddress +
            ", principal=" + principal +
            ", listenerName=" + listenerName +
            ", securityProtocol=" + securityProtocol +
            ", clientInformation=" + clientInformation +
            ", fromPrivilegedListener=" + fromPrivilegedListener +
            ", principalSerde=" + principalSerde +
            ')';
    }
}
