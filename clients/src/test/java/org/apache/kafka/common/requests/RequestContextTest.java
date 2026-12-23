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
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.SaslAuthenticateRequestData;
import org.apache.kafka.common.network.ClientInformation;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.network.Send;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.common.security.auth.SecurityProtocol;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RequestContextTest {

    @Test
    public void testSerdeUnsupportedApiVersionRequest() throws Exception {
        int correlationId = 23423;

        RequestHeader header = new RequestHeader(ApiKeys.API_VERSIONS, Short.MAX_VALUE, "", correlationId);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(), KafkaPrincipal.ANONYMOUS,
                new ListenerName("ssl"), SecurityProtocol.SASL_SSL, ClientInformation.EMPTY, false);
        assertEquals(header.apiVersion(), context.requestVersion());
        assertEquals(ApiVersionsRequest.FALLBACK_VERSION, context.effectiveApiVersion());

        // Write some garbage to the request buffer. This should be ignored since we will treat
        // the unknown version type as v0 which has an empty request body.
        ByteBuffer requestBuffer = ByteBuffer.allocate(8);
        requestBuffer.putInt(3709234);
        requestBuffer.putInt(29034);
        requestBuffer.flip();

        verifyUnsupportedApiVersionsRequestSerde(context, requestBuffer, correlationId);
    }

    @Test
    public void testSerdeUnsupportedApiVersionRequestWithUnknownHeaderFields() throws Exception {
        int correlationId = 23423;
        short apiVersion = (short) (ApiKeys.API_VERSIONS.latestVersion() + 1);

        // A newer client may use a header version unknown to this broker, with fields after the client id which
        // cannot be parsed. The header parser only reads the fields common to every header version, and the rest
        // of the buffer is ignored since the request is treated as v0.
        byte[] unknownBytes = new byte[24];
        Arrays.fill(unknownBytes, (byte) 0xFF);
        ByteBuffer requestBuffer = RequestTestUtils.serializeRequestHeaderPrefix(ApiKeys.API_VERSIONS, apiVersion,
            correlationId, "client", unknownBytes);
        RequestHeader header = RequestHeader.parse(requestBuffer);
        assertEquals("client", header.clientId());
        assertEquals(correlationId, header.correlationId());

        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(), KafkaPrincipal.ANONYMOUS,
                new ListenerName("ssl"), SecurityProtocol.SASL_SSL, ClientInformation.EMPTY, false);
        assertEquals(header.apiVersion(), context.requestVersion());
        assertEquals(ApiVersionsRequest.FALLBACK_VERSION, context.effectiveApiVersion());

        verifyUnsupportedApiVersionsRequestSerde(context, requestBuffer, correlationId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testSerdeLatestApiVersionRequest(boolean enableUnstableLastVersion) throws Exception {
        int correlationId = 23423;
        short latestVersion = ApiKeys.API_VERSIONS.latestVersion();
        short latestEnabledVersion = ApiKeys.API_VERSIONS.latestVersion(enableUnstableLastVersion);

        RequestHeader header = new RequestHeader(ApiKeys.API_VERSIONS, latestVersion, "", correlationId);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(), Optional.empty(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL, ClientInformation.EMPTY,
                false, Optional.empty(), enableUnstableLastVersion);
        assertEquals(latestVersion, context.requestVersion());

        ApiVersionsRequest sent = new ApiVersionsRequest.Builder().build(latestVersion);
        ByteBuffer requestBuffer = sent.serialize().buffer();

        if (latestVersion == latestEnabledVersion) {
            // The latest version is enabled, so the request is parsed as it was sent.
            assertEquals(latestVersion, context.effectiveApiVersion());
            ApiVersionsRequest request = (ApiVersionsRequest) context.parseRequest(requestBuffer).request;
            assertFalse(request.hasUnsupportedRequestVersion());
            assertEquals(latestVersion, request.version());
        } else {
            // The latest version is unstable and unstable versions are not enabled, so the request is
            // treated as unsupported and the response only advertises the stable versions.
            assertEquals(ApiVersionsRequest.FALLBACK_VERSION, context.effectiveApiVersion());
            verifyUnsupportedApiVersionsRequestSerde(context, requestBuffer, correlationId, latestEnabledVersion);
        }
    }

    private void verifyUnsupportedApiVersionsRequestSerde(RequestContext context, ByteBuffer requestBuffer,
                                                          int correlationId) throws Exception {
        verifyUnsupportedApiVersionsRequestSerde(context, requestBuffer, correlationId, ApiKeys.API_VERSIONS.latestVersion());
    }

    private void verifyUnsupportedApiVersionsRequestSerde(RequestContext context, ByteBuffer requestBuffer,
                                                          int correlationId, short expectedMaxVersion) throws Exception {
        RequestAndSize requestAndSize = context.parseRequest(requestBuffer);
        assertInstanceOf(ApiVersionsRequest.class, requestAndSize.request);
        ApiVersionsRequest request = (ApiVersionsRequest) requestAndSize.request;
        assertTrue(request.hasUnsupportedRequestVersion());
        assertEquals(ApiVersionsRequest.FALLBACK_VERSION, request.version());

        Send send = context.buildResponseSend(request.getErrorResponse(0, Errors.UNSUPPORTED_VERSION.exception()));
        ByteBufferChannel channel = new ByteBufferChannel(256);
        send.writeTo(channel);

        ByteBuffer responseBuffer = channel.buffer();
        responseBuffer.flip();
        responseBuffer.getInt(); // strip off the size

        verifyUnsupportedApiVersionsResponse(responseBuffer, correlationId, expectedMaxVersion);
        verifyUnsupportedApiVersionsResponse(
            context.buildResponseEnvelopePayload(request.getErrorResponse(0, Errors.UNSUPPORTED_VERSION.exception())),
            correlationId, expectedMaxVersion);
    }

    private void verifyUnsupportedApiVersionsResponse(ByteBuffer responseBuffer, int correlationId, short expectedMaxVersion) {
        ResponseHeader responseHeader = ResponseHeader.parse(responseBuffer,
            ApiKeys.API_VERSIONS.responseHeaderVersion(ApiVersionsRequest.FALLBACK_VERSION));
        assertEquals(correlationId, responseHeader.correlationId());

        ApiVersionsResponse response = ApiVersionsResponse.parse(new ByteBufferAccessor(responseBuffer.duplicate()),
            ApiKeys.API_VERSIONS.latestVersion());
        verifyUnsupportedApiVersionsResponseData(response, expectedMaxVersion);

        response = (ApiVersionsResponse) AbstractResponse.parseResponse(ApiKeys.API_VERSIONS,
            new ByteBufferAccessor(responseBuffer), ApiVersionsRequest.FALLBACK_VERSION);
        verifyUnsupportedApiVersionsResponseData(response, expectedMaxVersion);
        assertEquals(0, responseBuffer.remaining());
    }

    private void verifyUnsupportedApiVersionsResponseData(ApiVersionsResponse response, short expectedMaxVersion) {
        assertEquals(Errors.UNSUPPORTED_VERSION.code(), response.data().errorCode());
        assertEquals(expectedMaxVersion,
            response.data().apiKeys().find(ApiKeys.API_VERSIONS.id).maxVersion());
    }

    @Test
    public void testParseRequestWithUnsupportedApiVersion() throws Exception {
        short apiVersion = (short) (ApiKeys.FETCH.latestVersion() + 1);
        byte[] unknownBytes = new byte[24];
        Arrays.fill(unknownBytes, (byte) 0xFF);
        ByteBuffer requestBuffer = RequestTestUtils.serializeRequestHeaderPrefix(ApiKeys.FETCH, apiVersion,
            5, "client", unknownBytes);
        RequestHeader header = RequestHeader.parse(requestBuffer);

        // The header is only partially parsed for unsupported versions, so the body must not be parsed.
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(), KafkaPrincipal.ANONYMOUS,
                new ListenerName("ssl"), SecurityProtocol.SASL_SSL, ClientInformation.EMPTY, false);
        int position = requestBuffer.position();
        assertThrows(UnsupportedVersionException.class, () -> context.parseRequest(requestBuffer));
        assertEquals(position, requestBuffer.position());
    }

    @Test
    public void testEnvelopeResponseSerde() throws Exception {
        CreateTopicsResponseData.CreatableTopicResultCollection collection =
            new CreateTopicsResponseData.CreatableTopicResultCollection();
        collection.add(new CreateTopicsResponseData.CreatableTopicResult()
            .setTopicConfigErrorCode(Errors.CLUSTER_AUTHORIZATION_FAILED.code())
            .setNumPartitions(5));
        CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData()
            .setThrottleTimeMs(10)
            .setTopics(collection);

        int correlationId = 15;
        String clientId = "clientId";
        RequestHeader header = new RequestHeader(ApiKeys.CREATE_TOPICS, ApiKeys.CREATE_TOPICS.latestVersion(),
            clientId, correlationId);

        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
            KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL,
            ClientInformation.EMPTY, true);

        assertEquals(header.apiVersion(), context.requestVersion());
        assertEquals(header.apiVersion(), context.effectiveApiVersion());

        ByteBuffer buffer = context.buildResponseEnvelopePayload(new CreateTopicsResponse(expectedResponse));
        assertEquals(buffer.capacity(), buffer.limit(), "Buffer limit and capacity should be the same");
        CreateTopicsResponse parsedResponse = (CreateTopicsResponse) AbstractResponse.parseResponse(buffer, header);
        assertEquals(expectedResponse, parsedResponse.data());
    }

    @Test
    public void testInvalidRequestForImplicitHashCollection() throws UnknownHostException {
        short version = (short) 7; // choose a version with fixed length encoding, for simplicity
        ByteBuffer corruptBuffer = produceRequest(version);
        // corrupt the length of the topics array
        corruptBuffer.putInt(8, (Integer.MAX_VALUE - 1) / 2);

        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, version, "console-producer", 3);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL,
                ClientInformation.EMPTY, true);

        String msg = assertThrows(InvalidRequestException.class,
                () -> context.parseRequest(corruptBuffer)).getCause().getMessage();
        assertEquals("Tried to allocate a collection of size 1073741823, but there are only 17 bytes remaining.", msg);
    }

    @Test
    public void testInvalidRequestForImplicitHashCollectionWithMaxPreAllocation() throws UnknownHostException {
        short version = (short) 7; // non-flexible, name-based and no topicId
        int actualTopicCount = 1010; // (greater than the 1000 pre-alloc cap)
        ProduceRequestData data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(1);
        for (int i = 0; i < actualTopicCount; i++) {
            data.topicData().add(new ProduceRequestData.TopicProduceData()
                    .setName("t" + i)
                    .setPartitionData(Collections.emptyList()));
        }
        ByteBuffer buffer = serialize(version, data);

        // Inflate the declared topic_data array length.
        buffer.putInt(8, 5000);

        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, version, "console-producer", 3);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL,
                ClientInformation.EMPTY, true);

        assertThrows(InvalidRequestException.class, () -> context.parseRequest(buffer));
    }

    @Test
    public void testProduceRequestV3WithHugeDeclaredTopicCountIsRejected() throws UnknownHostException {
        short version = 3; // ProduceRequestData.LOWEST_SUPPORTED_VERSION
        int declaredTopicCount = 89_999_978;

        // Real ~90MB buffer, backed by declaredTopicCount padding bytes, so the pre-existing
        // count-vs-remaining-bytes guard alone would let this through and the
        // new hard cap is what has to catch it.
        ByteBuffer buffer = ByteBuffer.allocate(12 + declaredTopicCount);
        buffer.putShort((short) -1); // null transactionalId
        buffer.putShort((short) -1); // acks
        buffer.putInt(1); // timeoutMs
        buffer.putInt(declaredTopicCount); // topic_data declared length
        buffer.position(12 + declaredTopicCount);
        buffer.flip();

        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, version, "console-producer", 3);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("plaintext"), SecurityProtocol.PLAINTEXT,
                ClientInformation.EMPTY, false);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () -> context.parseRequest(buffer));
        assertTrue(e.getCause().getMessage().contains("exceeds the maximum allowed size"),
                "Expected a hard-cap rejection, but got: " + e.getCause().getMessage());
    }

    @Test
    public void testInvalidRequestForArrayList() throws UnknownHostException {
        short version = (short) 7; // choose a version with fixed length encoding, for simplicity
        ByteBuffer corruptBuffer = produceRequest(version);
        // corrupt the length of the partitions array
        corruptBuffer.putInt(17, Integer.MAX_VALUE);

        RequestHeader header = new RequestHeader(ApiKeys.PRODUCE, version, "console-producer", 3);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL,
                ClientInformation.EMPTY, true);

        String msg = assertThrows(InvalidRequestException.class,
                () -> context.parseRequest(corruptBuffer)).getCause().getMessage();
        assertEquals(
                "Tried to allocate a collection of size 2147483647, but there are only 8 bytes remaining.", msg);
    }

    @Test
    public void testKeyedCollectionAboveInitialCapacityStillParses() {
        short version = (short) 7; // non-flexible, name-based and no topicId
        int count = 1010;
        ProduceRequestData data = new ProduceRequestData()
                .setAcks((short) -1)
                .setTimeoutMs(1);
        for (int i = 0; i < count; i++) {
            data.topicData().add(new ProduceRequestData.TopicProduceData()
                    .setName("t" + i)
                    .setPartitionData(Collections.emptyList()));
        }

        ByteBuffer buffer = serialize(version, data);
        ProduceRequestData parsed = new ProduceRequestData(new ByteBufferAccessor(buffer), version);

        assertEquals(count, parsed.topicData().size());
    }

    private ByteBuffer produceRequest(short version) {
        ProduceRequestData data = new ProduceRequestData()
                .setAcks((short) -1)
                .setTimeoutMs(1);
        data.topicData().add(
                new ProduceRequestData.TopicProduceData()
                        .setName("foo") // versions in this test < 13, topicId can't be used
                        .setPartitionData(Collections.singletonList(new ProduceRequestData.PartitionProduceData()
                                .setIndex(42))));

        return serialize(version, data);
    }

    private ByteBuffer serialize(short version, ApiMessage data) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        int size = data.size(cache, version);
        ByteBuffer buffer = ByteBuffer.allocate(size);
        data.write(new ByteBufferAccessor(buffer), cache, version);
        buffer.flip();
        return buffer;
    }

    @Test
    public void testInvalidRequestForByteArray() throws UnknownHostException {
        short version = (short) 1; // choose a version with fixed length encoding, for simplicity
        ByteBuffer corruptBuffer = serialize(version, new SaslAuthenticateRequestData().setAuthBytes(new byte[0]));
        // corrupt the length of the bytes array
        corruptBuffer.putInt(0, Integer.MAX_VALUE);

        RequestHeader header = new RequestHeader(ApiKeys.SASL_AUTHENTICATE, version, "console-producer", 1);
        RequestContext context = new RequestContext(header, "0", InetAddress.getLocalHost(),
                KafkaPrincipal.ANONYMOUS, new ListenerName("ssl"), SecurityProtocol.SASL_SSL,
                ClientInformation.EMPTY, true);

        String msg = assertThrows(InvalidRequestException.class,
                () -> context.parseRequest(corruptBuffer)).getCause().getMessage();
        assertEquals("Error reading byte array of 2147483647 byte(s): only 0 byte(s) available", msg);
    }

}
