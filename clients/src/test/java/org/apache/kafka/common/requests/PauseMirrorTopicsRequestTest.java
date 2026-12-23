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

import org.apache.kafka.common.message.PauseMirrorTopicsRequestData;
import org.apache.kafka.common.message.PauseMirrorTopicsResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class PauseMirrorTopicsRequestTest {
    private static final short VERSION = 0;

    private static PauseMirrorTopicsRequestData requestData() {
        return new PauseMirrorTopicsRequestData()
            .setMirrorName("mirror-a")
            .setTopics(List.of(
                new PauseMirrorTopicsRequestData.TopicMetadata().setTopicName("topic-a"),
                new PauseMirrorTopicsRequestData.TopicMetadata().setTopicName("topic-b")))
            .setStateOffset(42)
            .setTimeoutMs(30_000);
    }

    @Test
    public void testRoundTrip() {
        PauseMirrorTopicsRequest original = new PauseMirrorTopicsRequest(requestData(), VERSION);
        PauseMirrorTopicsRequest parsed = PauseMirrorTopicsRequest.parse(original.serialize(), VERSION);
        assertEquals(original.data(), parsed.data());
    }

    @Test
    public void testNullTopicSelections() {
        PauseMirrorTopicsRequestData data = new PauseMirrorTopicsRequestData()
            .setMirrorName("mirror-a")
            .setTopics(null)
            .setTopicPatterns(List.of("topic-.*"))
            .setTimeoutMs(30_000);
        PauseMirrorTopicsRequest original = new PauseMirrorTopicsRequest(data, VERSION);
        PauseMirrorTopicsRequest parsed = PauseMirrorTopicsRequest.parse(original.serialize(), VERSION);
        assertNull(parsed.data().topics());
        assertEquals(List.of("topic-.*"), parsed.data().topicPatterns());
        assertEquals(-1, parsed.data().stateOffset());
    }

    @Test
    public void testGetErrorResponse() {
        PauseMirrorTopicsRequest request = new PauseMirrorTopicsRequest(requestData(), VERSION);
        PauseMirrorTopicsResponse response =
            request.getErrorResponse(100, Errors.UNSUPPORTED_VERSION.exception());
        assertEquals(100, response.throttleTimeMs());
        assertEquals(Errors.UNSUPPORTED_VERSION.code(), response.data().errorCode());
        assertEquals(Map.of(Errors.UNSUPPORTED_VERSION, 1), response.errorCounts());
    }

    @Test
    public void testErrorCountsIncludesPerTopicErrors() {
        PauseMirrorTopicsResponseData.TopicResultCollection topics =
            new PauseMirrorTopicsResponseData.TopicResultCollection();
        topics.add(new PauseMirrorTopicsResponseData.TopicResult()
            .setTopicName("topic-a")
            .setErrorCode(Errors.UNSUPPORTED_VERSION.code()));
        topics.add(new PauseMirrorTopicsResponseData.TopicResult()
            .setTopicName("topic-b")
            .setErrorCode(Errors.TOPIC_AUTHORIZATION_FAILED.code()));
        PauseMirrorTopicsResponse response =
            new PauseMirrorTopicsResponse(new PauseMirrorTopicsResponseData().setTopics(topics));
        assertEquals(
            Map.of(Errors.NONE, 1, Errors.UNSUPPORTED_VERSION, 1, Errors.TOPIC_AUTHORIZATION_FAILED, 1),
            response.errorCounts());
    }

    @Test
    public void testUnstableVersionIsNotExposedByDefault() {
        assertEquals(-1, ApiKeys.PAUSE_MIRROR_TOPICS.latestVersion(false));
        assertEquals(VERSION, ApiKeys.PAUSE_MIRROR_TOPICS.latestVersion(true));
    }
}
