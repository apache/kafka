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

package org.apache.kafka.server.util;

import org.apache.kafka.server.util.json.DecodeJson;
import org.apache.kafka.server.util.json.JsonObject;
import org.apache.kafka.server.util.json.JsonValue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class JsonTest {
    private static final String JSON = "{\n" +
            "  \"boolean\": false,\n" +
            "  \"int\": 1234,\n" +
            "  \"long\": 3000000000,\n" +
            "  \"double\": 16.244355,\n" +
            "  \"string\": \"string\",\n" +
            "  \"number_as_string\": \"123\",\n" +
            "  \"array\": [4.0, 11.1, 44.5],\n" +
            "  \"object\": {\n" +
            "    \"a\": true,\n" +
            "    \"b\": false\n" +
            "  },\n" +
            "  \"null\": null\n" +
            "}";

    @Test
    public void testAsJsonObject() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        JsonValue obj = parsed.apply("object");
        assertEquals(obj, obj.asJsonObject());
        assertThrows(JsonMappingException.class, () -> parsed.apply("array").asJsonObject());
    }

    @Test
    public void testAsJsonObjectOption() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        assertTrue(parsed.apply("object").asJsonObjectOptional().isPresent());
        assertEquals(Optional.empty(), parsed.apply("array").asJsonObjectOptional());
    }

    @Test
    public void testAsJsonArray() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        JsonValue array = parsed.apply("array");
        assertEquals(array, array.asJsonArray());
        assertThrows(JsonMappingException.class, () -> parsed.apply("object").asJsonArray());
    }

    @Test
    public void testAsJsonArrayOption() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        assertTrue(parsed.apply("array").asJsonArrayOptional().isPresent());
        assertEquals(Optional.empty(), parsed.apply("object").asJsonArrayOptional());
    }

    @Test
    public void testJsonObjectGet() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        assertEquals(Optional.of(Json.tryParseFull("{\"a\":true,\"b\":false}")), parsed.get("object"));
        assertEquals(Optional.empty(), parsed.get("aaaaa"));
    }

    @Test
    public void testJsonObjectApply() throws JsonProcessingException {
        JsonObject parsed = Json.tryParseFull(JSON).asJsonObject();
        assertEquals(Json.tryParseFull("{\"a\":true,\"b\":false}"), parsed.apply("object"));
        assertThrows(JsonMappingException.class, () -> parsed.apply("aaaaaaaa"));
    }

    @Test
    public void testJsonArrayIterator() throws JsonProcessingException {
        List<JsonValue> results = new ArrayList<>();
        Json.tryParseFull(JSON).asJsonObject().apply("array").asJsonArray().iterator().forEachRemaining(results::add);

        List<JsonValue> expected = List.of(Json.tryParseFull("4.0"), Json.tryParseFull("11.1"), Json.tryParseFull("44.5"));
        assertEquals(expected, results);
    }

    @Test
    public void testJsonValueEquals() throws JsonProcessingException {
        assertEquals(Json.tryParseFull(JSON), Json.tryParseFull(JSON));
        assertEquals(Json.tryParseFull("{\"blue\": true, \"red\": false}"), Json.tryParseFull("{\"red\": false, \"blue\": true}"));
        assertNotEquals(Json.tryParseFull("{\"blue\": true, \"red\": true}"), Json.tryParseFull("{\"red\": false, \"blue\": true}"));

        assertEquals(Json.tryParseFull("[1, 2, 3]"), Json.tryParseFull("[1, 2, 3]"));
        assertNotEquals(Json.tryParseFull("[1, 2, 3]"), Json.tryParseFull("[2, 1, 3]"));

        assertEquals(Json.tryParseFull("1344"), Json.tryParseFull("1344"));
        assertNotEquals(Json.tryParseFull("1344"), Json.tryParseFull("144"));
    }

    @Test
    public void testJsonValueHashCode() throws JsonProcessingException {
        assertEquals(new ObjectMapper().readTree(JSON).hashCode(), Json.tryParseFull(JSON).hashCode());
    }

    @Test
    public void testJsonValueToString() throws JsonProcessingException {
        String js = "{\"boolean\":false,\"int\":1234,\"array\":[4.0,11.1,44.5],\"object\":{\"a\":true,\"b\":false}}";
        assertEquals(js, Json.tryParseFull(js).toString());
    }

    @Test
    public void testDecodeBoolean() throws JsonProcessingException {
        DecodeJson.DecodeBoolean decodeJson = new DecodeJson.DecodeBoolean();
        assertTo(false, decodeJson, jsonObject -> jsonObject.get("boolean").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("int").get());
    }

    @Test
    public void testDecodeString() throws JsonProcessingException {
        DecodeJson.DecodeString decodeJson = new DecodeJson.DecodeString();
        assertTo("string", decodeJson, jsonObject -> jsonObject.get("string").get());
        assertTo("123", decodeJson, jsonObject -> jsonObject.get("number_as_string").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("int").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("array").get());
    }

    @Test
    public void testDecodeInt() throws JsonProcessingException {
        DecodeJson.DecodeInteger decodeJson = new DecodeJson.DecodeInteger();
        assertTo(1234, decodeJson, jsonObject -> jsonObject.get("int").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("long").get());
    }

    @Test
    public void testDecodeLong() throws JsonProcessingException {
        DecodeJson.DecodeLong decodeJson = new DecodeJson.DecodeLong();
        assertTo(3000000000L, decodeJson, jsonObject -> jsonObject.get("long").get());
        assertTo(1234L, decodeJson, jsonObject -> jsonObject.get("int").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("string").get());
    }

    @Test
    public void testDecodeDouble() throws JsonProcessingException {
        DecodeJson.DecodeDouble decodeJson = new DecodeJson.DecodeDouble();
        assertTo(16.244355, decodeJson, jsonObject -> jsonObject.get("double").get());
        assertTo(1234.0, decodeJson, jsonObject -> jsonObject.get("int").get());
        assertTo(3000000000.0, decodeJson, jsonObject -> jsonObject.get("long").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("string").get());
    }

    @Test
    public void testDecodeSeq() throws JsonProcessingException {
        DecodeJson<List<Double>> decodeJson = DecodeJson.decodeList(new DecodeJson.DecodeDouble());
        assertTo(List.of(4.0, 11.1, 44.5), decodeJson, jsonObject -> jsonObject.get("array").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("string").get());
        assertToFails(decodeJson, jsonObject -> jsonObject.get("object").get());
        assertToFails(DecodeJson.decodeList(new DecodeJson.DecodeString()), jsonObject -> jsonObject.get("array").get());
    }

    @Test
    public void testDecodeMap() throws JsonProcessingException {
        DecodeJson<Map<String, Boolean>> decodeJson = DecodeJson.decodeMap(new DecodeJson.DecodeBoolean());
        HashMap<String, Boolean> stringBooleanMap = new HashMap<>();
        stringBooleanMap.put("a", true);
        stringBooleanMap.put("b", false);
        assertTo(stringBooleanMap, decodeJson, jsonObject -> jsonObject.get("object").get());
        assertToFails(DecodeJson.decodeMap(new DecodeJson.DecodeInteger()), jsonObject -> jsonObject.get("object").get());
        assertToFails(DecodeJson.decodeMap(new DecodeJson.DecodeString()), jsonObject -> jsonObject.get("object").get());
        assertToFails(DecodeJson.decodeMap(new DecodeJson.DecodeDouble()), jsonObject -> jsonObject.get("array").get());
    }

    @Test
    public void testDecodeOptional() throws JsonProcessingException {
        DecodeJson<Optional<Integer>> decodeJson = DecodeJson.decodeOptional(new DecodeJson.DecodeInteger());
        assertTo(Optional.empty(), decodeJson, jsonObject -> jsonObject.get("null").get());
        assertTo(Optional.of(1234), decodeJson, jsonObject -> jsonObject.get("int").get());
        assertToFails(DecodeJson.decodeOptional(new DecodeJson.DecodeString()), jsonObject -> jsonObject.get("int").get());
    }
    private <T> void assertTo(T expected, DecodeJson<T> decodeJson, Function<JsonObject, JsonValue> jsonValue) throws JsonProcessingException {
        JsonValue parsed = jsonValue.apply(Json.tryParseFull(JSON).asJsonObject());
        assertEquals(expected, parsed.to(decodeJson));
    }

    private <T> void assertToFails(DecodeJson<T> decoder, Function<JsonObject, JsonValue> jsonValue) throws JsonProcessingException {
        JsonObject obj = Json.tryParseFull(JSON).asJsonObject();
        JsonValue parsed = jsonValue.apply(obj);
        assertThrows(JsonMappingException.class, () -> parsed.to(decoder));
    }
}
