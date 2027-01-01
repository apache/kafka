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

package org.apache.kafka.message;

import com.fasterxml.jackson.databind.exc.ValueInstantiationException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Timeout(120)
public class StructSpecTest {
    @Test
    public void testNamesMustBeUnique() {
        assertEquals("In LeaderAndIsrRequest, field field1 has a duplicate name field1. All field names must be unique.",
            assertThrows(ValueInstantiationException.class,
                () -> MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
                    "{",
                    "  \"type\": \"request\",",
                    "  \"name\": \"LeaderAndIsrRequest\",",
                    "  \"validVersions\": \"0-4\",",
                    "  \"deprecatedVersions\": \"0-1\",",
                    "  \"flexibleVersions\": \"0+\",",
                    "  \"headerVersions\": { \"0+\": \"2\" },",
                    "  \"fields\": [",
                    "    { \"name\": \"field1\", \"type\": \"int32\", \"versions\": \"0+\" },",
                    "    { \"name\": \"field1\", \"type\": \"[]int64\", \"versions\": \"1+\" }",
                    "  ]",
                    "}")), MessageSpec.class)).getCause().getMessage());
    }

    @Test
    public void testTagsMustBeUnique() {
        assertEquals("In LeaderAndIsrRequest, field field2 has a duplicate tag ID 0. All tags IDs must be unique.",
            assertThrows(ValueInstantiationException.class,
                () -> MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
                    "{",
                    "  \"type\": \"request\",",
                    "  \"name\": \"LeaderAndIsrRequest\",",
                    "  \"validVersions\": \"0-4\",",
                    "  \"deprecatedVersions\": \"0-1\",",
                    "  \"flexibleVersions\": \"0+\",",
                    "  \"headerVersions\": { \"0+\": \"2\" },",
                    "  \"fields\": [",
                    "    { \"name\": \"field1\", \"type\": \"int32\", \"versions\": \"0+\", ",
                    "        \"taggedVersions\": \"0+\", \"tag\": 0},",
                    "    { \"name\": \"field2\", \"type\": \"[]int64\", \"versions\": \"0+\", ",
                    "        \"taggedVersions\": \"0+\", \"tag\": 0 }",
                    "  ]",
                    "}")), MessageSpec.class)).getCause().getMessage());
    }

    @Test
    public void testFieldVersionsMustOverlapValidVersions() {
        assertEquals("In FooRequest, field field2 has versions 3+, but FooRequest only has versions 0-2.",
            assertThrows(RuntimeException.class,
                () -> MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
                    "{",
                    "  \"type\": \"request\",",
                    "  \"name\": \"FooRequest\",",
                    "  \"validVersions\": \"1-2\",",
                    "  \"flexibleVersions\": \"0+\",",
                    "  \"headerVersions\": { \"0+\": \"2\" },",
                    "  \"fields\": [",
                    "    { \"name\": \"field1\", \"type\": \"int32\", \"versions\": \"0+\" },",
                    "    { \"name\": \"field2\", \"type\": \"int32\", \"versions\": \"3+\" }",
                    "  ]",
                    "}")), MessageSpec.class).checkFieldVersions()).getMessage());
    }

    @Test
    public void testFieldsOfRemovedVersionsAreAllowed() throws Exception {
        MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
            "{",
            "  \"type\": \"request\",",
            "  \"name\": \"FooRequest\",",
            "  \"validVersions\": \"2-3\",",
            "  \"flexibleVersions\": \"0+\",",
            "  \"headerVersions\": { \"0+\": \"2\" },",
            "  \"fields\": [",
            "    { \"name\": \"field1\", \"type\": \"int32\", \"versions\": \"0\" },",
            "    { \"name\": \"field2\", \"type\": \"[]Bar\", \"versions\": \"0+\", \"fields\": [",
            "      { \"name\": \"field3\", \"type\": \"int32\", \"versions\": \"0-1\" }",
            "    ]}",
            "  ]",
            "}")), MessageSpec.class).checkFieldVersions();
    }

    @Test
    public void testNestedFieldVersionsMustOverlapParentVersions() {
        assertEquals("In field1, field field2 has versions 0, but field1 only has versions 1-2.",
            assertThrows(RuntimeException.class,
                () -> MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
                    "{",
                    "  \"type\": \"request\",",
                    "  \"name\": \"FooRequest\",",
                    "  \"validVersions\": \"0-2\",",
                    "  \"flexibleVersions\": \"0+\",",
                    "  \"headerVersions\": { \"0+\": \"2\" },",
                    "  \"fields\": [",
                    "    { \"name\": \"field1\", \"type\": \"[]Bar\", \"versions\": \"1+\", \"fields\": [",
                    "      { \"name\": \"field2\", \"type\": \"int32\", \"versions\": \"0\" }",
                    "    ]}",
                    "  ]",
                    "}")), MessageSpec.class).checkFieldVersions()).getMessage());
    }

    @Test
    public void testCommonStructFieldVersionsMustOverlapValidVersions() {
        assertEquals("In Bar, field field2 has versions 3+, but Bar only has versions 0-2.",
            assertThrows(RuntimeException.class,
                () -> MessageGenerator.JSON_SERDE.readValue(String.join("", Arrays.asList(
                    "{",
                    "  \"type\": \"request\",",
                    "  \"name\": \"FooRequest\",",
                    "  \"validVersions\": \"0-2\",",
                    "  \"flexibleVersions\": \"0+\",",
                    "  \"headerVersions\": { \"0+\": \"2\" },",
                    "  \"fields\": [",
                    "    { \"name\": \"field1\", \"type\": \"Bar\", \"versions\": \"0+\" }",
                    "  ],",
                    "  \"commonStructs\": [ { \"name\": \"Bar\", \"versions\": \"0+\", \"fields\": [ { \"name\": \"field2\", \"type\": \"int32\", \"versions\": \"3+\" } ] } ]",
                    "}")), MessageSpec.class).checkFieldVersions()).getMessage());
    }
}
