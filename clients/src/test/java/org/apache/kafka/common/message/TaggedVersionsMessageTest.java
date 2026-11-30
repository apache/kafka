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
package org.apache.kafka.common.message;

import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.apache.kafka.common.protocol.types.RawTaggedField;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests that a tagged field which is known, but which is not valid for the version being read,
 * is handled in the same way as a tagged field which is entirely unknown.
 */
public class TaggedVersionsMessageTest {

    private static final RawTaggedField RAW_TAGGED_INT = new RawTaggedField(1, new byte[] {0, 0, 0, 5});
    private static final RawTaggedField RAW_TAGGED_LONG = new RawTaggedField(2, new byte[] {0, 0, 0, 0, 0, 0, 0, 7});

    @Test
    public void testTagNotValidForVersionIsReadAsUnknownTaggedField() {
        TaggedVersionsMessageData message = new TaggedVersionsMessageData()
            .setTaggedString("abc")
            .setTaggedInt(5)
            .setTaggedLong(7L);

        // Tag 2 is only valid from version 2, so in version 1 it is an unknown tagged field.
        TaggedVersionsMessageData deserialized = roundTripMessageData(message, (short) 1);
        assertEquals("abc", deserialized.taggedString());
        assertEquals(5, deserialized.taggedInt());
        assertEquals(0L, deserialized.taggedLong());
        assertEquals(List.of(RAW_TAGGED_LONG), deserialized.unknownTaggedFields());
    }

    @Test
    public void testMultipleTagsNotValidForVersionAreReadAsUnknownTaggedFields() {
        TaggedVersionsMessageData message = new TaggedVersionsMessageData()
            .setTaggedString("abc")
            .setTaggedInt(5)
            .setTaggedLong(7L);

        // Tags 1 and 2 are not valid in version 0, so they are both unknown tagged fields.
        TaggedVersionsMessageData deserialized = roundTripMessageData(message, (short) 0);
        assertEquals("abc", deserialized.taggedString());
        assertEquals(0, deserialized.taggedInt());
        assertEquals(0L, deserialized.taggedLong());
        assertEquals(List.of(RAW_TAGGED_INT, RAW_TAGGED_LONG), deserialized.unknownTaggedFields());
    }

    @Test
    public void testUnknownTaggedFieldCannotBeWrittenUsingVersionInWhichTheTagIsValid() {
        TaggedVersionsMessageData message = new TaggedVersionsMessageData()
            .setTaggedString("abc")
            .setTaggedInt(5)
            .setTaggedLong(7L);
        ByteBuffer buf = serialize(message, (short) 2);

        // Tag 2 is read as an unknown tagged field in version 1. Writing it in version 2 would
        // write tag 2 twice if the field was also set, so the message cannot be written at all.
        TaggedVersionsMessageData deserialized = deserialize(buf, (short) 1);
        RuntimeException e = assertThrows(RuntimeException.class,
            () -> MessageUtil.toByteBufferAccessor(deserialized, (short) 2));
        assertEquals("Attempted to use tag 2 as an undefined tag.", e.getMessage());

        deserialized.setTaggedLong(9L);
        e = assertThrows(RuntimeException.class,
            () -> MessageUtil.toByteBufferAccessor(deserialized, (short) 2));
        assertEquals("Attempted to use tag 2 as an undefined tag.", e.getMessage());

        // It can still be written in version 1, in which tag 2 is not valid.
        assertEquals(buf, MessageUtil.toByteBufferAccessor(deserialized, (short) 1).buffer());
    }

    /**
     * Serializes the message using the latest version, deserializes it using the earlier version
     * provided, and checks that the result can be serialized again using the earlier version
     * without losing any information.
     */
    private TaggedVersionsMessageData roundTripMessageData(TaggedVersionsMessageData message, short earlierVersion) {
        ByteBuffer buf = serialize(message, TaggedVersionsMessageData.HIGHEST_SUPPORTED_VERSION);
        TaggedVersionsMessageData deserialized = deserialize(buf, earlierVersion);
        ByteBuffer reserialized = serialize(deserialized, earlierVersion);
        assertEquals(buf, reserialized);
        assertEquals(message, deserialize(reserialized, TaggedVersionsMessageData.HIGHEST_SUPPORTED_VERSION));
        return deserialized;
    }

    private ByteBuffer serialize(TaggedVersionsMessageData message, short version) {
        ByteBuffer buf = MessageUtil.toByteBufferAccessor(message, version).buffer();
        assertEquals(buf.remaining(), message.size(new ObjectSerializationCache(), version));
        return buf;
    }

    private TaggedVersionsMessageData deserialize(ByteBuffer buf, short version) {
        TaggedVersionsMessageData message = new TaggedVersionsMessageData();
        message.read(new ByteBufferAccessor(buf.duplicate()), version);
        return message;
    }
}
