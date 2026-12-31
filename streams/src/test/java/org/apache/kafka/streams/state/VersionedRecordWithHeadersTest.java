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
package org.apache.kafka.streams.state;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class VersionedRecordWithHeadersTest {

    private static final String VALUE = "test-value";
    private static final long TIMESTAMP = 123456789L;
    private static final long VALID_TO = 223456789L;

    @Test
    public void shouldCreateInstanceWithoutValidTo() {
        final Headers headers = new RecordHeaders().add("key1", "value1".getBytes());
        final VersionedRecordWithHeaders<String> record = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers);

        assertEquals(VALUE, record.value());
        assertEquals(TIMESTAMP, record.timestamp());
        assertEquals(Optional.empty(), record.validTo());
        assertEquals(headers, record.headers());
    }

    @Test
    public void shouldCreateInstanceWithValidTo() {
        final Headers headers = new RecordHeaders().add("key1", "value1".getBytes());
        final VersionedRecordWithHeaders<String> record = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, headers);

        assertEquals(VALUE, record.value());
        assertEquals(TIMESTAMP, record.timestamp());
        assertEquals(Optional.of(VALID_TO), record.validTo());
        assertEquals(headers, record.headers());
    }

    @Test
    public void shouldThrowOnNullValue() {
        final Headers headers = new RecordHeaders();

        assertThrows(NullPointerException.class, () -> new VersionedRecordWithHeaders<>(null, TIMESTAMP, headers));
        assertThrows(NullPointerException.class, () -> new VersionedRecordWithHeaders<>(null, TIMESTAMP, VALID_TO, headers));
    }

    @Test
    public void shouldCreateEmptyHeadersWhenHeadersAreNull() {
        final VersionedRecordWithHeaders<String> record = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, null);
        final VersionedRecordWithHeaders<String> recordWithValidTo = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, null);

        assertNotNull(record.headers());
        assertFalse(record.headers().iterator().hasNext());
        assertNotNull(recordWithValidTo.headers());
        assertFalse(recordWithValidTo.headers().iterator().hasNext());
    }

    @Test
    public void shouldBeEqualWhenAllFieldsMatch() {
        final VersionedRecordWithHeaders<String> record1 =
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, new RecordHeaders().add("key1", "value1".getBytes()));
        final VersionedRecordWithHeaders<String> record2 =
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, new RecordHeaders().add("key1", "value1".getBytes()));

        assertEquals(record1, record2);
        assertEquals(record1.hashCode(), record2.hashCode());
    }

    @Test
    public void shouldTreatNullAndEmptyHeadersAsEqual() {
        final VersionedRecordWithHeaders<String> record1 = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, null);
        final VersionedRecordWithHeaders<String> record2 = new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, new RecordHeaders());

        assertEquals(record1, record2);
        assertEquals(record1.hashCode(), record2.hashCode());
    }

    @Test
    public void shouldNotBeEqualWhenValueDiffers() {
        final Headers headers = new RecordHeaders();

        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers),
            new VersionedRecordWithHeaders<>("other-value", TIMESTAMP, headers));
    }

    @Test
    public void shouldNotBeEqualWhenTimestampDiffers() {
        final Headers headers = new RecordHeaders();

        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers),
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP + 1, headers));
    }

    @Test
    public void shouldNotBeEqualWhenValidToDiffers() {
        final Headers headers = new RecordHeaders();

        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, headers),
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO + 1, headers));
        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, headers),
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, headers));
    }

    @Test
    public void shouldNotBeEqualWhenHeadersDiffer() {
        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, new RecordHeaders().add("key1", "value1".getBytes())),
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, new RecordHeaders().add("key1", "value2".getBytes())));
    }

    @Test
    public void shouldNotBeEqualToVersionedRecord() {
        assertNotEquals(
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, new RecordHeaders()),
            new VersionedRecord<>(VALUE, TIMESTAMP, VALID_TO));
    }

    @Test
    public void shouldIncludeAllFieldsInToString() {
        final VersionedRecordWithHeaders<String> record =
            new VersionedRecordWithHeaders<>(VALUE, TIMESTAMP, VALID_TO, new RecordHeaders());

        assertEquals(
            "VersionedRecordWithHeaders{value=test-value, timestamp=123456789, validTo=Optional[223456789], headers=RecordHeaders(headers = [], isReadOnly = false)}",
            record.toString());
    }
}
