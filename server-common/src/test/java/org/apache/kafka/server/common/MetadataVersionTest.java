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

package org.apache.kafka.server.common;

import org.apache.kafka.common.protocol.ApiKeys;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.apache.kafka.server.common.MetadataVersion.IBP_3_3_IV3;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_4_IV0;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_5_IV0;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_5_IV1;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_6_IV0;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_6_IV1;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_6_IV2;
import static org.apache.kafka.server.common.MetadataVersion.IBP_3_7_IV2;
import static org.apache.kafka.server.common.MetadataVersion.IBP_4_0_IV1;
import static org.apache.kafka.server.common.MetadataVersion.IBP_4_2_IV1;
import static org.apache.kafka.server.common.MetadataVersion.IBP_4_3_IV0;
import static org.apache.kafka.server.common.MetadataVersion.IBP_4_5_IV0;
import static org.apache.kafka.server.common.MetadataVersion.LATEST_PRODUCTION;
import static org.apache.kafka.server.common.MetadataVersion.MINIMUM_VERSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataVersionTest {
    private static final Pattern ENUM_NAME_PATTERN = Pattern.compile("IBP_(\\d+)_(\\d+)_IV(\\d+)");

    @Test
    public void testFeatureLevels() {
        for (int i = MINIMUM_VERSION.ordinal(); i < MetadataVersion.VERSIONS.length; i++) {
            int expectedLevel = i + MINIMUM_VERSION.featureLevel();
            assertEquals(expectedLevel, MetadataVersion.VERSIONS[i].featureLevel());
        }
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testFromVersionString(MetadataVersion metadataVersion) {
        assertEquals(metadataVersion,
            MetadataVersion.fromVersionString(metadataVersion.version(), true));
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testFromShortVersionString(MetadataVersion metadataVersion) {
        if (metadataVersion.isProduction()) {
            MetadataVersion resolved = MetadataVersion.fromVersionString(metadataVersion.shortVersion(), true);
            assertEquals(metadataVersion.shortVersion(), resolved.shortVersion());
            assertTrue(resolved.compareTo(metadataVersion) >= 0,
                "Short version '" + metadataVersion.shortVersion() + "' should resolve to the latest version in that release line");
        }
    }

    @Test
    public void testFromVersionStringUnstableDisabled() {
        MetadataVersion latestTesting = MetadataVersion.latestTesting();
        String expectedMsg = "Unknown metadata.version '" + latestTesting.version()
            + "'. Supported metadata.version are: "
            + MetadataVersion.metadataVersionsToString(MINIMUM_VERSION, LATEST_PRODUCTION);
        assertEquals(expectedMsg,
            assertThrows(IllegalArgumentException.class,
                () -> MetadataVersion.fromVersionString(latestTesting.version(), false)).getMessage());
    }

    @Test
    public void testMetadataVersionsToString() {
        assertEquals("3.5-IV0, 3.5-IV1, 3.5-IV2, 3.6-IV0",
            MetadataVersion.metadataVersionsToString(MetadataVersion.IBP_3_5_IV0, MetadataVersion.IBP_3_6_IV0));
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testShortVersion(MetadataVersion metadataVersion) {
        assertEquals(deriveShortVersion(metadataVersion), metadataVersion.shortVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testVersion(MetadataVersion metadataVersion) {
        assertEquals(deriveVersion(metadataVersion), metadataVersion.version());
    }


    private static String deriveShortVersion(MetadataVersion metadataVersion) {
        Matcher matcher = ENUM_NAME_PATTERN.matcher(metadataVersion.name());
        assertTrue(matcher.matches(), "Unexpected enum name format: " + metadataVersion.name());
        return matcher.group(1) + "." + matcher.group(2);
    }

    private static String deriveVersion(MetadataVersion metadataVersion) {
        Matcher matcher = ENUM_NAME_PATTERN.matcher(metadataVersion.name());
        assertTrue(matcher.matches(), "Unexpected enum name format: " + metadataVersion.name());
        return matcher.group(1) + "." + matcher.group(2) + "-IV" + matcher.group(3);
    }

    @Test
    public void testPrevious() {
        for (int i = 1; i < MetadataVersion.VERSIONS.length - 2; i++) {
            MetadataVersion version = MetadataVersion.VERSIONS[i];
            assertTrue(version.previous().isPresent(), version.toString());
            assertEquals(MetadataVersion.VERSIONS[i - 1], version.previous().get());
        }
    }

    @Test
    public void testMetadataChanged() {
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_3_4_IV0, IBP_3_3_IV3));
        assertFalse(MetadataVersion.checkIfMetadataChanged(IBP_3_5_IV0, IBP_3_4_IV0));
        assertFalse(MetadataVersion.checkIfMetadataChanged(IBP_3_5_IV1, IBP_3_5_IV0));
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_3_6_IV0, IBP_3_5_IV1));
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_3_6_IV1, IBP_3_6_IV0));

        // Check that argument order doesn't matter
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_3_3_IV3, IBP_3_4_IV0));
        assertFalse(MetadataVersion.checkIfMetadataChanged(IBP_3_4_IV0, IBP_3_5_IV0));
        assertFalse(MetadataVersion.checkIfMetadataChanged(IBP_3_5_IV0, IBP_3_5_IV1));
        assertTrue(MetadataVersion.checkIfMetadataChanged(IBP_3_5_IV1, IBP_3_6_IV0));
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testIsDelegationTokenSupported(MetadataVersion metadataVersion) {
        assertEquals(metadataVersion.isAtLeast(IBP_3_6_IV2),
            metadataVersion.isDelegationTokenSupported());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testDirectoryAssignmentSupported(MetadataVersion metadataVersion) {
        assertEquals(metadataVersion.isAtLeast(IBP_3_7_IV2), metadataVersion.isDirectoryAssignmentSupported());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testIsElrSupported(MetadataVersion metadataVersion) {
        assertEquals(metadataVersion.isAtLeast(IBP_4_0_IV1), metadataVersion.isElrSupported());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testPartitionRecordVersion(MetadataVersion metadataVersion) {
        final short expectedVersion;
        if (metadataVersion.isElrSupported()) {
            expectedVersion = (short) 2;
        } else if (metadataVersion.isDirectoryAssignmentSupported()) {
            expectedVersion = (short) 1;
        } else {
            expectedVersion = (short) 0;
        }
        assertEquals(expectedVersion, metadataVersion.partitionRecordVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testPartitionChangeRecordVersion(MetadataVersion metadataVersion) {
        final short expectedVersion;
        if (metadataVersion.isClusterMirroringSupported()) {
            expectedVersion = (short) 3;
        } else if (metadataVersion.isElrSupported()) {
            expectedVersion = (short) 2;
        } else if (metadataVersion.isDirectoryAssignmentSupported()) {
            expectedVersion = (short) 1;
        } else {
            expectedVersion = (short) 0;
        }
        assertEquals(expectedVersion, metadataVersion.partitionChangeRecordVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testRegisterBrokerRecordVersion(MetadataVersion metadataVersion) {
        final short expectedVersion;
        if (metadataVersion.isAtLeast(IBP_4_3_IV0)) {
            expectedVersion = 4;
        } else if (metadataVersion.isAtLeast(MetadataVersion.IBP_3_7_IV2)) {
            expectedVersion = 3;
        } else if (metadataVersion.isAtLeast(MetadataVersion.IBP_3_4_IV0)) {
            expectedVersion = 2;
        } else if (metadataVersion.isAtLeast(IBP_3_3_IV3)) {
            expectedVersion = 1;
        } else {
            expectedVersion = 0;
        }
        assertEquals(expectedVersion, metadataVersion.registerBrokerRecordVersion());
    }

    @Test
    public void assertLatestProductionIsLessThanLatest() {
        assertTrue(LATEST_PRODUCTION.ordinal() < MetadataVersion.latestTesting().ordinal(),
            "Expected LATEST_PRODUCTION " + LATEST_PRODUCTION +
            " to be less than the latest of " + MetadataVersion.latestTesting());
    }

    /**
     * We need to ensure that the latest production MV doesn't inadvertently rely on an unstable
     * request version. Currently, the broker selects the version for some inter-broker RPCs based on the MV
     * rather than using the supported version from the ApiResponse.
     */
    @Test
    public void testProductionMetadataDontUseUnstableApiVersion() {
        MetadataVersion mv = MetadataVersion.latestProduction();
        assertTrue(mv.listOffsetRequestVersion(true) <= ApiKeys.LIST_OFFSETS.latestVersion(false));
        assertTrue(mv.fetchRequestVersion(true) <= ApiKeys.FETCH.latestVersion(false));
        assertTrue(mv.offsetForLeaderEpochRequestVersion(true) <= ApiKeys.OFFSET_FOR_LEADER_EPOCH.latestVersion(false));
    }

    @Test
    public void assertLatestProductionIsProduction() {
        assertTrue(LATEST_PRODUCTION.isProduction());
    }

    @Test
    public void assertLatestIsNotProduction() {
        assertFalse(MetadataVersion.latestTesting().isProduction());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testListOffsetsValueVersion(MetadataVersion metadataVersion) {
        final short expectedVersion = 11;
        if (metadataVersion.isAtLeast(IBP_4_2_IV1)) {
            assertEquals(expectedVersion, metadataVersion.listOffsetRequestVersion(false));
        } else {
            assertTrue(metadataVersion.listOffsetRequestVersion(false) < expectedVersion);
        }
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testFetchRequestVersion(MetadataVersion metadataVersion) {
        if (metadataVersion.isAtLeast(IBP_4_5_IV0)) {
            assertEquals((short) 19, metadataVersion.fetchRequestVersion(true));
            assertEquals(ApiKeys.FETCH.latestVersion(false), metadataVersion.fetchRequestVersion(false));
        } else {
            assertEquals(metadataVersion.fetchRequestVersion(true), metadataVersion.fetchRequestVersion(false));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testListOffsetRequestVersion(MetadataVersion metadataVersion) {
        if (metadataVersion.isAtLeast(IBP_4_5_IV0)) {
            assertEquals((short) 12, metadataVersion.listOffsetRequestVersion(true));
            assertEquals(ApiKeys.LIST_OFFSETS.latestVersion(false), metadataVersion.listOffsetRequestVersion(false));
        } else {
            assertEquals(metadataVersion.listOffsetRequestVersion(true), metadataVersion.listOffsetRequestVersion(false));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testOffsetForLeaderEpochRequestVersion(MetadataVersion metadataVersion) {
        if (metadataVersion.isAtLeast(IBP_4_5_IV0)) {
            assertEquals((short) 5, metadataVersion.offsetForLeaderEpochRequestVersion(true));
            assertEquals(ApiKeys.OFFSET_FOR_LEADER_EPOCH.latestVersion(false), metadataVersion.offsetForLeaderEpochRequestVersion(false));
        } else {
            assertEquals((short) 4, metadataVersion.offsetForLeaderEpochRequestVersion(false));
            assertEquals(metadataVersion.offsetForLeaderEpochRequestVersion(true), metadataVersion.offsetForLeaderEpochRequestVersion(false));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testAlterPartitionRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.alterPartitionRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testAssignReplicasToDirsRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.assignReplicasToDirsRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testAllocateProducerIdsRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.allocateProducerIdsRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testControllerRegistrationRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.controllerRegistrationRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testEnvelopeRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.envelopeRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testProduceRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.produceRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testWriteTxnMarkersRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.writeTxnMarkersRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testCreateTopicsRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.createTopicsRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testFindCoordinatorRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.findCoordinatorRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testAddPartitionsToTxnRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.addPartitionsToTxnRequestHeaderVersion());
    }

    @ParameterizedTest
    @EnumSource(value = MetadataVersion.class)
    public void testListOffsetsRequestHeaderVersion(MetadataVersion metadataVersion) {
        short expectedVersion = metadataVersion.isAtLeast(IBP_4_5_IV0) ? (short) 3 : (short) 2;
        assertEquals(expectedVersion, metadataVersion.listOffsetsRequestHeaderVersion());
    }
}
