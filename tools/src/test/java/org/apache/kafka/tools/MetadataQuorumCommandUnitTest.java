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
package org.apache.kafka.tools;

import org.apache.kafka.clients.admin.AddRaftVoterResult;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.RaftVoterEndpoint;
import org.apache.kafka.clients.admin.RemoveRaftVoterOptions;
import org.apache.kafka.clients.admin.RemoveRaftVoterResult;
import org.apache.kafka.clients.admin.UnregisterControllerResult;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.VoterNotFoundException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.internals.UnsupportedProtocolFieldException;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.metadata.properties.MetaProperties;
import org.apache.kafka.metadata.properties.MetaPropertiesEnsemble;
import org.apache.kafka.metadata.properties.PropertiesUtils;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MetadataQuorumCommandUnitTest {
    @Test
    public void testRemoveControllerDryRun() {
        List<String> outputs = List.of(
            ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                    "remove-controller",
                    "--controller-id", "2",
                    "--controller-directory-id", "_KWDkTahTVaiVVVTaugNew",
                    "--dry-run"))).split("\n"));
        assertTrue(outputs.contains("DRY RUN of removing KRaft controller 2 with directory id _KWDkTahTVaiVVVTaugNew"),
            "Failed to find expected output in stdout: " + outputs);
    }

    @Test
    public void testRemoveControllerDryRunWithUnregister() {
        List<String> outputs = List.of(
            ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                    "remove-controller",
                    "--controller-id", "2",
                    "--controller-directory-id", "_KWDkTahTVaiVVVTaugNew",
                    "--dry-run",
                    "--unregister"))).split("\n"));
        assertTrue(outputs.contains("DRY RUN of removing KRaft controller 2 with directory id _KWDkTahTVaiVVVTaugNew"),
            "Failed to find expected output in stdout: " + outputs);
        assertTrue(outputs.contains("DRY RUN of unregistering KRaft controller 2"),
            "Failed to find expected unregister output in stdout: " + outputs);
    }

    @Test
    public void testGetControllerIdWithoutId() {
        Properties props = new Properties();
        props.setProperty("process.roles", "controller");
        assertEquals("node.id not found in configuration file. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> assertEquals(4, MetadataQuorumCommand.getControllerId(props))).
                    getMessage());
    }

    @Test
    public void testGetControllerId() throws Exception {
        Properties props = new Properties();
        props.setProperty("node.id", "4");
        props.setProperty("process.roles", "controller");
        assertEquals(4, MetadataQuorumCommand.getControllerId(props));
    }

    @Test
    public void testGetNegativeControllerId() {
        Properties props = new Properties();
        props.setProperty("node.id", "-4");
        props.setProperty("process.roles", "controller");
        assertEquals("node.id was negative in configuration file. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> assertEquals(4, MetadataQuorumCommand.getControllerId(props))).
                    getMessage());
    }

    @Test
    public void testGetControllerIdWithoutProcessRoles() {
        Properties props = new Properties();
        props.setProperty("node.id", "4");
        assertEquals("process.roles did not contain 'controller' in configuration file. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> assertEquals(4, MetadataQuorumCommand.getControllerId(props))).
                    getMessage());
    }

    @Test
    public void testGetControllerIdWithBrokerProcessRoles() {
        Properties props = new Properties();
        props.setProperty("node.id", "4");
        props.setProperty("process.roles", "broker");
        assertEquals("process.roles did not contain 'controller' in configuration file. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> assertEquals(4, MetadataQuorumCommand.getControllerId(props))).
                    getMessage());
    }

    @Test
    public void testGetMetadataDirectory() throws Exception {
        Properties props = new Properties();
        props.setProperty("metadata.log.dir", "/tmp/meta");
        props.setProperty("log.dirs", "/tmp/log,/tmp/log2");
        assertEquals("/tmp/meta", MetadataQuorumCommand.getMetadataDirectory(props));
    }

    @Test
    public void testGetMetadataDirectoryFromLogDirs() throws Exception {
        Properties props = new Properties();
        props.setProperty("log.dirs", "/tmp/log");
        assertEquals("/tmp/log", MetadataQuorumCommand.getMetadataDirectory(props));
    }

    @Test
    public void testGetMetadataDirectoryFromMultipleLogDirs() throws Exception {
        Properties props = new Properties();
        props.setProperty("log.dirs", "/tmp/log,/tmp/log2");
        assertEquals("/tmp/log", MetadataQuorumCommand.getMetadataDirectory(props));
    }

    @Test
    public void testGetMetadataDirectoryFailure() {
        Properties props = new Properties();
        assertEquals("Neither metadata.log.dir nor log.dirs were found. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> MetadataQuorumCommand.getMetadataDirectory(props)).
                    getMessage());
    }

    static class MetadataQuorumCommandUnitTestEnv implements AutoCloseable {
        File metadataDir;

        MetadataQuorumCommandUnitTestEnv(Optional<Uuid> directoryId) throws Exception {
            this.metadataDir = TestUtils.tempDirectory();
            new MetaPropertiesEnsemble.Copier(MetaPropertiesEnsemble.EMPTY).
                setMetaLogDir(Optional.of(metadataDir.getAbsolutePath())).
                setLogDirProps(metadataDir.getAbsolutePath(),
                    new MetaProperties.Builder().
                        setClusterId("Ig-WB32JRqqzct3VafTr0w").
                        setNodeId(2).
                        setDirectoryId(directoryId).
                            build()).
                    writeLogDirChanges();
        }

        File writePropertiesFile() throws IOException {
            Properties props = new Properties();
            props.setProperty("metadata.log.dir", metadataDir.getAbsolutePath());
            props.setProperty("log.dirs", metadataDir.getAbsolutePath());
            props.setProperty("process.roles", "controller,broker");
            props.setProperty("node.id", "5");
            props.setProperty("controller.listener.names", "CONTROLLER,CONTROLLER_SSL");
            props.setProperty("listeners", "CONTROLLER://:9093,CONTROLLER_SSL://:9094");
            props.setProperty("advertised.listeners", "CONTROLLER://example.com:9093,CONTROLLER_SSL://example.com:9094");
            File file = new File(metadataDir, "controller.properties");
            PropertiesUtils.writePropertiesFile(props, file.getAbsolutePath(), false);
            return file;
        }

        @Override
        public void close() throws Exception {
            Utils.delete(metadataDir);
        }
    }

    @Test
    public void testGetMetadataDirectoryId() throws Exception {
        try (MetadataQuorumCommandUnitTestEnv testEnv =
                new MetadataQuorumCommandUnitTestEnv(Optional.
                    of(Uuid.fromString("wZoXPqWoSu6F6c8MkmdyAg")))) {
            assertEquals(Uuid.fromString("wZoXPqWoSu6F6c8MkmdyAg"),
                MetadataQuorumCommand.getMetadataDirectoryId(testEnv.metadataDir.getAbsolutePath()));
        }
    }

    @Test
    public void testGetMetadataDirectoryIdWhenThereIsNoId() throws Exception {
        try (MetadataQuorumCommandUnitTestEnv testEnv =
                 new MetadataQuorumCommandUnitTestEnv(Optional.empty())) {
            assertEquals("No directory id found in " + testEnv.metadataDir.getAbsolutePath(),
                assertThrows(TerseException.class,
                    () -> MetadataQuorumCommand.getMetadataDirectoryId(testEnv.metadataDir.getAbsolutePath())).
                        getMessage());
        }
    }

    @Test
    public void testGetMetadataDirectoryIdWhenThereIsNoDirectory() throws Exception {
        try (MetadataQuorumCommandUnitTestEnv testEnv =
                     new MetadataQuorumCommandUnitTestEnv(Optional.empty())) {
            testEnv.close();
            assertEquals("Unable to read meta.properties from " + testEnv.metadataDir.getAbsolutePath(),
                    assertThrows(TerseException.class,
                        () -> MetadataQuorumCommand.getMetadataDirectoryId(testEnv.metadataDir.getAbsolutePath())).
                            getMessage());
        }
    }

    @Test
    public void testGetControllerAdvertisedListenersWithNoControllerListenerNames() {
        Properties props = new Properties();
        assertEquals("controller.listener.names was not found. Is this a valid controller configuration file?",
            assertThrows(TerseException.class,
                () -> MetadataQuorumCommand.getControllerAdvertisedListeners(props)).
                    getMessage());
    }

    @Test
    public void testGetControllerAdvertisedListenersWithNoControllerListenerInformation() {
        Properties props = new Properties();
        props.setProperty("controller.listener.names", "CONTROLLER,CONTROLLER2");
        assertEquals("Cannot find information about controller listener name: CONTROLLER",
            assertThrows(TerseException.class,
                () -> MetadataQuorumCommand.getControllerAdvertisedListeners(props)).
                    getMessage());
    }

    @Test
    public void testGetControllerAdvertisedListenersWithRegularListeners() throws Exception {
        Properties props = new Properties();
        props.setProperty("controller.listener.names", "CONTROLLER,CONTROLLER2");
        props.setProperty("listeners", "CONTROLLER://example.com:9092,CONTROLLER2://:9093");
        assertEquals(Set.of(
            new RaftVoterEndpoint("CONTROLLER", "example.com", 9092),
            new RaftVoterEndpoint("CONTROLLER2", "localhost", 9093)),
                MetadataQuorumCommand.getControllerAdvertisedListeners(props));
    }

    @Test
    public void testGetControllerAdvertisedListenersWithRegularListenersAndAdvertisedListeners() throws Exception {
        Properties props = new Properties();
        props.setProperty("controller.listener.names", "CONTROLLER,CONTROLLER2");
        props.setProperty("listeners", "CONTROLLER://:9092,CONTROLLER2://:9093");
        props.setProperty("advertised.listeners", "CONTROLLER://example.com:9092,CONTROLLER2://example.com:9093");
        assertEquals(Set.of(
            new RaftVoterEndpoint("CONTROLLER", "example.com", 9092),
            new RaftVoterEndpoint("CONTROLLER2", "example.com", 9093)),
                MetadataQuorumCommand.getControllerAdvertisedListeners(props));
    }

    @Test
    public void testAddControllerDryRun() throws Exception {
        try (MetadataQuorumCommandUnitTestEnv testEnv =
                 new MetadataQuorumCommandUnitTestEnv(Optional.
                     of(Uuid.fromString("wZoXPqWoSu6F6c8MkmdyAg")))) {
            File propsFile = testEnv.writePropertiesFile();
            List<String> outputs = List.of(
                ToolsTestUtils.captureStandardOut(() ->
                    assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                        "--command-config", propsFile.getAbsolutePath(),
                        "add-controller",
                        "--dry-run"))).split("\n"));
            assertTrue(outputs.contains("DRY RUN of adding controller 5 with directory id " +
                "wZoXPqWoSu6F6c8MkmdyAg and endpoints: CONTROLLER://example.com:9093, CONTROLLER_SSL://example.com:9094"),
                    "Failed to find expected output in stdout: " + outputs);
        }
    }

    @Test
    public void testAddControllerByIdDryRun() {
        List<String> outputs = List.of(
            ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                    "add-controller",
                    "--controller-id", "5",
                    "--dry-run"))).split("\n"));
        assertTrue(outputs.contains("DRY RUN of adding KRaft controller 5"),
            "Failed to find expected output in stdout: " + outputs);
    }

    @Test
    public void testAddControllerByIdWithCommandConfigDryRun() throws Exception {
        try (MetadataQuorumCommandUnitTestEnv testEnv =
                 new MetadataQuorumCommandUnitTestEnv(Optional.
                     of(Uuid.fromString("wZoXPqWoSu6F6c8MkmdyAg")))) {
            // When --controller-id is provided, --command-config is only used to configure the
            // Admin client, so the controller properties in the file (node.id=5) are ignored.
            File propsFile = testEnv.writePropertiesFile();
            List<String> outputs = List.of(
                ToolsTestUtils.captureStandardOut(() ->
                    assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                        "--command-config", propsFile.getAbsolutePath(),
                        "add-controller",
                        "--controller-id", "7",
                        "--dry-run"))).split("\n"));
            assertEquals(List.of("DRY RUN of adding KRaft controller 7"), outputs);
        }
    }

    @Test
    public void testRemoveControllerWithoutDirectoryIdDryRun() {
        List<String> outputs = List.of(
            ToolsTestUtils.captureStandardOut(() ->
                assertEquals(0, MetadataQuorumCommand.mainNoExit("--bootstrap-server", "localhost:9092",
                    "remove-controller",
                    "--controller-id", "3",
                    "--dry-run"))).split("\n"));
        assertTrue(outputs.contains("DRY RUN of removing KRaft controller 3"),
            "Failed to find expected output in stdout: " + outputs);
    }

    private static final int REMOVE_CONTROLLER_ID = 2;
    private static final String REMOVE_DIRECTORY_ID_STRING = "_KWDkTahTVaiVVVTaugNew";
    private static final Uuid REMOVE_DIRECTORY_ID = Uuid.fromString(REMOVE_DIRECTORY_ID_STRING);

    private static <T> KafkaFutureImpl<T> completedFuture(T value) {
        KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
        future.complete(value);
        return future;
    }

    private static <T> KafkaFutureImpl<T> failedFuture(Throwable cause) {
        KafkaFutureImpl<T> future = new KafkaFutureImpl<>();
        future.completeExceptionally(cause);
        return future;
    }

    private static Admin mockAdminForRemoveController(
        KafkaFutureImpl<Void> removeRaftVoterFuture,
        KafkaFutureImpl<Void> unregisterControllerFuture
    ) {
        Admin admin = mock(Admin.class);
        RemoveRaftVoterResult removeResult = mock(RemoveRaftVoterResult.class);
        when(removeResult.all()).thenReturn(removeRaftVoterFuture);
        when(admin.removeRaftVoter(REMOVE_CONTROLLER_ID,
            new RemoveRaftVoterOptions().setVoterDirectoryId(Optional.of(REMOVE_DIRECTORY_ID)))
        ).thenReturn(removeResult);
        if (unregisterControllerFuture != null) {
            UnregisterControllerResult unregisterResult = mock(UnregisterControllerResult.class);
            when(unregisterResult.all()).thenReturn(unregisterControllerFuture);
            when(admin.unregisterController(REMOVE_CONTROLLER_ID)).thenReturn(unregisterResult);
        }
        return admin;
    }

    @Test
    public void testRemoveControllerWithUnregisterSuccess() {
        Admin admin = mockAdminForRemoveController(completedFuture(null), completedFuture(null));
        String stdout = ToolsTestUtils.captureStandardOut(() ->
            assertDoesNotThrow(() ->
                MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                    REMOVE_DIRECTORY_ID_STRING, false, true)));
        assertTrue(stdout.contains("Removed KRaft controller " + REMOVE_CONTROLLER_ID
                + " with directory id " + REMOVE_DIRECTORY_ID_STRING),
            "Expected 'Removed' line in stdout: " + stdout);
        assertTrue(stdout.contains("Unregistered KRaft controller " + REMOVE_CONTROLLER_ID),
            "Expected 'Unregistered' line in stdout: " + stdout);
    }

    @Test
    public void testRemoveControllerFailsWithUnsupportedVersion() {
        Admin admin = mockAdminForRemoveController(
            failedFuture(new UnsupportedVersionException("kraft.version=0 doesn't support voter removal")),
            null);
        TerseException e = assertThrows(TerseException.class,
            () -> MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                REMOVE_DIRECTORY_ID_STRING, false, true));
        assertTrue(e.getMessage().contains("Failed to remove KRaft voter " + REMOVE_CONTROLLER_ID),
            "Expected removal-failure prefix; got: " + e.getMessage());
        assertTrue(e.getMessage().contains("kafka-cluster.sh unregister-controller --id "
                + REMOVE_CONTROLLER_ID),
            "Expected kafka-cluster.sh hint; got: " + e.getMessage());
    }

    @Test
    public void testRemoveControllerWithoutDirectoryIdFailsWithUnsupportedVersion() {
        Admin admin = mock(Admin.class);
        RemoveRaftVoterResult removeResult = mock(RemoveRaftVoterResult.class);
        when(removeResult.all()).thenReturn(failedFuture(new UnsupportedProtocolFieldException(
            "zero voterDirectoryId", "REMOVE_RAFT_VOTER", 0, 1)));
        when(admin.removeRaftVoter(REMOVE_CONTROLLER_ID,
            new RemoveRaftVoterOptions().setVoterDirectoryId(Optional.of(Uuid.ZERO_UUID))))
            .thenReturn(removeResult);
        TerseException e = assertThrows(TerseException.class,
            () -> MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                null, false, true));
        assertTrue(e.getMessage().contains("Specify --controller-directory-id and retry"),
            "Expected --controller-directory-id hint; got: " + e.getMessage());
        assertTrue(!e.getMessage().contains("kafka-cluster.sh unregister-controller"),
            "Unexpected kafka-cluster.sh hint; got: " + e.getMessage());
    }

    @Test
    public void testAddControllerByIdFailsWithUnsupportedVersion() {
        Admin admin = mock(Admin.class);
        AddRaftVoterResult addResult = mock(AddRaftVoterResult.class);
        when(addResult.all()).thenReturn(failedFuture(new UnsupportedProtocolFieldException(
            "zero voterDirectoryId", "ADD_RAFT_VOTER", 1, 2)));
        when(admin.addRaftVoter(5)).thenReturn(addResult);
        TerseException e = assertThrows(TerseException.class,
            () -> MetadataQuorumCommand.handleAddControllerById(admin, false, 5));
        assertTrue(e.getMessage().contains("Use --command-config"),
            "Expected --command-config hint; got: " + e.getMessage());
    }

    @Test
    public void testAddControllerByIdFailsWithKraftVersion0() {
        // The active controller supports AddRaftVoter v2, but kraft.version 0 doesn't support
        // reconfiguration, so --command-config wouldn't help either
        Admin admin = mock(Admin.class);
        AddRaftVoterResult addResult = mock(AddRaftVoterResult.class);
        when(addResult.all()).thenReturn(failedFuture(new UnsupportedVersionException(
            "kraft.version 0 doesn't support reconfiguration")));
        when(admin.addRaftVoter(5)).thenReturn(addResult);
        ExecutionException e = assertThrows(ExecutionException.class,
            () -> MetadataQuorumCommand.handleAddControllerById(admin, false, 5));
        assertInstanceOf(UnsupportedVersionException.class, e.getCause());
    }

    @Test
    public void testRemoveControllerWithoutDirectoryIdFailsWithKraftVersion0() {
        // The active controller supports RemoveRaftVoter v1, but kraft.version 0 doesn't support
        // reconfiguration, so --controller-directory-id wouldn't help either
        Admin admin = mock(Admin.class);
        RemoveRaftVoterResult removeResult = mock(RemoveRaftVoterResult.class);
        when(removeResult.all()).thenReturn(failedFuture(new UnsupportedVersionException(
            "kraft.version 0 doesn't support reconfiguration")));
        when(admin.removeRaftVoter(REMOVE_CONTROLLER_ID,
            new RemoveRaftVoterOptions().setVoterDirectoryId(Optional.of(Uuid.ZERO_UUID))))
            .thenReturn(removeResult);
        ExecutionException e = assertThrows(ExecutionException.class,
            () -> MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                null, false, false));
        assertInstanceOf(UnsupportedVersionException.class, e.getCause());
    }

    @Test
    public void testRemoveControllerFailsWithVoterNotFound() {
        Admin admin = mockAdminForRemoveController(
            failedFuture(new VoterNotFoundException("voter " + REMOVE_CONTROLLER_ID + " is not in the voter set")),
            null);
        TerseException e = assertThrows(TerseException.class,
            () -> MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                REMOVE_DIRECTORY_ID_STRING, false, true));
        assertTrue(e.getMessage().contains("Failed to remove KRaft voter " + REMOVE_CONTROLLER_ID),
            "Expected removal-failure prefix; got: " + e.getMessage());
        assertTrue(e.getMessage().contains("kafka-cluster.sh unregister-controller --id "
                + REMOVE_CONTROLLER_ID),
            "Expected kafka-cluster.sh hint; got: " + e.getMessage());
    }

    @Test
    public void testRemoveControllerSucceedsButUnregisterFails() {
        Admin admin = mockAdminForRemoveController(completedFuture(null),
            failedFuture(new UnknownServerException("server failed to apply unregister")));
        TerseException e = assertThrows(TerseException.class,
            () -> MetadataQuorumCommand.handleRemoveController(admin, REMOVE_CONTROLLER_ID,
                REMOVE_DIRECTORY_ID_STRING, false, true));
        assertTrue(e.getMessage().contains("Failed to unregister controller " + REMOVE_CONTROLLER_ID),
            "Expected post-removal failure prefix; got: " + e.getMessage());
        assertTrue(e.getMessage().contains("kafka-cluster.sh unregister-controller --id "
                + REMOVE_CONTROLLER_ID),
            "Expected kafka-cluster.sh hint; got: " + e.getMessage());
    }
}
