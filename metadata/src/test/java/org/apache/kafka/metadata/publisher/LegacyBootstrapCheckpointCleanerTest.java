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
package org.apache.kafka.metadata.publisher;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.FeatureLevelRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.image.loader.SnapshotManifest;
import org.apache.kafka.metadata.bootstrap.BootstrapMetadata;
import org.apache.kafka.server.common.MetadataVersion;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class LegacyBootstrapCheckpointCleanerTest {
    private static final ApiMessage METADATA_VERSION_RECORD = new FeatureLevelRecord().
        setName(MetadataVersion.FEATURE_NAME).
        setFeatureLevel(MetadataVersion.latestProduction().featureLevel());

    @TempDir
    Path metadataLogDir;

    private Path checkpoint;
    private LegacyBootstrapCheckpointCleaner cleaner;

    @BeforeEach
    public void setUp() {
        checkpoint = metadataLogDir.resolve(BootstrapMetadata.BINARY_BOOTSTRAP_FILENAME);
        cleaner = new LegacyBootstrapCheckpointCleaner(0, metadataLogDir);
    }

    @Test
    public void testDeletesCheckpointOnceMetadataVersionIsCommitted() throws IOException {
        Files.createFile(checkpoint);
        Path other = Files.createFile(metadataLogDir.resolve("meta.properties"));
        publish(METADATA_VERSION_RECORD);
        assertFalse(Files.exists(checkpoint));
        assertTrue(Files.exists(other));
    }

    @Test
    public void testKeepsCheckpointUntilMetadataVersionIsCommitted() throws IOException {
        Files.createFile(checkpoint);
        publish();
        assertTrue(Files.exists(checkpoint));
        publish(new TopicRecord().setName("foo").setTopicId(Uuid.randomUuid()));
        assertTrue(Files.exists(checkpoint));
        publish(METADATA_VERSION_RECORD);
        assertFalse(Files.exists(checkpoint));
    }

    @Test
    public void testMissingCheckpoint() {
        publish(METADATA_VERSION_RECORD);
        assertFalse(Files.exists(checkpoint));
    }

    @Test
    public void testDeletionFailureIsNotPropagated() throws IOException {
        // A non-empty directory cannot be deleted by Files.deleteIfExists.
        Files.createDirectory(checkpoint);
        Files.createFile(checkpoint.resolve("file"));
        publish(METADATA_VERSION_RECORD);
        assertTrue(Files.exists(checkpoint));
    }

    private void publish(ApiMessage... records) {
        MetadataDelta delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build();
        for (ApiMessage record : records) {
            delta.replay(record);
        }
        MetadataImage image = delta.apply(MetadataProvenance.EMPTY);
        cleaner.onMetadataUpdate(delta, image, new SnapshotManifest(MetadataProvenance.EMPTY, 0));
    }
}
