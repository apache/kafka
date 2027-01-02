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

import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.loader.LoaderManifest;
import org.apache.kafka.image.publisher.MetadataPublisher;
import org.apache.kafka.metadata.bootstrap.BootstrapMetadata;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Deletes the legacy bootstrap.checkpoint file once it is no longer needed. See KIP-1170.
 *
 * The controller only uses the bootstrap metadata while the metadata log has no metadata.version, so the
 * file is obsolete as soon as a metadata.version has been committed.
 */
public class LegacyBootstrapCheckpointCleaner implements MetadataPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(LegacyBootstrapCheckpointCleaner.class);

    private final int nodeId;
    private final Path checkpointPath;
    private boolean done = false;

    public LegacyBootstrapCheckpointCleaner(int nodeId, Path metadataLogDir) {
        this.nodeId = nodeId;
        this.checkpointPath = metadataLogDir.resolve(BootstrapMetadata.BINARY_BOOTSTRAP_FILENAME);
    }

    @Override
    public String name() {
        return "LegacyBootstrapCheckpointCleaner id=" + nodeId;
    }

    @Override
    public void onMetadataUpdate(MetadataDelta delta, MetadataImage newImage, LoaderManifest manifest) {
        if (done || newImage.features().metadataVersion().isEmpty()) {
            return;
        }
        // Only try once per process. If the deletion fails, it is attempted again after the next restart.
        done = true;
        try {
            if (Files.deleteIfExists(checkpointPath)) {
                LOG.info("Deleted {} because the cluster metadata has already been bootstrapped.", checkpointPath);
            }
        } catch (IOException | RuntimeException e) {
            LOG.warn("Unable to delete the obsolete file {}. It can be deleted manually.", checkpointPath, e);
        }
    }
}
