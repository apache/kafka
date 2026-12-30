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
package org.apache.kafka.clients.consumer.internals;

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.consumer.internals.events.BackgroundEventHandler;
import org.apache.kafka.clients.consumer.internals.events.ErrorEvent;
import org.apache.kafka.common.errors.UnsupportedVersionException;

import java.util.Map;

/**
 * Detects clusters without transactional share acknowledgements and reports them to the application.
 */
final class TransactionalShareFeature {
    private final ApiVersions apiVersions;
    private final BackgroundEventHandler backgroundEventHandler;

    TransactionalShareFeature(ApiVersions apiVersions, BackgroundEventHandler backgroundEventHandler) {
        this.apiVersions = apiVersions;
        this.backgroundEventHandler = backgroundEventHandler;
    }

    /**
     * Without share.version 3 the brokers do not return acquisition IDs, so the records could never be acknowledged.
     */
    boolean isMissing() {
        Map<String, Short> finalizedFeatures = apiVersions.getFinalizedFeaturesInfo().finalizedFeatures;
        return finalizedFeatures != null && finalizedFeatures.getOrDefault("share.version", (short) 0) < 3;
    }

    static boolean isMissing(Throwable fetchError) {
        return fetchError instanceof UnsupportedVersionException;
    }

    void reportMissing() {
        backgroundEventHandler.add(new ErrorEvent(new UnsupportedVersionException(
            "Transactional share acknowledgements require share.version 3 and brokers which support ShareFetch version 3")));
    }
}
