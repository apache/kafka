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
package org.apache.kafka.connect.runtime;

import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.connect.sink.ShareSinkTaskContext;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

class WorkerShareSinkTaskContext implements ShareSinkTaskContext {

    private final Supplier<Map<String, String>> configs;
    private final PluginMetrics pluginMetrics;
    private final Runnable acknowledgementRequest;

    WorkerShareSinkTaskContext(Supplier<Map<String, String>> configs, PluginMetrics pluginMetrics,
                               Runnable acknowledgementRequest) {
        this.configs = Objects.requireNonNull(configs);
        this.pluginMetrics = Objects.requireNonNull(pluginMetrics);
        this.acknowledgementRequest = Objects.requireNonNull(acknowledgementRequest);
    }

    @Override
    public Map<String, String> configs() {
        return Collections.unmodifiableMap(new HashMap<>(configs.get()));
    }

    @Override
    public PluginMetrics pluginMetrics() {
        return pluginMetrics;
    }

    @Override
    public void requestAcknowledgements() {
        acknowledgementRequest.run();
    }
}
