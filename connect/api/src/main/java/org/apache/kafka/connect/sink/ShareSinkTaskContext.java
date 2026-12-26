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
package org.apache.kafka.connect.sink;

import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.metrics.PluginMetrics;

import java.util.Map;

/**
 * Context passed to a {@link ShareSinkTask} to access the Connect runtime.
 */
@InterfaceAudience.Public
public interface ShareSinkTaskContext {

    /**
     * Get the task configuration. This is the latest configuration and may differ from the one passed on startup.
     *
     * @return the task configuration
     */
    Map<String, String> configs();

    /**
     * Get the metrics registry of this task. Metrics registered through it are removed when the task stops.
     *
     * @return the plugin metrics of this task
     */
    PluginMetrics pluginMetrics();

    /**
     * Ask the runtime to call {@link ShareSinkTask#acknowledgements()} soon instead of at its next regular call,
     * for example when an asynchronous write has just finished. This may be called from any thread, and calls
     * made close together are combined. It has no effect when no record is waiting for a verdict.
     */
    void requestAcknowledgements();
}
