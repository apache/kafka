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

package org.apache.kafka.common.network;

import java.util.Objects;
import java.util.Optional;

public class ClientInformation {
    public static final String UNKNOWN_NAME_OR_VERSION = "unknown";
    public static final ClientInformation EMPTY = new ClientInformation(UNKNOWN_NAME_OR_VERSION, UNKNOWN_NAME_OR_VERSION);

    private final String softwareName;
    private final String softwareVersion;
    private final Optional<String> frameworkName;
    private final Optional<String> frameworkVersion;
    private final Optional<String> frameworkId;

    public ClientInformation(String softwareName, String softwareVersion) {
        this(softwareName, softwareVersion, Optional.empty(), Optional.empty(), Optional.empty());
    }

    public ClientInformation(String softwareName, String softwareVersion, Optional<String> frameworkName,
                             Optional<String> frameworkVersion, Optional<String> frameworkId) {
        this.softwareName = softwareName.isEmpty() ? UNKNOWN_NAME_OR_VERSION : softwareName;
        this.softwareVersion = softwareVersion.isEmpty() ? UNKNOWN_NAME_OR_VERSION : softwareVersion;
        this.frameworkName = frameworkName;
        this.frameworkVersion = frameworkVersion;
        this.frameworkId = frameworkId;
    }

    public String softwareName() {
        return this.softwareName;
    }

    public String softwareVersion() {
        return this.softwareVersion;
    }

    public Optional<String> frameworkName() {
        return this.frameworkName;
    }

    public Optional<String> frameworkVersion() {
        return this.frameworkVersion;
    }

    public Optional<String> frameworkId() {
        return this.frameworkId;
    }

    /**
     * Returns the client information with the framework information removed, leaving just the software
     * name and version. This is the identity used as a metric key, because the metrics are tagged only
     * by the software name and version. (KIP-1368)
     */
    public ClientInformation withoutFrameworkInformation() {
        if (frameworkName.isEmpty() && frameworkVersion.isEmpty() && frameworkId.isEmpty()) {
            return this;
        }
        return new ClientInformation(softwareName, softwareVersion);
    }

    @Override
    public String toString() {
        return "ClientInformation(softwareName=" + softwareName +
            ", softwareVersion=" + softwareVersion +
            ", frameworkName=" + frameworkName +
            ", frameworkVersion=" + frameworkVersion +
            ", frameworkId=" + frameworkId + ")";
    }

    @Override
    public int hashCode() {
        return Objects.hash(softwareName, softwareVersion, frameworkName, frameworkVersion, frameworkId);
    }

    @Override
    public boolean equals(Object o) {
        if (o == null) {
            return false;
        }
        if (!(o instanceof ClientInformation)) {
            return false;
        }
        ClientInformation other = (ClientInformation) o;
        return Objects.equals(other.softwareName, this.softwareName) &&
            Objects.equals(other.softwareVersion, this.softwareVersion) &&
            Objects.equals(other.frameworkName, this.frameworkName) &&
            Objects.equals(other.frameworkVersion, this.frameworkVersion) &&
            Objects.equals(other.frameworkId, this.frameworkId);
    }
}
