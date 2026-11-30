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
package org.apache.kafka.clients.admin;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.annotation.InterfaceAudience;
import org.apache.kafka.common.annotation.InterfaceStability;
import org.apache.kafka.common.protocol.Errors;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Options for {@link Admin#addRaftVoter}.
 *
 * <p>
 * The clusterId is optional.
 * <p>
 * If provided, the request will only succeed if the cluster id matches the id of the current cluster.
 * If the cluster id does not match, the request will fail with {@link Errors#INCONSISTENT_CLUSTER_ID}.
 * <p>
 * If not provided, the cluster id check is skipped.
 */
@InterfaceStability.Stable
@InterfaceAudience.Public
public class AddRaftVoterOptions extends AbstractOptions<AddRaftVoterOptions> {
    private Optional<String> clusterId = Optional.empty();
    private Optional<Uuid> voterDirectoryId = Optional.empty();
    private Set<RaftVoterEndpoint> endpoints = Set.of();

    public AddRaftVoterOptions setClusterId(Optional<String> clusterId) {
        this.clusterId = Objects.requireNonNull(clusterId);
        return this;
    }

    public Optional<String> clusterId() {
        return clusterId;
    }

    public AddRaftVoterOptions setVoterDirectoryId(Optional<Uuid> voterDirectoryId) {
        this.voterDirectoryId = Objects.requireNonNull(voterDirectoryId);
        return this;
    }

    public Optional<Uuid> voterDirectoryId() {
        return voterDirectoryId;
    }

    public AddRaftVoterOptions setEndpoints(Set<RaftVoterEndpoint> endpoints) {
        this.endpoints = Set.copyOf(Objects.requireNonNull(endpoints));
        return this;
    }

    public Set<RaftVoterEndpoint> endpoints() {
        return endpoints;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AddRaftVoterOptions that = (AddRaftVoterOptions) o;
        return Objects.equals(clusterId, that.clusterId) &&
            Objects.equals(voterDirectoryId, that.voterDirectoryId) &&
            Objects.equals(endpoints, that.endpoints) &&
            Objects.equals(timeoutMs, that.timeoutMs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clusterId, voterDirectoryId, endpoints, timeoutMs);
    }

    @Override
    public String toString() {
        return "AddRaftVoterOptions(" +
            "clusterId=" + clusterId +
            ", voterDirectoryId=" + voterDirectoryId +
            ", endpoints=" + endpoints +
            ", timeoutMs=" + timeoutMs +
            ')';
    }
}
