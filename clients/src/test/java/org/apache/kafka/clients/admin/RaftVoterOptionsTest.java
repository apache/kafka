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

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class RaftVoterOptionsTest {

    @Test
    public void testAddRaftVoterOptionsCopiesEndpoints() {
        RaftVoterEndpoint endpoint = new RaftVoterEndpoint("CONTROLLER", "example.com", 8080);
        Set<RaftVoterEndpoint> endpoints = new HashSet<>(Set.of(endpoint));
        AddRaftVoterOptions options = new AddRaftVoterOptions().setEndpoints(endpoints);

        endpoints.add(new RaftVoterEndpoint("CONTROLLER", "other.example.com", 8080));

        assertEquals(Set.of(endpoint), options.endpoints());
        assertThrows(UnsupportedOperationException.class,
            () -> options.endpoints().add(new RaftVoterEndpoint("CONTROLLER", "another.example.com", 8080)));
    }

    @Test
    public void testAddRaftVoterOptionsRejectsNull() {
        AddRaftVoterOptions options = new AddRaftVoterOptions();
        assertThrows(NullPointerException.class, () -> options.setClusterId(null));
        assertThrows(NullPointerException.class, () -> options.setVoterDirectoryId(null));
        assertThrows(NullPointerException.class, () -> options.setEndpoints(null));
    }

    @Test
    public void testRemoveRaftVoterOptionsRejectsNull() {
        RemoveRaftVoterOptions options = new RemoveRaftVoterOptions();
        assertThrows(NullPointerException.class, () -> options.setClusterId(null));
        assertThrows(NullPointerException.class, () -> options.setVoterDirectoryId(null));
    }
}
