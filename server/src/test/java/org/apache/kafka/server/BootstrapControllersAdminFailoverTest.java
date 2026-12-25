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

package org.apache.kafka.server;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.common.test.ClusterInstance;
import org.apache.kafka.common.test.api.ClusterTest;
import org.apache.kafka.common.test.api.Type;
import org.apache.kafka.test.TestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class BootstrapControllersAdminFailoverTest {

    private static final int NUM_ADMINS = 30;

    private static int leaderId(Admin admin) throws Exception {
        return admin.describeMetadataQuorum(new DescribeMetadataQuorumOptions().timeoutMs(500))
            .quorumInfo().get(5, TimeUnit.SECONDS).leaderId();
    }

    private static OptionalInt tryLeaderId(Admin admin) {
        try {
            return OptionalInt.of(leaderId(admin));
        } catch (Exception e) {
            return OptionalInt.empty();
        }
    }

    private static boolean hasNewLeader(Admin admin, int oldLeader) {
        var id = tryLeaderId(admin);
        return id.isPresent() && id.getAsInt() >= 0 && id.getAsInt() != oldLeader;
    }

    private static List<Future<?>> startCallLoops(ExecutorService executor, List<Admin> admins, AtomicBoolean stop) {
        var loops = new ArrayList<Future<?>>();
        for (var admin : admins) {
            loops.add(executor.submit(() -> {
                while (!stop.get()) {
                    // failures are expected while there is no leader
                    tryLeaderId(admin);
                }
            }));
        }
        return loops;
    }

    private static boolean newLeaderElected(ClusterInstance cluster, int oldLeader) {
        return cluster.controllers().entrySet().stream()
            .filter(e -> e.getKey() != oldLeader)
            .map(e -> e.getValue().raftManager().client().leaderAndEpoch().leaderId())
            .allMatch(id -> id.isPresent() && id.getAsInt() != oldLeader);
    }

    /**
     * An Admin created with bootstrap.controllers keeps sending requests while the active controller
     * becomes unreachable. A metadata refresh that lands during the election gets controllerId=-1, so the Admin
     * records no controller. Once the new leader is elected, the Admin must find it again well before
     * metadata.max.age.ms (5 minutes by default) instead of failing every call with
     * "Timed out waiting for a node assignment".
     */
    @ClusterTest(types = {Type.KRAFT}, brokers = 1, controllers = 3)
    public void testAdminFindsNewControllerAfterFailover(ClusterInstance cluster) throws Exception {
        var admins = new ArrayList<Admin>();
        var executor = Executors.newFixedThreadPool(NUM_ADMINS);
        var stop = new AtomicBoolean(false);
        try {
            for (int i = 0; i < NUM_ADMINS; i++) {
                admins.add(cluster.admin(Map.of(
                    AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
                    AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000,
                    // A failed reconnect to the old leader triggers the next metadata refresh, so reconnect and
                    // retry quickly to make the refreshes more likely to land during the election
                    AdminClientConfig.RECONNECT_BACKOFF_MS_CONFIG, 10,
                    AdminClientConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 50,
                    AdminClientConfig.RETRY_BACKOFF_MS_CONFIG, 10,
                    AdminClientConfig.RETRY_BACKOFF_MAX_MS_CONFIG, 50), true));
            }
            int oldLeader = leaderId(admins.get(0));
            for (var admin : admins) {
                leaderId(admin);
            }

            // keep every Admin busy during the failover so that its metadata refreshes run during the election
            var loops = startCallLoops(executor, admins, stop);

            // Stop the listener of the active controller instead of shutting it down. A graceful shutdown
            // resigns and hands the leadership over within milliseconds, but a crash or a network
            // partition makes the followers wait for the fetch timeout and then run an election.
            cluster.controllers().get(oldLeader).socketServer().stopProcessingRequests();

            // an Admin created during the outage must recover as well
            admins.add(cluster.admin(Map.of(), true));

            // check the election on the controllers themselves, not through an Admin
            TestUtils.waitForCondition(() -> newLeaderElected(cluster, oldLeader), 20_000,
                "The other controllers did not elect a new leader");
            stop.set(true);
            for (var loop : loops) {
                loop.get(10, TimeUnit.SECONDS);
            }

            var stuck = new ArrayList<>(admins);
            TestUtils.waitForCondition(() -> {
                stuck.removeIf(admin -> hasNewLeader(admin, oldLeader));
                return stuck.isEmpty();
            }, 20_000, () -> stuck.size() + " of " + admins.size()
                + " Admins with bootstrap.controllers did not find the new controller leader");
        } finally {
            stop.set(true);
            executor.shutdownNow();
            for (var admin : admins) {
                admin.close(Duration.ZERO);
            }
        }
    }
}
