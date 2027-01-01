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

package org.apache.kafka.server.share.persister;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.KafkaClient;
import org.apache.kafka.clients.RequestCompletionHandler;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.DeleteShareGroupStateRequestData;
import org.apache.kafka.common.message.DeleteShareGroupStateResponseData;
import org.apache.kafka.common.message.FindCoordinatorRequestData;
import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.InitializeShareGroupStateRequestData;
import org.apache.kafka.common.message.InitializeShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateResponseData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryRequestData;
import org.apache.kafka.common.message.ReadShareGroupStateSummaryResponseData;
import org.apache.kafka.common.message.WriteShareGroupStateRequestData;
import org.apache.kafka.common.message.WriteShareGroupStateResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.DeleteShareGroupStateRequest;
import org.apache.kafka.common.requests.DeleteShareGroupStateResponse;
import org.apache.kafka.common.requests.FindCoordinatorRequest;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.InitializeShareGroupStateRequest;
import org.apache.kafka.common.requests.InitializeShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateRequest;
import org.apache.kafka.common.requests.ReadShareGroupStateResponse;
import org.apache.kafka.common.requests.ReadShareGroupStateSummaryRequest;
import org.apache.kafka.common.requests.ReadShareGroupStateSummaryResponse;
import org.apache.kafka.common.requests.WriteShareGroupStateRequest;
import org.apache.kafka.common.requests.WriteShareGroupStateResponse;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.ExponentialBackoffManager;
import org.apache.kafka.server.share.SharePartitionKey;
import org.apache.kafka.server.util.InterBrokerSendThread;
import org.apache.kafka.server.util.RequestAndCompletionHandler;
import org.apache.kafka.server.util.timer.Timer;
import org.apache.kafka.server.util.timer.TimerTask;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;

/**
 * This class encapsulates various handler classes corresponding to share
 * state RPCs. It also holds an {@link InterBrokerSendThread} specialization
 * which manages the sending the RPC requests over the network.
 * This class is for the exclusive purpose of being used with {@link DefaultStatePersister}
 * but can be extended for other {@link Persister} implementations as well.
 */
public class PersisterStateManager {
    private SendThread sender;
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    public static final long REQUEST_BACKOFF_MS = 1_000L;
    public static final long REQUEST_BACKOFF_MAX_MS = 30_000L;
    private static final int MAX_FIND_COORD_ATTEMPTS = 5;
    private static final long TRANSACTION_CONFLICT_BACKOFF_MS = 5L;
    private static final long TRANSACTION_CONFLICT_BACKOFF_MAX_MS = 1_000L;
    private static final int MAX_TRANSACTION_CONFLICT_ATTEMPTS = 36;    // about 30 seconds in total
    private static final int RETRY_BACKOFF_EXP_BASE = CommonClientConfigs.RETRY_BACKOFF_EXP_BASE;
    private static final double RETRY_BACKOFF_JITTER = CommonClientConfigs.RETRY_BACKOFF_JITTER;
    private final Time time;
    private final Timer timer;
    private final ShareCoordinatorMetadataCacheHelper cacheHelper;
    // holds the set of share coord nodes for each RPC type which is currently sent but not completed
    private final Map<RPCType, Set<Node>> inFlight = new HashMap<>();

    // Mapping for batchable RPCs. The top level grouping is based on destination share coordinator node.
    // Since kafkaApis for each RPC type are separate, we cannot batch different types of RPCs. Hence, we need
    // RPCType'd key inner map.
    // The RPC schemas defined in kip-932 have a single group id per request. Hence, we cannot batch RPCs
    // with different groupIds and therefore, another inner map keyed on groupId is needed.
    // Finally, the value is a list of handlers
    private final Map<Node, Map<RPCType, Map<String, List<PersisterStateManagerHandler>>>> nodeRPCMap = new HashMap<>();

    // Final object to serve synchronization needs.
    private final Object nodeMapLock = new Object();

    // Called when the generateRequests method is executed by InterBrokerSendThread, returning requests.
    // Mainly for testing and introspection purpose to inspect the state of the nodeRPC map
    // when generateRequests is called.
    private Runnable generateCallback;

    public enum RPCType {
        INITIALIZE,
        READ,
        WRITE,
        DELETE,
        SUMMARY,
        UNKNOWN
    }

    /**
     * Creates a new PersisterStateManager.
     *
     * <p>The caller retains ownership of the supplied {@link Timer} and is responsible for
     * closing it. {@link #stop()} will not close the timer, allowing it to be shared with
     * other components.
     */
    public PersisterStateManager(KafkaClient client, ShareCoordinatorMetadataCacheHelper cacheHelper, Time time, Timer timer) {
        if (client == null) {
            throw new IllegalArgumentException("Kafkaclient must not be null.");
        }
        if (time == null) {
            throw new IllegalArgumentException("Time must not be null.");
        }
        if (timer == null) {
            throw new IllegalArgumentException("Timer must not be null.");
        }
        if (cacheHelper == null) {
            throw new IllegalArgumentException("CacheHelper must not be null.");
        }
        this.time = time;
        this.timer = timer;
        this.cacheHelper = cacheHelper;
        this.sender = new SendThread(
            "PersisterStateManager",
            client,
            Math.toIntExact(CommonClientConfigs.DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS),  //30 seconds
            this.time,
            true,
            new Random(this.time.milliseconds()));
    }

    public void enqueue(PersisterStateManagerHandler handler) {
        this.sender.enqueue(handler);
    }

    public void start() {
        if (isStarted.compareAndSet(false, true)) {
            this.sender.start();
        }
    }

    public void stop() throws Exception {
        if (isStarted.compareAndSet(true, false)) {
            this.sender.shutdown();
        }
    }

    // test visibility
    Map<Node, Map<RPCType, Map<String, List<PersisterStateManagerHandler>>>> nodeRPCMap() {
        return nodeRPCMap;
    }

    // test visibility
    Collection<RequestAndCompletionHandler> generateRequests() {
        return sender.generateRequests();
    }

    public void setGenerateCallback(Runnable generateCallback) {
        this.generateCallback = generateCallback;
    }

    /**
     * Demultiplexes a combined RPC response into topicId -> partition -> per-partition result, so that
     * each handler of a coalesced request finds its own slice in O(1) rather than rescanning the whole
     * response (which costs O(N) per handler, hence O(N^2) per batch). A request can hold several entries for
     * one partition. The results have the order of the request, so each handler takes the next one.
     *
     * @param <P> per-partition result type of the RPC, e.g. {@link WriteShareGroupStateResponseData.PartitionResult}
     */
    static final class PartitionResultIndex<P> {
        private final Map<Uuid, Map<Integer, Deque<P>>> index;

        private PartitionResultIndex(Map<Uuid, Map<Integer, Deque<P>>> index) {
            this.index = index;
        }

        /**
         * @param results    per-topic results of the combined response
         * @param topicId    extracts the topic id from a per-topic result
         * @param partitions extracts the per-partition results of a per-topic result
         * @param partition  extracts the partition number from a per-partition result
         * @param <T>        per-topic result type of the RPC, e.g. {@link WriteShareGroupStateResponseData.WriteStateResult}
         * @param <P>        per-partition result type of the RPC
         */
        static <T, P> PartitionResultIndex<P> build(
            List<T> results,
            Function<T, Uuid> topicId,
            Function<T, List<P>> partitions,
            ToIntFunction<P> partition
        ) {
            Map<Uuid, Map<Integer, Deque<P>>> index = new HashMap<>();
            for (T result : results) {
                Map<Integer, Deque<P>> byPartition = index.computeIfAbsent(topicId.apply(result), t -> new HashMap<>());
                for (P p : partitions.apply(result)) {
                    byPartition.computeIfAbsent(partition.applyAsInt(p), ignored -> new ArrayDeque<>(1)).add(p);
                }
            }
            return new PartitionResultIndex<>(index);
        }

        P get(SharePartitionKey key) {
            Map<Integer, Deque<P>> byPartition = index.get(key.topicId());
            Deque<P> partitionResults = byPartition == null ? null : byPartition.get(key.partition());
            if (partitionResults == null) return null;
            // Older brokers return one result for all entries of a partition.
            return partitionResults.size() > 1 ? partitionResults.poll() : partitionResults.peek();
        }
    }

    /**
     * Parent class of all RPCs. Uses template pattern to implement core methods.
     * Various child classes can extend this class to define how to handle RPC specific
     * responses, retries, batching etc.
     * <p>
     * Since the find coordinator RPC/lookup is a necessary pre-condition for all
     * share state RPCs, the infra code for it is encapsulated in this class itself.
     */
    public abstract class PersisterStateManagerHandler implements RequestCompletionHandler {
        protected Node coordinatorNode;
        private final ExponentialBackoffManager findCoordBackoff;
        protected final SharePartitionKey partitionKey;
        // Index of the combined response, shared across the handlers of one coalesced request; assigned
        // before onComplete and read-and-cleared by lookupPartitionResult (KAFKA-20803).
        private PartitionResultIndex<?> sharedResultIndex;

        public PersisterStateManagerHandler(
            String groupId,
            Uuid topicId,
            int partition,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            this.findCoordBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
            partitionKey = SharePartitionKey.getInstance(groupId, topicId, partition);
        }

        /**
         * Child classes must provide their own static logger instance. This avoids unnecessary resource usage
         * caused by creating a large number of logger instances.
         *
         * @return child class logger
         */
        protected abstract Logger log();

        /**
         * Child class must create appropriate builder object for the handled RPC
         *
         * @return builder for the request
         */
        protected abstract AbstractRequest.Builder<? extends AbstractRequest> requestBuilder();

        /**
         * Handles the response for an RPC.
         *
         * @param response - Client response
         */
        protected abstract void handleRequestResponse(ClientResponse response);

        /**
         * Indexes a combined response so every handler of the batch can look up its own slice. Overridden
         * per RPC type; the base implementation leaves the O(1) path disabled. Implementations must tolerate
         * a null or bodyless response and return null for it.
         *
         * @param response - Client response, possibly null
         * @return index of the combined response, or null when there is no usable body
         */
        protected PartitionResultIndex<?> buildResultIndex(ClientResponse response) {
            return null;
        }

        /**
         * Returns this handler's per-partition result from the combined response in O(1), preferring the
         * index built once for the whole batch and otherwise indexing the response on its own.
         *
         * @param response - Client response
         * @return the per-partition result, or null when the response carries none for this partition
         */
        @SuppressWarnings("unchecked")
        protected final <R> R lookupPartitionResult(ClientResponse response) {
            PartitionResultIndex<?> index = sharedResultIndex;
            sharedResultIndex = null;
            if (index == null) {
                index = buildResultIndex(response);
            }
            return index == null ? null : ((PartitionResultIndex<R>) index).get(partitionKey());
        }

        /**
         * Returns true if the response is valid for the respective child class.
         *
         * @param response - Client response
         * @return - boolean
         */
        protected abstract boolean isResponseForRequest(ClientResponse response);

        /**
         * Handle invalid find coordinator response. If error is UNKNOWN_SERVER_ERROR, look at the
         * exception details to figure out the problem.
         *
         * @param error
         * @param exception
         */
        protected abstract void findCoordinatorErrorResponse(Errors error, Exception exception);

        /**
         * Handle invalid RPC request response. If error is UNKNOWN_SERVER_ERROR, look at the
         * exception details to figure out the problem.
         *
         * @param error
         * @param exception
         */
        protected abstract void requestErrorResponse(Errors error, Exception exception);

        /**
         * Child class must provide a descriptive name for the implementation.
         *
         * @return String
         */
        protected abstract String name();

        /**
         * Child class must return appropriate type of RPC here
         *
         * @return String
         */
        protected abstract RPCType rpcType();

        /**
         * Child class should return the appropriate completable future encapsulating
         * the response for the RPC.
         *
         * @return A completable future of RPC response
         */
        protected abstract CompletableFuture<? extends AbstractResponse> result();

        /**
         * Returns builder for share coordinator
         *
         * @return builder for find coordinator
         */
        protected AbstractRequest.Builder<FindCoordinatorRequest> findShareCoordinatorBuilder() {
            return new FindCoordinatorRequest.Builder(new FindCoordinatorRequestData()
                .setKeyType(FindCoordinatorRequest.CoordinatorType.SHARE.id())
                .setKey(partitionKey().asCoordinatorKey()),
                cacheHelper.findCoordinatorRequestHeaderVersion()
            );
        }

        public void addRequestToNodeMap(Node node, PersisterStateManagerHandler handler) {
            if (!handler.isBatchable()) {
                return;
            }
            synchronized (nodeMapLock) {
                nodeRPCMap.computeIfAbsent(node, k -> new HashMap<>())
                    .computeIfAbsent(handler.rpcType(), k -> new HashMap<>())
                    .computeIfAbsent(partitionKey().groupId(), k -> new LinkedList<>())
                    .add(handler);
            }
            sender.wakeup();
        }

        /**
         * Returns true is coordinator node is not yet set
         *
         * @return boolean
         */
        protected boolean lookupNeeded() {
            if (coordinatorNode != null) {
                return false;
            }
            if (cacheHelper.containsTopic(Topic.SHARE_GROUP_STATE_TOPIC_NAME)) {
                log().debug("{} internal topic already exists.", Topic.SHARE_GROUP_STATE_TOPIC_NAME);
                Node node = cacheHelper.getShareCoordinator(partitionKey(), Topic.SHARE_GROUP_STATE_TOPIC_NAME);
                if (node != Node.noNode()) {
                    log().debug("Found coordinator node in cache: {}", node);
                    coordinatorNode = node;
                    addRequestToNodeMap(node, this);
                    return false;
                }
            }
            return true;
        }

        /**
         * Returns the String key to be used as share coordinator key
         *
         * @return String
         */
        protected SharePartitionKey partitionKey() {
            return partitionKey;
        }

        /**
         * Returns true if the RPC response if for Find Coordinator RPC.
         *
         * @param response - Client response object
         * @return boolean
         */
        protected boolean isFindCoordinatorResponse(ClientResponse response) {
            return response != null && response.requestHeader().apiKey() == ApiKeys.FIND_COORDINATOR;
        }

        @Override
        public void onComplete(ClientResponse response) {
            // We don't know if FIND_COORD or actual REQUEST. Let's err on side of request.
            if (response == null) {
                requestErrorResponse(Errors.UNKNOWN_SERVER_ERROR, new NetworkException("Did not receive any response (response = null)"));
                sender.wakeup();
                return;
            }

            if (isFindCoordinatorResponse(response)) {
                handleFindCoordinatorResponse(response);
            } else if (isResponseForRequest(response)) {
                handleRequestResponse(response);
            }
            sender.wakeup();
        }

        // Visibility for testing
        Optional<Errors> checkResponseError(ClientResponse response) {
            if (response.hasResponse()) {
                return Optional.empty();
            }

            log().debug("Response for RPC {} with key {} is invalid - {}", name(), this.partitionKey, response);

            if (response.authenticationException() != null) {
                log().error("Authentication exception", response.authenticationException());
                Errors error = Errors.forException(response.authenticationException());
                return Optional.of(error);
            } else if (response.versionMismatch() != null) {
                log().error("Version mismatch exception", response.versionMismatch());
                Errors error = Errors.forException(response.versionMismatch());
                return Optional.of(error);
            } else if (response.wasDisconnected()) {    // Retriable
                return Optional.of(Errors.NETWORK_EXCEPTION);
            } else if (response.wasTimedOut()) {    // Retriable
                log().debug("Response for RPC {} with key {} timed out - {}.", name(), this.partitionKey, response);
                return Optional.of(Errors.REQUEST_TIMED_OUT);
            } else {
                return Optional.of(Errors.UNKNOWN_SERVER_ERROR);
            }
        }

        protected void resetCoordinatorNode() {
            coordinatorNode = null;
        }

        /**
         * Handles the response for find coordinator RPC and sets appropriate state.
         *
         * @param response - Client response for find coordinator RPC
         */
        protected void handleFindCoordinatorResponse(ClientResponse response) {
            log().debug("Find coordinator response received - {}", response);

            // Incrementing the number of find coordinator attempts
            findCoordBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();

            switch (clientResponseError) {
                case NONE:
                    List<FindCoordinatorResponseData.Coordinator> coordinators = ((FindCoordinatorResponse) response.responseBody()).coordinators();
                    if (coordinators.size() != 1) {
                        log().error("Find coordinator response for {} is invalid. Number of coordinators = {}", partitionKey(), coordinators.size());
                        findCoordinatorErrorResponse(Errors.UNKNOWN_SERVER_ERROR, new IllegalStateException("Invalid response with multiple coordinators."));
                        return;
                    }

                    FindCoordinatorResponseData.Coordinator coordinatorData = coordinators.get(0);
                    Errors error = Errors.forCode(coordinatorData.errorCode());
                    String errorMessage = coordinatorData.errorMessage();
                    if (errorMessage == null || errorMessage.isEmpty()) {
                        errorMessage = error.message();
                    }
                    switch (error) {
                        case NONE:
                            log().trace("Find coordinator response valid. Enqueuing actual request.");
                            findCoordBackoff.resetAttempts();
                            coordinatorNode = new Node(coordinatorData.nodeId(), coordinatorData.host(), coordinatorData.port());
                            // now we want the actual share state RPC call to happen
                            if (this.isBatchable()) {
                                addRequestToNodeMap(coordinatorNode, this);
                            } else {
                                enqueue(this);
                            }
                            break;

                        case COORDINATOR_NOT_AVAILABLE: // retriable error codes
                        case COORDINATOR_LOAD_IN_PROGRESS:
                        case NOT_COORDINATOR:
                        case UNKNOWN_TOPIC_OR_PARTITION:
                            log().debug("Received retriable error in find coordinator for {} using key {}: {}", name(), partitionKey(), errorMessage);
                            if (!findCoordBackoff.canAttempt()) {
                                log().error("Exhausted max retries to find coordinator for {} using key {} without success.", name(), partitionKey());
                                findCoordinatorErrorResponse(error, new Exception("Exhausted max retries to find coordinator without success."));
                                break;
                            }
                            resetCoordinatorNode();
                            timer.add(new PersisterTimerTask(findCoordBackoff.backOff(), this));
                            break;

                        default:
                            log().error("Unable to find coordinator for {} using key {}: {}.", name(), partitionKey(), errorMessage);
                            findCoordinatorErrorResponse(error, new Exception(errorMessage));
                    }
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in find coordinator client response for {} using key {} due to {}.", name(), partitionKey(), clientResponseErrorMessage);
                    if (!findCoordBackoff.canAttempt()) {
                        log().error("Exhausted max retries to find coordinator due to error in client response for {} using key {}.", name(), partitionKey());
                        findCoordinatorErrorResponse(clientResponseError, new Exception("Exhausted max retries to find coordinator without success."));
                        break;
                    }
                    resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(findCoordBackoff.backOff(), this));
                    break;

                default:
                    log().error("Unable to find coordinator due to error in client response for {} using key {}: {}", name(), partitionKey(), clientResponseError.code());
                    findCoordinatorErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        // Visible for testing
        public Node getCoordinatorNode() {
            return coordinatorNode;
        }

        protected abstract boolean isBatchable();
    }

    public class InitializeStateHandler extends PersisterStateManagerHandler {

        private static final Logger LOG = LoggerFactory.getLogger(InitializeStateHandler.class);

        private final int stateEpoch;
        private final long startOffset;
        private final CompletableFuture<InitializeShareGroupStateResponse> result;
        private final ExponentialBackoffManager initializeStateBackoff;

        public InitializeStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int stateEpoch,
            long startOffset,
            CompletableFuture<InitializeShareGroupStateResponse> result,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            super(groupId, topicId, partition, backoffMs, backoffMaxMs, maxRPCRetryAttempts);
            this.stateEpoch = stateEpoch;
            this.startOffset = startOffset;
            this.result = result;
            this.initializeStateBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
        }

        public InitializeStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int stateEpoch,
            long startOffset,
            CompletableFuture<InitializeShareGroupStateResponse> result
        ) {
            this(
                groupId,
                topicId,
                partition,
                stateEpoch,
                startOffset,
                result,
                REQUEST_BACKOFF_MS,
                REQUEST_BACKOFF_MAX_MS,
                MAX_FIND_COORD_ATTEMPTS
            );
        }

        @Override
        protected Logger log() {
            return LOG;
        }

        @Override
        protected String name() {
            return "InitializeStateHandler";
        }

        @Override
        protected AbstractRequest.Builder<? extends AbstractRequest> requestBuilder() {
            throw new RuntimeException("Initialize requests are batchable, hence individual requests not needed.");
        }

        @Override
        protected boolean isResponseForRequest(ClientResponse response) {
            return response.requestHeader().apiKey() == ApiKeys.INITIALIZE_SHARE_GROUP_STATE;
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            log().debug("Initialize state response received - {}", response);
            initializeStateBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();

            switch (clientResponseError) {
                case NONE:
                    // response can be a combined one for large number of requests
                    // we need to deconstruct it
                    InitializeShareGroupStateResponse combinedResponse = (InitializeShareGroupStateResponse) response.responseBody();

                    for (InitializeShareGroupStateResponseData.InitializeStateResult initializeStateResult : combinedResponse.data().results()) {
                        if (initializeStateResult.topicId().equals(partitionKey().topicId())) {
                            Optional<InitializeShareGroupStateResponseData.PartitionResult> partitionStateData =
                                initializeStateResult.partitions().stream().filter(partitionResult -> partitionResult.partition() == partitionKey().partition())
                                    .findFirst();

                            if (partitionStateData.isPresent()) {
                                Errors error = Errors.forCode(partitionStateData.get().errorCode());
                                String errorMessage = partitionStateData.get().errorMessage();
                                if (errorMessage == null || errorMessage.isEmpty()) {
                                    errorMessage = error.message();
                                }

                                switch (error) {
                                    case NONE:
                                        initializeStateBackoff.resetAttempts();
                                        InitializeShareGroupStateResponseData.InitializeStateResult result = InitializeShareGroupStateResponse.toResponseInitializeStateResult(
                                            partitionKey().topicId(),
                                            List.of(partitionStateData.get())
                                        );
                                        this.result.complete(new InitializeShareGroupStateResponse(
                                            new InitializeShareGroupStateResponseData().setResults(List.of(result))));
                                        return;

                                    // check retriable errors
                                    case COORDINATOR_NOT_AVAILABLE:
                                    case COORDINATOR_LOAD_IN_PROGRESS:
                                    case NOT_COORDINATOR:
                                    case UNKNOWN_TOPIC_OR_PARTITION:
                                        log().debug("Received retriable error in initialize state RPC for key {}: {}", partitionKey(), errorMessage);
                                        if (!initializeStateBackoff.canAttempt()) {
                                            log().error("Exhausted max retries for initialize state RPC for key {} without success.", partitionKey());
                                            requestErrorResponse(error, new Exception("Exhausted max retries to complete initialize state RPC without success."));
                                            return;
                                        }
                                        super.resetCoordinatorNode();
                                        timer.add(new PersisterTimerTask(initializeStateBackoff.backOff(), this));
                                        return;

                                    default:
                                        log().error("Unable to perform initialize state RPC for key {}: {}", partitionKey(), errorMessage);
                                        requestErrorResponse(error, new Exception(errorMessage));
                                        return;
                                }
                            }
                        }
                    }

                    // no response found specific topic partition
                    IllegalStateException exception = new IllegalStateException(
                        "Failed to initialize state for share partition: " + partitionKey()
                    );
                    requestErrorResponse(Errors.forException(exception), exception);
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in initialize state RPC client response for key {}: {}", partitionKey(), clientResponseErrorMessage);
                    if (!initializeStateBackoff.canAttempt()) {
                        log().error("Exhausted max retries for initialize state RPC due to error in client response for key {}.", partitionKey());
                        requestErrorResponse(clientResponseError, new Exception("Exhausted max retries to complete initialize state RPC without success."));
                        return;
                    }
                    super.resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(initializeStateBackoff.backOff(), this));
                    return;

                default:
                    log().error("Unable to perform initialize state RPC due to error in client response for key {}: {}", partitionKey(), clientResponseError.code());
                    requestErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        @Override
        public void requestErrorResponse(Errors error, Exception exception) {
            this.result.complete(new InitializeShareGroupStateResponse(
                InitializeShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in initialize state RPC. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        @Override
        protected void findCoordinatorErrorResponse(Errors error, Exception exception) {
            this.result.complete(new InitializeShareGroupStateResponse(
                InitializeShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in find coordinator. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        protected CompletableFuture<InitializeShareGroupStateResponse> result() {
            return result;
        }

        @Override
        protected boolean isBatchable() {
            return true;
        }

        @Override
        protected RPCType rpcType() {
            return RPCType.INITIALIZE;
        }
    }

    public class WriteStateHandler extends PersisterStateManagerHandler {
        private static final Logger LOG = LoggerFactory.getLogger(WriteStateHandler.class);
        private final int stateEpoch;
        private final int leaderEpoch;
        private final long startOffset;
        private final int deliveryCompleteCount;
        private final List<PersisterStateBatch> batches;
        private final CompletableFuture<WriteShareGroupStateResponse> result;
        private final ExponentialBackoffManager writeStateBackoff;

        public WriteStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int stateEpoch,
            int leaderEpoch,
            long startOffset,
            int deliveryCompleteCount,
            List<PersisterStateBatch> batches,
            CompletableFuture<WriteShareGroupStateResponse> result,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            super(groupId, topicId, partition, backoffMs, backoffMaxMs, maxRPCRetryAttempts);
            this.stateEpoch = stateEpoch;
            this.leaderEpoch = leaderEpoch;
            this.startOffset = startOffset;
            this.deliveryCompleteCount = deliveryCompleteCount;
            this.batches = batches;
            this.result = result;
            this.writeStateBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
        }

        public WriteStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int stateEpoch,
            int leaderEpoch,
            long startOffset,
            int deliveryCompleteCount,
            List<PersisterStateBatch> batches,
            CompletableFuture<WriteShareGroupStateResponse> result
        ) {
            this(
                groupId,
                topicId,
                partition,
                stateEpoch,
                leaderEpoch,
                startOffset,
                deliveryCompleteCount,
                batches,
                result,
                REQUEST_BACKOFF_MS,
                REQUEST_BACKOFF_MAX_MS,
                MAX_FIND_COORD_ATTEMPTS
            );
        }

        @Override
        protected Logger log() {
            return LOG;
        }

        @Override
        protected String name() {
            return "WriteStateHandler";
        }

        @Override
        protected AbstractRequest.Builder<? extends AbstractRequest> requestBuilder() {
            throw new RuntimeException("Write requests are batchable, hence individual requests not needed.");
        }

        @Override
        protected boolean isResponseForRequest(ClientResponse response) {
            return response.requestHeader().apiKey() == ApiKeys.WRITE_SHARE_GROUP_STATE;
        }

        @Override
        protected PartitionResultIndex<WriteShareGroupStateResponseData.PartitionResult> buildResultIndex(ClientResponse response) {
            if (response == null || !response.hasResponse()) {
                return null;
            }
            return PartitionResultIndex.build(
                ((WriteShareGroupStateResponse) response.responseBody()).data().results(),
                WriteShareGroupStateResponseData.WriteStateResult::topicId,
                WriteShareGroupStateResponseData.WriteStateResult::partitions,
                WriteShareGroupStateResponseData.PartitionResult::partition);
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            log().debug("Write state response received - {}", response);
            writeStateBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();
            switch (clientResponseError) {
                case NONE:
                    WriteShareGroupStateResponseData.PartitionResult partitionResult = lookupPartitionResult(response);
                    if (partitionResult != null) {
                        Errors error = Errors.forCode(partitionResult.errorCode());
                        String errorMessage = partitionResult.errorMessage();
                        if (errorMessage == null || errorMessage.isEmpty()) {
                            errorMessage = error.message();
                        }

                        switch (error) {
                            case NONE:
                                writeStateBackoff.resetAttempts();
                                WriteShareGroupStateResponseData.WriteStateResult result = WriteShareGroupStateResponse.toResponseWriteStateResult(
                                    partitionKey().topicId(),
                                    List.of(partitionResult)
                                );
                                this.result.complete(new WriteShareGroupStateResponse(
                                    new WriteShareGroupStateResponseData().setResults(List.of(result))));
                                return;

                            // check retriable errors
                            case COORDINATOR_NOT_AVAILABLE:
                            case COORDINATOR_LOAD_IN_PROGRESS:
                            case NOT_COORDINATOR:
                            case UNKNOWN_TOPIC_OR_PARTITION:
                                log().debug("Received retriable error in write state RPC for key {}: {}", partitionKey(), errorMessage);
                                if (!writeStateBackoff.canAttempt()) {
                                    log().error("Exhausted max retries for write state RPC for key {} without success.", partitionKey());
                                    requestErrorResponse(error, new Exception("Exhausted max retries to complete write state RPC without success."));
                                    return;
                                }
                                super.resetCoordinatorNode();
                                timer.add(new PersisterTimerTask(writeStateBackoff.backOff(), this));
                                return;

                            default:
                                log().error("Unable to perform write state RPC for key {}: {}", partitionKey(), errorMessage);
                                requestErrorResponse(error, new Exception(errorMessage));
                                return;
                        }
                    }

                    // no response found specific topic partition
                    IllegalStateException exception = new IllegalStateException(
                        "Failed to write state for share partition: " + partitionKey()
                    );
                    requestErrorResponse(Errors.forException(exception), exception);
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in write state RPC client response for key {}: {}", partitionKey(), clientResponseErrorMessage);
                    if (!writeStateBackoff.canAttempt()) {
                        log().error("Exhausted max retries for write state RPC due to error in client response for key {}.", partitionKey());
                        requestErrorResponse(clientResponseError, new Exception("Exhausted max retries to complete write state RPC without success."));
                        return;
                    }
                    super.resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(writeStateBackoff.backOff(), this));
                    return;

                default:
                    log().error("Unable to perform write state RPC due to error in client response for key {}: {}", partitionKey(), clientResponseError.code());
                    requestErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        @Override
        public void requestErrorResponse(Errors error, Exception exception) {
            this.result.complete(new WriteShareGroupStateResponse(
                WriteShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in write state RPC. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        @Override
        protected void findCoordinatorErrorResponse(Errors error, Exception exception) {
            this.result.complete(new WriteShareGroupStateResponse(
                WriteShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in find coordinator. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        protected CompletableFuture<WriteShareGroupStateResponse> result() {
            return result;
        }

        protected WriteShareGroupStateRequestData.PartitionData partitionData() {
            return new WriteShareGroupStateRequestData.PartitionData()
                .setPartition(partitionKey().partition())
                .setStateEpoch(stateEpoch)
                .setLeaderEpoch(leaderEpoch)
                .setStartOffset(startOffset)
                .setDeliveryCompleteCount(deliveryCompleteCount)
                .setStateBatches(batches.stream()
                    .map(batch -> new WriteShareGroupStateRequestData.StateBatch()
                        .setFirstOffset(batch.firstOffset())
                        .setLastOffset(batch.lastOffset())
                        .setDeliveryState(batch.deliveryState())
                        .setDeliveryCount(batch.deliveryCount()))
                    .collect(Collectors.toList()));
        }

        @Override
        protected boolean isBatchable() {
            return true;
        }

        @Override
        protected RPCType rpcType() {
            return RPCType.WRITE;
        }
    }

    /**
     * Writes state with the identity of the writer.
     */
    public class FencedWriteStateHandler extends WriteStateHandler {
        private final WriteShareGroupStateRequestData.PartitionData partitionData;

        public FencedWriteStateHandler(
            String groupId,
            Uuid topicId,
            WriteShareGroupStateRequestData.PartitionData partitionData,
            CompletableFuture<WriteShareGroupStateResponse> result
        ) {
            super(groupId, topicId, partitionData.partition(), partitionData.stateEpoch(), partitionData.leaderEpoch(),
                partitionData.startOffset(), partitionData.deliveryCompleteCount(), List.of(), result);
            this.partitionData = partitionData;
        }

        @Override
        protected WriteShareGroupStateRequestData.PartitionData partitionData() {
            return partitionData;
        }
    }

    /**
     * Writes state as part of a transaction. The producer identity applies to the whole request, so these writes are
     * not batched.
     */
    public class TransactionalWriteStateHandler extends FencedWriteStateHandler {
        private final String transactionalId;
        private final long producerId;
        private final short producerEpoch;
        private final ExponentialBackoffManager conflictBackoff = new ExponentialBackoffManager(
            MAX_TRANSACTION_CONFLICT_ATTEMPTS,
            TRANSACTION_CONFLICT_BACKOFF_MS,
            RETRY_BACKOFF_EXP_BASE,
            TRANSACTION_CONFLICT_BACKOFF_MAX_MS,
            RETRY_BACKOFF_JITTER);

        public TransactionalWriteStateHandler(
            String groupId,
            Uuid topicId,
            WriteShareGroupStateRequestData.PartitionData partitionData,
            String transactionalId,
            long producerId,
            short producerEpoch,
            CompletableFuture<WriteShareGroupStateResponse> result
        ) {
            super(groupId, topicId, partitionData, result);
            this.transactionalId = transactionalId;
            this.producerId = producerId;
            this.producerEpoch = producerEpoch;
        }

        @Override
        protected String name() {
            return "TransactionalWriteStateHandler";
        }

        @Override
        protected WriteShareGroupStateRequest.Builder requestBuilder() {
            return WriteShareGroupStateRequest.Builder.forTransactionalState(new WriteShareGroupStateRequestData()
                .setGroupId(partitionKey().groupId())
                .setTransactionalId(transactionalId)
                .setProducerId(producerId)
                .setProducerEpoch(producerEpoch)
                .setTopics(List.of(new WriteShareGroupStateRequestData.WriteStateData()
                    .setTopicId(partitionKey().topicId())
                    .setPartitions(List.of(partitionData())))));
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            if (isTransactionConflict(response) && conflictBackoff.canAttempt()) {
                conflictBackoff.incrementAttempt();
                resetCoordinatorNode();
                timer.add(new PersisterTimerTask(conflictBackoff.backOff(), this));
                return;
            }
            super.handleRequestResponse(response);
        }

        /**
         * A producer often starts a transaction while the markers of its previous one are still being written. Writes
         * of one transaction can also displace each other when they are verified, which is reported as a load in progress.
         * Both are over within milliseconds, so the regular backoff would delay every commit.
         */
        private boolean isTransactionConflict(ClientResponse response) {
            if (!response.hasResponse()) {
                return false;
            }
            WriteShareGroupStateResponseData.PartitionResult partitionResult = lookupPartitionResult(response);
            return partitionResult != null &&
                (partitionResult.errorCode() == Errors.CONCURRENT_TRANSACTIONS.code() ||
                    partitionResult.errorCode() == Errors.COORDINATOR_LOAD_IN_PROGRESS.code());
        }

        @Override
        protected boolean isBatchable() {
            return false;
        }
    }

    public class ReadStateHandler extends PersisterStateManagerHandler {
        private static final Logger LOG = LoggerFactory.getLogger(ReadStateHandler.class);
        private final int leaderEpoch;
        private final CompletableFuture<ReadShareGroupStateResponse> result;
        private final ExponentialBackoffManager readStateBackoff;

        public ReadStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int leaderEpoch,
            CompletableFuture<ReadShareGroupStateResponse> result,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            super(groupId, topicId, partition, backoffMs, backoffMaxMs, maxRPCRetryAttempts);
            this.leaderEpoch = leaderEpoch;
            this.result = result;
            this.readStateBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
        }

        public ReadStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int leaderEpoch,
            CompletableFuture<ReadShareGroupStateResponse> result
        ) {
            this(
                groupId,
                topicId,
                partition,
                leaderEpoch,
                result,
                REQUEST_BACKOFF_MS,
                REQUEST_BACKOFF_MAX_MS,
                MAX_FIND_COORD_ATTEMPTS
            );
        }

        @Override
        protected Logger log() {
            return LOG;
        }

        @Override
        protected String name() {
            return "ReadStateHandler";
        }

        @Override
        protected AbstractRequest.Builder<ReadShareGroupStateRequest> requestBuilder() {
            throw new RuntimeException("Read requests are batchable, hence individual requests not needed.");
        }

        @Override
        protected boolean isResponseForRequest(ClientResponse response) {
            return response.requestHeader().apiKey() == ApiKeys.READ_SHARE_GROUP_STATE;
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            log().debug("Read state response received - {}", response);
            readStateBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();

            switch (clientResponseError) {
                case NONE:
                    ReadShareGroupStateResponse combinedResponse = (ReadShareGroupStateResponse) response.responseBody();
                    for (ReadShareGroupStateResponseData.ReadStateResult readStateResult : combinedResponse.data().results()) {
                        if (readStateResult.topicId().equals(partitionKey().topicId())) {
                            Optional<ReadShareGroupStateResponseData.PartitionResult> partitionStateData =
                                readStateResult.partitions().stream().filter(partitionResult -> partitionResult.partition() == partitionKey().partition())
                                    .findFirst();

                            if (partitionStateData.isPresent()) {
                                Errors error = Errors.forCode(partitionStateData.get().errorCode());
                                String errorMessage = partitionStateData.get().errorMessage();
                                if (errorMessage == null || errorMessage.isEmpty()) {
                                    errorMessage = error.message();
                                }

                                switch (error) {
                                    case NONE:
                                        readStateBackoff.resetAttempts();
                                        ReadShareGroupStateResponseData.ReadStateResult result = ReadShareGroupStateResponse.toResponseReadStateResult(
                                            partitionKey().topicId(),
                                            List.of(partitionStateData.get())
                                        );
                                        this.result.complete(new ReadShareGroupStateResponse(new ReadShareGroupStateResponseData()
                                            .setResults(List.of(result))));
                                        return;

                                    // check retriable errors
                                    case COORDINATOR_NOT_AVAILABLE:
                                    case COORDINATOR_LOAD_IN_PROGRESS:
                                    case NOT_COORDINATOR:
                                    case UNKNOWN_TOPIC_OR_PARTITION:
                                        log().debug("Received retriable error in read state RPC for key {}: {}", partitionKey(), errorMessage);
                                        if (!readStateBackoff.canAttempt()) {
                                            log().error("Exhausted max retries for read state RPC for key {} without success.", partitionKey());
                                            requestErrorResponse(error, new Exception("Exhausted max retries to complete read state RPC without success."));
                                            return;
                                        }
                                        super.resetCoordinatorNode();
                                        timer.add(new PersisterTimerTask(readStateBackoff.backOff(), this));
                                        return;

                                    default:
                                        log().error("Unable to perform read state RPC for key {}: {}", partitionKey(), errorMessage);
                                        requestErrorResponse(error, new Exception(errorMessage));
                                        return;
                                }
                            }
                        }
                    }

                    // no response found specific topic partition
                    IllegalStateException exception = new IllegalStateException(
                        "Failed to read state for share partition " + partitionKey()
                    );
                    requestErrorResponse(Errors.forException(exception), exception);
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in read state RPC client response for key {}: {}", partitionKey(), clientResponseErrorMessage);
                    if (!readStateBackoff.canAttempt()) {
                        log().error("Exhausted max retries for read state RPC due to error in client response for key {}.", partitionKey());
                        requestErrorResponse(clientResponseError, new Exception("Exhausted max retries to complete read state RPC without success."));
                        return;
                    }
                    super.resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(readStateBackoff.backOff(), this));
                    return;

                default:
                    log().error("Unable to perform read state RPC due to error in client response for key {}: {}", partitionKey(), clientResponseError.code());
                    requestErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        @Override
        protected void requestErrorResponse(Errors error, Exception exception) {
            this.result.complete(new ReadShareGroupStateResponse(
                ReadShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in read state RPC. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        @Override
        protected void findCoordinatorErrorResponse(Errors error, Exception exception) {
            this.result.complete(new ReadShareGroupStateResponse(
                ReadShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in find coordinator. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        protected CompletableFuture<ReadShareGroupStateResponse> result() {
            return result;
        }

        protected ReadShareGroupStateRequestData.PartitionData partitionData() {
            return new ReadShareGroupStateRequestData.PartitionData()
                .setPartition(partitionKey().partition())
                .setLeaderEpoch(leaderEpoch);
        }

        @Override
        protected boolean isBatchable() {
            return true;
        }

        @Override
        protected RPCType rpcType() {
            return RPCType.READ;
        }
    }

    /**
     * Reads state together with the identity of the writer, which can be replaced by the read.
     */
    public class FencedReadStateHandler extends ReadStateHandler {
        private final Uuid expectedWriterGeneration;
        private final Uuid newWriterGeneration;

        public FencedReadStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int leaderEpoch,
            Uuid expectedWriterGeneration,
            Uuid newWriterGeneration,
            CompletableFuture<ReadShareGroupStateResponse> result
        ) {
            super(groupId, topicId, partition, leaderEpoch, result);
            this.expectedWriterGeneration = expectedWriterGeneration;
            this.newWriterGeneration = newWriterGeneration;
        }

        @Override
        protected ReadShareGroupStateRequestData.PartitionData partitionData() {
            return super.partitionData()
                .setExpectedWriterGeneration(expectedWriterGeneration)
                .setNewWriterGeneration(newWriterGeneration);
        }
    }

    public class ReadStateSummaryHandler extends PersisterStateManagerHandler {
        private static final Logger LOG = LoggerFactory.getLogger(ReadStateSummaryHandler.class);
        private final int leaderEpoch;
        private final CompletableFuture<ReadShareGroupStateSummaryResponse> result;
        private final ExponentialBackoffManager readStateSummaryBackoff;

        public ReadStateSummaryHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int leaderEpoch,
            CompletableFuture<ReadShareGroupStateSummaryResponse> result,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            super(groupId, topicId, partition, backoffMs, backoffMaxMs, maxRPCRetryAttempts);
            this.leaderEpoch = leaderEpoch;
            this.result = result;
            this.readStateSummaryBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
        }

        public ReadStateSummaryHandler(
            String groupId,
            Uuid topicId,
            int partition,
            int leaderEpoch,
            CompletableFuture<ReadShareGroupStateSummaryResponse> result
        ) {
            this(
                groupId,
                topicId,
                partition,
                leaderEpoch,
                result,
                REQUEST_BACKOFF_MS,
                REQUEST_BACKOFF_MAX_MS,
                MAX_FIND_COORD_ATTEMPTS
            );
        }

        @Override
        protected Logger log() {
            return LOG;
        }

        @Override
        protected String name() {
            return "ReadStateSummaryHandler";
        }

        @Override
        protected AbstractRequest.Builder<ReadShareGroupStateSummaryRequest> requestBuilder() {
            throw new RuntimeException("Read Summary requests are batchable, hence individual requests not needed.");
        }

        @Override
        protected boolean isResponseForRequest(ClientResponse response) {
            return response.requestHeader().apiKey() == ApiKeys.READ_SHARE_GROUP_STATE_SUMMARY;
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            log().debug("Read state summary response received - {}", response);
            readStateSummaryBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();

            switch (clientResponseError) {
                case NONE:
                    ReadShareGroupStateSummaryResponse combinedResponse = (ReadShareGroupStateSummaryResponse) response.responseBody();
                    for (ReadShareGroupStateSummaryResponseData.ReadStateSummaryResult readStateSummaryResult : combinedResponse.data().results()) {
                        if (readStateSummaryResult.topicId().equals(partitionKey().topicId())) {
                            Optional<ReadShareGroupStateSummaryResponseData.PartitionResult> partitionStateData =
                                readStateSummaryResult.partitions().stream().filter(partitionResult -> partitionResult.partition() == partitionKey().partition())
                                    .findFirst();

                            if (partitionStateData.isPresent()) {
                                Errors error = Errors.forCode(partitionStateData.get().errorCode());
                                String errorMessage = partitionStateData.get().errorMessage();
                                if (errorMessage == null || errorMessage.isEmpty()) {
                                    errorMessage = error.message();
                                }

                                switch (error) {
                                    case NONE:
                                        readStateSummaryBackoff.resetAttempts();
                                        ReadShareGroupStateSummaryResponseData.ReadStateSummaryResult result = ReadShareGroupStateSummaryResponse.toResponseReadStateSummaryResult(
                                            partitionKey().topicId(),
                                            List.of(partitionStateData.get())
                                        );
                                        this.result.complete(new ReadShareGroupStateSummaryResponse(new ReadShareGroupStateSummaryResponseData()
                                            .setResults(List.of(result))));
                                        return;

                                    // check retriable errors
                                    case COORDINATOR_NOT_AVAILABLE:
                                    case COORDINATOR_LOAD_IN_PROGRESS:
                                    case NOT_COORDINATOR:
                                    case UNKNOWN_TOPIC_OR_PARTITION:
                                        log().debug("Received retriable error in read state summary RPC for key {}: {}", partitionKey(), errorMessage);
                                        if (!readStateSummaryBackoff.canAttempt()) {
                                            log().error("Exhausted max retries for read state summary RPC for key {} without success.", partitionKey());
                                            requestErrorResponse(error, new Exception("Exhausted max retries to complete read state summary RPC without success."));
                                            return;
                                        }
                                        super.resetCoordinatorNode();
                                        timer.add(new PersisterTimerTask(readStateSummaryBackoff.backOff(), this));
                                        return;

                                    default:
                                        log().error("Unable to perform read state summary RPC for key {}: {}", partitionKey(), errorMessage);
                                        requestErrorResponse(error, new Exception(errorMessage));
                                        return;
                                }
                            }
                        }
                    }

                    // no response found specific topic partition
                    IllegalStateException exception = new IllegalStateException(
                        "Failed to read state summary for share partition " + partitionKey()
                    );
                    requestErrorResponse(Errors.forException(exception), exception);
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in read state summary RPC client response for key {}: {}", partitionKey(), clientResponseErrorMessage);
                    if (!readStateSummaryBackoff.canAttempt()) {
                        log().error("Exhausted max retries for read state summary RPC due to error in client response for key {}.", partitionKey());
                        requestErrorResponse(clientResponseError, new Exception("Exhausted max retries to complete read state summary RPC without success."));
                        return;
                    }
                    super.resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(readStateSummaryBackoff.backOff(), this));
                    return;

                default:
                    log().error("Unable to perform read state summary RPC due to error in client response for key {}: {}", partitionKey(), clientResponseError.code());
                    requestErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        @Override
        protected void requestErrorResponse(Errors error, Exception exception) {
            this.result.complete(new ReadShareGroupStateSummaryResponse(
                ReadShareGroupStateSummaryResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in read state summary RPC. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        @Override
        protected void findCoordinatorErrorResponse(Errors error, Exception exception) {
            this.result.complete(new ReadShareGroupStateSummaryResponse(
                ReadShareGroupStateSummaryResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in find coordinator. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        protected CompletableFuture<ReadShareGroupStateSummaryResponse> result() {
            return result;
        }

        @Override
        protected boolean isBatchable() {
            return true;
        }

        @Override
        protected RPCType rpcType() {
            return RPCType.SUMMARY;
        }
    }

    public class DeleteStateHandler extends PersisterStateManagerHandler {
        private static final Logger LOG = LoggerFactory.getLogger(DeleteStateHandler.class);
        private final CompletableFuture<DeleteShareGroupStateResponse> result;
        private final ExponentialBackoffManager deleteStateBackoff;

        public DeleteStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            CompletableFuture<DeleteShareGroupStateResponse> result,
            long backoffMs,
            long backoffMaxMs,
            int maxRPCRetryAttempts
        ) {
            super(groupId, topicId, partition, backoffMs, backoffMaxMs, maxRPCRetryAttempts);
            this.result = result;
            this.deleteStateBackoff = new ExponentialBackoffManager(
                maxRPCRetryAttempts,
                backoffMs,
                RETRY_BACKOFF_EXP_BASE,
                backoffMaxMs,
                RETRY_BACKOFF_JITTER);
        }

        public DeleteStateHandler(
            String groupId,
            Uuid topicId,
            int partition,
            CompletableFuture<DeleteShareGroupStateResponse> result
        ) {
            this(
                groupId,
                topicId,
                partition,
                result,
                REQUEST_BACKOFF_MS,
                REQUEST_BACKOFF_MAX_MS,
                MAX_FIND_COORD_ATTEMPTS
            );
        }

        @Override
        protected Logger log() {
            return LOG;
        }

        @Override
        protected String name() {
            return "DeleteStateHandler";
        }

        @Override
        protected AbstractRequest.Builder<? extends AbstractRequest> requestBuilder() {
            throw new RuntimeException("Delete requests are batchable, hence individual requests not needed.");
        }

        @Override
        protected boolean isResponseForRequest(ClientResponse response) {
            return response.requestHeader().apiKey() == ApiKeys.DELETE_SHARE_GROUP_STATE;
        }

        @Override
        protected void handleRequestResponse(ClientResponse response) {
            log().debug("Delete state response received - {}", response);
            deleteStateBackoff.incrementAttempt();
            Errors clientResponseError = checkResponseError(response).orElse(Errors.NONE);
            String clientResponseErrorMessage = clientResponseError.message();

            switch (clientResponseError) {
                case NONE:
                    // response can be a combined one for large number of requests
                    // we need to deconstruct it
                    DeleteShareGroupStateResponse combinedResponse = (DeleteShareGroupStateResponse) response.responseBody();

                    for (DeleteShareGroupStateResponseData.DeleteStateResult deleteStateResult : combinedResponse.data().results()) {
                        if (deleteStateResult.topicId().equals(partitionKey().topicId())) {
                            Optional<DeleteShareGroupStateResponseData.PartitionResult> partitionStateData =
                                deleteStateResult.partitions().stream()
                                    .filter(partitionResult -> partitionResult.partition() == partitionKey().partition())
                                    .findFirst();

                            if (partitionStateData.isPresent()) {
                                Errors error = Errors.forCode(partitionStateData.get().errorCode());
                                String errorMessage = partitionStateData.get().errorMessage();
                                if (errorMessage == null || errorMessage.isEmpty()) {
                                    errorMessage = error.message();
                                }

                                switch (error) {
                                    case NONE:
                                        deleteStateBackoff.resetAttempts();
                                        DeleteShareGroupStateResponseData.DeleteStateResult result = DeleteShareGroupStateResponse.toResponseDeleteStateResult(
                                            partitionKey().topicId(),
                                            List.of(partitionStateData.get())
                                        );
                                        this.result.complete(new DeleteShareGroupStateResponse(
                                            new DeleteShareGroupStateResponseData().setResults(List.of(result))));
                                        return;

                                    // check retriable errors
                                    case COORDINATOR_NOT_AVAILABLE:
                                    case COORDINATOR_LOAD_IN_PROGRESS:
                                    case NOT_COORDINATOR:
                                    case UNKNOWN_TOPIC_OR_PARTITION:
                                        log().debug("Received retriable error in delete state RPC for key {}: {}", partitionKey(), errorMessage);
                                        if (!deleteStateBackoff.canAttempt()) {
                                            log().error("Exhausted max retries for delete state RPC for key {} without success.", partitionKey());
                                            requestErrorResponse(error, new Exception("Exhausted max retries to complete delete state RPC without success."));
                                            return;
                                        }
                                        super.resetCoordinatorNode();
                                        timer.add(new PersisterTimerTask(deleteStateBackoff.backOff(), this));
                                        return;

                                    default:
                                        log().error("Unable to perform delete state RPC for key {}: {}", partitionKey(), errorMessage);
                                        requestErrorResponse(error, new Exception(errorMessage));
                                        return;
                                }
                            }
                        }
                    }

                    // no response found specific topic partition
                    IllegalStateException exception = new IllegalStateException(
                        "Failed to delete state for share partition: " + partitionKey()
                    );
                    requestErrorResponse(Errors.forException(exception), exception);
                    return;

                case NETWORK_EXCEPTION: // Retriable client response error codes.
                case REQUEST_TIMED_OUT:
                    log().debug("Received retriable error in delete state RPC client response for key {}: {}", partitionKey(), clientResponseErrorMessage);
                    if (!deleteStateBackoff.canAttempt()) {
                        log().error("Exhausted max retries for delete state RPC due to error in client response for key {}.", partitionKey());
                        requestErrorResponse(clientResponseError, new Exception("Exhausted max retries to complete delete state RPC without success."));
                        return;
                    }
                    super.resetCoordinatorNode();
                    timer.add(new PersisterTimerTask(deleteStateBackoff.backOff(), this));
                    return;

                default:
                    log().error("Unable to perform delete state RPC due to error in client response for key {}: {}", partitionKey(), clientResponseError.code());
                    requestErrorResponse(clientResponseError, new Exception(clientResponseErrorMessage));
            }
        }

        @Override
        protected void requestErrorResponse(Errors error, Exception exception) {
            this.result.complete(new DeleteShareGroupStateResponse(
                DeleteShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in delete state RPC. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        @Override
        protected void findCoordinatorErrorResponse(Errors error, Exception exception) {
            this.result.complete(new DeleteShareGroupStateResponse(
                DeleteShareGroupStateResponse.toErrorResponseData(partitionKey().topicId(), partitionKey().partition(), error, "Error in find coordinator. " +
                    (exception == null ? error.message() : exception.getMessage()))));
        }

        protected CompletableFuture<DeleteShareGroupStateResponse> result() {
            return result;
        }

        @Override
        protected boolean isBatchable() {
            return true;
        }

        @Override
        protected RPCType rpcType() {
            return RPCType.DELETE;
        }
    }

    private class SendThread extends InterBrokerSendThread {
        private final ConcurrentLinkedQueue<PersisterStateManagerHandler> queue = new ConcurrentLinkedQueue<>();
        private final Random random;

        public SendThread(String name, KafkaClient networkClient, int requestTimeoutMs, Time time, boolean isInterruptible, Random random) {
            super(name, networkClient, requestTimeoutMs, time, isInterruptible);
            this.random = random;
        }

        private Node randomNode() {
            List<Node> nodes = cacheHelper.getClusterNodes();
            if (nodes == null || nodes.isEmpty()) {
                return Node.noNode();
            }
            return nodes.get(random.nextInt(nodes.size()));
        }

        /**
         * The incoming requests will have the keys in the following format
         * groupId: [
         * topidId1: [part1, part2, part3],
         * topicId2: [part1, part2, part3]
         * ...
         * ]
         * Hence, the total number of keys would be 1 x m x n (1 is for the groupId) where m is number of topicIds
         * and n is number of partitions specified per topicId.
         * <p>
         * For each RPC, we need to identify the coordinator node first.
         * If the internal share state topic is not found in the metadata cache, when RPC is received
         * we will need to make a FIND_COORDINATOR RPC which will have the side effect of creating the internal
         * topic as well. If the node is found in the cache, we will use it directly.
         *
         * @return list of requests to send
         */
        @Override
        public Collection<RequestAndCompletionHandler> generateRequests() {
            // There are two sources for requests here:
            // 1. A queue which will contain FIND_CORD RPCs and other non-batchable RPCs.
            // 2. A hashMap keyed on the share coordinator nodes which may contain batched requests.

            if (generateCallback != null) {
                generateCallback.run();
            }
            List<RequestAndCompletionHandler> requests = new ArrayList<>();

            // honor queue first as find coordinator
            // is mandatory for batching and sending the
            // request to correct destination node
            if (!queue.isEmpty()) {
                PersisterStateManagerHandler handler = queue.peek();
                queue.poll();
                if (handler.lookupNeeded()) {
                    // we need to find the coordinator node
                    Node randomNode = randomNode();
                    if (randomNode == Node.noNode()) {
                        log.error("Unable to find node to use for coordinator lookup.");
                        // fatal failure, cannot retry or progress
                        // fail the RPC
                        handler.findCoordinatorErrorResponse(Errors.COORDINATOR_NOT_AVAILABLE, Errors.COORDINATOR_NOT_AVAILABLE.exception());
                        return List.of();
                    }
                    log.debug("Sending find coordinator RPC");
                    return List.of(new RequestAndCompletionHandler(
                        time.milliseconds(),
                        randomNode,
                        handler.findShareCoordinatorBuilder(),
                        handler
                    ));
                } else {
                    // useful for tests and
                    // other RPCs which might not be batchable
                    if (!handler.isBatchable()) {
                        // Earlier writes of the same share partition must reach the coordinator first.
                        List<PersisterStateManagerHandler> earlierWrites = removeWaitingWrites(handler);
                        if (!earlierWrites.isEmpty()) {
                            requests.add(new RequestAndCompletionHandler(
                                time.milliseconds(),
                                handler.coordinatorNode,
                                RequestCoalescerHelper.coalesceRequests(handler.partitionKey().groupId(), RPCType.WRITE,
                                    earlierWrites, cacheHelper.requestHeaderVersion()),
                                response -> completeCombinedRequest(earlierWrites, response)
                            ));
                        }
                        requests.add(new RequestAndCompletionHandler(
                            time.milliseconds(),
                            handler.coordinatorNode,
                            handler.requestBuilder(),
                            handler
                        ));
                        // The rest of the queue must not wait for a response of this node.
                        wakeup();
                    }
                }
            }

            // node1: {
            //   group1: {
            //      write: [w1, w2],
            //      read: [r1, r2],
            //      delete: [d1],
            //      summary: [s1],
            //   }
            //   group2: {
            //      write: [w3, w4]
            //   }
            // }
            // For a sequence of writes, the flow would be:
            // 1. 1st write request arrives
            // 2. it is enqueued in the send thread
            // 3. wakeup event causes the generate requests to find the coordinator
            // 4. it will cause either RPC or cache lookup
            // 5. once complete, the write handler is added to the nodeMap for batching and not the queue
            // 6. wakeup event causes generate requests to iterate over the map and send the write request (W1) and
            // remove node from the nodeMap and add it to inFlight
            // 7. until W1 completes, more write requests (W2, W3, ...) could come in and get added to the nodeMap as per point 3, 4, 5.
            // 8. if these belong to same node as W1. They will not be sent as the membership test with inFlight will pass.
            // 9. when W1 completes, it will clear inFlight and raise wakeup event.
            // 10. at this point W2, W3, etc. could be sent as a combined request thus achieving batching.
            final Map<RPCType, Set<Node>> sending = new HashMap<>();
            final short requestHeaderVersion = cacheHelper.requestHeaderVersion();
            synchronized (nodeMapLock) {
                nodeRPCMap.forEach((coordNode, rpcTypesPerNode) ->
                    rpcTypesPerNode.forEach((rpcType, groupsPerRpcType) ->
                        groupsPerRpcType.forEach((groupId, handlersPerGroup) -> {
                            // this condition causes requests of same type and same destination node
                            // to not be sent immediately but get batched
                            if (!inFlight.containsKey(rpcType) || !inFlight.get(rpcType).contains(coordNode)) {
                                AbstractRequest.Builder<? extends AbstractRequest> combinedRequestPerTypePerGroup =
                                    RequestCoalescerHelper.coalesceRequests(groupId, rpcType, handlersPerGroup, requestHeaderVersion);
                                requests.add(new RequestAndCompletionHandler(
                                    time.milliseconds(),
                                    coordNode,
                                    combinedRequestPerTypePerGroup,
                                    response -> {
                                        inFlight.computeIfPresent(rpcType, (key, oldVal) -> {
                                            oldVal.remove(coordNode);
                                            return oldVal;
                                        });
                                        completeCombinedRequest(handlersPerGroup, response);
                                        wakeup();
                                    }));
                                sending.computeIfAbsent(rpcType, key -> new HashSet<>()).add(coordNode);
                            }
                        })));

                sending.forEach((rpcType, nodeSet) -> {
                    // we need to add these nodes to inFlight
                    inFlight.computeIfAbsent(rpcType, key -> new HashSet<>()).addAll(nodeSet);

                    // remove from nodeMap
                    nodeSet.forEach(node -> nodeRPCMap.computeIfPresent(node, (nodeKey, oldRPCTypeSet) -> {
                        oldRPCTypeSet.remove(rpcType);
                        return oldRPCTypeSet;
                    }));
                });
            } // close of synchronized context

            return requests;
        }

        private List<PersisterStateManagerHandler> removeWaitingWrites(PersisterStateManagerHandler handler) {
            if (handler.rpcType() != RPCType.WRITE) return List.of();
            synchronized (nodeMapLock) {
                Map<RPCType, Map<String, List<PersisterStateManagerHandler>>> waitingByType = nodeRPCMap.get(handler.coordinatorNode);
                Map<String, List<PersisterStateManagerHandler>> waitingByGroup = waitingByType == null ? null : waitingByType.get(RPCType.WRITE);
                String groupId = handler.partitionKey().groupId();
                List<PersisterStateManagerHandler> waiting = waitingByGroup == null ? null : waitingByGroup.get(groupId);
                if (waiting == null) return List.of();
                List<PersisterStateManagerHandler> removed = waiting.stream()
                    .filter(write -> write.partitionKey().equals(handler.partitionKey())).toList();
                waiting.removeAll(removed);
                // A request without partitions must not be sent.
                if (waiting.isEmpty()) waitingByGroup.remove(groupId);
                return removed;
            }
        }

        private void completeCombinedRequest(List<PersisterStateManagerHandler> handlers, ClientResponse response) {
            // Demux the combined response once and share it across the handlers
            // which composed the combined request (KAFKA-20803).
            if (!handlers.isEmpty()) {
                PartitionResultIndex<?> sharedResultIndex = handlers.get(0).buildResultIndex(response);
                handlers.forEach(handler -> {
                    handler.sharedResultIndex = sharedResultIndex;
                    handler.onComplete(response);
                });
            }
        }

        public void enqueue(PersisterStateManagerHandler handler) {
            queue.add(handler);
            wakeup();
        }
    }

    private final class PersisterTimerTask extends TimerTask {
        private final PersisterStateManagerHandler handler;

        PersisterTimerTask(long delayMs, PersisterStateManagerHandler handler) {
            super(delayMs);
            this.handler = handler;
        }

        @Override
        public void run() {
            enqueue(handler);
            sender.wakeup();
        }
    }

    /**
     * Util class which takes in builders of requests of the same type
     * and returns a combined request of the same type. This is required for
     * batching requests.
     */
    private static class RequestCoalescerHelper {
        private static final Logger LOG = LoggerFactory.getLogger(RequestCoalescerHelper.class);

        public static AbstractRequest.Builder<? extends AbstractRequest> coalesceRequests(String groupId, RPCType rpcType, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            LOG.trace("Received coalesce request for {} handlers of RPC type {}", handlers.size(), rpcType);
            return switch (rpcType) {
                case WRITE -> coalesceWrites(groupId, handlers, requestHeaderVersion);
                case READ -> coalesceReads(groupId, handlers, requestHeaderVersion);
                case SUMMARY -> coalesceReadSummaries(groupId, handlers, requestHeaderVersion);
                case DELETE -> coalesceDeletes(groupId, handlers, requestHeaderVersion);
                case INITIALIZE -> coalesceInitializations(groupId, handlers, requestHeaderVersion);
                default -> throw new RuntimeException("Unknown rpc type: " + rpcType);
            };
        }

        private static AbstractRequest.Builder<? extends AbstractRequest> coalesceWrites(String groupId, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            Map<Uuid, List<WriteShareGroupStateRequestData.PartitionData>> partitionData = new HashMap<>();
            handlers.forEach(persHandler -> {
                assert persHandler instanceof WriteStateHandler;
                WriteStateHandler handler = (WriteStateHandler) persHandler;
                partitionData.computeIfAbsent(handler.partitionKey().topicId(), topicId -> new LinkedList<>())
                    .add(handler.partitionData());
            });

            WriteShareGroupStateRequestData request = new WriteShareGroupStateRequestData()
                .setGroupId(groupId)
                .setTopics(partitionData.entrySet().stream()
                    .map(entry -> new WriteShareGroupStateRequestData.WriteStateData()
                        .setTopicId(entry.getKey())
                        .setPartitions(entry.getValue()))
                    .collect(Collectors.toList()));
            return handlers.stream().anyMatch(FencedWriteStateHandler.class::isInstance) ?
                WriteShareGroupStateRequest.Builder.forTransactionalState(request) :
                new WriteShareGroupStateRequest.Builder(request, requestHeaderVersion);
        }

        private static AbstractRequest.Builder<? extends AbstractRequest> coalesceReads(String groupId, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            Map<Uuid, List<ReadShareGroupStateRequestData.PartitionData>> partitionData = new HashMap<>();
            handlers.forEach(persHandler -> {
                assert persHandler instanceof ReadStateHandler;
                ReadStateHandler handler = (ReadStateHandler) persHandler;
                partitionData.computeIfAbsent(handler.partitionKey().topicId(), topicId -> new LinkedList<>())
                    .add(handler.partitionData());
            });

            ReadShareGroupStateRequestData request = new ReadShareGroupStateRequestData()
                .setGroupId(groupId)
                .setTopics(partitionData.entrySet().stream()
                    .map(entry -> new ReadShareGroupStateRequestData.ReadStateData()
                        .setTopicId(entry.getKey())
                        .setPartitions(entry.getValue()))
                    .collect(Collectors.toList()));
            return handlers.stream().anyMatch(FencedReadStateHandler.class::isInstance) ?
                ReadShareGroupStateRequest.Builder.forTransactionalState(request) :
                new ReadShareGroupStateRequest.Builder(request, requestHeaderVersion);
        }

        private static AbstractRequest.Builder<? extends AbstractRequest> coalesceReadSummaries(String groupId, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            Map<Uuid, List<ReadShareGroupStateSummaryRequestData.PartitionData>> partitionData = new HashMap<>();
            handlers.forEach(persisterStateManagerHandler -> {
                assert persisterStateManagerHandler instanceof ReadStateSummaryHandler;
                ReadStateSummaryHandler handler = (ReadStateSummaryHandler) persisterStateManagerHandler;
                partitionData.computeIfAbsent(handler.partitionKey().topicId(), topicId -> new LinkedList<>())
                    .add(
                        new ReadShareGroupStateSummaryRequestData.PartitionData()
                            .setPartition(handler.partitionKey().partition())
                            .setLeaderEpoch(handler.leaderEpoch)
                    );
            });

            return new ReadShareGroupStateSummaryRequest.Builder(new ReadShareGroupStateSummaryRequestData()
                .setGroupId(groupId)
                .setTopics(partitionData.entrySet().stream()
                    .map(entry -> new ReadShareGroupStateSummaryRequestData.ReadStateSummaryData()
                        .setTopicId(entry.getKey())
                        .setPartitions(entry.getValue()))
                    .collect(Collectors.toList())),
                requestHeaderVersion
            );
        }

        private static AbstractRequest.Builder<? extends AbstractRequest> coalesceDeletes(String groupId, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            Map<Uuid, List<DeleteShareGroupStateRequestData.PartitionData>> partitionData = new HashMap<>();
            handlers.forEach(persHandler -> {
                assert persHandler instanceof DeleteStateHandler;
                DeleteStateHandler handler = (DeleteStateHandler) persHandler;
                partitionData.computeIfAbsent(handler.partitionKey().topicId(), topicId -> new LinkedList<>())
                    .add(
                        new DeleteShareGroupStateRequestData.PartitionData()
                            .setPartition(handler.partitionKey().partition())
                    );
            });

            return new DeleteShareGroupStateRequest.Builder(new DeleteShareGroupStateRequestData()
                .setGroupId(groupId)
                .setTopics(partitionData.entrySet().stream()
                    .map(entry -> new DeleteShareGroupStateRequestData.DeleteStateData()
                        .setTopicId(entry.getKey())
                        .setPartitions(entry.getValue()))
                    .toList()),
                requestHeaderVersion
            );
        }

        private static AbstractRequest.Builder<? extends AbstractRequest> coalesceInitializations(String groupId, List<? extends PersisterStateManagerHandler> handlers, short requestHeaderVersion) {
            Map<Uuid, List<InitializeShareGroupStateRequestData.PartitionData>> partitionData = new HashMap<>();
            handlers.forEach(persHandler -> {
                assert persHandler instanceof InitializeStateHandler;
                InitializeStateHandler handler = (InitializeStateHandler) persHandler;
                partitionData.computeIfAbsent(handler.partitionKey().topicId(), topicId -> new LinkedList<>())
                    .add(
                        new InitializeShareGroupStateRequestData.PartitionData()
                            .setPartition(handler.partitionKey().partition())
                            .setStateEpoch(handler.stateEpoch)
                            .setStartOffset(handler.startOffset)
                    );
            });

            return new InitializeShareGroupStateRequest.Builder(new InitializeShareGroupStateRequestData()
                .setGroupId(groupId)
                .setTopics(partitionData.entrySet().stream()
                    .map(entry -> new InitializeShareGroupStateRequestData.InitializeStateData()
                        .setTopicId(entry.getKey())
                        .setPartitions(entry.getValue()))
                    .toList()),
                requestHeaderVersion
            );
        }
    }
}
