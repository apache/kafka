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
package org.apache.kafka.clients.consumer.internals.events;

import org.apache.kafka.clients.consumer.internals.ConsumerNetworkThread;
import org.apache.kafka.clients.consumer.internals.ConsumerUtils;
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate;
import org.apache.kafka.clients.consumer.internals.RequestManagers;
import org.apache.kafka.clients.consumer.internals.metrics.AsyncConsumerMetrics;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.internals.IdempotentCloser;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.LogContext;

import org.slf4j.Logger;

import java.io.Closeable;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.function.Supplier;

/**
 * An event handler that receives {@link ApplicationEvent application events} from the application thread which
 * are then readable from the {@link ApplicationEventProcessor} in the {@link ConsumerNetworkThread network thread}.
 */
public class ApplicationEventHandler implements Closeable {

    /**
     * Length, in milliseconds, of each slice of the wait the application thread performs while it waits for an
     * event to complete. Waiting in slices lets the application thread notice that the background thread has
     * terminated and can therefore no longer complete the event. See {@link #awaitResult} for details.
     */
    static final long NETWORK_THREAD_LIVENESS_CHECK_INTERVAL_MS = 100L;

    private final Logger log;
    private final Time time;
    private final BlockingQueue<ApplicationEvent> applicationEventQueue;
    private final ConsumerNetworkThread networkThread;
    private final IdempotentCloser closer = new IdempotentCloser();
    private final AsyncConsumerMetrics asyncConsumerMetrics;

    public ApplicationEventHandler(final LogContext logContext,
                                   final Time time,
                                   final int initializationTimeoutMs,
                                   final BlockingQueue<ApplicationEvent> applicationEventQueue,
                                   final CompletableEventReaper applicationEventReaper,
                                   final Supplier<ApplicationEventProcessor> applicationEventProcessorSupplier,
                                   final Supplier<NetworkClientDelegate> networkClientDelegateSupplier,
                                   final Supplier<RequestManagers> requestManagersSupplier,
                                   final AsyncConsumerMetrics asyncConsumerMetrics) {
        this.log = logContext.logger(ApplicationEventHandler.class);
        this.time = time;
        this.applicationEventQueue = applicationEventQueue;
        this.asyncConsumerMetrics = asyncConsumerMetrics;
        ConsumerNetworkThread networkThread = new ConsumerNetworkThread(logContext,
                time,
                applicationEventQueue,
                applicationEventReaper,
                applicationEventProcessorSupplier,
                networkClientDelegateSupplier,
                requestManagersSupplier,
                asyncConsumerMetrics);

        try {
            networkThread.start(initializationTimeoutMs);
        } catch (Exception e) {
            try {
                networkThread.close();
            } finally {
                networkThread = null;
            }
            throw e;
        } finally {
            this.networkThread = networkThread;
        }
    }

    /**
     * Add an {@link ApplicationEvent} to the handler and then internally invoke {@link #wakeupNetworkThread()}
     * to alert the network I/O thread that it has something to process.
     *
     * @param event An {@link ApplicationEvent} created by the application thread
     * @throws KafkaException if the consumer background thread is no longer alive
     */
    public void add(final ApplicationEvent event) {
        Objects.requireNonNull(event, "ApplicationEvent provided to add must be non-null");
        ensureNetworkThreadAlive(event);
        event.setEnqueuedMs(time.milliseconds());
        // Record the updated queue size before actually adding the event to the queue
        // to avoid race conditions (the background thread is continuously removing from this queue)
        asyncConsumerMetrics.recordApplicationEventQueueSize(applicationEventQueue.size() + 1);
        applicationEventQueue.add(event);
        wakeupNetworkThread();
    }

    /**
     * Wakeup the {@link ConsumerNetworkThread network I/O thread} to pull the next event(s) from the queue.
     */
    public void wakeupNetworkThread() {
        networkThread.wakeup();
    }

    /**
     * Returns the delay for which the application thread can safely wait before it should be responsive
     * to results from the request managers. For example, the subscription state can change when heartbeats
     * are sent, so blocking for longer than the heartbeat interval might mean the application thread is not
     * responsive to changes.
     *
     * @return The maximum delay in milliseconds
     */
    public long maximumTimeToWait() {
        return networkThread.maximumTimeToWait();
    }

    /**
     * Add a {@link CompletableApplicationEvent} to the handler. The method blocks waiting for the result, and will
     * return the result value upon successful completion; otherwise throws an error.
     *
     * <p/>
     *
     * The wait is bounded: it ends when the event completes, when the event's deadline passes, or when the
     * background thread stops running. See {@link #awaitResult} for more details.
     *
     * @param event A {@link CompletableApplicationEvent} created by the polling thread
     * @return      Value that is the result of the event
     * @param <T>   Type of return value of the event
     * @throws KafkaException   if the consumer background thread is no longer running
     * @throws TimeoutException if the event is not completed before its deadline
     */
    public <T> T addAndGet(final CompletableApplicationEvent<T> event) {
        Objects.requireNonNull(event, "CompletableApplicationEvent provided to addAndGet must be non-null");
        add(event);
        // Check if the thread was interrupted before we start waiting, to ensure that we
        // propagate the exception even if we end up not having to wait (the event could complete
        // between the time it's added and the time we attempt to getResult)
        if (Thread.interrupted()) {
            throw new InterruptException("Interrupted waiting for results for application event " + event);
        }
        return awaitResult(event);
    }

    /**
     * Waits for the result of the given event, but never for longer than the event's
     * {@link CompletableApplicationEvent#deadlineMs() deadline} and never after the point where the background
     * thread can no longer complete it.
     *
     * <p/>
     *
     * Both bounds are needed, and neither can be left to the background thread. The deadline is normally enforced
     * by the {@link CompletableEventReaper reaper}, which runs on the background thread. A background thread that
     * terminates without completing its {@code cleanup()} (for example when it fails with an
     * {@link OutOfMemoryError}) therefore neither expires the event nor fails it, and a caller parked on the
     * event's future would block forever. Waiting in slices bounded by the deadline and checking that the
     * background thread is still alive on each slice keeps the caller from blocking on a result that only the
     * background thread could have produced.
     *
     * <p/>
     *
     * An event whose deadline has already passed is still given a single slice, so that an event the background
     * thread is about to complete is not failed before its result can be returned.
     *
     * <p/>
     *
     * The liveness check interval is a floor on the length of a single slice: an event whose deadline is less than
     * {@link #NETWORK_THREAD_LIVENESS_CHECK_INTERVAL_MS} away still waits out a full interval before the slice ends.
     * Such an event can therefore be waited on for up to one interval past its own deadline, and the
     * {@link TimeoutException} it gets then reports that earlier deadline.
     *
     * @param event Event whose {@link CompletableApplicationEvent#future() future} holds the result
     * @return      Value that is the result of the event
     * @param <T>   Type of return value of the event
     */
    private <T> T awaitResult(final CompletableApplicationEvent<T> event) {
        final long endMs = Math.max(event.deadlineMs(),
                time.milliseconds() + NETWORK_THREAD_LIVENESS_CHECK_INTERVAL_MS);

        while (true) {
            // If the event has completed, return its result or propagate its error right away. This also covers an
            // event whose future holds a TimeoutException, so that the caller sees that error instead of waiting for
            // the end of the current wait slice below.
            if (event.future().isDone())
                return ConsumerUtils.getResult(event.future());

            long remainingMs = endMs - time.milliseconds();
            if (remainingMs <= 0L) {
                throw new TimeoutException(String.format("%s was not completed before its deadline of %d ms",
                        event.getClass().getSimpleName(), event.deadlineMs()));
            }

            try {
                return ConsumerUtils.getResult(event.future(),
                        Math.min(remainingMs, NETWORK_THREAD_LIVENESS_CHECK_INTERVAL_MS));
            } catch (TimeoutException e) {
                // The slice can end just after the event is completed, which is the normal shutdown sequence: the
                // reaper completes the pending events during cleanup() right before the background thread exits.
                // The result produced in that window has to be returned, so the future is checked for it before the
                // thread is declared gone.
                if (event.future().isDone())
                    return ConsumerUtils.getResult(event.future());
                if (!networkThread.isAlive()) {
                    throw new KafkaException(String.format("The consumer background thread is not running and " +
                            "cannot process requests, so application event %s cannot be completed. Check the client " +
                            "logs for the reason the background thread terminated.",
                            event.getClass().getSimpleName()), e);
                }
            }
        }
    }

    @Override
    public void close() {
        close(Duration.ZERO);
    }

    public void close(final Duration timeout) {
        closer.close(
                () -> Utils.closeQuietly(() -> networkThread.close(timeout), "consumer network thread"),
                () -> log.warn("The application event handler was already closed")
        );
    }

    /**
     * Best-effort check that the consumer network thread is still alive. If the thread has
     * already terminated (due to a failure or shutdown), it will never process any events from
     * the queue. Rather than blocking indefinitely or timing out with a misleading error, this
     * fails fast with a clear error message.
     *
     * <p>Note: this is inherently racy — the thread could die between this check and the
     * subsequent {@code applicationEventQueue.add()}. That narrow window is covered by
     * {@link #awaitResult}, which stops waiting once the thread is no longer alive.
     *
     * @param event Event that is about to be added to the queue
     * @throws KafkaException if the background thread is not alive
     */
    private void ensureNetworkThreadAlive(final ApplicationEvent event) {
        if (networkThread == null || !networkThread.isAlive()) {
            throw new KafkaException(String.format("The consumer background thread is not running and cannot " +
                "process requests, so application event %s cannot be completed. Check the client logs for the " +
                "reason the background thread terminated.", event.getClass().getSimpleName()));
        }
    }
}
