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
package org.apache.kafka.server.mirror;

import org.apache.kafka.common.mirror.LastMirror;

import java.util.Objects;
import java.util.Optional;

/**
 * An immutable snapshot of the metadata of a mirror partition.
 *
 * @param state          The {@link MirrorPartitionState}.
 * @param stateEpoch     The current state epoch for the partition, which tells when the cached metadata
 *                       can be safely updated.
 * @param lastMirror     The last mirror offset and epoch, or {@link LastMirror#EMPTY} if not available.
 * @param errorMessage   The error message when in {@code FAILED} state, or empty otherwise.
 * @param retryAttempt   The retry attempt count for the current failure/retry sequence, or 0 if no retries have
 *                       been recorded. {@link #NON_RETRYABLE_ERROR} indicates a non-retryable failure. The count
 *                       is preserved when recovering from {@code FAILED}.
 * @param previousState  The mirror partition state before entering {@code FAILED}, or {@code UNKNOWN} if not recorded.
 */
public record MirrorPartitionMetadata(
    MirrorPartitionState state,
    int stateEpoch,
    LastMirror lastMirror,
    Optional<String> errorMessage,
    short retryAttempt,
    MirrorPartitionState previousState
) {
    /**
     * The retry attempt of a partition which failed with a non-retryable error.
     */
    public static final short NON_RETRYABLE_ERROR = -1;

    /**
     * The metadata of a partition with no recorded state, with the default value of every field.
     */
    public static final MirrorPartitionMetadata EMPTY = new MirrorPartitionMetadata(
            MirrorPartitionState.UNKNOWN, 0, LastMirror.EMPTY, Optional.empty(), (short) 0, MirrorPartitionState.UNKNOWN);

    /**
     * Returns the given metadata if non-null, or {@link #EMPTY} otherwise.
     *
     * @param metadata the metadata to check, may be {@code null}.
     * @return the given metadata, or {@link #EMPTY} if {@code null}.
     */
    public static MirrorPartitionMetadata orEmpty(MirrorPartitionMetadata metadata) {
        return metadata != null ? metadata : EMPTY;
    }

    public MirrorPartitionMetadata {
        Objects.requireNonNull(state);
        if (stateEpoch < 0) {
            throw new IllegalArgumentException("stateEpoch must be non-negative");
        }
        Objects.requireNonNull(lastMirror);
        Objects.requireNonNull(errorMessage);
        if (retryAttempt < NON_RETRYABLE_ERROR) {
            throw new IllegalArgumentException("retryAttempt must be >= " + NON_RETRYABLE_ERROR);
        }
        Objects.requireNonNull(previousState);
    }

    /**
     * Returns whether the partition failed with a non-retryable error, which requires manual intervention.
     */
    public boolean isNonRetryableFailure() {
        return state == MirrorPartitionState.FAILED && retryAttempt == NON_RETRYABLE_ERROR;
    }

    public static class Builder {
        private MirrorPartitionState state;
        private int stateEpoch;
        private LastMirror lastMirror;
        private Optional<String> errorMessage;
        private short retryAttempt;
        private MirrorPartitionState previousState;

        /**
         * Creates a builder with the default value of every field, as in {@link #EMPTY}.
         */
        public Builder() {
            this(EMPTY);
        }

        /**
         * Creates a builder with the fields of the given metadata, so that only the fields which change need to be set.
         */
        public Builder(MirrorPartitionMetadata metadata) {
            this.state = metadata.state();
            this.stateEpoch = metadata.stateEpoch();
            this.lastMirror = metadata.lastMirror();
            this.errorMessage = metadata.errorMessage();
            this.retryAttempt = metadata.retryAttempt();
            this.previousState = metadata.previousState();
        }

        public Builder withState(MirrorPartitionState state) {
            this.state = Objects.requireNonNull(state);
            return this;
        }

        public Builder withStateEpoch(int stateEpoch) {
            this.stateEpoch = stateEpoch;
            return this;
        }

        public Builder withLastMirror(LastMirror lastMirror) {
            this.lastMirror = Objects.requireNonNull(lastMirror);
            return this;
        }

        public Builder withErrorMessage(Optional<String> errorMessage) {
            this.errorMessage = Objects.requireNonNull(errorMessage);
            return this;
        }

        public Builder withRetryAttempt(short retryAttempt) {
            this.retryAttempt = retryAttempt;
            return this;
        }

        public Builder withPreviousState(MirrorPartitionState previousState) {
            this.previousState = Objects.requireNonNull(previousState);
            return this;
        }

        public MirrorPartitionMetadata build() {
            return new MirrorPartitionMetadata(state, stateEpoch,
                    lastMirror, errorMessage, retryAttempt, previousState);
        }
    }

    /**
     * Transitions metadata to the given state and computes error-related fields.
     *
     * <p>When entering {@code FAILED}, sets the error message, computes the next retry attempt count, and records
     * the previous state. If the partition is already in {@code FAILED}, the previous state is preserved across
     * consecutive failures.
     *
     * <p>When recovering from {@code FAILED} to the recorded previous state (automatic retry), preserves the retry
     * attempt count and previous state, and clears the error message. This applies uniformly to every previous
     * state, so that repeated failures always accumulate towards the max retry attempts.
     *
     * <p>When transitioning to a different state in any other case (progress between non-FAILED states, or
     * leaving {@code FAILED} for a state other than the previous one, e.g. a stop that bypasses recovery),
     * clears all error fields, so that a later failure starts a fresh retry sequence.
     *
     * <p>During a self-transition (e.g. a successful fetch while {@code MIRRORING}), the retry metadata is
     * preserved: intermittent errors would otherwise be forgotten on every success and never exhaust the
     * max attempts. A caller that deems the partition fully recovered must therefore set {@code resetRetries},
     * which happens in two cases: the metadata manager clears leftover failure metadata after a successful fetch,
     * and it starts a fresh retry sequence when a recover request moves a {@code FAILED} partition back to its
     * previous state.
     *
     * @param current            the metadata before the transition.
     * @param targetState        the target state of the transition.
     * @param targetStateEpoch   the state epoch for the transition.
     * @param errorMessage       the error message to record, or empty if none.
     * @param resetRetries       whether to reset the retry attempt count and previous state,
     *                           ignored when entering {@code FAILED}.
     * @param nonRetryable       whether the error is non-retryable.
     * @param maxRetryAttempts   the upper bound for the retry attempt count.
     * @return the metadata after the transition.
     * @throws IllegalStateException if the transition is invalid according to {@link MirrorPartitionFSM#isValidTransition}.
     * @throws IllegalArgumentException if maxRetryAttempts is negative when entering {@code FAILED}.
     */
    public static MirrorPartitionMetadata applyStateTransition(MirrorPartitionMetadata current,
                                                               MirrorPartitionState targetState,
                                                               int targetStateEpoch,
                                                               Optional<String> errorMessage,
                                                               boolean resetRetries,
                                                               boolean nonRetryable,
                                                               short maxRetryAttempts) {
        Objects.requireNonNull(current);
        Objects.requireNonNull(targetState);
        Objects.requireNonNull(errorMessage);

        if (!MirrorPartitionFSM.isValidTransition(current.previousState(), current.state(), targetState)) {
            throw new IllegalStateException(
                    "Invalid mirror partition state transition: " + current.state() + " -> " + targetState +
                            (current.state() == MirrorPartitionState.FAILED
                                    ? " (previousState=" + current.previousState() + ")"
                                    : "")
            );
        }

        Optional<String> newErrorMessage = targetState == MirrorPartitionState.FAILED
                ? errorMessage : Optional.empty();
        short newRetryAttempt = current.retryAttempt();
        MirrorPartitionState newPreviousState = current.previousState();

        if (targetState == MirrorPartitionState.FAILED) {
            if (maxRetryAttempts < 0) {
                throw new IllegalArgumentException("maxRetryAttempts must be non-negative");
            }

            if (nonRetryable || current.retryAttempt() == NON_RETRYABLE_ERROR) {
                newRetryAttempt = NON_RETRYABLE_ERROR;
            } else {
                newRetryAttempt = (short) Math.min(maxRetryAttempts, current.retryAttempt() + 1);
            }

            if (current.state() != MirrorPartitionState.FAILED) {
                newPreviousState = current.state();
            }
        } else {
            boolean automaticRetry = current.state() == MirrorPartitionState.FAILED
                    && targetState == current.previousState();
            // Retry metadata is kept on automatic retry and on steady-state self-transitions.
            // It is cleared on any other transition, or when explicitly reset.
            if (resetRetries || (current.state() != targetState && !automaticRetry)) {
                newRetryAttempt = (short) 0;
                newPreviousState = MirrorPartitionState.UNKNOWN;
            }
        }

        return new Builder(current)
                .withState(targetState)
                .withStateEpoch(targetStateEpoch)
                .withErrorMessage(newErrorMessage)
                .withRetryAttempt(newRetryAttempt)
                .withPreviousState(newPreviousState)
                .build();
    }
}
