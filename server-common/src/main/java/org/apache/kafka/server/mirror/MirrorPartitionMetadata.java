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
 * An immutable snapshot of the mirror metadata of a partition.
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

        /**
         * Transitions metadata to the given state and computes error-related fields.
         *
         * <p>When entering {@code FAILED}, sets the error message, computes the next retry attempt count, and records
         * the previous state. If the partition is already in {@code FAILED}, the previous state is preserved across
         * consecutive failures.
         *
         * <p>When entering {@code STOPPED} or {@code PAUSED}, or when transitioning between non-FAILED states, clears
         * all error fields.
         *
         * <p>When recovering from {@code FAILED}, preserves the retry metadata for automatic retries. Manual recovery
         * must additionally call {@link Builder#withFailedStateReset()} to reset the retry attempt count.
         *
         * @param targetState        the target state of the transition.
         * @param targetStateEpoch   the state epoch for the transition.
         * @param errorMessage       the error message to record, or empty if none.
         * @param nonRetryable       whether the error is non-retryable.
         * @param maxRetryAttempts   the upper bound for the retry attempt count.
         * @throws IllegalStateException if the transition is invalid.
         * @throws IllegalArgumentException if maxRetryAttempts is negative when entering {@code FAILED}.
         */
        public Builder withStateTransition(MirrorPartitionState targetState,
                                           int targetStateEpoch,
                                           Optional<String> errorMessage,
                                           boolean nonRetryable,
                                           short maxRetryAttempts) {
            Objects.requireNonNull(targetState);
            Objects.requireNonNull(errorMessage);

            if (!isValidStateTransition(this.previousState, this.state, targetState)) {
                throw new IllegalStateException(
                        "Invalid mirror partition state transition: " + this.state + " -> " + targetState +
                                (this.state == MirrorPartitionState.FAILED
                                        ? " (previousState=" + this.previousState + ")"
                                        : "")
                );
            }

            if (targetState == MirrorPartitionState.FAILED) {
                if (maxRetryAttempts < 0) {
                    throw new IllegalArgumentException("maxRetryAttempts must be non-negative");
                }

                this.errorMessage = errorMessage;

                if (nonRetryable || this.retryAttempt == NON_RETRYABLE_ERROR) {
                    this.retryAttempt = NON_RETRYABLE_ERROR;
                } else {
                    this.retryAttempt = (short) Math.min(maxRetryAttempts, this.retryAttempt + 1);
                }

                if (this.state != MirrorPartitionState.FAILED) {
                    this.previousState = this.state;
                }
            } else if ((this.state != MirrorPartitionState.FAILED && this.state != targetState)
                    || targetState == MirrorPartitionState.STOPPED
                    || targetState == MirrorPartitionState.PAUSED) {
                withFailedStateReset();
            } else {
                this.errorMessage = Optional.empty();
            }

            this.state = targetState;
            this.stateEpoch = targetStateEpoch;
            return this;
        }

        /**
         * Clears all error-related fields.
         */
        public Builder withFailedStateReset() {
            this.errorMessage = Optional.empty();
            this.retryAttempt = (short) 0;
            this.previousState = MirrorPartitionState.UNKNOWN;
            return this;
        }

        public MirrorPartitionMetadata build() {
            return new MirrorPartitionMetadata(state, stateEpoch,
                    lastMirror, errorMessage, retryAttempt, previousState);
        }
    }

    /**
     * Checks whether a transition from {@code currentState} to {@code targetState} is valid according to the
     * mirror partition state machine defined in KIP-1279.
     *
     * <p>Self-transitions are always valid, and any state except {@code UNKNOWN} can transition to {@code FAILED}.
     * A transition out of {@code FAILED} is only permitted to the recorded previous state, provided that the
     * previous state is known.
     *
     * <p>Additionally, a partition in {@code FAILED} whose previous state was {@code MIRRORING} or {@code PAUSED}
     * may transition directly to {@code STOPPING}, so it can be stopped without recovering to a state that may
     * immediately fail again (e.g. when the source cluster is unreachable).
     *
     * <p>A partition cannot transition directly from {@code FAILED} to {@code STOPPED}; it must go through
     * {@code STOPPING} first to ensure the cleanup sequence runs.
     *
     * @param previousState   the state recorded before entering {@code FAILED}.
     * @param currentState    the current state.
     * @param targetState     the desired target state.
     * @return {@code true} if the transition is valid, {@code false} otherwise.
     */
    @SuppressWarnings({"NPathComplexity", "CyclomaticComplexity"})
    private static boolean isValidStateTransition(MirrorPartitionState previousState,
                                                  MirrorPartitionState currentState,
                                                  MirrorPartitionState targetState) {
        if (currentState == null || targetState == null) {
            return false;
        }

        if (currentState == targetState) {
            return true;
        }

        if (currentState == MirrorPartitionState.FAILED) {
            if (previousState == null || previousState == MirrorPartitionState.UNKNOWN) {
                return false;
            }
            if (targetState == previousState) {
                return true;
            }
            return targetState == MirrorPartitionState.STOPPING
                    && (previousState == MirrorPartitionState.MIRRORING
                            || previousState == MirrorPartitionState.PAUSED);
        }

        return switch (targetState) {
            case LOG_ALIGNMENT -> currentState == MirrorPartitionState.UNKNOWN
                    || currentState == MirrorPartitionState.STOPPED;
            case EPOCH_FENCING, ULE_RECOVERY, PAUSING -> currentState == MirrorPartitionState.MIRRORING;
            case MIRRORING -> currentState == MirrorPartitionState.LOG_ALIGNMENT
                    || currentState == MirrorPartitionState.EPOCH_FENCING
                    || currentState == MirrorPartitionState.PAUSED
                    || currentState == MirrorPartitionState.ULE_RECOVERY;
            case PAUSED -> currentState == MirrorPartitionState.PAUSING;
            case STOPPING -> currentState == MirrorPartitionState.MIRRORING
                    || currentState == MirrorPartitionState.PAUSED;
            case STOPPED -> currentState == MirrorPartitionState.STOPPING;
            case FAILED -> currentState != MirrorPartitionState.UNKNOWN;
            default -> false;
        };
    }
}
