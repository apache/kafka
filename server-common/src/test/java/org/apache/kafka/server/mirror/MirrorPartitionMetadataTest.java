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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MirrorPartitionMetadataTest {
    private static final short MAX_RETRY_ATTEMPTS = 5;

    private static MirrorPartitionMetadata metadata(MirrorPartitionState state) {
        return new MirrorPartitionMetadata.Builder().withState(state).build();
    }

    private static MirrorPartitionMetadata failed(MirrorPartitionState previousState) {
        return new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withPreviousState(previousState)
                .build();
    }

    private static MirrorPartitionMetadata transition(MirrorPartitionMetadata current,
                                                      MirrorPartitionState targetState,
                                                      int targetStateEpoch) {
        return MirrorPartitionMetadata.applyStateTransition(current, targetState, targetStateEpoch,
                Optional.empty(), false, false, MAX_RETRY_ATTEMPTS);
    }

    private static MirrorPartitionMetadata fail(MirrorPartitionMetadata current,
                                                int targetStateEpoch,
                                                String errorMessage,
                                                boolean nonRetryable,
                                                short maxRetryAttempts) {
        return MirrorPartitionMetadata.applyStateTransition(current, MirrorPartitionState.FAILED, targetStateEpoch,
                Optional.of(errorMessage), false, nonRetryable, maxRetryAttempts);
    }

    private static MirrorPartitionMetadata fail(MirrorPartitionMetadata current, int targetStateEpoch) {
        return fail(current, targetStateEpoch, "Error", false, MAX_RETRY_ATTEMPTS);
    }

    @Test
    void testBuilder() {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withStateEpoch(7)
                .withLastMirror(new LastMirror(4_294_967_313L, 42))
                .withErrorMessage(Optional.of("error"))
                .withRetryAttempt((short) 3)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        assertEquals(MirrorPartitionState.FAILED, metadata.state());
        assertEquals(7, metadata.stateEpoch());
        assertEquals(new LastMirror(4_294_967_313L, 42), metadata.lastMirror());
        assertEquals(Optional.of("error"), metadata.errorMessage());
        assertEquals((short) 3, metadata.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, metadata.previousState());
    }

    @Test
    void testEmpty() {
        MirrorPartitionMetadata empty = MirrorPartitionMetadata.EMPTY;

        assertEquals(MirrorPartitionState.UNKNOWN, empty.state());
        assertEquals(0, empty.stateEpoch());
        assertEquals(LastMirror.EMPTY, empty.lastMirror());
        assertEquals(Optional.empty(), empty.errorMessage());
        assertEquals((short) 0, empty.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, empty.previousState());
        assertEquals(empty, new MirrorPartitionMetadata.Builder().build());
    }

    @Test
    void testPartialBuilderKeepsDefaults() {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateEpoch(3)
                .build();

        assertEquals(MirrorPartitionState.MIRRORING, metadata.state());
        assertEquals(3, metadata.stateEpoch());
        assertEquals(LastMirror.EMPTY, metadata.lastMirror());
        assertEquals(Optional.empty(), metadata.errorMessage());
        assertEquals((short) 0, metadata.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, metadata.previousState());
    }

    @Test
    void testCopyBuilderChangesOnlyTheSetFields() {
        MirrorPartitionMetadata original = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateEpoch(3)
                .withLastMirror(new LastMirror(100L, 10))
                .build();

        MirrorPartitionMetadata copy = new MirrorPartitionMetadata.Builder(original)
                .withStateEpoch(4)
                .withErrorMessage(Optional.of("error"))
                .build();

        assertEquals(original, new MirrorPartitionMetadata.Builder(original).build());
        assertEquals(MirrorPartitionState.MIRRORING, copy.state());
        assertEquals(4, copy.stateEpoch());
        assertEquals(new LastMirror(100L, 10), copy.lastMirror());
        assertEquals(Optional.of("error"), copy.errorMessage());
        assertEquals((short) 0, copy.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, copy.previousState());
    }

    @Test
    void testInvalidFieldsAreRejected() {
        assertThrows(NullPointerException.class,
                () -> new MirrorPartitionMetadata.Builder().withState(null).build());
        assertThrows(NullPointerException.class,
                () -> new MirrorPartitionMetadata.Builder().withLastMirror(null).build());
        assertThrows(NullPointerException.class,
                () -> new MirrorPartitionMetadata.Builder().withErrorMessage(null).build());
        assertThrows(NullPointerException.class,
                () -> new MirrorPartitionMetadata.Builder().withPreviousState(null).build());
        assertThrows(IllegalArgumentException.class,
                () -> new MirrorPartitionMetadata.Builder().withStateEpoch(-1).build());
        assertThrows(IllegalArgumentException.class,
                () -> new MirrorPartitionMetadata.Builder().withRetryAttempt((short) -7).build());
    }

    @Test
    void testEquality() {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withStateEpoch(2)
                .withLastMirror(new LastMirror(100L, 10))
                .withErrorMessage(Optional.of("Error"))
                .withRetryAttempt((short) 1)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        assertEquals(metadata, new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withStateEpoch(2)
                .withLastMirror(new LastMirror(100L, 10))
                .withErrorMessage(Optional.of("Error"))
                .withRetryAttempt((short) 1)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build());

        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withState(MirrorPartitionState.STOPPED).build());
        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withStateEpoch(3).build());
        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withLastMirror(new LastMirror(200L, 20)).build());
        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withErrorMessage(Optional.of("Other")).build());
        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withRetryAttempt((short) 2).build());
        assertNotEquals(metadata,
                new MirrorPartitionMetadata.Builder(metadata)
                        .withPreviousState(MirrorPartitionState.STOPPING).build());
    }

    @Test
    void testOrEmptyWithNull() {
        assertSame(MirrorPartitionMetadata.EMPTY, MirrorPartitionMetadata.orEmpty(null));
    }

    @Test
    void testOrEmptyWithNonNull() {
        MirrorPartitionMetadata metadata = metadata(MirrorPartitionState.MIRRORING);

        assertSame(metadata, MirrorPartitionMetadata.orEmpty(metadata));
    }

    @Test
    void testIsNonRetryableFailure() {
        MirrorPartitionMetadata mirroring = metadata(MirrorPartitionState.MIRRORING);

        assertFalse(mirroring.isNonRetryableFailure());
        assertFalse(fail(mirroring, 1).isNonRetryableFailure());
        assertTrue(fail(mirroring, 1, "Fatal", true, MAX_RETRY_ATTEMPTS).isNonRetryableFailure());
        // The sentinel only means a non-retryable failure while in FAILED
        assertFalse(new MirrorPartitionMetadata.Builder(mirroring)
                .withRetryAttempt(MirrorPartitionMetadata.NON_RETRYABLE_ERROR)
                .build()
                .isNonRetryableFailure());
    }

    @Test
    void testStateTransitionRejectsNullArguments() {
        MirrorPartitionMetadata mirroring = metadata(MirrorPartitionState.MIRRORING);

        assertThrows(NullPointerException.class, () ->
                MirrorPartitionMetadata.applyStateTransition(null, MirrorPartitionState.FAILED, 1,
                        Optional.empty(), false, false, MAX_RETRY_ATTEMPTS));

        assertThrows(NullPointerException.class, () ->
                MirrorPartitionMetadata.applyStateTransition(mirroring, null, 1,
                        Optional.empty(), false, false, MAX_RETRY_ATTEMPTS));

        assertThrows(NullPointerException.class, () ->
                MirrorPartitionMetadata.applyStateTransition(mirroring, MirrorPartitionState.FAILED, 1,
                        null, false, false, MAX_RETRY_ATTEMPTS));
    }

    @Test
    void testApplyStateTransitionEnforcesFSM() {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            for (MirrorPartitionState currentState : MirrorPartitionState.values()) {
                MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                        .withState(currentState)
                        .withPreviousState(previousState)
                        .build();
                for (MirrorPartitionState targetState : MirrorPartitionState.values()) {
                    String transition = previousState + "/" + currentState + " -> " + targetState;
                    if (MirrorPartitionFSM.isValidTransition(previousState, currentState, targetState)) {
                        MirrorPartitionMetadata result = assertDoesNotThrow(() -> transition(metadata, targetState, 1),
                                "Rejected valid transition " + transition);
                        assertEquals(targetState, result.state(), transition);
                    } else {
                        assertThrows(IllegalStateException.class, () -> transition(metadata, targetState, 1),
                                "Accepted invalid transition " + transition);
                    }
                }
            }
        }
    }

    @ParameterizedTest(name = "{0} -> FAILED")
    @EnumSource(value = MirrorPartitionState.class,
            names = "UNKNOWN", mode = EnumSource.Mode.EXCLUDE) // UNKNOWN -> FAILED can't be recovered
    void testValidFailedStateTransitions(MirrorPartitionState source) {
        MirrorPartitionState expectedPreviousState = source;
        short initialRetryAttempt = 0;

        MirrorPartitionMetadata.Builder sourceBuilder = new MirrorPartitionMetadata.Builder()
                .withState(source);

        if (source == MirrorPartitionState.FAILED) {
            // Model a partition that has already failed once
            expectedPreviousState = MirrorPartitionState.MIRRORING;
            initialRetryAttempt = 1;

            sourceBuilder
                    .withPreviousState(expectedPreviousState)
                    .withRetryAttempt(initialRetryAttempt);
        }

        MirrorPartitionMetadata metadata = sourceBuilder.build();

        // Retryable failure (or consecutive retryable failure)
        MirrorPartitionMetadata retryable = fail(metadata, 1);

        assertEquals(MirrorPartitionState.FAILED, retryable.state());
        assertEquals(Optional.of("Error"), retryable.errorMessage());
        assertEquals((short) (initialRetryAttempt + 1), retryable.retryAttempt());
        assertEquals(expectedPreviousState, retryable.previousState());

        // Non-retryable failure
        MirrorPartitionMetadata nonRetryable = fail(metadata, 2, "Fatal", true, MAX_RETRY_ATTEMPTS);

        assertEquals(MirrorPartitionMetadata.NON_RETRYABLE_ERROR, nonRetryable.retryAttempt());
        assertEquals(expectedPreviousState, nonRetryable.previousState());

        // The non-retryable sentinel survives subsequent failures
        MirrorPartitionMetadata stillNonRetryable = fail(nonRetryable, 3, "Still fatal", false, MAX_RETRY_ATTEMPTS);

        assertEquals(MirrorPartitionMetadata.NON_RETRYABLE_ERROR, stillNonRetryable.retryAttempt());
        assertEquals(expectedPreviousState, stillNonRetryable.previousState());
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"MIRRORING", "PAUSED"})
    void testFailedCanTransitionToStopping(MirrorPartitionState previousState) {
        MirrorPartitionMetadata failed = fail(metadata(previousState), 1);

        assertEquals(previousState, failed.previousState());

        MirrorPartitionMetadata stopping = transition(failed, MirrorPartitionState.STOPPING, 2);

        assertEquals(MirrorPartitionState.STOPPING, stopping.state());
        // Leaving FAILED for a state other than the previous one starts a fresh retry sequence
        assertEquals((short) 0, stopping.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopping.previousState());

        MirrorPartitionMetadata stopped = transition(stopping, MirrorPartitionState.STOPPED, 3);

        assertEquals(MirrorPartitionState.STOPPED, stopped.state());
        assertEquals(Optional.empty(), stopped.errorMessage());
        assertEquals((short) 0, stopped.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopped.previousState());
    }

    @Test
    void testFailedWhileStoppingCanResumeStopping() {
        MirrorPartitionMetadata failed = fail(metadata(MirrorPartitionState.STOPPING), 1);

        assertEquals(MirrorPartitionState.STOPPING, failed.previousState());

        // Recovery resumes the interrupted stopping procedure
        MirrorPartitionMetadata stopping = transition(failed, MirrorPartitionState.STOPPING, 2);

        assertEquals(MirrorPartitionState.STOPPING, stopping.state());

        MirrorPartitionMetadata stopped = transition(stopping, MirrorPartitionState.STOPPED, 3);

        assertEquals(MirrorPartitionState.STOPPED, stopped.state());
        assertEquals(Optional.empty(), stopped.errorMessage());
        assertEquals((short) 0, stopped.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopped.previousState());
    }

    @Test
    void testFailedDuringLogAlignmentCanTransitionToStopped() {
        MirrorPartitionMetadata failed = fail(metadata(MirrorPartitionState.LOG_ALIGNMENT), 1);

        MirrorPartitionMetadata stopped = transition(failed, MirrorPartitionState.STOPPED, 2);

        assertEquals(MirrorPartitionState.STOPPED, stopped.state());
        assertEquals(Optional.empty(), stopped.errorMessage());
        assertEquals((short) 0, stopped.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopped.previousState());
    }

    @Test
    void testStateTransitionEnteringFailedWithZeroMaxRetries() {
        MirrorPartitionMetadata result = fail(metadata(MirrorPartitionState.MIRRORING), 1, "No retries", false, (short) 0);

        assertEquals(Optional.of("No retries"), result.errorMessage());
        assertEquals((short) 0, result.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, result.previousState());
    }

    @Test
    void testStateTransitionWithNegativeMaxRetryAttempts() {
        assertThrows(IllegalArgumentException.class, () ->
                fail(metadata(MirrorPartitionState.MIRRORING), 1, "Error", false, (short) -1));
    }

    @Test
    void testStateTransitionRespectsMaxRetryAttempts() {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder(failed(MirrorPartitionState.MIRRORING))
                .withRetryAttempt((short) 2)
                .build();

        MirrorPartitionMetadata capped = fail(failed, 2, "Retry", false, (short) 3);

        assertEquals((short) 3, capped.retryAttempt());

        // Retry attempts remain capped across subsequent failures
        MirrorPartitionMetadata stillCapped = fail(capped, 3, "Retry again", false, (short) 3);

        assertEquals((short) 3, stillCapped.retryAttempt());

        // Short.MAX_VALUE must not overflow
        MirrorPartitionMetadata atMax = new MirrorPartitionMetadata.Builder(failed(MirrorPartitionState.MIRRORING))
                .withRetryAttempt(Short.MAX_VALUE)
                .build();

        MirrorPartitionMetadata stillAtMax = fail(atMax, 4, "Overflow", false, Short.MAX_VALUE);

        assertEquals(Short.MAX_VALUE, stillAtMax.retryAttempt());

        // A reduced configured maximum clamps an existing count
        MirrorPartitionMetadata highRetry = new MirrorPartitionMetadata.Builder(failed(MirrorPartitionState.MIRRORING))
                .withRetryAttempt((short) 10)
                .build();

        MirrorPartitionMetadata clampedDown = fail(highRetry, 5, "Config changed", false, (short) 5);

        assertEquals((short) 5, clampedDown.retryAttempt());
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"STOPPED", "PAUSED"})
    void testTransitionToStoppedOrPausedClearsErrorFields(MirrorPartitionState target) {
        MirrorPartitionState source = target == MirrorPartitionState.STOPPED
                ? MirrorPartitionState.STOPPING
                : MirrorPartitionState.PAUSING;

        MirrorPartitionMetadata current = new MirrorPartitionMetadata.Builder()
                .withState(source)
                .withErrorMessage(Optional.of("Old error"))
                .withRetryAttempt((short) 3)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        MirrorPartitionMetadata result = MirrorPartitionMetadata.applyStateTransition(current, target, 1,
                Optional.of("Ignored"), false, false, MAX_RETRY_ATTEMPTS);

        assertEquals(target, result.state());
        assertEquals(Optional.empty(), result.errorMessage());
        assertEquals((short) 0, result.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, result.previousState());
    }

    @Test
    void testTransitionFromFailedClearsErrorMessageAndPreservesRetryFields() {
        MirrorPartitionMetadata failed = fail(metadata(MirrorPartitionState.MIRRORING), 1);

        MirrorPartitionMetadata result = MirrorPartitionMetadata.applyStateTransition(failed,
                MirrorPartitionState.MIRRORING, 2, Optional.of("Ignored"), false, false, MAX_RETRY_ATTEMPTS);

        assertEquals(MirrorPartitionState.MIRRORING, result.state());
        assertEquals(Optional.empty(), result.errorMessage());
        assertEquals((short) 1, result.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, result.previousState());
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"UNKNOWN", "FAILED"}, mode = EnumSource.Mode.EXCLUDE)
    void testRetriesAccumulateWhenRecoveringToAnyPreviousState(MirrorPartitionState previousState) {
        // Recovering to the previous state keeps the count for every state, so that repeated
        // failures always reach the max retry attempts (e.g. a FAILED -> PAUSED retry used to reset it)
        MirrorPartitionMetadata failedOnce = fail(metadata(previousState), 1);
        MirrorPartitionMetadata recovered = transition(failedOnce, previousState, 2);
        MirrorPartitionMetadata failedTwice = fail(recovered, 3);

        assertEquals((short) 1, recovered.retryAttempt());
        assertEquals(previousState, recovered.previousState());
        assertEquals((short) 2, failedTwice.retryAttempt());
        assertEquals(previousState, failedTwice.previousState());
    }

    @ParameterizedTest
    @MethodSource("retryResetScenarios")
    void testRetryMetadataIsResetAfterMakingProgress(boolean nonRetryable, short expectedRetryAfterFailure) {
        MirrorPartitionMetadata failed = fail(metadata(MirrorPartitionState.MIRRORING), 1, "Error", nonRetryable,
                MAX_RETRY_ATTEMPTS);

        assertEquals(expectedRetryAfterFailure, failed.retryAttempt());

        // Recovery preserves the retry metadata
        MirrorPartitionMetadata recovered = transition(failed, MirrorPartitionState.MIRRORING, 2);

        assertEquals(expectedRetryAfterFailure, recovered.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, recovered.previousState());

        // A subsequent transition to another non-FAILED state resets retry metadata
        MirrorPartitionMetadata progressing = transition(recovered, MirrorPartitionState.EPOCH_FENCING, 3);

        assertEquals(MirrorPartitionState.EPOCH_FENCING, progressing.state());
        assertEquals((short) 0, progressing.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, progressing.previousState());
        assertEquals(Optional.empty(), progressing.errorMessage());

        // The next failure starts a new retry sequence
        MirrorPartitionMetadata failedAgain = fail(progressing, 4, "Another failure", false, MAX_RETRY_ATTEMPTS);

        assertEquals((short) 1, failedAgain.retryAttempt());
        assertEquals(MirrorPartitionState.EPOCH_FENCING, failedAgain.previousState());
    }

    static Stream<Arguments> retryResetScenarios() {
        return Stream.of(
                Arguments.of(false, (short) 1),
                Arguments.of(true, MirrorPartitionMetadata.NON_RETRYABLE_ERROR)
        );
    }

    @Test
    void testSelfTransitionPreservesRetryMetadata() {
        MirrorPartitionMetadata recovered = transition(fail(metadata(MirrorPartitionState.MIRRORING), 1),
                MirrorPartitionState.MIRRORING, 2);

        MirrorPartitionMetadata result = transition(recovered, MirrorPartitionState.MIRRORING, 3);

        assertEquals((short) 1, result.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, result.previousState());
    }

    @Test
    void testResetRetriesClearsRetryMetadata() {
        MirrorPartitionMetadata failed = fail(metadata(MirrorPartitionState.MIRRORING), 1);
        MirrorPartitionMetadata recovered = transition(failed, MirrorPartitionState.MIRRORING, 2);

        // Fetch success while MIRRORING produces no state change, so the reset is explicit
        MirrorPartitionMetadata reset = MirrorPartitionMetadata.applyStateTransition(recovered,
                MirrorPartitionState.MIRRORING, 3, Optional.empty(), true, false, MAX_RETRY_ATTEMPTS);

        assertEquals(MirrorPartitionState.MIRRORING, reset.state());
        assertEquals((short) 0, reset.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, reset.previousState());

        // Manual recovery writes the previous state, but must not inherit an exhausted retry count
        MirrorPartitionMetadata exhausted = new MirrorPartitionMetadata.Builder(failed)
                .withRetryAttempt(MAX_RETRY_ATTEMPTS)
                .build();
        MirrorPartitionMetadata manuallyRecovered = MirrorPartitionMetadata.applyStateTransition(exhausted,
                MirrorPartitionState.MIRRORING, 2, Optional.empty(), true, false, MAX_RETRY_ATTEMPTS);

        assertEquals(MirrorPartitionState.MIRRORING, manuallyRecovered.state());
        assertEquals((short) 0, manuallyRecovered.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, manuallyRecovered.previousState());
        assertEquals(Optional.empty(), manuallyRecovered.errorMessage());
    }

    @Test
    void testResetRetriesIsIgnoredWhenEnteringFailed() {
        MirrorPartitionMetadata failedAgain = MirrorPartitionMetadata.applyStateTransition(
                fail(metadata(MirrorPartitionState.MIRRORING), 1), MirrorPartitionState.FAILED, 2,
                Optional.of("Error"), true, false, MAX_RETRY_ATTEMPTS);

        assertEquals((short) 2, failedAgain.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, failedAgain.previousState());
    }
}
