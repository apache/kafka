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

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MirrorPartitionMetadataTest {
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
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .build();

        assertSame(metadata, MirrorPartitionMetadata.orEmpty(metadata));
    }

    // -------------------------------------------------------------------------
    // State transition validation
    // -------------------------------------------------------------------------

    @Test
    void testStateTransitionRejectsNullArguments() {
        MirrorPartitionMetadata.Builder builder = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING);

        assertThrows(NullPointerException.class, () ->
                builder.withStateTransition(null, 1, Optional.empty(), false, (short) 5));

        assertThrows(NullPointerException.class, () ->
                builder.withStateTransition(MirrorPartitionState.FAILED, 1, null, false, (short) 5));
    }

    // Self-transitions and transitions to UNKNOWN and FAILED are tested separately
    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("validTransitions")
    void testValidStateTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(source)
                .withStateEpoch(7)
                .build();

        MirrorPartitionMetadata result = assertDoesNotThrow(() ->
                new MirrorPartitionMetadata.Builder(metadata)
                        .withStateTransition(target, 8, Optional.empty(), false, (short) 5)
                        .build()
        );

        assertEquals(target, result.state());
        assertEquals(8, result.stateEpoch());
    }

    static Stream<Arguments> validTransitions() {
        return Stream.of(
                Arguments.of(MirrorPartitionState.UNKNOWN, MirrorPartitionState.LOG_ALIGNMENT),
                Arguments.of(MirrorPartitionState.STOPPED, MirrorPartitionState.LOG_ALIGNMENT),
                Arguments.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.EPOCH_FENCING),
                Arguments.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.ULE_RECOVERY),
                Arguments.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.PAUSING),
                Arguments.of(MirrorPartitionState.LOG_ALIGNMENT, MirrorPartitionState.MIRRORING),
                Arguments.of(MirrorPartitionState.EPOCH_FENCING, MirrorPartitionState.MIRRORING),
                Arguments.of(MirrorPartitionState.PAUSED, MirrorPartitionState.MIRRORING),
                Arguments.of(MirrorPartitionState.ULE_RECOVERY, MirrorPartitionState.MIRRORING),
                Arguments.of(MirrorPartitionState.PAUSING, MirrorPartitionState.PAUSED),
                Arguments.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.STOPPING),
                Arguments.of(MirrorPartitionState.PAUSED, MirrorPartitionState.STOPPING),
                Arguments.of(MirrorPartitionState.STOPPING, MirrorPartitionState.STOPPED)
        );
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("invalidTransitions")
    void testInvalidStateTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(source)
                .withStateEpoch(7)
                .build();

        MirrorPartitionMetadata.Builder builder = new MirrorPartitionMetadata.Builder(metadata);

        assertThrows(IllegalStateException.class,
                () -> builder.withStateTransition(target, 8, Optional.empty(), false, (short) 5));

        // An invalid transition must not modify the builder.
        MirrorPartitionMetadata unchanged = builder.build();
        assertEquals(source, unchanged.state());
        assertEquals(7, unchanged.stateEpoch());
    }

    static Stream<Arguments> invalidTransitions() {
        Set<List<MirrorPartitionState>> valid = validTransitions()
                .map(args -> List.of(
                        (MirrorPartitionState) args.get()[0],
                        (MirrorPartitionState) args.get()[1]
                ))
                .collect(Collectors.toSet());

        List<Arguments> invalid = Arrays.stream(MirrorPartitionState.values())
                .filter(source -> source != MirrorPartitionState.FAILED)
                .flatMap(source -> Arrays.stream(MirrorPartitionState.values())
                        .filter(target -> target != MirrorPartitionState.FAILED && target != source)
                        .filter(target -> !valid.contains(List.of(source, target)))
                        .map(target -> Arguments.of(source, target)))
                .toList();

        return invalid.stream();
    }

    @ParameterizedTest
    @EnumSource(MirrorPartitionState.class)
    void testSelfTransitionsAreValid(MirrorPartitionState state) {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(state)
                .build();

        MirrorPartitionMetadata result = assertDoesNotThrow(() ->
                new MirrorPartitionMetadata.Builder(metadata)
                        .withStateTransition(state, 1, Optional.empty(), false, (short) 5)
                        .build()
        );

        assertEquals(state, result.state());
        assertEquals(1, result.stateEpoch());
    }

    @Test
    void testTransitionsToUnknownAreInvalid() {
        MirrorPartitionMetadata mirroring = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .build();

        MirrorPartitionMetadata stopped = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.STOPPED)
                .build();

        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        assertThrows(IllegalStateException.class, () ->
                new MirrorPartitionMetadata.Builder(mirroring)
                        .withStateTransition(MirrorPartitionState.UNKNOWN, 1,
                                Optional.empty(), false, (short) 5));

        assertThrows(IllegalStateException.class, () ->
                new MirrorPartitionMetadata.Builder(stopped)
                        .withStateTransition(MirrorPartitionState.UNKNOWN, 1,
                                Optional.empty(), false, (short) 5));

        assertThrows(IllegalStateException.class, () ->
                new MirrorPartitionMetadata.Builder(failed)
                        .withStateTransition(MirrorPartitionState.UNKNOWN, 1,
                                Optional.empty(), false, (short) 5));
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
        MirrorPartitionMetadata retryable = new MirrorPartitionMetadata.Builder(metadata)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.FAILED, retryable.state());
        assertEquals((short) (initialRetryAttempt + 1), retryable.retryAttempt());
        assertEquals(expectedPreviousState, retryable.previousState());

        // Non-retryable failure
        MirrorPartitionMetadata nonRetryable = new MirrorPartitionMetadata.Builder(metadata)
                .withStateTransition(MirrorPartitionState.FAILED, 2,
                        Optional.of("Fatal"), true, (short) 5)
                .build();

        assertEquals(MirrorPartitionMetadata.NON_RETRYABLE_ERROR,
                nonRetryable.retryAttempt());
        assertEquals(expectedPreviousState, nonRetryable.previousState());

        // The non-retryable sentinel survives subsequent failures
        MirrorPartitionMetadata stillNonRetryable = new MirrorPartitionMetadata.Builder(nonRetryable)
                .withStateTransition(MirrorPartitionState.FAILED, 3,
                        Optional.of("Still fatal"), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionMetadata.NON_RETRYABLE_ERROR,
                stillNonRetryable.retryAttempt());
        assertEquals(expectedPreviousState, stillNonRetryable.previousState());
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"MIRRORING", "PAUSED"})
    void testFailedCanTransitionToStopping(MirrorPartitionState previousState) {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(previousState)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) 5)
                .build();

        assertEquals(previousState, failed.previousState());

        MirrorPartitionMetadata stopping = new MirrorPartitionMetadata.Builder(failed)
                .withStateTransition(MirrorPartitionState.STOPPING, 2,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.STOPPING, stopping.state());

        MirrorPartitionMetadata stopped = new MirrorPartitionMetadata.Builder(stopping)
                .withStateTransition(MirrorPartitionState.STOPPED, 3,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.STOPPED, stopped.state());
        assertEquals(Optional.empty(), stopped.errorMessage());
        assertEquals((short) 0, stopped.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopped.previousState());
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class,
            names = {"LOG_ALIGNMENT", "EPOCH_FENCING", "ULE_RECOVERY", "PAUSING", "STOPPED"})
    void testFailedCannotTransitionToStoppingFromOtherStates(MirrorPartitionState previousState) {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withPreviousState(previousState)
                .build();

        assertThrows(IllegalStateException.class, () ->
                new MirrorPartitionMetadata.Builder(failed)
                        .withStateTransition(MirrorPartitionState.STOPPING, 2,
                                Optional.empty(), false, (short) 5));
    }

    @Test
    void testFailedCannotSkipStopping() {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) 5)
                .build();

        assertThrows(IllegalStateException.class, () ->
                new MirrorPartitionMetadata.Builder(failed)
                        .withStateTransition(MirrorPartitionState.STOPPED, 2,
                                Optional.empty(), false, (short) 5));
    }

    @Test
    void testFailedWhileStoppingCanResumeStopping() {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.STOPPING)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.STOPPING, failed.previousState());

        // Recovery resumes the interrupted stopping procedure.
        MirrorPartitionMetadata stopping = new MirrorPartitionMetadata.Builder(failed)
                .withStateTransition(MirrorPartitionState.STOPPING, 2,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.STOPPING, stopping.state());

        MirrorPartitionMetadata stopped = new MirrorPartitionMetadata.Builder(stopping)
                .withStateTransition(MirrorPartitionState.STOPPED, 3,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.STOPPED, stopped.state());
        assertEquals(Optional.empty(), stopped.errorMessage());
        assertEquals((short) 0, stopped.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, stopped.previousState());
    }

    @Test
    void testStateTransitionEnteringFailedWithZeroMaxRetries() {
        MirrorPartitionMetadata result = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("No retries"), false, (short) 0)
                .build();

        assertEquals(Optional.of("No retries"), result.errorMessage());
        assertEquals((short) 0, result.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, result.previousState());
    }

    @Test
    void testStateTransitionWithNegativeMaxRetryAttempts() {
        MirrorPartitionMetadata.Builder builder = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING);

        assertThrows(IllegalArgumentException.class, () ->
                builder.withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) -1));

        // Invalid retry configuration must not partially apply the transition
        assertEquals(MirrorPartitionState.MIRRORING, builder.build().state());
        assertEquals(0, builder.build().stateEpoch());
    }

    @Test
    void testStateTransitionRespectsMaxRetryAttempts() {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withRetryAttempt((short) 2)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        MirrorPartitionMetadata capped = new MirrorPartitionMetadata.Builder(failed)
                .withStateTransition(MirrorPartitionState.FAILED, 2,
                        Optional.of("Retry"), false, (short) 3)
                .build();

        assertEquals((short) 3, capped.retryAttempt());

        // Retry attempts remain capped across subsequent failures
        MirrorPartitionMetadata stillCapped = new MirrorPartitionMetadata.Builder(capped)
                .withStateTransition(MirrorPartitionState.FAILED, 3,
                        Optional.of("Retry again"), false, (short) 3)
                .build();

        assertEquals((short) 3, stillCapped.retryAttempt());

        // Short.MAX_VALUE must not overflow
        MirrorPartitionMetadata atMax = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withRetryAttempt(Short.MAX_VALUE)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        MirrorPartitionMetadata stillAtMax = new MirrorPartitionMetadata.Builder(atMax)
                .withStateTransition(MirrorPartitionState.FAILED, 4,
                        Optional.of("Overflow"), false, Short.MAX_VALUE)
                .build();

        assertEquals(Short.MAX_VALUE, stillAtMax.retryAttempt());

        // A reduced configured maximum clamps an existing count
        MirrorPartitionMetadata highRetry = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.FAILED)
                .withRetryAttempt((short) 10)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .build();

        MirrorPartitionMetadata clampedDown = new MirrorPartitionMetadata.Builder(highRetry)
                .withStateTransition(MirrorPartitionState.FAILED, 5,
                        Optional.of("Config changed"), false, (short) 5)
                .build();

        assertEquals((short) 5, clampedDown.retryAttempt());
    }

    // -------------------------------------------------------------------------
    // Error metadata cleanup and recovery
    // -------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"STOPPED", "PAUSED"})
    void testTransitionToStoppedOrPausedClearsErrorFields(MirrorPartitionState target) {
        MirrorPartitionState source = target == MirrorPartitionState.STOPPED
                ? MirrorPartitionState.STOPPING
                : MirrorPartitionState.PAUSING;

        MirrorPartitionMetadata result = new MirrorPartitionMetadata.Builder()
                .withState(source)
                .withErrorMessage(Optional.of("Old error"))
                .withRetryAttempt((short) 3)
                .withPreviousState(MirrorPartitionState.MIRRORING)
                .withStateTransition(target, 1,
                        Optional.of("Ignored"), false, (short) 5)
                .build();

        assertEquals(target, result.state());
        assertEquals(Optional.empty(), result.errorMessage());
        assertEquals((short) 0, result.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, result.previousState());
    }

    @Test
    void testTransitionFromFailedClearsErrorMessageAndPreservesRetryFields() {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), false, (short) 5)
                .build();

        MirrorPartitionMetadata result = new MirrorPartitionMetadata.Builder(failed)
                .withStateTransition(MirrorPartitionState.MIRRORING, 2,
                        Optional.of("Ignored"), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.MIRRORING, result.state());
        assertEquals(Optional.empty(), result.errorMessage());
        assertEquals((short) 1, result.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, result.previousState());
    }

    @ParameterizedTest
    @MethodSource("retryResetScenarios")
    void testRetryMetadataIsResetAfterMakingProgress(boolean nonRetryable, short expectedRetryAfterFailure) {
        MirrorPartitionMetadata failed = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateTransition(MirrorPartitionState.FAILED, 1,
                        Optional.of("Error"), nonRetryable, (short) 5)
                .build();

        assertEquals(expectedRetryAfterFailure, failed.retryAttempt());

        // Recovery preserves the retry metadata.
        MirrorPartitionMetadata recovered = new MirrorPartitionMetadata.Builder(failed)
                .withStateTransition(MirrorPartitionState.MIRRORING, 2,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(expectedRetryAfterFailure, recovered.retryAttempt());
        assertEquals(MirrorPartitionState.MIRRORING, recovered.previousState());

        // A subsequent transition to another non-FAILED state resets retry metadata.
        MirrorPartitionMetadata progressing = new MirrorPartitionMetadata.Builder(recovered)
                .withStateTransition(MirrorPartitionState.EPOCH_FENCING, 3,
                        Optional.empty(), false, (short) 5)
                .build();

        assertEquals(MirrorPartitionState.EPOCH_FENCING, progressing.state());
        assertEquals((short) 0, progressing.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, progressing.previousState());
        assertEquals(Optional.empty(), progressing.errorMessage());

        // The next failure starts a new retry sequence
        MirrorPartitionMetadata failedAgain = new MirrorPartitionMetadata.Builder(progressing)
                .withStateTransition(MirrorPartitionState.FAILED, 4,
                        Optional.of("Another failure"), false, (short) 5)
                .build();

        assertEquals((short) 1, failedAgain.retryAttempt());
        assertEquals(MirrorPartitionState.EPOCH_FENCING, failedAgain.previousState());
    }

    static Stream<Arguments> retryResetScenarios() {
        return Stream.of(
                Arguments.of(false, (short) 1),
                Arguments.of(true, MirrorPartitionMetadata.NON_RETRYABLE_ERROR)
        );
    }

    void testFailedStateReset() {
        MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.MIRRORING)
                .withStateEpoch(3)
                .withLastMirror(new LastMirror(200L, 20))
                .withErrorMessage(Optional.of("Fatal error"))
                .withRetryAttempt(MirrorPartitionMetadata.NON_RETRYABLE_ERROR)
                .withPreviousState(MirrorPartitionState.STOPPING)
                .build();

        MirrorPartitionMetadata result = new MirrorPartitionMetadata.Builder(metadata)
                .withFailedStateReset()
                .build();

        assertEquals(MirrorPartitionState.MIRRORING, result.state());
        assertEquals(3, result.stateEpoch());
        assertEquals(new LastMirror(200L, 20), result.lastMirror());
        assertEquals(Optional.empty(), result.errorMessage());
        assertEquals((short) 0, result.retryAttempt());
        assertEquals(MirrorPartitionState.UNKNOWN, result.previousState());
    }
}
