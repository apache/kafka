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

import static org.apache.kafka.server.mirror.MirrorPartitionState.EPOCH_FENCING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.FAILED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.LOG_ALIGNMENT;
import static org.apache.kafka.server.mirror.MirrorPartitionState.MIRRORING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.PAUSED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.PAUSING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.STOPPED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.STOPPING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.ULE_RECOVERY;
import static org.apache.kafka.server.mirror.MirrorPartitionState.UNKNOWN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MirrorPartitionFSMTest {
    @Test
    void testNullArgumentsAreInvalid() {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, null, MIRRORING));
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, MIRRORING, null));
        assertFalse(MirrorPartitionFSM.isValidTransition(null, FAILED, MIRRORING));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("validTransitions")
    void testValidTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        assertTrue(MirrorPartitionFSM.isValidTransition(UNKNOWN, source, target));
    }

    // Transitions between states other than FAILED, which are tested separately along with self-transitions
    static Stream<Arguments> validTransitions() {
        return Stream.of(
                Arguments.of(UNKNOWN, LOG_ALIGNMENT),
                Arguments.of(STOPPED, LOG_ALIGNMENT),
                Arguments.of(MIRRORING, EPOCH_FENCING),
                Arguments.of(MIRRORING, ULE_RECOVERY),
                Arguments.of(MIRRORING, PAUSING),
                Arguments.of(LOG_ALIGNMENT, MIRRORING),
                Arguments.of(EPOCH_FENCING, MIRRORING),
                Arguments.of(PAUSED, MIRRORING),
                Arguments.of(ULE_RECOVERY, MIRRORING),
                Arguments.of(PAUSING, PAUSED),
                Arguments.of(MIRRORING, STOPPING),
                Arguments.of(PAUSED, STOPPING),
                Arguments.of(STOPPING, STOPPED),
                Arguments.of(LOG_ALIGNMENT, STOPPED)
        );
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("invalidTransitions")
    void testInvalidTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, source, target));
    }

    static Stream<Arguments> invalidTransitions() {
        Set<List<MirrorPartitionState>> valid = validTransitions()
                .map(args -> List.of((MirrorPartitionState) args.get()[0], (MirrorPartitionState) args.get()[1]))
                .collect(Collectors.toSet());
        return Arrays.stream(MirrorPartitionState.values())
                .filter(source -> source != FAILED)
                .flatMap(source -> Arrays.stream(MirrorPartitionState.values())
                        .filter(target -> target != FAILED && target != source)
                        .filter(target -> !valid.contains(List.of(source, target)))
                        .map(target -> Arguments.of(source, target)));
    }

    @ParameterizedTest
    @EnumSource(MirrorPartitionState.class)
    void testSelfTransitionsAreValid(MirrorPartitionState state) {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertTrue(MirrorPartitionFSM.isValidTransition(previousState, state, state));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "UNKNOWN", mode = EnumSource.Mode.EXCLUDE)
    void testTransitionsToUnknownAreInvalid(MirrorPartitionState state) {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertFalse(MirrorPartitionFSM.isValidTransition(previousState, state, UNKNOWN));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "UNKNOWN", mode = EnumSource.Mode.EXCLUDE)
    void testKnownStatesCanTransitionToFailed(MirrorPartitionState state) {
        assertTrue(MirrorPartitionFSM.isValidTransition(UNKNOWN, state, FAILED));
    }


    @ParameterizedTest(name = "{0}/{1} for {2} -> {3}")
    @MethodSource("nextStates")
    void testNextState(MirrorPartitionState previousState,
                       MirrorPartitionState currentState,
                       MirrorPartitionState desiredState,
                       Optional<MirrorPartitionState> expected) {
        assertEquals(expected, MirrorPartitionFSM.nextState(previousState, currentState, desiredState));
    }

    static Stream<Arguments> nextStates() {
        return Stream.of(
                // STOP
                // Stop while mirroring: the cleanup sequence must run before the steady state
                Arguments.of(UNKNOWN, MIRRORING, STOPPED, Optional.of(STOPPING)),
                // Stop while paused: fetchers are already down, but the configured-state cleanup still applies
                Arguments.of(UNKNOWN, PAUSED, STOPPED, Optional.of(STOPPING)),
                // Stop during alignment: nothing was mirrored, so there is nothing to clean up
                Arguments.of(UNKNOWN, LOG_ALIGNMENT, STOPPED, Optional.of(STOPPED)),
                // Stop request arrives while a mirroring partition is failing: resume the work, then stop it
                // (stop is preferred over recovery, which could fail again)
                Arguments.of(MIRRORING, FAILED, STOPPED, Optional.of(STOPPING)),
                // Same as above, failed from PAUSED: still has cleanup to run
                Arguments.of(PAUSED, FAILED, STOPPED, Optional.of(STOPPING)),
                // Failed during alignment: abandon the alignment directly, nothing to clean up
                Arguments.of(LOG_ALIGNMENT, FAILED, STOPPED, Optional.of(STOPPED)),
                // Failed while stopping: recovery resumes the interrupted stop, so the cleanup completes
                Arguments.of(STOPPING, FAILED, STOPPED, Optional.of(STOPPING)),
                // Failed during epoch fencing: the stop fences the epoch itself, so recovery is not needed
                Arguments.of(EPOCH_FENCING, FAILED, STOPPED, Optional.of(STOPPING)),
                // Failed during pausing: the stop shuts the fetchers down itself, so recovery is not needed
                Arguments.of(PAUSING, FAILED, STOPPED, Optional.of(STOPPING)),
                // Failed with no previous state recorded: nowhere to go, park until manual recovery
                Arguments.of(UNKNOWN, FAILED, STOPPED, Optional.empty()),
                // Stop during epoch fencing: park until the fencing recovery reaches MIRRORING
                Arguments.of(UNKNOWN, EPOCH_FENCING, STOPPED, Optional.empty()),
                // Stop during ULE recovery: park until recovery reaches MIRRORING
                Arguments.of(UNKNOWN, ULE_RECOVERY, STOPPED, Optional.empty()),
                // Stop during pausing: park until the partition reaches PAUSED
                Arguments.of(UNKNOWN, PAUSING, STOPPED, Optional.empty()),
                // Stop already in progress, driven by its own side effects, reconciliation stays out of it
                Arguments.of(UNKNOWN, STOPPING, STOPPED, Optional.empty()),
                // Already stopped
                Arguments.of(UNKNOWN, STOPPED, STOPPED, Optional.empty()),
                // Never started and not associated with a mirror topic: no direct transition to STOPPED exists
                Arguments.of(UNKNOWN, UNKNOWN, STOPPED, Optional.empty()),
                // Failed during ULE recovery: cannot stop from ULE recovery, park until MIRRORING
                Arguments.of(ULE_RECOVERY, FAILED, STOPPED, Optional.empty()),
                // PAUSE
                // Pause while mirroring: stop the fetchers through PAUSING
                Arguments.of(UNKNOWN, MIRRORING, PAUSED, Optional.of(PAUSING)),
                // Pause in progress: park until the partition reaches PAUSED
                Arguments.of(UNKNOWN, PAUSING, PAUSED, Optional.empty()),
                // Already paused, so there is nothing to do
                Arguments.of(UNKNOWN, PAUSED, PAUSED, Optional.empty()),
                // Pause during epoch fencing: park until the recovery reaches MIRRORING
                Arguments.of(UNKNOWN, EPOCH_FENCING, PAUSED, Optional.empty()),
                // Pause on a stopped topic: needs a start first, which a pause request does not trigger
                Arguments.of(UNKNOWN, STOPPED, PAUSED, Optional.empty()),
                // Pause request while a mirroring partition is failing: park until recovery returns to MIRRORING
                Arguments.of(MIRRORING, FAILED, PAUSED, Optional.empty()),
                // MIRROR (START or RESUME)
                // Resume a paused mirror: alignment already completed, so go straight to MIRRORING
                Arguments.of(UNKNOWN, PAUSED, MIRRORING, Optional.of(MIRRORING)),
                // Restart a stopped mirror: the log must be realigned with the source first
                Arguments.of(UNKNOWN, STOPPED, MIRRORING, Optional.of(LOG_ALIGNMENT)),
                // First start of a never-aligned partition
                Arguments.of(UNKNOWN, UNKNOWN, MIRRORING, Optional.of(LOG_ALIGNMENT)),
                // Already mirroring
                Arguments.of(UNKNOWN, MIRRORING, MIRRORING, Optional.empty()),
                // Alignment in progress: it completes on its own, without a new transition
                Arguments.of(UNKNOWN, LOG_ALIGNMENT, MIRRORING, Optional.empty()),
                // Resume during pausing: park until the partition reaches PAUSED
                Arguments.of(UNKNOWN, PAUSING, MIRRORING, Optional.empty()),
                // Resume request while a paused partition is failing: park until the recovery to PAUSED
                Arguments.of(PAUSED, FAILED, MIRRORING, Optional.empty()),
                // Resume request while a mirroring partition keeps failing (e.g. fetch errors): parking is
                // what keeps the automatic retry alive, until recovery succeeds and the fetchers restart
                Arguments.of(MIRRORING, FAILED, MIRRORING, Optional.empty()),
                // Resume during epoch fencing: park until the recovery reaches MIRRORING
                Arguments.of(UNKNOWN, EPOCH_FENCING, MIRRORING, Optional.empty()),
                // Resume requested while a stop is in progress: park until the partition reaches STOPPED
                // (the stop is not interrupted by a start request)
                Arguments.of(UNKNOWN, STOPPING, MIRRORING, Optional.empty()),
                // Topic no longer associated with a mirror
                // Steady states and the initial state have no next step towards dissociation
                Arguments.of(UNKNOWN, STOPPED, UNKNOWN, Optional.empty()),
                Arguments.of(UNKNOWN, PAUSED, UNKNOWN, Optional.empty()),
                Arguments.of(UNKNOWN, UNKNOWN, UNKNOWN, Optional.empty())
        );
    }

    @Test
    void testNextStateIsAlwaysAValidStateChange() {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            for (MirrorPartitionState currentState : MirrorPartitionState.values()) {
                for (MirrorPartitionState desiredState : MirrorPartitionState.values()) {
                    MirrorPartitionFSM.nextState(previousState, currentState, desiredState).ifPresent(target -> {
                        String transition = previousState + "/" + currentState + " -> " + target + " for " + desiredState;
                        // The returned transition is always valid and never a self-transition
                        assertNotEquals(currentState, target, "Self-transition " + transition);
                        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, currentState, target),
                                "Invalid transition " + transition);
                    });
                }
            }
        }
    }

    @Test
    void testUnknownCannotTransitionToFailed() {
        // There would be no previous state to recover to
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertFalse(MirrorPartitionFSM.isValidTransition(previousState, UNKNOWN, FAILED));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"UNKNOWN", "FAILED"}, mode = EnumSource.Mode.EXCLUDE)
    void testFailedCanRecoverToPreviousState(MirrorPartitionState previousState) {
        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, FAILED, previousState));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "FAILED", mode = EnumSource.Mode.EXCLUDE)
    void testFailedWithUnknownPreviousStateCannotLeave(MirrorPartitionState target) {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, FAILED, target));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class,
            names = {"MIRRORING", "PAUSED", "PAUSING", "EPOCH_FENCING", "STOPPING"})
    void testFailedCanTransitionToStopping(MirrorPartitionState previousState) {
        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPING));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"LOG_ALIGNMENT", "ULE_RECOVERY", "STOPPED"})
    void testFailedCannotTransitionToStoppingFromOtherStates(MirrorPartitionState previousState) {
        assertFalse(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPING));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class,
            names = {"MIRRORING", "PAUSED", "EPOCH_FENCING", "ULE_RECOVERY", "PAUSING"})
    void testFailedCannotSkipStopping(MirrorPartitionState previousState) {
        assertFalse(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPED));
    }

    @Test
    void testFailedDuringLogAlignmentCanTransitionToStopped() {
        assertTrue(MirrorPartitionFSM.isValidTransition(LOG_ALIGNMENT, FAILED, STOPPED));
    }
}
