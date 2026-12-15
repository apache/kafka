# Allow FAILED(previousState: PAUSING) -> STOPPING in MirrorPartitionFSM

## Context

The PR extends the `FAILED -> STOPPING` exit in the mirror partition FSM
(KIP-1279) with `EPOCH_FENCING` as previous state, per reviewer request. The
reviewer additionally suggested adding `PAUSING`, on the same "work subsumed by
the stop task" grounds: STOPPING shuts the fetchers down itself, so nothing of
the interrupted pause is lost by stopping directly. The excluded set remains
principled: ULE_RECOVERY (offset finalization not subsumed), LOG_ALIGNMENT
(exits straight to STOPPED), and STOPPING/STOPPED (recovery edge returns them
to themselves).

## Changes

### 1. `server-common/src/main/java/org/apache/kafka/server/mirror/MirrorPartitionFSM.java`

- In `isValidTransition`, the FAILED branch's `case STOPPING` gains
  `|| previousState == MirrorPartitionState.PAUSING`.
- Extend the comment above it to note that the fetcher shutdown of PAUSING is
  subsumed by the stop task.
- Update the class javadoc FAILED-exit line to
  `FAILED ---> STOPPING        (previous state MIRRORING, PAUSED, PAUSING or EPOCH_FENCING)`.

### 2. `server-common/src/test/java/org/apache/kafka/server/mirror/MirrorPartitionFSMTest.java`

- `testFailedCanTransitionToStopping`: add `PAUSING` to the `EnumSource` names
  (now MIRRORING, PAUSED, PAUSING, EPOCH_FENCING, STOPPING).
- `testFailedCannotTransitionToStoppingFromOtherStates`: remove `PAUSING` from
  the names (now LOG_ALIGNMENT, ULE_RECOVERY, STOPPED).
- `nextStates` provider: add a positive reconciliation case after the
  EPOCH_FENCING one:
  `Arguments.of(PAUSING, FAILED, STOPPED, Optional.of(STOPPING))`
  with a comment that the stop shuts the fetchers down itself.
- `testFailedCannotSkipStopping` keeps PAUSING: the direct jump to STOPPED
  stays invalid.

## Verification

- `./gradlew server-common:test --tests "org.apache.kafka.server.mirror.*"`
  (the derived `testNextStateIsAlwaysAValidStateChange` invariant must hold).
- `./gradlew server-common:spotlessCheck server-common:checkstyleMain server-common:checkstyleTest`
