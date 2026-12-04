import { ReplicaState } from './types.ts';

const S = ReplicaState;

/**
 * Legal replica transitions.
 *   PROVISIONING -> PASSIVE_STANDBY -> PROMOTING -> ACTIVE -> DRAINING | FENCED_DEAD
 *   ACTIVE -> PAUSING -> PAUSED -> (torn down)          (pause)
 *   RESUMING -> ACTIVE                                  (resume: a fresh replica on the target)
 * A replica can be fenced from any non-terminal state. DRAINING may fall back to
 * ACTIVE only if the handoff is aborted before any fence was issued; PAUSING falls
 * back to ACTIVE when the dump/upload fails (resumed in place under a new epoch).
 */
export const TRANSITIONS: Readonly<Record<ReplicaState, readonly ReplicaState[]>> = {
  [S.PROVISIONING]: [S.PASSIVE_STANDBY, S.FENCED_DEAD],
  [S.PASSIVE_STANDBY]: [S.PROMOTING, S.FENCED_DEAD],
  [S.PROMOTING]: [S.ACTIVE, S.PASSIVE_STANDBY, S.FENCED_DEAD],
  [S.ACTIVE]: [S.DRAINING, S.PAUSING, S.FENCED_DEAD],
  [S.DRAINING]: [S.ACTIVE, S.FENCED_DEAD],
  [S.PAUSING]: [S.PAUSED, S.ACTIVE, S.FENCED_DEAD],
  [S.PAUSED]: [S.FENCED_DEAD],
  [S.RESUMING]: [S.ACTIVE, S.FENCED_DEAD],
  [S.FENCED_DEAD]: [],
};

export function canTransition(from: ReplicaState, to: ReplicaState): boolean {
  return from === to || TRANSITIONS[from].includes(to);
}

export class IllegalTransitionError extends Error {
  readonly from: ReplicaState;
  readonly to: ReplicaState;
  readonly context: string;

  constructor(from: ReplicaState, to: ReplicaState, context: string) {
    super(`illegal replica transition ${from} -> ${to} (${context})`);
    this.from = from;
    this.to = to;
    this.context = context;
  }
}

export function assertTransition(from: ReplicaState, to: ReplicaState, context = ''): void {
  if (!canTransition(from, to)) throw new IllegalTransitionError(from, to, context);
}

/** States in which a replica counts toward the redundancy target N. */
export function isLive(state: ReplicaState): boolean {
  return state !== S.FENCED_DEAD && state !== S.DRAINING && state !== S.PAUSED;
}

/** States in which a replica owns (or is about to own) the workload's execution. */
export function isHolderState(state: ReplicaState): boolean {
  return state === S.ACTIVE || state === S.DRAINING || state === S.PROMOTING || state === S.PAUSING || state === S.RESUMING;
}
