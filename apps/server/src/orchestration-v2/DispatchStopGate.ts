import type { CommandId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type * as Ref from "effect/Ref";

/**
 * A stop read again right before the listed commands commit, so no wait between the caller's own
 * check and the commit can start work after a stop. Only these commands are refused: preparation of
 * work that is already accepted runs under other ids. A refusal records no receipt, so the same id
 * can be sent again once the stop ends.
 */
export interface DispatchStopGateValue {
  readonly commandIds: ReadonlyArray<CommandId>;
  /** The stop's reason, or null when nothing stops these commands. */
  readonly check: Effect.Effect<string | null>;
  readonly refused: Ref.Ref<string | null>;
}

export const DispatchStopGate = Context.Reference<DispatchStopGateValue | undefined>(
  "t3/orchestration-v2/DispatchStopGate",
  { defaultValue: () => undefined },
);
