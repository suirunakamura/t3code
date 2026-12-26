// oxlint-disable effecttsgo/node-builtin-import -- the policy lives outside the server's data folder.
/**
 * The operator's stop policy, read before the server starts work on its own. Matches
 * `check_stop_policy(strict=True)` in `ops/mac-observe/admission.py`.
 */
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

const stopPolicyPath = () =>
  NodePath.join(
    process.env.MACCTL_STATE_DIR || NodePath.join(NodeOS.homedir(), ".t3/ops-state/macctl"),
    "stop_policy.json",
  );

const corrupt = (path: string, detail: string) =>
  `STOP_POLICY_CORRUPT: ${path}: ${detail}. Restore a valid stop_policy.json, then retry.`;

const expiresAtMillis = (value: unknown): number => {
  if (typeof value === "number") return value * 1000;
  // A time without a zone is ambiguous, so it counts as malformed.
  return typeof value === "string" && /(?:Z|[+-]\d{2}:?\d{2})$/.test(value)
    ? Date.parse(value)
    : Number.NaN;
};

export function stopPolicyReason(
  contents: string,
  path: string,
  target: string,
  nowMillis: number,
): string | null {
  let entries: unknown;
  try {
    const document: unknown = JSON.parse(contents);
    entries = Array.isArray(document) ? document : (document as { policies?: unknown }).policies;
  } catch (error) {
    return corrupt(path, String(error));
  }
  if (!Array.isArray(entries)) return corrupt(path, "policies is not a list");
  let malformed: string | null = null;
  for (const [index, entry] of entries.entries()) {
    const {
      kind,
      expires_at,
      target: entryTarget,
      reason,
    } = (entry ?? {}) as Record<string, unknown>;
    const expires = expiresAtMillis(expires_at);
    if (typeof kind !== "string" || !Number.isFinite(expires)) {
      malformed ??= corrupt(path, `policies[${index}] needs a kind and an expires_at with a zone`);
      continue;
    }
    if (expires <= nowMillis) continue;
    if (kind === "global_pause" || (kind === "agent" && entryTarget === target)) {
      return `STOP_POLICY: ${kind}:${String(entryTarget ?? "*")} (${String(reason || "no reason given")}, expires ${String(expires_at)})`;
    }
  }
  return malformed;
}

/** Why `target` must not start now, or null when it may. */
export const stopPolicyBlock = Effect.fn("StopPolicy.block")(function* (target: string) {
  const now = yield* Clock.currentTimeMillis;
  return yield* Effect.promise(async () => {
    const path = stopPolicyPath();
    try {
      return stopPolicyReason(await NodeFSP.readFile(path, "utf8"), path, target, now);
    } catch (error) {
      return (error as NodeJS.ErrnoException).code === "ENOENT"
        ? null
        : corrupt(path, String(error));
    }
  });
});
