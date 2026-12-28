// oxlint-disable-next-line effecttsgo/node-builtin-import -- Read optional host files without adding a platform service dependency to the outbox.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Resolve optional host paths without a platform service dependency.
import * as NodePath from "node:path";

/**
 * Host-provided start order. macctl's `priority.json` ranks goals by goal-ledger id;
 * turn starts of the two highest ranked open goals are claimed before other starts.
 */
export interface StartPriority {
  /** Ranked goal ids in effect. */
  readonly targets: ReadonlyArray<string>;
  /** The threads those goals are worked in. */
  readonly threadIds: ReadonlyArray<string>;
}

export const NO_START_PRIORITY: StartPriority = {
  targets: [],
  threadIds: [],
};

const TOP_GOALS = 2;
// Work on the server itself is ranked in the same file but is not a goal thread.
const EXCLUDED_KEYS = new Set(["T3code"]);
const APPLIED_WRITE_INTERVAL_MS = 15_000;

const readText = async (path: string) => {
  try {
    return await NodeFSP.readFile(path, "utf8");
  } catch {
    return "";
  }
};

const jsonLines = (text: string): ReadonlyArray<Record<string, unknown>> =>
  text.split("\n").flatMap((line) => {
    try {
      const value: unknown = JSON.parse(line);
      return typeof value === "object" && value !== null ? [value as Record<string, unknown>] : [];
    } catch {
      return [];
    }
  });

const goalLedgerPath = (environment: Readonly<Record<string, string | undefined>>) =>
  environment.T3_OUTBOX_GOAL_LEDGER_PATH?.trim() ||
  NodePath.join(NodeOS.homedir(), ".local", "state", "4systems", "goal_ledger.jsonl");

// Only open carries a thread id. Replay by goal id before selecting the newest
// active entry per thread, so achieving one goal can reveal an older open one.
export const makePrincipalGoalReader = (environment: Readonly<Record<string, string | undefined>>) => {
  const path = goalLedgerPath(environment);
  let cached: { mtimeMs: number; size: number; goals: ReadonlyMap<string, string> } | undefined;
  return async (): Promise<ReadonlyMap<string, string>> => {
    try {
      const { mtimeMs, size } = await NodeFSP.stat(path);
      if (cached?.mtimeMs === mtimeMs && cached.size === size) return cached.goals;
      const active = new Map<string, { thread: string; text: string }>();
      for (const { event, id, thread, goal } of jsonLines(await NodeFSP.readFile(path, "utf8"))) {
        if (typeof id !== "string" || !id) continue;
        if (event === "achieve") {
          active.delete(id);
          continue;
        }
        if (typeof goal !== "string" || !goal.trim()) continue;
        const owner = event === "open" ? thread : event === "revise" ? active.get(id)?.thread : null;
        if (typeof owner !== "string" || !owner) continue;
        active.delete(id);
        active.set(id, { thread: owner, text: goal.trim() });
      }
      const goals = new Map<string, string>();
      for (const { thread, text } of active.values()) goals.set(thread, text);
      cached = { mtimeMs, size, goals };
      return goals;
    } catch {
      cached = undefined;
      return new Map();
    }
  };
};

const parseRanks = (text: string): ReadonlyArray<string> => {
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value !== "object" || value === null || Array.isArray(value)) return [];
    return Object.entries(value)
      .filter(
        (entry): entry is [string, number] =>
          !EXCLUDED_KEYS.has(entry[0]) && typeof entry[1] === "number",
      )
      .sort((a, b) => a[1] - b[1])
      .map(([key]) => key);
  } catch {
    return [];
  }
};

export const makeStartPriority = (environment: Readonly<Record<string, string | undefined>>) => {
  const stateDir =
    environment.MACCTL_STATE_DIR?.trim() ||
    NodePath.join(NodeOS.homedir(), ".t3", "ops-state", "macctl");
  const priorityPath =
    environment.T3_OUTBOX_PRIORITY_PATH?.trim() || NodePath.join(stateDir, "priority.json");
  const ledgerPath = goalLedgerPath(environment);
  const appliedPath = NodePath.join(stateDir, "priority_applied", "t3-start.json");
  const waitsPath = NodePath.join(stateDir, "admission_waits.jsonl");
  const disabled = priorityPath === "0";
  let appliedAt = 0;

  const read = async (nowMs: number): Promise<StartPriority> => {
    if (disabled) return NO_START_PRIORITY;
    const ranked = parseRanks(await readText(priorityPath));
    if (ranked.length === 0) return NO_START_PRIORITY;
    const threads = new Map<string, string>();
    const achieved = new Set<string>();
    for (const event of jsonLines(await readText(ledgerPath))) {
      if (typeof event.id !== "string") continue;
      if (event.event === "achieve") achieved.add(event.id);
      else if (typeof event.thread === "string") threads.set(event.id, event.thread);
    }
    const targets = ranked.filter((id) => threads.has(id) && !achieved.has(id)).slice(0, TOP_GOALS);
    return { targets, threadIds: targets.map((id) => threads.get(id)!) };
  };

  /** Call only when a claim is actually ordered by these targets. */
  const markApplied = async (nowMs: number, targets: ReadonlyArray<string>) => {
    // Readers treat a missing or old marker as "the server is not applying the order".
    if (nowMs - appliedAt >= APPLIED_WRITE_INTERVAL_MS) {
      try {
        await NodeFSP.mkdir(NodePath.dirname(appliedPath), { recursive: true });
        await NodeFSP.writeFile(
          `${appliedPath}.tmp`,
          JSON.stringify({ at: new Date(nowMs).toISOString(), targets }),
        );
        await NodeFSP.rename(`${appliedPath}.tmp`, appliedPath);
        appliedAt = nowMs;
      } catch {
        // The marker is observability only; ordering still applies.
      }
    }
  };

  const recordWait = async (entry: Readonly<Record<string, unknown>>) => {
    if (disabled) return;
    try {
      await NodeFSP.appendFile(waitsPath, `${JSON.stringify(entry)}\n`);
    } catch {
      // Observability only; never fail a claim over it.
    }
  };

  return { read, markApplied, recordWait };
};
