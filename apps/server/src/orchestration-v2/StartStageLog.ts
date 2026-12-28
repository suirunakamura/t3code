// oxlint-disable-next-line effecttsgo/node-builtin-import -- One id per server boot, outside any Effect.
import * as NodeCrypto from "node:crypto";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Append to an optional host file without adding a platform service dependency.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Resolve optional host paths without a platform service dependency.
import * as NodePath from "node:path";

const serverBootId = NodeCrypto.randomUUID();
const SLOW_START_MS = 2_000;
const MAX_LOG_BYTES = 5 * 1024 * 1024;

/**
 * Milliseconds since the start effect began, per stage, for one provider turn start.
 * Trace spans rotate within minutes, so slow starts are also appended to
 * `turn_start_stages.jsonl` in the host state directory when that directory exists.
 */
export const makeStartStages = (nowMs: () => number) => {
  const startedAt = nowMs();
  const stages: Record<string, number> = {};
  return {
    startedAt,
    stages,
    /** Called with the first output time, or with none when the run ends without output. */
    firstOutput: undefined as ((at?: number) => void) | undefined,
    /**
     * The first time a stage is reached wins, except that a CLI relaunched before it
     * reported init replaces `cliSpawned`, so the pair describes one process.
     */
    mark: (stage: string) => {
      if (stage === "cliSpawned" && stages.cliInit === undefined) delete stages[stage];
      stages[stage] ??= nowMs() - startedAt;
    },
  };
};

export type StartStages = ReturnType<typeof makeStartStages>;

// Writes run one at a time so two slow starts cannot rotate the file over each other.
let pendingWrite: Promise<void> = Promise.resolve();

export const writeStartStages = (
  record: StartStages,
  entry: Readonly<Record<string, unknown>>,
  endedAt: number,
  environment: Readonly<Record<string, string | undefined>> = process.env,
  /** First output, run end or observation deadline; a slow first reply is logged too. */
  observedAt: number = endedAt,
) => {
  pendingWrite = pendingWrite
    .then(() => append(record, entry, endedAt, environment, observedAt))
    .catch(() => undefined);
  return pendingWrite;
};

const append = async (
  record: StartStages,
  entry: Readonly<Record<string, unknown>>,
  endedAt: number,
  environment: Readonly<Record<string, string | undefined>>,
  observedAt: number,
) => {
  const totalMs = endedAt - record.startedAt;
  if (Math.max(totalMs, observedAt - record.startedAt) < SLOW_START_MS) return;
  const stateDir =
    environment.MACCTL_STATE_DIR?.trim() ||
    NodePath.join(NodeOS.homedir(), ".t3", "ops-state", "macctl");
  const path = NodePath.join(stateDir, "turn_start_stages.jsonl");
  try {
    // Never create the state directory: hosts without it keep no file.
    await NodeFSP.access(stateDir);
    const size = await NodeFSP.stat(path).then(
      (stats) => stats.size,
      () => 0,
    );
    if (size > MAX_LOG_BYTES) await NodeFSP.rename(path, `${path}.1`);
    await NodeFSP.appendFile(
      path,
      `${JSON.stringify({
        at: new Date(record.startedAt).toISOString(),
        ...entry,
        serverBootId,
        totalMs,
        stagesMs: record.stages,
      })}\n`,
    );
  } catch {
    // Observability only; never fail a turn start over it.
  }
};
