import * as NodeOS from "node:os";
import * as Config from "effect/Config";
import * as Schema from "effect/Schema";
import {
  isDeliveredProviderTurn,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2TurnItem,
  type RunAttemptId,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";

// Same limit as the writer of these files (its `validate` command rejects longer ones).
const MAX_LINES = 40;
const MAX_CHARS = 6_000;

export type ThreadBackboneReason =
  | "session_started"
  | "session_resumed"
  | "provider_switched"
  | "session_replaced"
  | "auto_compaction"
  | "background_compaction"
  | "empty_compaction"
  | "handoff_compaction"
  | "compaction";

/** Why the coming turn may have lost the thread's subject; undefined when it has not. */
export function threadBackboneReason(input: {
  readonly attemptId: RunAttemptId;
  readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly sessionWasLive: boolean;
  readonly compactions: ReadonlyArray<OrchestrationV2TurnItem>;
}): ThreadBackboneReason | undefined {
  let previous: OrchestrationV2ProviderTurn | undefined;
  let previousStartedAt = -Infinity;
  for (const turn of input.providerTurns) {
    if (turn.runAttemptId === input.attemptId || !isDeliveredProviderTurn(turn)) continue;
    const startedAt = turn.startedAt === null ? 0 : DateTime.toEpochMillis(turn.startedAt);
    if (startedAt >= previousStartedAt) {
      previous = turn;
      previousStartedAt = startedAt;
    }
  }
  if (previous === undefined) return "session_started";
  const attempt = input.attempts.find((candidate) => candidate.id === previous.runAttemptId);
  if (attempt !== undefined && attempt.providerThreadId !== input.providerThread.id) {
    return "provider_switched";
  }
  const nativeId = input.providerThread.nativeThreadRef?.nativeId;
  if (
    attempt?.nativeThreadId !== undefined &&
    nativeId != null &&
    attempt.nativeThreadId !== nativeId
  ) {
    return "session_replaced";
  }
  if (!input.sessionWasLive) return "session_resumed";
  const compacted = input.compactions.some(
    (item) =>
      item.type === "compaction" &&
      item.status === "completed" &&
      DateTime.toEpochMillis(item.completedAt ?? item.updatedAt) > previousStartedAt,
  );
  return compacted ? "compaction" : undefined;
}

/** The thread's backbone note as turn context, or "" when the thread has none. */
export const readThreadBackbone = Effect.fn("threadBackbone.read")(function* (input: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
  readonly homeDir: string;
  readonly threadId: ThreadId;
}) {
  const directory = input.path.join(input.homeDir, ".local", "state", "t3", "backbones");
  const file = input.path.join(directory, `${input.threadId.replace(/[:/]/g, "_")}.md`);
  // A missing or unreadable note must never stop a turn.
  const content = yield* input.fileSystem
    .readFileString(file)
    .pipe(
      Effect.catch((error) =>
        error.reason._tag === "NotFound"
          ? Effect.succeed("")
          : Effect.logWarning("Failed to read the thread backbone", { file, error }).pipe(
              Effect.as(""),
            ),
      ),
    );
  const body = content
    .trim()
    .split("\n")
    .slice(0, MAX_LINES)
    .join("\n")
    .slice(0, MAX_CHARS)
    .toWellFormed();
  if (body === "") return "";
  return [
    `Thread backbone (added by T3 Code from ${file}). It records this thread's subject, agreed definitions and remaining work. Check your next step against it; newer instructions from the user take precedence.`,
    "<thread_backbone>",
    body,
    "</thread_backbone>",
  ].join("\n");
});

const encodeAudit = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

export const auditBackbone = Effect.fn("threadBackbone.audit")(function* (input: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
  readonly threadId: ThreadId;
  readonly runId: string;
  readonly reason: ThreadBackboneReason;
  readonly chars: number;
  readonly skippedReason: string | null;
}) {
  const { fileSystem, path, threadId, runId, reason, chars, skippedReason } = input;
  const log =
    (yield* Config.String("T3_BACKBONE_INJECT_LOG").pipe(Config.withDefault(""))) ||
    path.join(NodeOS.homedir(), ".local", "state", "t3", "backbone_inject.jsonl");
  const line = yield* encodeAudit({
    ts: DateTime.formatIso(yield* DateTime.now),
    threadId,
    runId,
    reason,
    attached: skippedReason === null,
    chars,
    skippedReason,
  });
  yield* fileSystem.makeDirectory(path.dirname(log), { recursive: true });
  yield* fileSystem.writeFileString(log, line + "\n", { flag: "a" });
}, Effect.ignoreCause());

// Native auto-compaction can resume without another call to the turn-start service.
export const restoreActiveBackbone = Effect.fn("threadBackbone.restoreActive")(function* <E>(
  input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly threadId: ThreadId;
    readonly runId: string;
  },
  deliver: (text: string) => Effect.Effect<unknown, E>,
) {
  const text = yield* readThreadBackbone({ ...input, homeDir: NodeOS.homedir() });
  const skippedReason = !text
    ? "missing_empty_or_unreadable"
    : (yield* Effect.result(deliver(text)))._tag === "Failure"
      ? "provider_rejected"
      : null;
  yield* auditBackbone({
    ...input,
    reason: "auto_compaction",
    chars: skippedReason === null ? text.length : 0,
    skippedReason,
  });
}, Effect.ignoreCause());
