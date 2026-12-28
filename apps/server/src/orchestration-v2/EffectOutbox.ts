// oxlint-disable-next-line effecttsgo/node-builtin-import -- Read the optional host policy without adding a platform service dependency to the outbox.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Resolve the optional host policy path without a platform service dependency.
import * as NodePath from "node:path";
import {
  CheckpointId,
  CheckpointScopeId,
  CommandId,
  MessageId,
  ModelSelection,
  NodeId,
  NonNegativeInt,
  OrchestrationV2ProviderThread,
  ProviderSessionId,
  RunAttemptId,
  ProviderApprovalDecision,
  ProviderUserInputAnswers,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Metric from "effect/Metric";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { forkParked } from "../serverActivation.ts";

import { delegatedRunCap, outboxAdmissionConfig } from "./TurnAdmissionController.ts";
import { makeStartPriority, NO_START_PRIORITY } from "./StartPriority.ts";

export const OrchestrationEffectRequestV2 = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("provider-runtime.continue"),
    sourceRunId: RunId,
    processLossCount: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
    /** Set when the provider process exited under a live server; absent means a server restart. */
    cause: Schema.optional(Schema.Literal("provider_exit")),
  }),
  Schema.Struct({
    type: Schema.Literal("provider-session.detach"),
    providerSessionId: ProviderSessionId,
    detail: Schema.optional(Schema.String),
    revokeMcpCredential: Schema.optional(Schema.Boolean),
    handoffProviderThread: Schema.optional(Schema.toCodecJson(OrchestrationV2ProviderThread)),
    handoffRunId: Schema.optional(RunId),
  }),
  Schema.Struct({
    type: Schema.Literal("provider-session.apply-model-selection"),
    providerSessionId: ProviderSessionId,
    providerThreadId: ProviderThreadId,
    modelSelection: ModelSelection,
  }),
  Schema.Struct({
    type: Schema.Literal("provider-session.apply-thread-title"),
    title: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal("provider-turn.start"),
    runId: RunId,
  }),
  Schema.Struct({
    type: Schema.Literal("provider-turn.interrupt"),
    providerSessionId: ProviderSessionId,
    providerThreadId: ProviderThreadId,
    providerTurnId: ProviderTurnId,
    subagent: Schema.optional(Schema.Struct({ id: NodeId, nativeTaskId: Schema.String })),
  }),
  Schema.Struct({
    type: Schema.Literal("provider-turn.steer"),
    providerSessionId: ProviderSessionId,
    providerThreadId: ProviderThreadId,
    providerTurnId: ProviderTurnId,
    messageId: MessageId,
    modelSelection: Schema.optional(ModelSelection),
    steerFollowUpAfterRunOrdinal: Schema.optional(NonNegativeInt),
  }),
  Schema.Struct({
    type: Schema.Literal("provider-turn.restart"),
    providerSessionId: ProviderSessionId,
    providerThreadId: ProviderThreadId,
    providerTurnId: ProviderTurnId,
    interruptedAttemptId: RunAttemptId,
    runId: RunId,
    sessionTransition: Schema.optional(
      Schema.Union([
        Schema.Struct({
          type: Schema.Literal("replace"),
          replacementProviderSessionId: ProviderSessionId,
        }),
        Schema.Struct({ type: Schema.Literal("detach") }),
      ]),
    ),
  }),
  Schema.Struct({
    type: Schema.Literal("runtime-request.respond"),
    providerSessionId: ProviderSessionId,
    requestId: RuntimeRequestId,
    decision: Schema.optional(ProviderApprovalDecision),
    feedback: Schema.optional(Schema.String),
    answers: Schema.optional(ProviderUserInputAnswers),
  }),
  Schema.Struct({
    type: Schema.Literal("provider-thread.rollback"),
    restoreFiles: Schema.optional(Schema.Boolean),
    providerThreadId: ProviderThreadId,
    checkpointId: CheckpointId,
    scopeId: CheckpointScopeId,
  }),
  Schema.Struct({
    type: Schema.Literal("checkpoint.capture"),
    runId: RunId,
    scopeId: CheckpointScopeId,
  }),
  Schema.Struct({
    type: Schema.Literal("scheduled-tasks.cleanup"),
  }),
  Schema.Struct({
    type: Schema.Literal("terminal.cleanup"),
  }),
  Schema.Struct({
    type: Schema.Literal("preview.cleanup"),
  }),
  Schema.Struct({
    type: Schema.Literal("attachment.cleanup"),
    attachmentIds: Schema.Array(Schema.String),
    skipReferenced: Schema.optional(Schema.Boolean),
  }),
  Schema.Struct({
    type: Schema.Literal("thread-content.purge"),
  }),
  Schema.Struct({
    type: Schema.Literal("thread-title.generate"),
    kind: Schema.Union([
      Schema.Struct({ type: Schema.Literal("initial"), messageId: MessageId }),
      Schema.Struct({ type: Schema.Literal("regenerate") }),
    ]),
  }),
  Schema.Struct({
    type: Schema.Literal("delegated-tasks.stop"),
    stopActor: Schema.optionalKey(Schema.String),
    reason: Schema.optional(Schema.String),
  }),
]);
export type OrchestrationEffectRequestV2 = typeof OrchestrationEffectRequestV2.Type;

export const REPLAY_SAFE_EFFECT_TYPES_AFTER_PROCESS_LOSS = [
  "provider-runtime.continue",
  "provider-session.detach",
  "provider-thread.rollback",
  "checkpoint.capture",
  "scheduled-tasks.cleanup",
  "terminal.cleanup",
  "preview.cleanup",
  "attachment.cleanup",
  "thread-content.purge",
  "thread-title.generate",
  "delegated-tasks.stop",
] as const satisfies ReadonlyArray<OrchestrationEffectRequestV2["type"]>;

export const PROCESS_BOUND_EFFECT_TYPES = [
  "provider-session.apply-model-selection",
  "provider-session.apply-thread-title",
  "provider-turn.start",
  "provider-turn.interrupt",
  "provider-turn.steer",
  "provider-turn.restart",
  "runtime-request.respond",
] as const satisfies ReadonlyArray<OrchestrationEffectRequestV2["type"]>;

export const PROVIDER_RUNTIME_CANCELLATION = {
  startup: "Cancelled because the server restarted before the provider work completed.",
  shutdown: "Cancelled because the server shut down before the provider work completed.",
} as const;

const PROCESS_LOSS_CANCELLATION =
  "Cancelled because the server process ended before the effect completed.";

export const EFFECT_LANES = ["control", "turns", "titles", "housekeeping"] as const;
export type EffectLane = (typeof EFFECT_LANES)[number];

// Each lane has its own worker pool, so a wedged provider turn cannot starve a Stop or a cleanup.
const EFFECT_LANE_BY_TYPE: Record<OrchestrationEffectRequestV2["type"], EffectLane> = {
  "provider-turn.interrupt": "control",
  "runtime-request.respond": "control",
  "provider-session.detach": "control",
  "provider-session.apply-model-selection": "control",
  "provider-session.apply-thread-title": "control",
  "delegated-tasks.stop": "control",
  "provider-turn.start": "turns",
  "provider-turn.restart": "turns",
  "provider-turn.steer": "turns",
  "provider-runtime.continue": "turns",
  "thread-title.generate": "titles",
  "checkpoint.capture": "housekeeping",
  "provider-thread.rollback": "housekeeping",
  "scheduled-tasks.cleanup": "housekeeping",
  "terminal.cleanup": "housekeeping",
  "preview.cleanup": "housekeeping",
  "attachment.cleanup": "housekeeping",
  "thread-content.purge": "housekeeping",
};

const EFFECT_TYPES_BY_LANE: Record<
  EffectLane,
  ReadonlyArray<OrchestrationEffectRequestV2["type"]>
> = (() => {
  const grouped: Record<EffectLane, Array<OrchestrationEffectRequestV2["type"]>> = {
    control: [],
    turns: [],
    titles: [],
    housekeeping: [],
  };
  for (const [effectType, lane] of Object.entries(EFFECT_LANE_BY_TYPE) as Array<
    [OrchestrationEffectRequestV2["type"], EffectLane]
  >) {
    grouped[lane].push(effectType);
  }
  return grouped;
})();

export const lanesForEffects = (
  effects: ReadonlyArray<{
    readonly request: { readonly type: OrchestrationEffectRequestV2["type"] };
  }>,
): ReadonlyArray<EffectLane> => {
  const seen = new Set<EffectLane>();
  for (const effect of effects) {
    seen.add(EFFECT_LANE_BY_TYPE[effect.request.type]);
  }
  return Array.from(seen);
};

export const OrchestrationEffectStatusV2 = Schema.Literals([
  "pending",
  "running",
  "succeeded",
  "failed",
  "cancelled",
]);
export type OrchestrationEffectStatusV2 = typeof OrchestrationEffectStatusV2.Type;

/** Receipts deduplicate retries, and restart re-enqueues need far less than a week. Retain failed rows to keep deleted-thread worktrees. */
export const SETTLED_EFFECT_RETENTION = Duration.days(7);
const PRUNE_BATCH_SIZE = 500;
const DEFER_LOG_INTERVAL_MS = 60_000;
const PRIORITY_AGING_MS = 10 * 60_000;
// How long after the last observed hold releases stay spaced out.
const PACED_DRAIN_MS = 60_000;
const RECORDED_WAIT_MS = 5_000;
const MAX_TRACKED_WAITS = 1_000;
const admissionDeferObservations = Metric.counter(
  "t3.orchestration.outbox.admission.defer_observations",
  {
    description:
      "Observations of overdue autonomous turn starts held by an admission gate, sampled per reason",
  },
);

type HostAdmissionHold =
  | { readonly reason: "load1"; readonly load1: number; readonly threshold: number }
  | { readonly reason: "memory"; readonly freeMemMb: number; readonly minFreeMemMb: number }
  | { readonly reason: "global_pause"; readonly expiresAt: number };
type AdmissionHold =
  | HostAdmissionHold
  | {
      readonly reason: "concurrency";
      readonly maxConcurrentTurns: number;
      readonly currentAtLeast: number;
    };

const readGlobalPauseExpiry = async (path: string): Promise<number> => {
  try {
    // macctl atomically replaces an array of policies with expiry in Unix seconds.
    const policies: unknown = JSON.parse(await NodeFSP.readFile(path, "utf8"));
    if (!Array.isArray(policies)) return 0;
    let latestExpiry = 0;
    for (const policy of policies as ReadonlyArray<unknown>) {
      if (
        typeof policy === "object" &&
        policy !== null &&
        "kind" in policy &&
        policy.kind === "global_pause" &&
        "expires_at" in policy &&
        typeof policy.expires_at === "number" &&
        Number.isFinite(policy.expires_at)
      ) {
        latestExpiry = Math.max(latestExpiry, policy.expires_at);
      }
    }
    return latestExpiry;
  } catch {
    return 0;
  }
};

export interface OrchestrationEffectV2 {
  readonly id: string;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly request: OrchestrationEffectRequestV2;
  readonly status: OrchestrationEffectStatusV2;
  readonly attemptCount: number;
  readonly availableAt: string;
  readonly leaseOwner: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly completedAt: string | null;
  readonly lastError: string | null;
}

export interface PendingOrchestrationEffectV2 {
  readonly id: string;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly request: OrchestrationEffectRequestV2;
  readonly availableAt?: DateTime.Utc;
}

export class EffectOutboxError extends Schema.TaggedError<EffectOutboxError>()(
  "EffectOutboxError",
  {
    operation: Schema.String,
    effectId: Schema.optional(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Orchestration effect outbox ${this.operation} failed${this.effectId === undefined ? "" : ` for ${this.effectId}`}.`;
  }
}

const isEffectOutboxError = Schema.is(EffectOutboxError);

export interface ClaimOptions {
  readonly lane?: EffectLane;
  readonly delegateFilter?: "foreground" | readonly [string, string | null][] | undefined;
}

export interface EffectOutboxV2Shape {
  readonly awaitAvailable: (lane: EffectLane) => Effect.Effect<void>;
  /** Wakes up to `count` idle workers in each given lane (every lane by default). */
  readonly notifyAvailable: (
    lanes?: ReadonlyArray<EffectLane>,
    count?: number,
  ) => Effect.Effect<void>;
  /** Persist rows only. Notify workers after the surrounding transaction commits. */
  readonly enqueue: (
    effects: ReadonlyArray<PendingOrchestrationEffectV2>,
  ) => Effect.Effect<void, EffectOutboxError>;
  readonly get: (
    effectId: string,
  ) => Effect.Effect<Option.Option<OrchestrationEffectV2>, EffectOutboxError>;
  readonly hasUnsettledCheckpointCapture: (
    threadId: ThreadId,
  ) => Effect.Effect<boolean, EffectOutboxError>;
  /** With a message id, only the steers that deliver that message. */
  readonly listUnsettledSteerEffectIds: (
    threadId: ThreadId,
    messageId?: MessageId,
  ) => Effect.Effect<ReadonlyArray<string>, EffectOutboxError>;
  readonly listRestartCancelledSteers: (filter?: {
    readonly threadId: ThreadId;
    readonly messageIds: ReadonlyArray<MessageId>;
  }) => Effect.Effect<ReadonlyArray<OrchestrationEffectV2>, EffectOutboxError>;
  readonly listByCommandId: (
    commandId: CommandId,
  ) => Effect.Effect<ReadonlyArray<OrchestrationEffectV2>, EffectOutboxError>;
  /** Each message's first steer effect: it records which runs were queued before the message. */
  readonly firstSteers: (
    threadId: ThreadId,
    messageIds: ReadonlyArray<MessageId>,
  ) => Effect.Effect<ReadonlyMap<MessageId, OrchestrationEffectV2>, EffectOutboxError>;
  readonly cancelUnsettled: (input: {
    readonly threadId: ThreadId;
    readonly threadIds?: ReadonlyArray<ThreadId>;
    readonly effectTypes: ReadonlyArray<OrchestrationEffectRequestV2["type"]>;
    readonly reason: string;
  }) => Effect.Effect<ReadonlyArray<string>, EffectOutboxError>;
  readonly signalCancellations: (effectIds: ReadonlyArray<string>) => Effect.Effect<void>;
  readonly awaitCancellation: (effectId: string) => Effect.Effect<void>;
  readonly clearCancellation: (effectId: string) => Effect.Effect<void>;
  /** Resolves once the effect is neither pending nor running, or right away when it does not exist. */
  readonly awaitSettled: (effectId: string) => Effect.Effect<void, EffectOutboxError>;
  readonly reconcileAfterProcessLoss: Effect.Effect<
    { readonly requeued: number; readonly cancelled: number },
    EffectOutboxError
  >;
  readonly claimNext: (
    input: ClaimOptions & {
      readonly workerId: string;
      readonly excludeRestartContinuations?: boolean;
    },
  ) => Effect.Effect<Option.Option<OrchestrationEffectV2>, EffectOutboxError>;
  readonly nextClaimableAt: (
    input?: ClaimOptions,
  ) => Effect.Effect<Option.Option<DateTime.Utc>, EffectOutboxError>;
  readonly setResendWaiting: (input: {
    readonly effectId: string;
    readonly workerId: string;
    readonly waiting: boolean;
  }) => Effect.Effect<void, EffectOutboxError>;
  readonly succeed: (input: {
    readonly effectId: string;
    readonly workerId: string;
  }) => Effect.Effect<boolean, EffectOutboxError>;
  readonly retry: (input: {
    readonly effectId: string;
    readonly workerId: string;
    readonly error: string;
    readonly delayMs: number;
  }) => Effect.Effect<boolean, EffectOutboxError>;
  readonly fail: (input: {
    readonly effectId: string;
    readonly workerId: string;
    readonly error: string;
  }) => Effect.Effect<boolean, EffectOutboxError>;
  readonly pruneSettled: Effect.Effect<number, EffectOutboxError>;
  /** Whether a run's pending provider start is refused by a turn admission cap right now. */
  readonly isStartHeld?: (runId: RunId) => Effect.Effect<boolean, EffectOutboxError>;
}

export class EffectOutboxV2 extends Context.Service<EffectOutboxV2, EffectOutboxV2Shape>()(
  "t3/orchestration-v2/EffectOutbox/EffectOutboxV2",
) {}

type EffectRow = {
  readonly effect_id: string;
  readonly command_id: string;
  readonly thread_id: string;
  readonly effect_type: string;
  readonly payload_json: string;
  readonly status: string;
  readonly attempt_count: number;
  readonly available_at: string;
  readonly lease_owner: string | null;
  readonly created_at: string;
  readonly updated_at: string;
  readonly completed_at: string | null;
  readonly last_error: string | null;
};

const encodeRequest = Schema.encodeSync(Schema.fromJsonString(OrchestrationEffectRequestV2));
const decodeRequest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationEffectRequestV2),
);

const rowToEffect = (row: EffectRow) =>
  decodeRequest(row.payload_json).pipe(
    Effect.map((request): OrchestrationEffectV2 => ({
      id: row.effect_id,
      commandId: CommandId.make(row.command_id),
      threadId: ThreadId.make(row.thread_id),
      request,
      status: row.status as OrchestrationEffectStatusV2,
      attemptCount: row.attempt_count,
      availableAt: row.available_at,
      leaseOwner: row.lease_owner,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      completedAt: row.completed_at,
      lastError: row.last_error,
    })),
  );

export const layer: Layer.Layer<EffectOutboxV2, never, SqlClient.SqlClient> = Layer.effect(
  EffectOutboxV2,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const environment = yield* HostProcess.Environment;
    const runCap = delegatedRunCap(environment);
    const { load1Threshold, maxConcurrentTurns, maxWaitMs, minFreeMemMb, retryMs } =
      outboxAdmissionConfig(environment);
    const policyPath =
      environment.T3_OUTBOX_STOP_POLICY_PATH?.trim() ||
      NodePath.join(
        environment.MACCTL_STATE_DIR?.trim() ||
          NodePath.join(NodeOS.homedir(), ".t3", "ops-state", "macctl"),
        "stop_policy.json",
      );
    const globalPauseExpiry =
      policyPath === "0"
        ? Effect.succeed(0)
        : yield* Effect.promise(() => readGlobalPauseExpiry(policyPath)).pipe(
            Effect.cachedWithTTL(Duration.seconds(1)),
          );
    const startPriority = makeStartPriority(environment);
    // Held starts all become claimable the moment the hold clears, so release them one at a
    // time until the backlog has had a chance to drain. 0 turns the spacing off.
    const releaseIntervalSetting = Number(
      environment.T3_OUTBOX_HELD_RELEASE_INTERVAL_MS?.trim() || "2000",
    );
    const releaseIntervalMs =
      Number.isFinite(releaseIntervalSetting) && releaseIntervalSetting > 0
        ? releaseIntervalSetting
        : 0;
    let pacedUntil = 0;
    let nextReleaseAt = 0;
    const isPacing = (nowMs: number) => nowMs < pacedUntil && nowMs < nextReleaseAt;
    // The ranked threads, their child threads, and the step threads of the workflow runs those
    // threads own (`workflow_runs.owner` is `thread:<id>`; a handoff run inherits its parent's).
    // Resolved ahead of the claim so the claim itself only tests membership.
    const readStartPriority = yield* Effect.gen(function* () {
      const priority = yield* Effect.promise(() => startPriority.read(Date.now())).pipe(
        Effect.timeoutOption(Duration.seconds(1)),
        Effect.map(Option.getOrElse(() => NO_START_PRIORITY)),
      );
      if (priority.threadIds.length === 0) return priority;
      const rows = yield* sql<{ readonly thread_id: string }>`
        WITH RECURSIVE ranked(id) AS (
          SELECT value FROM json_each(${JSON.stringify(priority.threadIds)})
        ), lineage(id, parent_id, root_id) AS MATERIALIZED (
          SELECT thread_id,
            CASE WHEN json_valid(payload_json)
              THEN json_extract(payload_json, '$.lineage.parentThreadId') END,
            CASE WHEN json_valid(payload_json)
              THEN json_extract(payload_json, '$.lineage.rootThreadId') END
          FROM orchestration_v2_projection_threads
          -- Matches the covering active-shell index, so no thread payload is parsed.
          WHERE deleted_at IS NULL AND archived_at IS NULL
        ), family(id) AS (
          SELECT id FROM ranked
          UNION
          SELECT id FROM lineage WHERE root_id IN (SELECT id FROM ranked)
          UNION
          SELECT l.id FROM lineage AS l JOIN family AS f ON l.parent_id = f.id
        )
        SELECT id AS thread_id FROM family
        UNION
        SELECT s.thread_id FROM workflow_runs AS r
        LEFT JOIN workflow_runs AS p ON p.run_id = r.parent_run_id
        JOIN workflow_steps AS s ON s.run_id = r.run_id
        WHERE r.ended_at IS NULL
          AND s.thread_id IS NOT NULL
          AND COALESCE(r.owner, p.owner) IN (SELECT 'thread:' || id FROM family)
      `.pipe(
        Effect.withTracerEnabled(false),
        Effect.catch((cause) =>
          Effect.logWarning("Failed to resolve prioritised threads", { cause }).pipe(
            Effect.as(priority.threadIds.map((thread_id) => ({ thread_id }))),
          ),
        ),
      );
      return { targets: priority.targets, threadIds: rows.map((row) => row.thread_id) };
    }).pipe(Effect.cachedWithTTL(Duration.seconds(30)));
    // Why each held start has been waiting, kept until it is claimed. Lost on restart.
    const waitReasons = new Map<string, Set<string>>();
    // When each held start was last observed waiting. Same lifetime as waitReasons.
    const waitObservedAt = new Map<string, number>();
    const waitTrackingSince = DateTime.toEpochMillis(yield* DateTime.now);
    // Delay of this process's latest retry of an effect, kept until it is claimed again.
    const retryDelays = new Map<string, number>();
    const hostHolds = Effect.fnUntraced(function* (now: DateTime.Utc, lane?: EffectLane) {
      const holds: HostAdmissionHold[] = [];
      if (lane === "titles") return holds;
      const expiresAt = yield* globalPauseExpiry;
      if (expiresAt > DateTime.toEpochMillis(now) / 1_000) {
        holds.push({ reason: "global_pause", expiresAt });
      }
      if (lane !== undefined && lane !== "turns") return holds;
      if (load1Threshold > 0) {
        const load1 = NodeOS.loadavg()[0] ?? 0;
        if (load1 > load1Threshold)
          holds.push({ reason: "load1", load1, threshold: load1Threshold });
      }
      if (minFreeMemMb > 0) {
        const freeMemMb = NodeOS.freemem() / 1024 ** 2;
        if (freeMemMb < minFreeMemMb) holds.push({ reason: "memory", freeMemMb, minFreeMemMb });
      }
      return holds;
    });
    const autonomousMessage = sql`(
      json_extract(m.payload_json, '$.createdBy') != 'user'
      OR json_extract(m.payload_json, '$.scheduledTaskId') IS NOT NULL
    )`;
    const recentStartClaim = (cutoff: string) => sql`
      recent.effect_type = 'provider-turn.start'
      -- A restart resend waiting at the launch slot is claimed with attempt_count 0.
      AND (recent.attempt_count > 0 OR recent.status = 'running')
      AND (
        (recent.status IN ('running', 'pending', 'failed') AND recent.updated_at > ${cutoff})
        -- The IN list repeats the prune index predicate so SQLite uses that index.
        OR (recent.status IN ('succeeded', 'cancelled') AND recent.completed_at > ${cutoff})
      )
    `;
    const turnStart = (alias: "candidate" | "active", source: "manual" | "autonomous") => sql`(
      ${sql(alias)}.effect_type = 'provider-turn.start'
      AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs r
        JOIN orchestration_v2_projection_messages m
          ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
        WHERE r.run_id = json_extract(${sql(alias)}.payload_json, '$.runId')
          AND ${source === "manual" ? sql`NOT ${autonomousMessage}` : autonomousMessage}
      )
    )`;
    // A queued user turn has no outbox effect yet and needs the pending start to advance.
    const queuedUserRun = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs r
      JOIN orchestration_v2_projection_messages m
        ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
      WHERE r.thread_id = candidate.thread_id
        AND r.status = 'queued'
        AND COALESCE(json_extract(r.payload_json, '$.queueHeld'), 0) = 0
        AND json_extract(m.payload_json, '$.createdBy') = 'user'
        AND json_extract(m.payload_json, '$.scheduledTaskId') IS NULL
    )`;
    const pendingRelease = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_effect_outbox release
      WHERE release.thread_id = candidate.thread_id
        AND release.status = 'pending'
        AND release.rowid > candidate.rowid
        AND release.effect_type IN (
          'provider-session.detach', 'delegated-tasks.stop', 'terminal.cleanup'
        )
    )`;
    // Only ordinary capacity limits also yield to a pending release.
    const deferrableStart = sql`(
      ${turnStart("candidate", "autonomous")}
      AND NOT ${queuedUserRun}
      AND NOT ${pendingRelease}
    )`;
    // A prompt that restart recovery sends again is capped like any start, but a held one
    // blocks its thread, so it must not keep a user turn or a release waiting behind it.
    const restartResend = sql`candidate.effect_id LIKE 'effect:restart-resend:%'`;
    const restartResendMustPass = sql`(${restartResend} AND (${queuedUserRun} OR ${pendingRelease}))`;
    // A resent prompt, a restart continuation, and a delegated task waking its parent go before
    // new autonomous starts, so a freed slot is not taken by new work first.
    const newAutonomousStart = sql`(
      ${turnStart("candidate", "autonomous")}
      AND NOT (${restartResend})
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs r
        JOIN orchestration_v2_projection_messages m
          ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
        WHERE r.run_id = json_extract(candidate.payload_json, '$.runId')
          AND (
            json_extract(r.payload_json, '$.restartContinuationOfRunId') IS NOT NULL
            OR json_extract(m.payload_json, '$.delegatedCompletion') IS NOT NULL
            OR json_extract(m.payload_json, '$.notification.source.kind') = 'delegated_task'
          )
      )
    )`;
    // A run blocked on an unanswered live approval or question stays `running` but does no work,
    // so it does not occupy a slot. Answering it can exceed a cap until other turns finish.
    const awaitingAnswer = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runtime_requests q
      JOIN orchestration_v2_projection_nodes n ON n.node_id = q.node_id
      WHERE q.thread_id = r.thread_id
        AND q.status = 'pending'
        AND n.run_id = r.run_id
        AND json_extract(q.payload_json, '$.responseCapability.type') = 'live'
    )`;
    // A run whose provider is retrying a lost connection stays `running` for minutes without
    // doing work, so it does not occupy a slot either. Recovering can exceed a cap for a while.
    const providerRetrying = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items i
      WHERE i.thread_id = r.thread_id
        AND i.run_id = r.run_id
        -- The first term repeats the partial index predicate so SQLite uses that index.
        AND i.status IN ('pending', 'running', 'waiting')
        AND i.status = 'running'
        AND i.type = 'error'
        AND json_extract(i.payload_json, '$.retry') IS NOT NULL
    )`;
    // A `starting` run occupies a slot once its start is claimed. One being restarted does so
    // from the moment the restart is queued, because its old provider turn is still running.
    const startingRunHoldsSlot = sql`r.run_id IN (
      SELECT json_extract(claimed.payload_json, '$.runId')
      FROM orchestration_v2_effect_outbox claimed
      WHERE (claimed.status = 'running' AND claimed.effect_type = 'provider-turn.start')
        OR (claimed.status IN ('pending', 'running')
          AND claimed.effect_type = 'provider-turn.restart')
    )`;
    // `exceptRunId` leaves out a run that was just claimed, to ask what it found on arrival.
    const turnSlotCount = (exceptRunId?: string) => sql`(
      SELECT COUNT(*) FROM (
        SELECT r.run_id FROM orchestration_v2_projection_runs r
        WHERE r.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
          AND (
            (r.status = 'running' AND NOT ${awaitingAnswer} AND NOT ${providerRetrying})
            OR (r.status = 'starting' AND ${startingRunHoldsSlot})
          )
          AND ${exceptRunId === undefined ? sql`1 = 1` : sql`r.run_id != ${exceptRunId}`}
        LIMIT ${maxConcurrentTurns}
      )
    )`;
    const turnSlotsFull = (exceptRunId?: string) =>
      sql`${turnSlotCount(exceptRunId)} >= ${maxConcurrentTurns}`;
    // Count reservations as soon as a worker claims startup. The claim UPDATE checks the cap
    // atomically, so multiple workers cannot claim the same remaining capacity.
    const concurrencyHold = (now: DateTime.Utc) => {
      if (maxConcurrentTurns <= 0) return sql`0`;
      const cutoff = DateTime.formatIso(DateTime.subtractDuration(now, Duration.millis(maxWaitMs)));
      return sql`(
        ${turnSlotsFull()}
        -- Let one overdue start through after a quiet window so parents can wait for children.
        AND (candidate.created_at > ${cutoff} OR EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox recent
          JOIN orchestration_v2_projection_runs r
            ON r.run_id = json_extract(recent.payload_json, '$.runId')
          JOIN orchestration_v2_projection_messages m
            ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
          WHERE ${recentStartClaim(cutoff)}
            AND ${autonomousMessage}
        ))
      )`;
    };
    const admissionHold = (
      now: DateTime.Utc,
      holds: ReadonlyArray<HostAdmissionHold>,
      lane?: EffectLane,
    ) => {
      if (lane !== undefined && lane !== "turns") return sql`0`;
      // An explicit pause also takes precedence over the concurrency timeout.
      if (holds.some((hold) => hold.reason === "global_pause")) {
        return sql`(${turnStart("candidate", "autonomous")} AND NOT ${queuedUserRun})`;
      }
      if (holds.length > 0) return deferrableStart;
      if (maxConcurrentTurns <= 0) return sql`0`;
      return sql`(${concurrencyHold(now)} AND ${deferrableStart})`;
    };
    const lastDeferLogAt = new Map<AdmissionHold["reason"] | "delegated", number>();
    if (runCap !== undefined) yield* Effect.logInfo("Delegated run cap is active", runCap);
    const delegatedThread = sql`(json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
      OR json_extract(t.payload_json, '$.delegatedFrom') IS NOT NULL)`;
    const delegatedStart = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs r
      JOIN orchestration_v2_projection_threads t ON t.thread_id = r.thread_id
      JOIN orchestration_v2_projection_messages m
        ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
      WHERE r.run_id = json_extract(candidate.payload_json, '$.runId')
        AND r.status = 'starting'
        AND json_extract(m.payload_json, '$.createdBy') = 'agent'
        AND ${delegatedThread}
    )`;
    const delegatedSlotCount = (exceptRunId?: string) => sql`(
      SELECT COUNT(*) FROM orchestration_v2_projection_runs r
      JOIN orchestration_v2_projection_threads t ON t.thread_id = r.thread_id
      JOIN orchestration_v2_projection_messages m
        ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
      -- The first term repeats the partial index predicate so SQLite uses that index.
      WHERE r.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
        AND (
          (r.status = 'running' AND NOT ${awaitingAnswer} AND NOT ${providerRetrying})
          OR (r.status = 'starting' AND ${startingRunHoldsSlot})
        )
        AND json_extract(m.payload_json, '$.createdBy') != 'user'
        AND ${delegatedThread}
        AND ${exceptRunId === undefined ? sql`1 = 1` : sql`r.run_id != ${exceptRunId}`}
    )`;
    const delegatedSlotsFull = (max: number, exceptRunId?: string) =>
      sql`${delegatedSlotCount(exceptRunId)} >= ${max}`;
    // A delegated start waits while `max` delegated runs are executing. If none was claimed for
    // `maxWaitMs`, one passes, so parents waiting on children cannot deadlock the queue.
    // Evaluated inside the claim statement so concurrent workers cannot overshoot.
    const belowDelegatedRunCap = (now: DateTime.Utc) => {
      if (runCap === undefined) return sql`1 = 1`;
      const cutoff = DateTime.formatIso(
        DateTime.subtractDuration(now, Duration.millis(runCap.maxWaitMs)),
      );
      return sql`(
        candidate.effect_type != 'provider-turn.start'
        OR ${restartResendMustPass}
        OR NOT ${delegatedStart}
        OR NOT ${delegatedSlotsFull(runCap.max)}
        OR NOT EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox recent
          JOIN orchestration_v2_projection_threads t ON t.thread_id = recent.thread_id
          JOIN orchestration_v2_projection_runs r
            ON r.run_id = json_extract(recent.payload_json, '$.runId')
          JOIN orchestration_v2_projection_messages m
            ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
          WHERE ${recentStartClaim(cutoff)}
            AND json_extract(m.payload_json, '$.createdBy') != 'user'
            AND ${delegatedThread}
        )
      )`;
    };
    // The wait window lets a start through although its cap is full. This reads which caps were
    // full inside the claim's transaction; the caller records them once the claim has committed.
    // Untraced like that claim.
    const findCapBypasses = Effect.fnUntraced(
      function* (effect: OrchestrationEffectV2, lane: EffectLane | undefined) {
        if (effect.request.type !== "provider-turn.start") return [];
        const runId = effect.request.runId;
        const rows = yield* sql<{
          readonly delegated: number;
          readonly concurrency: number;
          readonly delegated_count: number;
          readonly concurrency_count: number;
        }>`
          SELECT
            ${
              runCap === undefined
                ? sql`0`
                : sql`(${delegatedStart} AND ${delegatedSlotsFull(runCap.max, runId)} AND NOT ${restartResendMustPass})`
            } AS delegated,
            ${
              maxConcurrentTurns <= 0 || (lane !== undefined && lane !== "turns")
                ? sql`0`
                : sql`(${deferrableStart} AND ${turnSlotsFull(runId)})`
            } AS concurrency,
            ${delegatedSlotCount(runId)} AS delegated_count,
            ${turnSlotCount(runId)} AS concurrency_count
          FROM orchestration_v2_effect_outbox AS candidate
          WHERE candidate.effect_id = ${effect.id}
        `.pipe(Effect.withTracerEnabled(false));
        const found = rows[0];
        if (found === undefined) return [];
        return [
          ...(found.delegated && runCap !== undefined
            ? [
                {
                  cap: "delegated-runs",
                  current: found.delegated_count,
                  max: runCap.max,
                  maxWaitMs: runCap.maxWaitMs,
                },
              ]
            : []),
          ...(found.concurrency
            ? [
                {
                  cap: "concurrent-turns",
                  currentAtLeast: found.concurrency_count,
                  max: maxConcurrentTurns,
                  maxWaitMs,
                },
              ]
            : []),
        ].map((entry) => ({ effectId: effect.id, runId, ...entry }));
      },
      // A failed check must not lose the claim; the warning says the record may be missing.
      Effect.catchCause((cause) =>
        Effect.logWarning("Failed to check a turn start against the admission caps", cause).pipe(
          Effect.as([]),
        ),
      ),
      Effect.uninterruptible,
    );
    const available = {
      control: yield* Queue.dropping<void>(64),
      turns: yield* Queue.dropping<void>(64),
      titles: yield* Queue.dropping<void>(64),
      housekeeping: yield* Queue.dropping<void>(64),
    } satisfies Record<EffectLane, Queue.Queue<void>>;
    const cancellationSignals = new Map<string, Deferred.Deferred<void>>();
    const settledSignals = new Map<string, Deferred.Deferred<void>>();
    const signalSettled = (effectIds: ReadonlyArray<string>) =>
      Effect.forEach(
        effectIds,
        (effectId) => {
          const signal = settledSignals.get(effectId);
          if (signal === undefined) return Effect.void;
          settledSignals.delete(effectId);
          return Deferred.succeed(signal, undefined);
        },
        { discard: true },
      );
    const notifyAvailable = (lanes: ReadonlyArray<EffectLane> = EFFECT_LANES, count = 1) => {
      const tokens = Array.from(
        { length: Math.min(64, Math.max(0, Math.floor(count))) },
        () => undefined,
      );
      return Effect.forEach(lanes, (lane) => Queue.offerAll(available[lane], tokens), {
        discard: true,
      });
    };
    // Retry backoff must block later effects so turns cannot race a pending rollback.
    const claimableCandidatePredicate = (
      holds: ReadonlyArray<HostAdmissionHold>,
      availableBefore?: string,
      excludeRestartContinuations = false,
      lane?: EffectLane,
      delegateFilter?: ClaimOptions["delegateFilter"],
    ) =>
      sql`
        ${
          availableBefore === undefined
            ? sql`1 = 1`
            : sql`candidate.available_at <= ${availableBefore}`
        }
        AND candidate.status = 'pending'
        AND ${
          delegateFilter
            ? sql`NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runs r
                JOIN orchestration_v2_projection_threads t ON t.thread_id = r.thread_id
                JOIN orchestration_v2_projection_messages m
                  ON m.message_id = json_extract(r.payload_json, '$.userMessageId')
                WHERE candidate.effect_type IN ('provider-turn.start', 'provider-turn.restart')
                  AND r.run_id = json_extract(candidate.payload_json, '$.runId')
                  AND ${
                    delegateFilter === "foreground"
                      ? sql`1 = 1`
                      : sql`(EXISTS (
                        SELECT 1 FROM json_each(${JSON.stringify(delegateFilter)}) block
                        WHERE block.value ->> 0 = r.provider_instance_id
                          AND (block.value ->> 1 IS NULL OR block.value ->> 1 = json_extract(r.payload_json, '$.modelSelection.model'))
                      )
                        OR (r.provider_instance_id, json_extract(r.payload_json, '$.modelSelection.model')) IN (
                        SELECT busy.provider_instance_id, json_extract(busy.payload_json, '$.modelSelection.model')
                        FROM orchestration_v2_effect_outbox running
                        JOIN orchestration_v2_projection_runs busy ON busy.run_id = json_extract(running.payload_json, '$.runId')
                        WHERE running.status = 'running' AND running.effect_type IN ('provider-turn.start', 'provider-turn.restart')
                          AND busy.status = 'starting'
                      ))`
                  }
                  AND json_extract(m.payload_json, '$.createdBy') = 'agent'
                  AND (json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
                    OR json_extract(t.payload_json, '$.delegatedFrom') IS NOT NULL)
              )`
            : sql`1 = 1`
        }
        AND ${
          lane === undefined
            ? sql`1 = 1`
            : lane === "housekeeping"
              ? // Also claims types this build does not know (after a downgrade) so they fail as unreadable.
                sql`candidate.effect_type NOT IN ${sql.in(
                  EFFECT_LANES.filter((other) => other !== lane).flatMap(
                    (other) => EFFECT_TYPES_BY_LANE[other],
                  ),
                )}`
              : sql`candidate.effect_type IN ${sql.in(EFFECT_TYPES_BY_LANE[lane])}`
        }
        AND NOT EXISTS (
          SELECT 1
          FROM orchestration_v2_effect_outbox AS active
          WHERE active.thread_id = candidate.thread_id
            AND active.status IN ('running', 'pending')
            AND (
              active.status = 'running'
              OR (
                active.status = 'pending'
                AND active.rowid < candidate.rowid
                -- During a pause only manual input and release/stop effects may pass a
                -- paused start. Running effects and other pending predecessors still serialize.
                AND ${
                  holds.some((hold) => hold.reason === "global_pause")
                    ? sql`NOT (
                        ${turnStart("active", "autonomous")}
                        AND (
                          candidate.effect_type IN (
                            'provider-session.detach', 'delegated-tasks.stop', 'terminal.cleanup',
                            'provider-turn.interrupt', 'provider-turn.steer'
                          )
                          OR ${turnStart("candidate", "manual")}
                        )
                      )`
                    : sql`1 = 1`
                }
                AND ${
                  excludeRestartContinuations
                    ? sql`active.effect_type != 'provider-runtime.continue'`
                    : sql`1 = 1`
                }
              )
            )
            AND (
              (
                candidate.effect_type = 'thread-title.generate'
                AND active.effect_type = 'thread-title.generate'
              )
              OR
              (
                candidate.effect_type != 'thread-title.generate'
                AND active.effect_type != 'thread-title.generate'
              )
            )
            -- A conversation-only rewind touches no files, and a capture that commits after it
            -- finds its run rolled back and discards itself.
            AND NOT (
              candidate.effect_type = 'provider-thread.rollback'
              AND COALESCE(json_extract(candidate.payload_json, '$.restoreFiles'), 1) = 0
              AND active.effect_type = 'checkpoint.capture'
            )
            -- A provider can hold a steer for minutes (Cursor while subagents run); Stop must
            -- not wait for it. A steer the interrupt overtakes is requeued as unread.
            AND NOT (
              candidate.effect_type = 'provider-turn.interrupt'
              AND active.effect_type = 'provider-turn.steer'
            )
        )
      `;

    const cancellationSignal = (effectId: string) => {
      const existing = cancellationSignals.get(effectId);
      if (existing !== undefined) return existing;
      const created = Deferred.makeUnsafe<void>();
      cancellationSignals.set(effectId, created);
      return created;
    };

    const decodeRows = (operation: string, rows: ReadonlyArray<EffectRow>) =>
      Effect.forEach(rows, rowToEffect).pipe(
        Effect.mapError((cause) => new EffectOutboxError({ operation, cause })),
      );

    const service: EffectOutboxV2Shape = {
      enqueue: Effect.fn("EffectOutbox.enqueue")(
        function* (effects) {
          const now = yield* DateTime.now;
          const nowIso = DateTime.formatIso(now);
          yield* Effect.forEach(
            effects,
            (effect) => sql`
              INSERT INTO orchestration_v2_effect_outbox (
                effect_id,
                command_id,
                thread_id,
                effect_type,
                payload_json,
                status,
                attempt_count,
                available_at,
                created_at,
                updated_at
              )
              VALUES (
                ${effect.id},
                ${effect.commandId},
                ${effect.threadId},
                ${effect.request.type},
                ${encodeRequest(effect.request)},
                'pending',
                0,
                ${DateTime.formatIso(effect.availableAt ?? now)},
                ${nowIso},
                ${nowIso}
              )
              ON CONFLICT(effect_id) DO NOTHING
            `,
            { concurrency: 1, discard: true },
          );
          // EventSink owns the corresponding post-commit notification.
        },
        Effect.mapError((cause) => new EffectOutboxError({ operation: "enqueue", cause })),
      ),
      get: (effectId) =>
        sql<EffectRow>`
          SELECT *
          FROM orchestration_v2_effect_outbox
          WHERE effect_id = ${effectId}
          LIMIT 1
        `.pipe(
          NodeSqliteClient.readOnly,
          Effect.flatMap((rows) => {
            const row = rows[0];
            return row === undefined ? Effect.succeedNone : rowToEffect(row).pipe(Effect.asSome);
          }),
          Effect.mapError((cause) => new EffectOutboxError({ operation: "get", effectId, cause })),
        ),
      hasUnsettledCheckpointCapture: Effect.fn("EffectOutbox.hasUnsettledCheckpointCapture")(
        (threadId) =>
          sql`
            SELECT 1
            FROM orchestration_v2_effect_outbox
            WHERE thread_id = ${threadId}
              AND status IN ('pending', 'running')
              AND effect_type = 'checkpoint.capture'
            LIMIT 1
          `,
        (effect) =>
          effect.pipe(
            NodeSqliteClient.readOnly,
            Effect.map((rows) => rows.length > 0),
            Effect.mapError(
              (cause) =>
                new EffectOutboxError({ operation: "has-unsettled-checkpoint-capture", cause }),
            ),
          ),
      ),
      listUnsettledSteerEffectIds: Effect.fn("EffectOutbox.listUnsettledSteerEffectIds")(
        (threadId, messageId) =>
          sql<{ readonly effect_id: string }>`
            SELECT effect_id
            FROM orchestration_v2_effect_outbox
            WHERE thread_id = ${threadId}
              AND status IN ('pending', 'running')
              AND effect_type = 'provider-turn.steer'
              ${messageId === undefined ? sql`` : sql`AND json_extract(payload_json, '$.messageId') = ${messageId}`}
            ORDER BY created_at ASC, effect_id ASC
          `,
        (effect) =>
          effect.pipe(
            NodeSqliteClient.readOnly,
            Effect.map((rows) => rows.map(({ effect_id }) => effect_id)),
            Effect.mapError(
              (cause) => new EffectOutboxError({ operation: "list-unsettled-steers", cause }),
            ),
          ),
      ),
      listRestartCancelledSteers: Effect.fn("EffectOutbox.listRestartCancelledSteers")(
        (filter) =>
          sql<EffectRow>`
            SELECT * FROM orchestration_v2_effect_outbox
            WHERE status = 'cancelled' AND effect_type = 'provider-turn.steer'
              AND last_error IN ${sql.in([
                PROVIDER_RUNTIME_CANCELLATION.startup,
                PROVIDER_RUNTIME_CANCELLATION.shutdown,
                PROCESS_LOSS_CANCELLATION,
              ])}
              ${
                filter === undefined
                  ? sql``
                  : sql`
                AND thread_id = ${filter.threadId}
                AND json_extract(payload_json, '$.messageId') IN ${sql.in(filter.messageIds)}
              `
              }
            ORDER BY created_at ASC, rowid ASC
          `,
        (effect) =>
          effect.pipe(
            NodeSqliteClient.readOnly,
            Effect.flatMap((rows) => decodeRows("list-restart-cancelled-steers", rows)),
            Effect.mapError((cause) =>
              isEffectOutboxError(cause)
                ? cause
                : new EffectOutboxError({ operation: "list-restart-cancelled-steers", cause }),
            ),
          ),
      ),
      notifyAvailable,
      awaitAvailable: (lane) => Queue.take(available[lane]),
      listByCommandId: (commandId) =>
        sql<EffectRow>`
          SELECT *
          FROM orchestration_v2_effect_outbox
          WHERE command_id = ${commandId}
          ORDER BY created_at ASC, effect_id ASC
        `.pipe(
          NodeSqliteClient.readOnly,
          Effect.flatMap((rows) => decodeRows("list", rows)),
          Effect.mapError((cause) =>
            isEffectOutboxError(cause)
              ? cause
              : new EffectOutboxError({ operation: "list", cause }),
          ),
        ),
      firstSteers: (threadId, messageIds) =>
        (messageIds.length === 0
          ? Effect.succeed([])
          : sql<EffectRow>`
              SELECT *
              FROM orchestration_v2_effect_outbox
              WHERE rowid IN (
                SELECT MIN(rowid)
                FROM orchestration_v2_effect_outbox
                WHERE thread_id = ${threadId}
                  AND effect_type = 'provider-turn.steer'
                  AND json_extract(payload_json, '$.messageId') IN ${sql.in(messageIds)}
                GROUP BY json_extract(payload_json, '$.messageId')
              )
            `
        ).pipe(
          NodeSqliteClient.readOnly,
          Effect.flatMap((rows) => decodeRows("first-steer", rows)),
          Effect.map(
            (effects) =>
              new Map(
                effects.flatMap((effect) =>
                  effect.request.type === "provider-turn.steer"
                    ? [[effect.request.messageId, effect] as const]
                    : [],
                ),
              ),
          ),
          Effect.mapError((cause) =>
            isEffectOutboxError(cause)
              ? cause
              : new EffectOutboxError({ operation: "first-steer", cause }),
          ),
        ),
      cancelUnsettled: Effect.fn("EffectOutbox.cancelUnsettled")(
        function* ({ threadId, threadIds, effectTypes, reason }) {
          const targetThreadIds = Array.from(new Set(threadIds ?? [threadId]));
          if (effectTypes.length === 0 || targetThreadIds.length === 0) return [];
          const now = DateTime.formatIso(yield* DateTime.now);
          const rows = yield* sql<{ readonly effect_id: string }>`
            UPDATE orchestration_v2_effect_outbox
            SET
              status = 'cancelled',
              lease_owner = NULL,
              completed_at = ${now},
              updated_at = ${now},
              last_error = ${reason}
            WHERE thread_id IN ${sql.in(targetThreadIds)}
              AND status IN ('pending', 'running')
              AND effect_type IN ${sql.in(effectTypes)}
            RETURNING effect_id
          `;
          return rows.map(({ effect_id }) => effect_id);
        },
        Effect.mapError((cause) => new EffectOutboxError({ operation: "cancel-unsettled", cause })),
      ),
      signalCancellations: Effect.fn("EffectOutbox.signalCancellations")(function* (effectIds) {
        yield* Effect.forEach(
          effectIds,
          (effectId) => {
            const signal = cancellationSignals.get(effectId);
            return signal === undefined ? Effect.void : Deferred.succeed(signal, undefined);
          },
          { discard: true },
        );
        yield* signalSettled(effectIds);
        if (effectIds.length > 0) yield* notifyAvailable(EFFECT_LANES, effectIds.length);
      }),
      awaitCancellation: (effectId) => Deferred.await(cancellationSignal(effectId)),
      clearCancellation: (effectId) =>
        Effect.sync(() => {
          cancellationSignals.delete(effectId);
        }),
      awaitSettled: Effect.fn("EffectOutbox.awaitSettled")(function* (effectId) {
        // Registered before the read, so a settle right after it still resolves.
        const signal = settledSignals.get(effectId) ?? Deferred.makeUnsafe<void>();
        settledSignals.set(effectId, signal);
        const effect = yield* service.get(effectId);
        if (Option.exists(effect, ({ status }) => status === "pending" || status === "running")) {
          return yield* Deferred.await(signal);
        }
        yield* signalSettled([effectId]);
      }),
      reconcileAfterProcessLoss: Effect.gen(function* () {
        const now = DateTime.formatIso(yield* DateTime.now);
        // A buffered steer can succeed before the provider acknowledges reading it.
        // If recovery ended its run, the pending card still describes an uncertain delivery.
        const cancelledRows = yield* sql<{ readonly effect_id: string }>`
          UPDATE orchestration_v2_effect_outbox
          SET
            status = 'cancelled',
            lease_owner = NULL,
            completed_at = ${now},
            updated_at = ${now},
            last_error = ${PROCESS_LOSS_CANCELLATION}
          WHERE rowid IN (
            SELECT rowid FROM orchestration_v2_effect_outbox
            WHERE status IN ('pending', 'running')
              AND effect_type IN ${sql.in(PROCESS_BOUND_EFFECT_TYPES)}
            UNION ALL
            SELECT steer.rowid
            FROM orchestration_v2_projection_turn_items AS item
              INDEXED BY orchestration_v2_projection_turn_items_active_run_idx
            CROSS JOIN orchestration_v2_effect_outbox AS steer
              ON steer.thread_id = item.thread_id AND steer.status = 'succeeded'
              AND steer.effect_type = 'provider-turn.steer'
              AND json_extract(steer.payload_json, '$.providerTurnId') = item.provider_turn_id
              AND json_extract(steer.payload_json, '$.messageId') = json_extract(item.payload_json, '$.messageId')
            WHERE item.status IN ('pending', 'running', 'waiting')
              AND item.type = 'user_message' AND item.status = 'pending'
              AND EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS recovery
                WHERE recovery.run_id = item.run_id AND recovery.type = 'system_notice'
                  AND json_extract(recovery.payload_json, '$.message')
                    IN ${sql.in(Object.values(PROVIDER_RUNTIME_CANCELLATION))}
              )
          )
          RETURNING effect_id
        `;
        const requeuedRows = yield* sql<{ readonly effect_id: string }>`
          UPDATE orchestration_v2_effect_outbox
          SET
            status = 'pending',
            lease_owner = NULL,
            available_at = ${now},
            updated_at = ${now},
            last_error = 'Requeued after the previous server process ended.'
          WHERE status = 'running'
            AND effect_type IN ${sql.in(REPLAY_SAFE_EFFECT_TYPES_AFTER_PROCESS_LOSS)}
          RETURNING effect_id
        `;
        if (requeuedRows.length > 0 || cancelledRows.length > 0) {
          yield* notifyAvailable(EFFECT_LANES, requeuedRows.length + cancelledRows.length);
        }
        return { requeued: requeuedRows.length, cancelled: cancelledRows.length };
      }).pipe(
        Effect.mapError(
          (cause) => new EffectOutboxError({ operation: "reconcile-process-loss", cause }),
        ),
      ),
      // The worker polls for the next effect even when there is no work to claim.
      claimNext: Effect.fnUntraced(
        function* ({ workerId, lane, excludeRestartContinuations = false, delegateFilter }) {
          const now = yield* DateTime.now;
          const nowIso = DateTime.formatIso(now);
          const host = yield* hostHolds(now, lane);
          const heldByAdmission = admissionHold(now, host, lane);
          // Workers that are busy with other work may not look again before the hold clears.
          if (
            releaseIntervalMs > 0 &&
            host.length > 0 &&
            (lane === undefined || lane === "turns")
          ) {
            pacedUntil = DateTime.toEpochMillis(now) + retryMs + PACED_DRAIN_MS;
          }
          const eligible = (pacing: boolean) => sql`
            FROM orchestration_v2_effect_outbox AS candidate
            WHERE ${claimableCandidatePredicate(host, nowIso, excludeRestartContinuations, lane, delegateFilter)}
              AND ${belowDelegatedRunCap(now)}
              AND NOT ${heldByAdmission}
              AND ${pacing ? sql`NOT ${deferrableStart}` : sql`1 = 1`}
              AND ${excludeRestartContinuations ? sql`candidate.effect_type != 'provider-runtime.continue'` : sql`1 = 1`}
          `;
          // Ranking makes a claim read every eligible start instead of stopping at the oldest.
          // Held starts are already read that way on each poll.
          const claimsStarts = lane === undefined || lane === "turns";
          const rankStarts = claimsStarts && (maxConcurrentTurns > 0 || runCap !== undefined);
          // A start that has waited out the window stops yielding, so a steady stream of resends
          // and parent wakes cannot starve it.
          const overdueCutoff = DateTime.formatIso(
            DateTime.subtractDuration(
              now,
              Duration.millis(Math.max(maxWaitMs, runCap?.maxWaitMs ?? 0)),
            ),
          );
          const yieldsSlot = sql`(${newAutonomousStart} AND candidate.created_at > ${overdueCutoff})`;
          // Ranked goals apply with or without caps.
          const priority = claimsStarts ? yield* readStartPriority : NO_START_PRIORITY;
          if (priority.threadIds.length > 0) {
            // Not awaited: the marker is observability only.
            void startPriority.markApplied(Date.now(), priority.targets);
          }
          // Ranked goals go first; a start that has waited PRIORITY_AGING_MS joins them,
          // so a busy ranked goal cannot starve the rest.
          const agingCutoff = DateTime.formatIso(
            DateTime.subtractDuration(now, Duration.millis(PRIORITY_AGING_MS)),
          );
          const priorityOrder =
            priority.threadIds.length === 0
              ? sql``
              : sql`CASE
                  WHEN candidate.created_at <= ${agingCutoff} THEN 0
                  WHEN candidate.thread_id IN (
                    SELECT value FROM json_each(${JSON.stringify(priority.threadIds)})
                  ) THEN 0
                  ELSE 1
                END,`;
          const first = sql`ORDER BY ${rankStarts ? sql`${yieldsSlot},` : sql``} ${priorityOrder} candidate.available_at, candidate.created_at, candidate.effect_id LIMIT 1`;
          const demoteDeletedThreadCleanup = lane === undefined || lane === "housekeeping";
          const deletedThreadCleanup = sql`
            candidate.effect_type IN (
              'scheduled-tasks.cleanup', 'terminal.cleanup', 'preview.cleanup',
              'attachment.cleanup', 'thread-content.purge'
            )
            AND EXISTS (
              SELECT 1 FROM orchestration_v2_effect_outbox AS purge
              WHERE purge.thread_id = candidate.thread_id
                AND purge.status IN ('pending', 'running')
                AND purge.effect_type = 'thread-content.purge'
            )
          `;
          // Idle claims return empty; tracing their full SQL on every poll overwhelms useful traces.
          const claimStatement = (pacing: boolean) => sql<EffectRow>`
            UPDATE orchestration_v2_effect_outbox
            SET
              status = 'running',
              attempt_count = attempt_count + 1,
              lease_owner = ${workerId},
              updated_at = ${nowIso},
              last_error = NULL
            -- Only look past the first eligible job when this lane can contain deletion cleanup.
            -- Sorting by this priority would scan the entire backlog on every claim.
            WHERE effect_id = (
              ${
                demoteDeletedThreadCleanup
                  ? sql`
                      SELECT COALESCE((
                        SELECT candidate.effect_id ${eligible(pacing)}
                          AND oldest.cleanup AND NOT (${deletedThreadCleanup})
                        ${first}
                      ), oldest.effect_id)
                      FROM (
                        SELECT candidate.effect_id, (${deletedThreadCleanup}) AS cleanup
                        ${eligible(pacing)} ${first}
                      ) AS oldest
                    `
                  : sql`SELECT candidate.effect_id ${eligible(pacing)} ${first}`
              }
            )
            RETURNING *
          `;
          // The bypass check shares the claim's transaction, so no other write can change the
          // counts between admitting the start and recording how it got in.
          const claim = Effect.gen(function* () {
            const claimNowMs = DateTime.toEpochMillis(yield* DateTime.now);
            const rows = yield* claimStatement(claimsStarts && isPacing(claimNowMs));
            const row = rows[0];
            if (row === undefined) return undefined;
            if (
              claimsStarts &&
              row.effect_type === "provider-turn.start" &&
              claimNowMs < pacedUntil
            ) {
              const paced = yield* sql<{ readonly paced: number }>`
                SELECT ${deferrableStart} AS paced
                FROM orchestration_v2_effect_outbox AS candidate
                WHERE candidate.effect_id = ${row.effect_id}
              `;
              if (paced[0]?.paced === 1) {
                nextReleaseAt = claimNowMs + releaseIntervalMs;
                // A backlog longer than the drain window stays spaced until it stops being claimed.
                pacedUntil = Math.max(pacedUntil, claimNowMs + PACED_DRAIN_MS);
              }
            }
            const decoded = yield* Effect.result(rowToEffect(row));
            const bypassed = Result.isSuccess(decoded)
              ? yield* findCapBypasses(decoded.success, lane)
              : [];
            return { row, decoded, bypassed };
          });
          while (true) {
            const claimed = yield* sql.withTransaction(claim).pipe(Effect.withTracerEnabled(false));
            if (claimed === undefined) return Option.none();
            const { row, decoded, bypassed } = claimed;
            for (const entry of bypassed) {
              yield* Effect.logWarning(
                "Admitted a turn start over a full cap after the wait window",
                entry,
              );
            }
            if (Result.isSuccess(decoded)) {
              const effect = decoded.success;
              const retryDelayMs = retryDelays.get(effect.id);
              retryDelays.delete(effect.id);
              if (effect.request.type === "provider-turn.start") {
                const { runId } = effect.request;
                const reasons = waitReasons.get(runId);
                const observedAt = waitObservedAt.get(runId);
                waitReasons.delete(runId);
                waitObservedAt.delete(runId);
                const waitedMs = DateTime.toEpochMillis(now) - Date.parse(effect.createdAt);
                if (reasons !== undefined || waitedMs >= RECORDED_WAIT_MS) {
                  // Not awaited: the claim is committed and must reach execution.
                  const nowMs = DateTime.toEpochMillis(now);
                  const createdMs = Date.parse(effect.createdAt);
                  const availableDelayMs = Math.max(0, Date.parse(effect.availableAt) - createdMs);
                  // No worker observed this start waiting, so say what is known about the row.
                  // A retry by this process comes first. Otherwise a resent start is a new
                  // row and a start requeued after process loss predates tracking.
                  const unobservedReason =
                    retryDelayMs !== undefined
                      ? retryDelayMs > 0
                        ? "retry_backoff"
                        : "retry_immediate"
                      : createdMs < waitTrackingSince ||
                          effect.commandId.startsWith("command:restart-resend:")
                        ? "server_restart"
                        : availableDelayMs > 0
                          ? "deferred_available_at"
                          : "not_observed";
                  void startPriority.recordWait({
                    at: nowIso,
                    runId,
                    threadId: effect.threadId,
                    waitedMs,
                    reasons: reasons === undefined ? [unobservedReason] : [...reasons],
                    attemptCount: effect.attemptCount,
                    availableDelayMs,
                    retryDelayMs: retryDelayMs ?? null,
                    // Another worker can observe the row while this claim is committing.
                    sinceObservedMs:
                      observedAt === undefined ? null : Math.max(0, nowMs - observedAt),
                    priorityTargets: priority.targets,
                  });
                }
              }
              cancellationSignals.set(row.effect_id, Deferred.makeUnsafe<void>());
              return Option.some(decoded.success);
            }
            // Left running, an unreadable row would block every later effect on its thread.
            yield* Effect.logWarning("Failing an orchestration effect this build cannot decode", {
              effectId: row.effect_id,
              effectType: row.effect_type,
              cause: decoded.failure,
            });
            yield* service.fail({
              effectId: row.effect_id,
              workerId,
              error: `This server build cannot decode the ${row.effect_type} effect.`,
            });
          }
        },
        Effect.mapError((cause) =>
          isEffectOutboxError(cause) ? cause : new EffectOutboxError({ operation: "claim", cause }),
        ),
      ),
      isStartHeld: Effect.fnUntraced(
        function* (runId) {
          const now = yield* DateTime.now;
          const rows = yield* sql`
            SELECT 1 AS held FROM orchestration_v2_effect_outbox AS candidate
            WHERE candidate.status = 'pending'
              AND candidate.effect_type = 'provider-turn.start'
              AND json_extract(candidate.payload_json, '$.runId') = ${runId}
              AND (NOT ${belowDelegatedRunCap(now)} OR (${concurrencyHold(now)} AND ${deferrableStart}))
            LIMIT 1
          `.pipe(NodeSqliteClient.readOnly, Effect.withTracerEnabled(false));
          return rows.length > 0;
        },
        Effect.mapError((cause) => new EffectOutboxError({ operation: "start-held", cause })),
      ),
      nextClaimableAt: Effect.fnUntraced(
        function* ({ lane, delegateFilter }: ClaimOptions = {}) {
          const now = yield* DateTime.now;
          const host = yield* hostHolds(now, lane);
          const heldByAdmission = admissionHold(now, host, lane);
          // Observability only: note which caps are holding each pending start right now.
          if (lane === undefined || lane === "turns") {
            yield* Effect.gen(function* () {
              const waiting = yield* sql<{
                readonly run_id: string;
                readonly concurrency: number;
                readonly delegated: number;
              }>`
                SELECT
                  json_extract(candidate.payload_json, '$.runId') AS run_id,
                  (${concurrencyHold(now)} AND ${deferrableStart}) AS concurrency,
                  (NOT ${belowDelegatedRunCap(now)}) AS delegated
                FROM orchestration_v2_effect_outbox AS candidate
                WHERE candidate.status = 'pending'
                  AND candidate.effect_type = 'provider-turn.start'
                  AND candidate.available_at <= ${DateTime.formatIso(now)}
              `.pipe(NodeSqliteClient.readOnly, Effect.withTracerEnabled(false));
              for (const row of waiting) {
                if (row.run_id === null) continue;
                const reasons = waitReasons.get(row.run_id) ?? new Set<string>();
                for (const hold of host) reasons.add(hold.reason);
                if (row.concurrency) reasons.add("concurrency");
                if (row.delegated) reasons.add("delegated_cap");
                if (reasons.size === 0) reasons.add("thread_or_worker_busy");
                waitReasons.set(row.run_id, reasons);
                waitObservedAt.set(row.run_id, DateTime.toEpochMillis(now));
              }
              // Cancelled starts are never claimed, so drop the oldest entries past a bound.
              for (const runId of waitReasons.keys()) {
                if (waitReasons.size <= MAX_TRACKED_WAITS) break;
                waitReasons.delete(runId);
                waitObservedAt.delete(runId);
              }
            }).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Failed to observe turn start waits", { cause }),
              ),
            );
          }
          const pacing =
            (lane === undefined || lane === "turns") && isPacing(DateTime.toEpochMillis(now));
          // A held start is overdue, so without a later deadline idle workers would spin on it.
          let retryAt = pacing
            ? Option.some(DateTime.makeUnsafe(nextReleaseAt))
            : Option.none<DateTime.Utc>();
          if (
            (lane === undefined || lane === "turns") &&
            (host.length > 0 || maxConcurrentTurns > 0)
          ) {
            const held = yield* sql<{
              readonly concurrency: number;
              readonly current_count: number;
            }>`
              SELECT (${concurrencyHold(now)}) AS concurrency, ${turnSlotCount()} AS current_count
              FROM orchestration_v2_effect_outbox AS candidate
              WHERE ${claimableCandidatePredicate(host, DateTime.formatIso(now), false, lane, delegateFilter)}
                AND ${heldByAdmission}
              LIMIT 1
            `.pipe(NodeSqliteClient.readOnly, Effect.withTracerEnabled(false));
            if (held[0] !== undefined) {
              const capRetryAt = DateTime.add(now, { milliseconds: retryMs });
              if (Option.isNone(retryAt) || DateTime.isLessThan(capRetryAt, retryAt.value)) {
                retryAt = Option.some(capRetryAt);
              }
              if (releaseIntervalMs > 0) {
                pacedUntil = DateTime.toEpochMillis(now) + retryMs + PACED_DRAIN_MS;
              }
              const holds: AdmissionHold[] = [...host];
              if (held[0].concurrency)
                holds.push({
                  reason: "concurrency",
                  maxConcurrentTurns,
                  currentAtLeast: held[0].current_count,
                });
              const nowMs = DateTime.toEpochMillis(now);
              for (const hold of holds) {
                if (
                  nowMs - (lastDeferLogAt.get(hold.reason) ?? -Infinity) <
                  DEFER_LOG_INTERVAL_MS
                ) {
                  continue;
                }
                lastDeferLogAt.set(hold.reason, nowMs);
                yield* Effect.logWarning("Deferring autonomous turn starts", { ...hold, retryMs });
                yield* Metric.update(
                  Metric.withAttributes(admissionDeferObservations, { reason: hold.reason }),
                  1,
                );
              }
            }
          }
          if (runCap !== undefined && (lane === undefined || lane === "turns")) {
            const nowMs = DateTime.toEpochMillis(now);
            if (nowMs - (lastDeferLogAt.get("delegated") ?? -Infinity) >= DEFER_LOG_INTERVAL_MS) {
              lastDeferLogAt.set("delegated", nowMs);
              // Observability only: a failed snapshot must not prevent the worker from claiming work.
              yield* Effect.gen(function* () {
                const held = yield* sql<{ readonly current_count: number }>`
                  SELECT ${delegatedSlotCount()} AS current_count
                  FROM orchestration_v2_effect_outbox AS candidate
                  WHERE ${claimableCandidatePredicate(host, DateTime.formatIso(now), false, lane, delegateFilter)}
                    AND NOT ${belowDelegatedRunCap(now)}
                  LIMIT 1
                `.pipe(NodeSqliteClient.readOnly, Effect.withTracerEnabled(false));
                if (held[0] !== undefined) {
                  yield* Effect.logWarning("Deferring delegated turn starts", {
                    current: held[0].current_count,
                    max: runCap.max,
                    maxWaitMs: runCap.maxWaitMs,
                  });
                }
              }).pipe(
                Effect.catch((cause) =>
                  Effect.logWarning("Failed to observe delegated turn holds", { cause }),
                ),
              );
            }
          }
          const rows = yield* sql<{ readonly available_at: string | null }>`
            SELECT candidate.available_at AS available_at
            FROM orchestration_v2_effect_outbox AS candidate
            WHERE ${claimableCandidatePredicate(host, undefined, false, lane, delegateFilter)}
              AND ${belowDelegatedRunCap(now)}
              AND NOT ${heldByAdmission}
              AND ${pacing ? sql`NOT ${deferrableStart}` : sql`1 = 1`}
            ORDER BY candidate.available_at, candidate.created_at, candidate.effect_id
            LIMIT 1
          `.pipe(NodeSqliteClient.readOnly, Effect.withTracerEnabled(false));
          const availableAt = rows[0]?.available_at;
          if (availableAt === undefined || availableAt === null) return retryAt;
          const parsed = DateTime.make(availableAt);
          if (Option.isNone(parsed)) {
            return yield* new EffectOutboxError({
              operation: "next-claimable",
              cause: `Invalid available_at timestamp: ${availableAt}`,
            });
          }
          return Option.isSome(retryAt) && DateTime.isLessThan(retryAt.value, parsed.value)
            ? retryAt
            : parsed;
        },
        Effect.mapError((cause) =>
          isEffectOutboxError(cause)
            ? cause
            : new EffectOutboxError({ operation: "next-claimable", cause }),
        ),
      ),
      setResendWaiting: Effect.fn("EffectOutbox.setResendWaiting")(
        function* ({ effectId, workerId, waiting }) {
          // Recovery counts resends that reached startup. Keep the lease while
          // waiting for admission, without spending a crash retry on the wait.
          const rows = yield* sql<{ readonly effect_id: string }>`
            UPDATE orchestration_v2_effect_outbox
            SET attempt_count = ${waiting ? 0 : 1}
            WHERE effect_id = ${effectId} AND status = 'running' AND lease_owner = ${workerId}
              AND attempt_count = ${waiting ? 1 : 0}
            RETURNING effect_id
          `;
          if (!rows.length) return yield* Effect.interrupt;
        },
        (effect, { effectId }) =>
          effect.pipe(
            Effect.mapError(
              (cause) => new EffectOutboxError({ operation: "resend-wait", effectId, cause }),
            ),
          ),
      ),
      succeed: Effect.fn("EffectOutbox.succeed")(
        function* ({ effectId, workerId }) {
          const now = DateTime.formatIso(yield* DateTime.now);
          const rows = yield* sql<{ readonly effect_id: string }>`
            UPDATE orchestration_v2_effect_outbox
            SET
              status = 'succeeded',
              lease_owner = NULL,
              completed_at = ${now},
              updated_at = ${now},
              last_error = NULL
            WHERE effect_id = ${effectId}
              AND status = 'running'
              AND lease_owner = ${workerId}
            RETURNING effect_id
          `;
          if (rows.length === 1) {
            cancellationSignals.delete(effectId);
            yield* signalSettled([effectId]);
            yield* notifyAvailable();
          }
          return rows.length === 1;
        },
        (effect, { effectId }) =>
          effect.pipe(
            Effect.mapError(
              (cause) => new EffectOutboxError({ operation: "succeed", effectId, cause }),
            ),
          ),
      ),
      retry: Effect.fn("EffectOutbox.retry")(
        function* ({ effectId, workerId, error, delayMs }) {
          const now = yield* DateTime.now;
          const nowIso = DateTime.formatIso(now);
          const availableAt = DateTime.formatIso(
            DateTime.add(now, { milliseconds: Math.max(0, delayMs) }),
          );
          const rows = yield* sql<{ readonly effect_type: string }>`
            UPDATE orchestration_v2_effect_outbox
            SET
              status = 'pending',
              available_at = ${availableAt},
              lease_owner = NULL,
              updated_at = ${nowIso},
              last_error = ${error}
            WHERE effect_id = ${effectId}
              AND status = 'running'
              AND lease_owner = ${workerId}
            RETURNING effect_type
          `;
          if (rows.length === 1) {
            cancellationSignals.delete(effectId);
            // Only turn starts record a wait, so other effects must not take up the bound.
            if (rows[0]?.effect_type === "provider-turn.start") {
              retryDelays.set(effectId, Math.max(0, delayMs));
              // Cancelled effects are never claimed, so drop the oldest entries past a bound.
              for (const staleId of retryDelays.keys()) {
                if (retryDelays.size <= MAX_TRACKED_WAITS) break;
                retryDelays.delete(staleId);
              }
            }
            yield* notifyAvailable();
          }
          return rows.length === 1;
        },
        (effect, { effectId }) =>
          effect.pipe(
            Effect.mapError(
              (cause) => new EffectOutboxError({ operation: "retry", effectId, cause }),
            ),
          ),
      ),
      fail: Effect.fn("EffectOutbox.fail")(
        function* ({ effectId, workerId, error }) {
          const now = DateTime.formatIso(yield* DateTime.now);
          const rows = yield* sql<{ readonly effect_id: string }>`
            UPDATE orchestration_v2_effect_outbox
            SET
              status = 'failed',
              lease_owner = NULL,
              completed_at = ${now},
              updated_at = ${now},
              last_error = ${error}
            WHERE effect_id = ${effectId}
              AND status = 'running'
              AND lease_owner = ${workerId}
            RETURNING effect_id
          `;
          if (rows.length === 1) {
            cancellationSignals.delete(effectId);
            yield* signalSettled([effectId]);
            yield* notifyAvailable();
          }
          return rows.length === 1;
        },
        (effect, { effectId }) =>
          effect.pipe(
            Effect.mapError(
              (cause) => new EffectOutboxError({ operation: "fail", effectId, cause }),
            ),
          ),
      ),
      pruneSettled: Effect.gen(function* () {
        const cutoff = DateTime.formatIso(
          DateTime.subtractDuration(yield* DateTime.now, SETTLED_EFFECT_RETENTION),
        );
        // Live continuations retain their preceding intent's cumulative crash budget.
        // Separate batch statements release the write lock between batches.
        const deleteBatch = sql<{ readonly effect_id: string }>`
          DELETE FROM orchestration_v2_effect_outbox
          WHERE rowid IN (
            SELECT rowid
            FROM orchestration_v2_effect_outbox
            WHERE status IN ('succeeded', 'cancelled')
              AND completed_at < ${cutoff}
              AND NOT (
                effect_type = 'provider-runtime.continue'
                AND EXISTS (
                  SELECT 1 FROM orchestration_v2_projection_runs AS recovery_run
                  WHERE recovery_run.thread_id = orchestration_v2_effect_outbox.thread_id
                    AND recovery_run.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
                    AND json_extract(recovery_run.payload_json, '$.restartContinuationOfRunId') =
                      json_extract(orchestration_v2_effect_outbox.payload_json, '$.sourceRunId')
                )
              )
            LIMIT ${PRUNE_BATCH_SIZE}
          )
          RETURNING effect_id
        `;
        let pruned = 0;
        while (true) {
          const deleted = (yield* deleteBatch).length;
          pruned += deleted;
          if (deleted < PRUNE_BATCH_SIZE) {
            yield* Effect.logInfo("Settled effects pruning completed", {
              deletedEffectCount: pruned,
            });
            return pruned;
          }
          yield* Effect.yieldNow;
        }
      }).pipe(
        Effect.mapError((cause) => new EffectOutboxError({ operation: "prune-settled", cause })),
      ),
    };

    return service;
  }),
);

export const layerPruneWorker = Layer.effectDiscard(
  Effect.gen(function* () {
    const outbox = yield* EffectOutboxV2;
    yield* forkParked(
      outbox.pruneSettled.pipe(
        Effect.catch((cause) => Effect.logWarning("Failed to prune settled effects", { cause })),
        Effect.repeat(Schedule.spaced(Duration.hours(1))),
      ),
    );
  }),
);
