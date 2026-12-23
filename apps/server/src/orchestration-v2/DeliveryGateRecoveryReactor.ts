import {
  CommandId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as KeyedLock from "@t3tools/shared/KeyedLock";

import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const DELIVERY_GATE_BLOCKED_RE = /^\[DELIVERY_GATE_BLOCKED reason=([^\s\]]+) action=([^\s\]]+)\]/;
const RECOVERY_MESSAGE_PREFIX = "message:delivery-gate-recovery:";
const RECOVERY_COMMAND_PREFIX = "server:delivery-gate-recovery:";

export class DeliveryGateRecoveryReactor extends Context.Service<
  DeliveryGateRecoveryReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/DeliveryGateRecoveryReactor") {}

function parseBlockedDeliveryPrefix(text: string): { reason: string; action: string } | null {
  const match = DELIVERY_GATE_BLOCKED_RE.exec(text);
  if (match === null) return null;
  const reason = match[1];
  const action = match[2];
  if (reason === undefined || action === undefined || action !== "recovery") return null;
  return { reason, action };
}

function buildRecoveryPrompt(reason: string): string {
  return [
    "[T3 Code サーバーの自動処理] これは利用者の発言ではありません。利用者は何も新しく依頼していません。配信ゲートがサーバー側から自動で送った再送指示です。利用者へのお知らせとして扱わず、この文面に言及せずに、元の依頼への最終回答だけを書いてください。",
    `直前の回答は配信ゲート（DELIVERY_GATE_BLOCKED reason=${reason} action=recovery）により配信が保留されました。`,
    "未検証の状態・完了・反映・決定の断定表現や形式違反を取り除き、実際に確認した事実と根拠のみに基づいて、日本語で最終回答を書き直して再送信してください。",
  ].join("\n");
}

function isRecoveryTrigger(
  event: OrchestrationV2DomainEvent,
): event is Extract<OrchestrationV2DomainEvent, { type: "message.updated" | "run.updated" }> {
  if (event.type === "run.updated") return event.payload.status === "completed";
  return (
    event.type === "message.updated" &&
    event.payload.role === "assistant" &&
    !event.payload.streaming &&
    parseBlockedDeliveryPrefix(event.payload.text) !== null
  );
}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

  const handle: DeliveryGateRecoveryReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (!isRecoveryTrigger(event)) return;

      const runId = event.type === "run.updated" ? event.payload.id : event.payload.runId;
      // Every finished turn reaches here, so read only the latest run and the
      // source run's messages, never the thread's whole history.
      const { thread, runs, messages } = yield* projections.getThreadRecords(
        event.threadId,
        ["runs", "messages"],
        { latestRunLimit: 1, messageRunIds: runId === null ? [] : [runId] },
      );
      if (
        thread.archivedAt !== null ||
        thread.deletedAt !== null ||
        thread.lineage.parentThreadId !== null
      ) {
        return;
      }

      // Recover only the latest run, and only once it has finished. A blocked
      // message in the middle of a turn is not the answer, and a later turn
      // (running or queued) means the thread has already moved on.
      const sourceRun = runs.find((run) => run.id === runId);
      if (runId !== null && sourceRun?.status !== "completed") return;

      // Only the turn's last assistant message counts as its answer.
      const message =
        runId === null
          ? event.type === "message.updated"
            ? event.payload
            : undefined
          : messages.filter((entry) => entry.role === "assistant").at(-1);
      if (message === undefined || message.streaming) return;
      const blocked = parseBlockedDeliveryPrefix(message.text);
      if (blocked === null) return;

      // Max 1 automatic re-drive per blocked turn: never re-drive a turn that was
      // already started by delivery-gate recovery.
      if (sourceRun?.userMessageId?.startsWith(RECOVERY_MESSAGE_PREFIX)) {
        return;
      }

      // The command id is deterministic, so a repeated event dispatches once.
      const key = `${event.threadId}:${message.id}`;
      const recoveryMessageId = MessageId.make(`${RECOVERY_MESSAGE_PREFIX}${key}`);

      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`${RECOVERY_COMMAND_PREFIX}${key}`),
        threadId: event.threadId,
        messageId: recoveryMessageId,
        text: buildRecoveryPrompt(blocked.reason),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("delivery gate recovery re-drive failed", {
            threadId: event.threadId,
            cause,
          }),
        ),
      ),
  );

  const start: DeliveryGateRecoveryReactor["Service"]["start"] = Effect.fn(
    "DeliveryGateRecoveryReactor.start",
  )(function* () {
    const threadReactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) =>
        isRecoveryTrigger(event) ? threadReactions.run(event.threadId, handle(event)) : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("delivery gate recovery event stream failed", { cause }),
        ),
      ),
    );
  });

  return { start, handle } satisfies DeliveryGateRecoveryReactor["Service"];
});

export const layer = Layer.effect(DeliveryGateRecoveryReactor, make);
