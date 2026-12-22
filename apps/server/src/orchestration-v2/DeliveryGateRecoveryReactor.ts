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

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

  const handle: DeliveryGateRecoveryReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (event.type !== "message.updated") return;
      const message = event.payload;
      if (message.role !== "assistant" || message.streaming) return;
      const blocked = parseBlockedDeliveryPrefix(message.text);
      if (blocked === null) return;

      const { thread, runs, messages } = yield* projections.getThreadRecords(event.threadId, [
        "runs",
        "messages",
      ]);
      if (
        thread.archivedAt !== null ||
        thread.deletedAt !== null ||
        thread.lineage.parentThreadId !== null
      ) {
        return;
      }

      // Max 1 automatic re-drive per blocked turn: never re-drive a turn that was
      // already started by delivery-gate recovery.
      const sourceRun =
        message.runId === null ? undefined : runs.find((run) => run.id === message.runId);
      if (sourceRun?.userMessageId?.startsWith(RECOVERY_MESSAGE_PREFIX)) {
        return;
      }

      const key = `${event.threadId}:${message.id}`;
      const recoveryMessageId = MessageId.make(`${RECOVERY_MESSAGE_PREFIX}${key}`);
      if (
        messages.some((existing) => existing.id === recoveryMessageId) ||
        runs.some((run) => run.userMessageId === recoveryMessageId)
      ) {
        return;
      }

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
        event.type === "message.updated"
          ? threadReactions.run(event.threadId, handle(event))
          : Effect.void,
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
