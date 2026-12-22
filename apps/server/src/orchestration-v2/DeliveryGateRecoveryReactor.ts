import { CommandId, type OrchestrationV2DomainEvent, type ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as KeyedLock from "@t3tools/shared/KeyedLock";

import { forkParked } from "../serverActivation.ts";
import {
  RECOVERY_MESSAGE_PREFIX,
  recoveryMessageId,
  recoveryStillCurrent,
} from "./DeliveryGateRecovery.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const DELIVERY_GATE_BLOCKED_RE = /^\[DELIVERY_GATE_BLOCKED reason=([^\s\]]+) action=([^\s\]]+)\]/;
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
    `直前の回答は配信ゲート（DELIVERY_GATE_BLOCKED reason=${reason} action=recovery）により配信が保留されました。`,
    "未検証の状態・完了・反映・決定の断定表現や形式違反を取り除き、実際に確認した事実と根拠のみに基づいて、日本語で最終回答を書き直して再送信してください。",
  ].join("\n");
}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

  const handle: DeliveryGateRecoveryReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (event.type !== "run.updated" || event.payload.status !== "completed") return;
      const sourceRun = event.payload;
      if (sourceRun.userMessageId?.startsWith(RECOVERY_MESSAGE_PREFIX)) return;

      const messageId = recoveryMessageId(event.threadId, sourceRun);
      const { thread, runs, messages, turnItems } = yield* projections.getThreadRecords(
        event.threadId,
        ["runs", "messages", "turnItems"],
        {
          runStatuses: ["queued", "preparing", "starting", "running", "waiting"],
          includeLatestExecutedRun: true,
          messageRunIds: [sourceRun.id],
          messageRoles: ["assistant"],
          turnItemRunIds: [sourceRun.id],
          turnItemTypes: ["assistant_message"],
        },
      );
      if (
        thread.archivedAt !== null ||
        thread.deletedAt !== null ||
        thread.lineage.parentThreadId !== null ||
        !recoveryStillCurrent(event.threadId, runs, messageId)
      ) {
        return;
      }

      // Select the last root reply before inspecting the gate. A later clean
      // answer supersedes a blocked intermediate, even in the same provider turn.
      // Turn items have a timeline ordinal, unlike messages whose timestamps can tie.
      const item = turnItems.findLast(
        (entry) =>
          entry.type === "assistant_message" &&
          (entry.nodeId === null || entry.nodeId === sourceRun.rootNodeId),
      );
      const message =
        item?.type === "assistant_message"
          ? messages.find((entry) => entry.id === item.messageId)
          : messages.findLast(
              (entry) => entry.nodeId === null || entry.nodeId === sourceRun.rootNodeId,
            );
      if (message === undefined || message.streaming) return;
      if (
        item?.type === "assistant_message" &&
        (item.status !== "completed" ||
          item.streaming ||
          item.delivery === "async" ||
          item.phase === "commentary" ||
          item.phase === "partial_answer")
      ) {
        return;
      }
      const blocked = parseBlockedDeliveryPrefix(message.text);
      if (blocked === null) return;

      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`${RECOVERY_COMMAND_PREFIX}${event.threadId}:${sourceRun.id}`),
        threadId: event.threadId,
        messageId,
        text: buildRecoveryPrompt(blocked.reason),
        attachments: [],
        dispatchMode: { type: "start_immediately" },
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
        event.type === "run.updated" && event.payload.status === "completed"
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
