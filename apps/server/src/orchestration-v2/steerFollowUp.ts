import {
  CommandId,
  type ModelSelection,
  type OrchestrationV2Command,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import type { OrchestrationEffectRequestV2, OrchestrationEffectV2 } from "./EffectOutbox.ts";

export function makeSteerFollowUp({
  effect,
  request,
  message,
  run,
  modelSelection = message.delegatedCompletion === undefined ? undefined : run.modelSelection,
}: {
  readonly effect: Pick<OrchestrationEffectV2, "id" | "threadId">;
  readonly request: Extract<OrchestrationEffectRequestV2, { type: "provider-turn.steer" }>;
  readonly message: OrchestrationV2ConversationMessage;
  readonly run: OrchestrationV2Run;
  readonly modelSelection?: ModelSelection;
}): Extract<OrchestrationV2Command, { type: "message.dispatch" }> {
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`command:steer-follow-up:${effect.id}`),
    threadId: effect.threadId,
    messageId: message.id,
    steerFollowUpOfRunId: run.id,
    ...(request.steerFollowUpAfterRunOrdinal === undefined
      ? {}
      : { steerFollowUpAfterRunOrdinal: request.steerFollowUpAfterRunOrdinal }),
    text: message.text,
    ...(message.context ? { context: message.context } : {}),
    attachments: message.attachments,
    ...(modelSelection === undefined ? {} : { modelSelection }),
    dispatchMode: { type: "queue_after_active" },
    createdBy: message.createdBy,
    creationSource: message.creationSource,
    ...(message.delegatedCompletion === undefined
      ? {}
      : { delegatedCompletion: message.delegatedCompletion }),
    ...(message.notification === undefined ? {} : { notification: message.notification }),
    ...(message.scheduledTaskId === undefined ? {} : { scheduledTaskId: message.scheduledTaskId }),
    ...(message.senderThreadId === undefined ? {} : { senderThreadId: message.senderThreadId }),
    ...(message.linkedSender === undefined ? {} : { linkedSender: message.linkedSender }),
  };
}
