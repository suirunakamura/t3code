import { MessageId, type OrchestrationV2Run, type ThreadId } from "@t3tools/contracts";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";

import { isActiveRun } from "./CommandPolicy.ts";

export const RECOVERY_MESSAGE_PREFIX = "message:delivery-gate-recovery:";

export function recoveryMessageId(threadId: ThreadId, run: OrchestrationV2Run) {
  return MessageId.make(`${RECOVERY_MESSAGE_PREFIX}${threadId}:${run.id}`);
}

// A recovery prompt refers to the immediately preceding answer. Never queue it
// behind newer work or jump ahead of an existing (possibly held) queue.
export function recoveryStillCurrent(
  threadId: ThreadId,
  runs: ReadonlyArray<OrchestrationV2Run>,
  messageId: MessageId,
): boolean {
  const latest = latestExecutedRun(runs);
  return (
    latest?.status === "completed" &&
    recoveryMessageId(threadId, latest) === messageId &&
    !runs.some(
      (run) => isActiveRun(run) || run.status === "queued" || run.userMessageId === messageId,
    )
  );
}
