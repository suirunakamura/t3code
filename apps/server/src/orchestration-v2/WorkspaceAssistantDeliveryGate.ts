import type { OrchestrationV2TurnItem } from "@t3tools/contracts";
import * as NodeChildProcess from "node:child_process";
import * as NodeFs from "node:fs";
import * as NodeOs from "node:os";
import * as NodePath from "node:path";

const DEFAULT_SCRIPT = NodePath.join(
  NodeOs.homedir(),
  ".t3",
  "ops-main",
  "ops",
  "t3",
  "t3_assistant_finalize_gate.sh",
);

const ENV_PATH = "T3_WORKSPACE_ASSISTANT_FINALIZE_GATE";

export type GateResult =
  | { readonly kind: "unchanged" }
  | { readonly kind: "applied"; readonly text: string; readonly allow: boolean };

function resolveGateScript(): string | null {
  const fromEnv = process.env[ENV_PATH]?.trim();
  if (fromEnv) {
    try {
      NodeFs.accessSync(fromEnv, NodeFs.constants.X_OK);
      return fromEnv;
    } catch {
      return null;
    }
  }
  try {
    NodeFs.accessSync(DEFAULT_SCRIPT, NodeFs.constants.X_OK);
    return DEFAULT_SCRIPT;
  } catch {
    return null;
  }
}

function parseGateStdout(stdout: string): { text: string; allow: boolean } | null {
  const trimmed = stdout.trim();
  if (trimmed === "") return null;
  try {
    const parsed = JSON.parse(trimmed) as {
      text?: string;
      verdict?: { allow?: boolean };
    };
    const text = typeof parsed.text === "string" ? parsed.text : null;
    const allow = parsed.verdict?.allow === true;
    if (text === null) return null;
    return { text, allow };
  } catch {
    return null;
  }
}

/** Optional UIR delivery gate via workspace ``t3_assistant_finalize_gate.sh``. */
export function applyWorkspaceAssistantDeliveryGate(
  item: Extract<OrchestrationV2TurnItem, { type: "assistant_message" }>,
): GateResult {
  if (item.streaming || item.status !== "completed") {
    return { kind: "unchanged" };
  }
  const script = resolveGateScript();
  if (script === null) return { kind: "unchanged" };
  const payload = {
    threadId: item.threadId,
    runId: item.runId ?? undefined,
    text: item.text,
    feasibilityTier: "UNKNOWN",
  };
  const input = JSON.stringify(payload);
  const result = NodeChildProcess.spawnSync(script, [], {
    input,
    encoding: "utf8",
    maxBuffer: 8 * 1024 * 1024,
    timeout: 120_000,
  });
  if (result.error !== undefined || result.signal !== null) {
    return { kind: "unchanged" };
  }
  const parsed = parseGateStdout(result.stdout);
  if (parsed === null) {
    return { kind: "unchanged" };
  }
  if (parsed.text === item.text && parsed.allow) {
    return { kind: "unchanged" };
  }
  return { kind: "applied", text: parsed.text, allow: parsed.allow };
}