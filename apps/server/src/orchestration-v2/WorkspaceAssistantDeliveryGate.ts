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
  | {
      readonly kind: "applied";
      readonly text: string;
      readonly allow: boolean;
      readonly reason?: string;
      readonly action?: string;
    };

export interface WorkspaceAssistantDeliveryGateOptions {
  readonly providerTurnId?: string | null;
  readonly userPrompt?: string | null;
}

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

function presentOption(value: string | null | undefined): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed === "" ? undefined : trimmed;
}

function parseGateStdout(stdout: string): {
  text: string;
  allow: boolean;
  reason?: string;
  action?: string;
} | null {
  const trimmed = stdout.trim();
  if (trimmed === "") return null;
  try {
    const parsed = JSON.parse(trimmed) as {
      text?: unknown;
      verdict?: { allow?: unknown; reason?: unknown; action?: unknown };
    };
    if (typeof parsed.text !== "string") return null;
    const reason = typeof parsed.verdict?.reason === "string" ? parsed.verdict.reason : undefined;
    const action = typeof parsed.verdict?.action === "string" ? parsed.verdict.action : undefined;
    return {
      text: parsed.text,
      allow: parsed.verdict?.allow === true,
      ...(reason === undefined ? {} : { reason }),
      ...(action === undefined ? {} : { action }),
    };
  } catch {
    return null;
  }
}

function gateStdout(stdout: string | Buffer | undefined): string {
  if (typeof stdout === "string") return stdout;
  if (Buffer.isBuffer(stdout)) return stdout.toString("utf8");
  return "";
}

/**
 * ``t3_thread_delivery_gate.py`` exits 1 when ``verdict.allow`` is false and still
 * prints JSON on stdout. ``execFile`` sets ``error.code`` to that numeric status.
 * Drop the output only when the script is missing, the child is killed, or stdout
 * is not JSON.
 */
function discardGateStdout(
  error: {
    readonly code?: string | number | null;
    readonly killed?: boolean;
    readonly signal?: string | null;
  } | null,
): boolean {
  if (error == null) return false;
  if (error.code === "ENOENT") return true;
  if (error.killed === true) return true;
  return typeof error.signal === "string" && error.signal.length > 0;
}

function appliedGateResult(
  itemText: string,
  parsed: NonNullable<ReturnType<typeof parseGateStdout>>,
): GateResult {
  if (parsed.text === itemText && parsed.allow) return { kind: "unchanged" };
  return {
    kind: "applied",
    text: parsed.text,
    allow: parsed.allow,
    ...(parsed.reason === undefined ? {} : { reason: parsed.reason }),
    ...(parsed.action === undefined ? {} : { action: parsed.action }),
  };
}

function runGateScript(script: string, itemText: string, payload: string): Promise<GateResult> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (result: GateResult) => {
      if (settled) return;
      settled = true;
      resolve(result);
    };
    try {
      const child = NodeChildProcess.execFile(
        script,
        [],
        {
          encoding: "utf8",
          timeout: 120_000,
          maxBuffer: 8 * 1024 * 1024,
        },
        (error, stdout) => {
          if (discardGateStdout(error)) {
            finish({ kind: "unchanged" });
            return;
          }
          const parsed = parseGateStdout(gateStdout(stdout));
          finish(parsed === null ? { kind: "unchanged" } : appliedGateResult(itemText, parsed));
        },
      );
      child.stdin?.on("error", () => {});
      child.stdin?.write(payload);
      child.stdin?.end();
    } catch {
      finish({ kind: "unchanged" });
    }
  });
}

/** Optional UIR delivery gate via workspace ``t3_assistant_finalize_gate.sh``. */
export function applyWorkspaceAssistantDeliveryGate(
  item: Extract<OrchestrationV2TurnItem, { type: "assistant_message" }>,
  options?: WorkspaceAssistantDeliveryGateOptions,
): Promise<GateResult> {
  if (item.streaming || item.status !== "completed") {
    return Promise.resolve({ kind: "unchanged" });
  }
  const script = resolveGateScript();
  if (script === null) return Promise.resolve({ kind: "unchanged" });
  const providerTurnId = presentOption(options?.providerTurnId);
  const userPrompt = presentOption(options?.userPrompt);
  const payload = JSON.stringify({
    threadId: item.threadId,
    runId: item.runId ?? undefined,
    ...(providerTurnId === undefined ? {} : { providerTurnId }),
    ...(userPrompt === undefined ? {} : { userPrompt }),
    text: item.text,
    feasibilityTier: "UNKNOWN",
  });
  return runGateScript(script, item.text, payload);
}
