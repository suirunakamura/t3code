// oxlint-disable effecttsgo/node-builtin-import -- synchronous/Promise-based delivery gate helper
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const DEFAULT_SCRIPT = NodePath.join(
  NodeOS.homedir(),
  ".t3",
  "ops-main",
  "ops",
  "t3",
  "t3_assistant_finalize_gate.sh",
);

const ENV_PATH = "T3_WORKSPACE_ASSISTANT_FINALIZE_GATE";
const DEFAULT_RECEIPTS_DIR = NodePath.join(
  NodeOS.homedir(),
  ".t3",
  "ops-state",
  "material-claim-receipts",
);
const ENV_RECEIPTS_DIR = "T3_MATERIAL_CLAIM_RECEIPTS_DIR";

export type GateResult =
  | { readonly kind: "unchanged" }
  | {
      readonly kind: "applied";
      readonly text: string;
      readonly allow: boolean;
      readonly reason?: string;
      readonly action?: string;
      readonly requestedClaimTypes?: ReadonlyArray<string>;
      readonly repairGuidance?: ReadonlyArray<string>;
      /** Gate rewrote unverified claims into observational wording that re-passed the gate. */
      readonly observational?: boolean;
    };

export interface WorkspaceAssistantDeliveryGateOptions {
  readonly messageId?: string | null;
  readonly providerTurnId?: string | null;
  readonly userPrompt?: string | null;
  readonly materialClaimReceipts?: Readonly<Record<string, unknown>> | null;
}

/** Fields the gate reads. A completed assistant turn item satisfies this. */
export interface AssistantDeliveryGateInput {
  readonly threadId: string;
  readonly runId?: string | null;
  readonly text: string;
  readonly streaming: boolean;
  readonly status: string;
}

export interface AssistantDeliveryRequest {
  readonly threadId: string;
  readonly messageId: string;
  readonly sourceText: string;
  readonly runId: string | null;
  readonly providerTurnId: string | null;
  readonly userPrompt?: string | null;
  readonly materialClaimReceipts?: Readonly<Record<string, unknown>> | null;
}

const DELIVERY_GATE_BLOCKED_PREFIX = "[DELIVERY_GATE_BLOCKED ";
const DELIVERY_CACHE_LIMIT = 256;
const HUMAN_HANDBACK_GUIDANCE =
  "When the thread continues, carry out the next authorized action you can take. Ask the user only for the specific action or decision that requires them, and explain why.";

function failClosedBlockedDeliveryText(
  text: string,
  gated: {
    readonly reason?: string;
    readonly action?: string;
    readonly repairGuidance?: ReadonlyArray<string>;
  },
): string {
  const reason = gated.reason ?? "denied";
  const action = gated.action ?? "recovery";
  const alreadyBlocked = text.startsWith(DELIVERY_GATE_BLOCKED_PREFIX);
  const blockedText = alreadyBlocked
    ? text
    : `[DELIVERY_GATE_BLOCKED reason=${reason} action=${action}]\n\n${text}`;
  const guidance = (gated.repairGuidance ?? [])
    .map((entry) => entry.replace(/\s+/g, " ").trim())
    .filter(Boolean);
  if (guidance.length === 0) return blockedText;

  const markerEnd = /\r\n?|\n/.exec(blockedText)?.index ?? blockedText.length;
  const remainder = blockedText.slice(markerEnd);
  const body = remainder.replace(/^(?:\r\n?|\n){1,2}/, "");
  if (alreadyBlocked && /^Repair guidance:(?:\r\n?|\n)- /.test(body)) return blockedText;

  const section = `\n\nRepair guidance:\n${guidance.map((entry) => `- ${entry}`).join("\n")}`;
  return `${blockedText.slice(0, markerEnd)}${section}\n\n${body}`;
}

/** Text to persist for one gate result, including a fail-closed denial prefix. */
export function assistantDeliveryText(sourceText: string, gated: GateResult): string {
  if (gated.kind !== "applied") return sourceText;
  if (gated.allow) return gated.text;
  // Retry turn: the gate already rewrote unverified claims as observations and
  // re-checked that body. Deliver it without the raw BLOCKED prefix.
  if (gated.observational === true) return gated.text;
  return failClosedBlockedDeliveryText(gated.text, gated);
}

function resolveGateScript(): string | null {
  const fromEnv = process.env[ENV_PATH]?.trim();
  if (fromEnv) {
    try {
      NodeFS.accessSync(fromEnv, NodeFS.constants.X_OK);
      return fromEnv;
    } catch {
      return null;
    }
  }
  try {
    NodeFS.accessSync(DEFAULT_SCRIPT, NodeFS.constants.X_OK);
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

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function sanitizeReceiptKey(raw: string): string | null {
  const trimmed = raw.trim();
  if (trimmed === "" || trimmed.includes("..")) return null;
  return trimmed.replace(/[:/\\]/g, "_");
}

function readReceiptBundleFile(filePath: string): Record<string, unknown> | undefined {
  try {
    const raw = NodeFS.readFileSync(filePath, "utf8");
    const parsed: unknown = JSON.parse(raw);
    if (!isPlainRecord(parsed) || Object.keys(parsed).length === 0) return undefined;
    return parsed;
  } catch {
    return undefined;
  }
}

function resolveMaterialClaimReceipts(
  item: Pick<AssistantDeliveryGateInput, "threadId" | "runId">,
  options?: WorkspaceAssistantDeliveryGateOptions,
): Readonly<Record<string, unknown>> | undefined {
  if (
    isPlainRecord(options?.materialClaimReceipts) &&
    Object.keys(options.materialClaimReceipts).length > 0
  ) {
    return options.materialClaimReceipts;
  }
  const dir = process.env[ENV_RECEIPTS_DIR]?.trim() || DEFAULT_RECEIPTS_DIR;
  const candidates: Array<string> = [];
  if (typeof item.runId === "string") {
    const runKey = sanitizeReceiptKey(item.runId);
    if (runKey !== null) candidates.push(NodePath.join(dir, `${runKey}.json`));
  }
  const threadKey = sanitizeReceiptKey(item.threadId);
  if (threadKey !== null) candidates.push(NodePath.join(dir, `${threadKey}.json`));
  for (const candidate of candidates) {
    const bundle = readReceiptBundleFile(candidate);
    if (bundle !== undefined) return bundle;
  }
  return undefined;
}

function stringArrayOption(value: unknown): ReadonlyArray<string> | undefined {
  if (!Array.isArray(value)) return undefined;
  const items = value
    .filter((entry): entry is string => typeof entry === "string")
    .map((entry) => entry.trim())
    .filter(Boolean);
  return items.length > 0 ? items : undefined;
}

function parseGateStdout(stdout: string): {
  text: string;
  allow: boolean;
  reason?: string;
  action?: string;
  requestedClaimTypes?: ReadonlyArray<string>;
  repairGuidance?: ReadonlyArray<string>;
  observational?: boolean;
} | null {
  const trimmed = stdout.trim();
  if (trimmed === "") return null;
  try {
    const parsed = JSON.parse(trimmed) as {
      text?: unknown;
      delivery_form?: unknown;
      verdict?: {
        allow?: unknown;
        reason?: unknown;
        action?: unknown;
        requested_claim_types?: unknown;
        repair_guidance?: unknown;
      };
      response_shape?: {
        repair_guidance?: unknown;
      };
    };
    if (typeof parsed.text !== "string") return null;
    const reason = typeof parsed.verdict?.reason === "string" ? parsed.verdict.reason : undefined;
    const action = typeof parsed.verdict?.action === "string" ? parsed.verdict.action : undefined;
    const requestedClaimTypes = stringArrayOption(parsed.verdict?.requested_claim_types);
    const shapeGuidance = stringArrayOption(parsed.response_shape?.repair_guidance);
    const repairGuidance =
      stringArrayOption(parsed.verdict?.repair_guidance) ??
      (reason === "machine_owned_choice_handback" || reason === "false_human_handback"
        ? [HUMAN_HANDBACK_GUIDANCE, ...(shapeGuidance ?? [])]
        : shapeGuidance);
    return {
      text: parsed.text,
      allow: parsed.verdict?.allow === true,
      ...(parsed.delivery_form === "observational" ? { observational: true } : {}),
      ...(reason === undefined ? {} : { reason }),
      ...(action === undefined ? {} : { action }),
      ...(requestedClaimTypes === undefined ? {} : { requestedClaimTypes }),
      ...(repairGuidance === undefined ? {} : { repairGuidance }),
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
    ...(parsed.observational === true ? { observational: true } : {}),
    ...(parsed.reason === undefined ? {} : { reason: parsed.reason }),
    ...(parsed.action === undefined ? {} : { action: parsed.action }),
    ...(parsed.requestedClaimTypes === undefined
      ? {}
      : { requestedClaimTypes: parsed.requestedClaimTypes }),
    ...(parsed.repairGuidance === undefined ? {} : { repairGuidance: parsed.repairGuidance }),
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
  item: AssistantDeliveryGateInput,
  options?: WorkspaceAssistantDeliveryGateOptions,
): Promise<GateResult> {
  if (item.streaming || item.status !== "completed") {
    return Promise.resolve({ kind: "unchanged" });
  }
  const script = resolveGateScript();
  if (script === null) return Promise.resolve({ kind: "unchanged" });
  const messageId = presentOption(options?.messageId);
  const providerTurnId = presentOption(options?.providerTurnId);
  const userPrompt = presentOption(options?.userPrompt);
  const materialClaimReceipts = resolveMaterialClaimReceipts(item, options);
  const payload = JSON.stringify({
    threadId: item.threadId,
    runId: item.runId ?? undefined,
    ...(messageId === undefined ? {} : { messageId }),
    ...(providerTurnId === undefined ? {} : { providerTurnId }),
    ...(userPrompt === undefined ? {} : { userPrompt }),
    ...(materialClaimReceipts === undefined ? {} : { materialClaimReceipts }),
    text: item.text,
    feasibilityTier: "UNKNOWN",
  });
  return runGateScript(script, item.text, payload);
}

interface GatedAssistantDelivery {
  readonly sourceText: string;
  readonly text: string;
  readonly userPrompt: string | undefined;
}

function deliveryCacheKey(threadId: string, messageId: string): string {
  return `${threadId.length}:${threadId}\n${messageId}`;
}

function sameDelivery(
  entry: GatedAssistantDelivery,
  sourceText: string,
  userPrompt: string | undefined,
): boolean {
  if (entry.sourceText !== sourceText && entry.text !== sourceText) return false;
  return entry.userPrompt === userPrompt || userPrompt === undefined;
}

export interface AssistantDeliveryCache {
  /**
   * Gated text for one completed assistant message. A second event for the same
   * message reuses it, whether the turn item or the message record arrived first.
   */
  readonly textFor: (input: AssistantDeliveryRequest) => Promise<string>;
}

/** Bounded single-flight cache. One server ingestor holds one of these. */
export function createAssistantDeliveryCache(): AssistantDeliveryCache {
  const entries = new Map<string, GatedAssistantDelivery>();
  const inflight = new Map<string, Promise<GatedAssistantDelivery>>();

  const remember = (key: string, entry: GatedAssistantDelivery) => {
    entries.delete(key);
    entries.set(key, entry);
    while (entries.size > DELIVERY_CACHE_LIMIT) {
      const oldest = entries.keys().next().value;
      if (oldest === undefined) return;
      entries.delete(oldest);
    }
  };

  const recall = (key: string): GatedAssistantDelivery | undefined => {
    const entry = entries.get(key);
    if (entry === undefined) return undefined;
    entries.delete(key);
    entries.set(key, entry);
    return entry;
  };

  const textFor = (input: AssistantDeliveryRequest): Promise<string> => {
    const key = deliveryCacheKey(input.threadId, input.messageId);
    const userPrompt = presentOption(input.userPrompt);
    const cached = recall(key);
    if (cached !== undefined && sameDelivery(cached, input.sourceText, userPrompt)) {
      return Promise.resolve(cached.text);
    }
    const pending = inflight.get(key);
    if (pending !== undefined) {
      return pending.then((entry) => {
        if (sameDelivery(entry, input.sourceText, userPrompt)) return entry.text;
        if (inflight.get(key) === pending) inflight.delete(key);
        return textFor(input);
      });
    }
    const run = applyWorkspaceAssistantDeliveryGate(
      {
        threadId: input.threadId,
        runId: input.runId,
        text: input.sourceText,
        streaming: false,
        status: "completed",
      },
      {
        messageId: input.messageId,
        providerTurnId: input.providerTurnId,
        ...(userPrompt === undefined ? {} : { userPrompt }),
        ...(input.materialClaimReceipts === undefined
          ? {}
          : { materialClaimReceipts: input.materialClaimReceipts }),
      },
    ).then((gated) => {
      const entry = {
        sourceText: input.sourceText,
        text: assistantDeliveryText(input.sourceText, gated),
        userPrompt,
      };
      remember(key, entry);
      return entry;
    });
    inflight.set(key, run);
    return run
      .finally(() => {
        if (inflight.get(key) === run) inflight.delete(key);
      })
      .then((entry) => entry.text);
  };

  return { textFor };
}
