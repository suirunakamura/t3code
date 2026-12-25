// Opt-in: T3_SQLITE_OUTPUT_SPILL_THRESHOLD_BYTES moves large output of ended commands out of
// SQLite into <stateDir>/blobs/tool-output/<sha256>. Unset or invalid, writes are unchanged.
// Restoring works without the variable, so turning it off again loses nothing.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { commandIndicatesFailure, toolOutputImages } from "@t3tools/shared/toolOutput";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { ServerConfig } from "../config.ts";

export const SPILL_THRESHOLD_ENV = "T3_SQLITE_OUTPUT_SPILL_THRESHOLD_BYTES";
export const SPILL_PREVIEW_ENV = "T3_SQLITE_OUTPUT_SPILL_PREVIEW_BYTES";
const MIN_THRESHOLD_BYTES = 4096;
const DEFAULT_PREVIEW_BYTES = 4096;

export const SPILLED_OUTPUT_UNAVAILABLE_MARKER =
  "\n[Only a preview is shown: the full output file is missing or damaged.]";

const byteSetting = (name: string) =>
  Effect.gen(function* () {
    const bytes = Number((yield* Config.String(name).pipe(Config.withDefault(""))).trim());
    return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : undefined;
  }).pipe(Effect.orElseSucceed(() => undefined));

const sha256Of = (bytes: Buffer) => NodeCrypto.createHash("sha256").update(bytes).digest("hex");

/** The first `maxBytes` of UTF-8, without cutting a character. */
function utf8Head(bytes: Buffer, maxBytes: number): string {
  let end = Math.min(maxBytes, bytes.length);
  while (end > 0 && end < bytes.length && (bytes[end]! & 0xc0) === 0x80) end -= 1;
  return bytes.toString("utf8", 0, end);
}

function readIfPresent(path: string): Buffer | undefined {
  try {
    return NodeFS.readFileSync(path);
  } catch {
    return undefined;
  }
}

/** Durable before it returns: the row that drops the full text is written afterwards. */
function writeBlob(directory: string, sha256: string, bytes: Buffer): boolean {
  const target = NodePath.join(directory, sha256);
  if (readIfPresent(target)?.equals(bytes) === true) return true;
  const temporary = `${target}.${NodeCrypto.randomUUID()}.tmp`;
  try {
    NodeFS.mkdirSync(directory, { recursive: true, mode: 0o700 });
    const file = NodeFS.openSync(temporary, "wx", 0o600);
    try {
      NodeFS.writeFileSync(file, bytes);
      NodeFS.fsyncSync(file);
    } finally {
      NodeFS.closeSync(file);
    }
    NodeFS.renameSync(temporary, target);
    const folder = NodeFS.openSync(directory, "r");
    try {
      NodeFS.fsyncSync(folder);
    } finally {
      NodeFS.closeSync(folder);
    }
    return true;
  } catch {
    try {
      NodeFS.rmSync(temporary, { force: true });
    } catch {
      // A leftover temporary file is never read.
    }
    return false;
  }
}

export const makeToolOutputSpill = Effect.gen(function* () {
  const config = yield* Effect.serviceOption(ServerConfig);
  const directory = Option.getOrUndefined(config)?.toolOutputBlobsDir;
  const configured = yield* byteSetting(SPILL_THRESHOLD_ENV);
  const threshold =
    configured !== undefined && configured >= MIN_THRESHOLD_BYTES ? configured : undefined;
  const previewBytes = (yield* byteSetting(SPILL_PREVIEW_ENV)) ?? DEFAULT_PREVIEW_BYTES;

  /** The stored form of an item. Anything that cannot be moved safely stays as it is. */
  const spillItem = (item: OrchestrationV2TurnItem): OrchestrationV2TurnItem => {
    if (threshold === undefined || directory === undefined) return item;
    if (item.type !== "command_execution" || isOrchestrationV2WorkActive(item.status)) return item;
    const output = item.output;
    // An item that already has a reference holds a preview, not the output.
    if (item.outputRef !== undefined || output === undefined) return item;
    if (Buffer.byteLength(output, "utf8") <= threshold) return item;
    // MCP Apps are dynamic tool items, already excluded by type; images stay readable inline.
    if (toolOutputImages(output).length > 0) return item;
    const bytes = Buffer.from(output, "utf8");
    // A lone surrogate survives JSON but not a UTF-8 file.
    if (bytes.toString("utf8") !== output) return item;
    const sha256 = sha256Of(bytes);
    if (!writeBlob(directory, sha256, bytes)) return item;
    return {
      ...item,
      output: utf8Head(bytes, Math.min(previewBytes, threshold - 1)),
      outputRef: { sha256, byteLength: bytes.length },
      // Without an exit code, failure is read from the output, which the preview may cut off.
      ...(item.exitCode === undefined && commandIndicatesFailure(item)
        ? { outputIndicatesFailure: true }
        : {}),
    };
  };

  const spillEvent = (event: OrchestrationV2DomainEvent): OrchestrationV2DomainEvent => {
    if (event.type !== "turn-item.updated") return event;
    const payload = spillItem(event.payload);
    return payload === event.payload ? event : { ...event, payload };
  };

  /** The full output again, or the preview with a marker when its file cannot be trusted. */
  const restoreItem = <T extends OrchestrationV2TurnItem>(item: T): T => {
    if (item.type !== "command_execution" || item.outputRef === undefined) return item;
    const { sha256, byteLength } = item.outputRef;
    const bytes =
      directory === undefined ? undefined : readIfPresent(NodePath.join(directory, sha256));
    if (bytes === undefined || bytes.length !== byteLength || sha256Of(bytes) !== sha256) {
      return { ...item, output: `${item.output ?? ""}${SPILLED_OUTPUT_UNAVAILABLE_MARKER}` };
    }
    const { outputRef: _outputRef, ...stored } = item;
    return { ...stored, output: bytes.toString("utf8") } as T;
  };

  return { spillItem, spillEvent, restoreItem };
});
