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

/** Blob names are SHA-256 digests; anything else must never become a path. */
const BLOB_NAME = /^[a-f0-9]{64}$/;

// NOFOLLOW refuses a symlink and NONBLOCK keeps a FIFO from stalling the open. A platform
// without one of them leaves it undefined, which ORs in as 0.
const BLOB_OPEN_FLAGS =
  NodeFS.constants.O_RDONLY | NodeFS.constants.O_NOFOLLOW | NodeFS.constants.O_NONBLOCK;

/**
 * The bytes of a regular file of the expected size. The checks and the read use one descriptor,
 * so a file swapped in between cannot pass, and at most one byte past the size is read.
 */
function readIfPresent(path: string, byteLength: number): Buffer | undefined {
  try {
    const file = NodeFS.openSync(path, BLOB_OPEN_FLAGS);
    try {
      const stats = NodeFS.fstatSync(file);
      if (!stats.isFile() || stats.size !== byteLength) return undefined;
      const bytes = Buffer.allocUnsafe(byteLength + 1);
      let total = 0;
      while (total < bytes.length) {
        const read = NodeFS.readSync(file, bytes, total, bytes.length - total, null);
        if (read === 0) break;
        total += read;
      }
      return total === byteLength ? bytes.subarray(0, total) : undefined;
    } finally {
      NodeFS.closeSync(file);
    }
  } catch {
    return undefined;
  }
}

/**
 * The last `keepBytes` of a blob that still hashes to its name, or nothing. Read asynchronously in
 * chunks so a large blob does not hold the event loop, and only the kept tail stays in memory.
 */
async function readIntactBlob(
  path: string,
  sha256: string,
  byteLength: number,
  keepBytes: number,
): Promise<Buffer | undefined> {
  try {
    const file = await NodeFS.promises.open(path, BLOB_OPEN_FLAGS);
    try {
      const stats = await file.stat();
      if (!stats.isFile() || stats.size !== byteLength) return undefined;
      const chunkBytes = 64 * 1024;
      const keep = Math.min(keepBytes, byteLength);
      const buffer = Buffer.allocUnsafe(keep === byteLength ? byteLength + 1 : keep + chunkBytes);
      const hash = NodeCrypto.createHash("sha256");
      let total = 0;
      let held = 0;
      // At most one byte past the size is read, which is enough to see that the file grew.
      while (total <= byteLength) {
        if (keep < byteLength && held > keep) {
          buffer.copyWithin(0, held - keep, held);
          held = keep;
        }
        const length = Math.min(chunkBytes, byteLength + 1 - total);
        const { bytesRead } = await file.read(buffer, held, length, null);
        if (bytesRead === 0) break;
        hash.update(buffer.subarray(held, held + bytesRead));
        held += bytesRead;
        total += bytesRead;
      }
      if (total !== byteLength || hash.digest("hex") !== sha256) return undefined;
      return buffer.subarray(Math.max(0, held - keep), held);
    } finally {
      await file.close();
    }
  } catch {
    return undefined;
  }
}

/** Durable before it returns: the row that drops the full text is written afterwards. */
function writeBlob(directory: string, sha256: string, bytes: Buffer): boolean {
  const target = NodePath.join(directory, sha256);
  if (readIfPresent(target, bytes.length)?.equals(bytes) === true) return true;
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

  /** The intact bytes behind a reference, unless it cannot name a file. */
  const readReferenced = (
    sha256: string,
    byteLength: number,
    keepBytes: number,
  ): Effect.Effect<Buffer | undefined> => {
    if (directory === undefined || !BLOB_NAME.test(sha256)) return Effect.undefined;
    const path = NodePath.join(directory, sha256);
    return Effect.promise(() => readIntactBlob(path, sha256, byteLength, keepBytes));
  };

  /** Whether restoring this reference would yield the full output. */
  const canRestore = (sha256: string, byteLength: number): Effect.Effect<boolean> =>
    readReferenced(sha256, byteLength, 0).pipe(Effect.map((bytes) => bytes !== undefined));

  /**
   * The full output again, or the preview with a marker when its file cannot be trusted. Reading
   * the file takes a while, so run this outside SQLite transactions. A caller that only shows the
   * end of the output passes `tailChars` and gets at least that much of it.
   */
  const restoreItem = <T extends OrchestrationV2TurnItem>(
    item: T,
    tailChars?: number,
  ): Effect.Effect<T> => {
    if (item.type !== "command_execution" || item.outputRef === undefined) {
      return Effect.succeed(item);
    }
    const { sha256, byteLength } = item.outputRef;
    // UTF-8 takes at most 3 bytes per UTF-16 unit; 3 more cover a character cut at the start.
    const keepBytes = tailChars === undefined ? byteLength : tailChars * 3 + 3;
    return readReferenced(sha256, byteLength, keepBytes).pipe(
      Effect.map((bytes): T => {
        if (bytes === undefined) {
          // The reference stays for when the file returns, so a second restore must not mark again.
          return item.output?.endsWith(SPILLED_OUTPUT_UNAVAILABLE_MARKER)
            ? item
            : { ...item, output: `${item.output ?? ""}${SPILLED_OUTPUT_UNAVAILABLE_MARKER}` };
        }
        const { outputRef: _outputRef, ...stored } = item;
        let start = 0;
        if (bytes.length < byteLength) {
          while (start < bytes.length && (bytes[start]! & 0xc0) === 0x80) start += 1;
        }
        return { ...stored, output: bytes.toString("utf8", start) } as T;
      }),
    );
  };

  return { spillItem, spillEvent, restoreItem, canRestore };
});
