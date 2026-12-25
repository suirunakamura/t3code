// Large output of ended commands moves out of SQLite into <stateDir>/blobs/tool-output/<sha256>.
// On by default above 64 KiB; T3_SQLITE_OUTPUT_SPILL_THRESHOLD_BYTES changes the size, and 0, off
// or any invalid value leaves writes unchanged. Restoring works without it, so turning it off
// again loses nothing. Blobs nothing references are removed by project maintenance.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { commandIndicatesFailure, toolOutputImages } from "@t3tools/shared/toolOutput";
import * as Clock from "effect/Clock";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { ServerConfig } from "../config.ts";

export const SPILL_THRESHOLD_ENV = "T3_SQLITE_OUTPUT_SPILL_THRESHOLD_BYTES";
export const SPILL_PREVIEW_ENV = "T3_SQLITE_OUTPUT_SPILL_PREVIEW_BYTES";
const MIN_THRESHOLD_BYTES = 4096;
const DEFAULT_THRESHOLD_BYTES = 64 * 1024;
/** An unreferenced blob younger than this may belong to a write that has not committed yet. */
export const ORPHAN_BLOB_MIN_AGE_MS = 60 * 60 * 1000;
/** Suffix of the marker that keeps a blob whose rows moved to an archive database. */
const PIN_SUFFIX = ".archived";
/** Present once every blob older than orphan removal has its keep marker. */
const GC_EPOCH_NAME = ".gc-epoch";
const DEFAULT_PREVIEW_BYTES = 4096;

export const SPILLED_OUTPUT_UNAVAILABLE_MARKER =
  "\n[Only a preview is shown: the full output file is missing or damaged.]";

class ToolOutputEpochError extends Schema.TaggedError<ToolOutputEpochError>()(
  "ToolOutputEpochError",
  { cause: Schema.Defect() },
) {}

const byteSetting = (name: string) =>
  Effect.gen(function* () {
    const bytes = Number((yield* Config.String(name).pipe(Config.withDefault(""))).trim());
    return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : undefined;
  }).pipe(Effect.orElseSucceed(() => undefined));

/** Unset or blank means the default; anything that is not a usable size turns spilling off. */
const thresholdSetting = Effect.gen(function* () {
  const value = (yield* Config.String(SPILL_THRESHOLD_ENV).pipe(Config.withDefault(""))).trim();
  if (value === "") return DEFAULT_THRESHOLD_BYTES;
  const bytes = Number(value);
  return Number.isSafeInteger(bytes) && bytes >= MIN_THRESHOLD_BYTES ? bytes : undefined;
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

/**
 * Syncs `<stateDir>/blobs/tool-output`, `blobs` and `stateDir`: a new directory survives a crash
 * only once its parent is synced too. A run that reuses a blob cannot tell whether that happened.
 */
async function syncBlobDirectories(directory: string): Promise<void> {
  const parent = NodePath.dirname(directory);
  // The set drops repeats, which appear when a parent is already the filesystem root.
  for (const path of new Set([directory, parent, NodePath.dirname(parent)])) {
    const folder = await NodeFS.promises.open(path, "r");
    try {
      await folder.sync();
    } finally {
      await folder.close();
    }
  }
}

/**
 * Blobs written before orphan removal existed may be referenced only by an archive database at any
 * path, so the first run marks all of them to be kept. The epoch file is created after the markers
 * are durable; its presence means they are.
 */
async function startGcEpoch(directory: string): Promise<void> {
  const epoch = NodePath.join(directory, GC_EPOCH_NAME);
  const started = await NodeFS.promises.lstat(epoch).then(
    () => true,
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false;
      throw error;
    },
  );
  if (started) return;
  await NodeFS.promises.mkdir(directory, { recursive: true, mode: 0o700 });
  const entries = await NodeFS.promises.readdir(directory, { withFileTypes: true });
  // pinBlobs ignores names that are not digests.
  await pinBlobs(
    directory,
    entries.filter((entry) => entry.isFile()).map((entry) => entry.name),
  );
  await NodeFS.promises.writeFile(epoch, "", { flag: "a", mode: 0o600 });
  await syncBlobDirectories(directory);
}

/** One run per directory, shared by writes and orphan removal. A failure is retried. */
const gcEpochs = new Map<string, Promise<void>>();

function ensureGcEpoch(directory: string): Promise<void> {
  let epoch = gcEpochs.get(directory);
  if (epoch === undefined) {
    epoch = startGcEpoch(directory).catch((error: unknown) => {
      gcEpochs.delete(directory);
      throw error;
    });
    gcEpochs.set(directory, epoch);
  }
  return epoch;
}

/** Writes not yet settled, by target path, so no caller sees a rename before its directory sync. */
const inFlightWrites = new Map<string, Promise<boolean>>();

/**
 * Durable before it resolves true: the row that drops the full text is written afterwards. Never
 * rejects. Call it before the writing transaction opens, never inside it.
 */
function writeBlob(
  directory: string,
  sha256: string,
  bytes: Buffer,
  nowMs: number,
): Promise<boolean> {
  const target = NodePath.join(directory, sha256);
  const pending = inFlightWrites.get(target);
  if (pending !== undefined) return pending;
  // The epoch starts before any new blob lands. If it fails, the write goes on: removal stays off
  // until a later attempt succeeds, and that attempt keeps this blob too.
  const write = ensureGcEpoch(directory)
    .catch(() => undefined)
    .then(() => storeBlob(directory, target, sha256, bytes, nowMs))
    .finally(() => {
      inFlightWrites.delete(target);
    });
  inFlightWrites.set(target, write);
  return write;
}

async function storeBlob(
  directory: string,
  target: string,
  sha256: string,
  bytes: Buffer,
  nowMs: number,
): Promise<boolean> {
  if ((await readIntactBlob(target, sha256, bytes.length, 0)) !== undefined) {
    // The file may come from a rename that was never synced, such as one cut short by a restart.
    // It may also be an old orphan, so refresh its age until the referencing row commits.
    return NodeFS.promises
      .utimes(target, nowMs / 1000, nowMs / 1000)
      .then(() => syncBlobDirectories(directory))
      .then(
        () => true,
        () => false,
      );
  }
  const temporary = `${target}.${NodeCrypto.randomUUID()}.tmp`;
  try {
    await NodeFS.promises.mkdir(directory, { recursive: true, mode: 0o700 });
    const file = await NodeFS.promises.open(temporary, "wx", 0o600);
    try {
      await file.writeFile(bytes);
      await file.sync();
    } finally {
      await file.close();
    }
    await NodeFS.promises.rename(temporary, target);
    await syncBlobDirectories(directory);
    return true;
  } catch {
    // A leftover temporary file is never read.
    await NodeFS.promises.rm(temporary, { force: true }).catch(() => undefined);
    return false;
  }
}

/**
 * Reference counts of blobs a write has prepared but not committed yet, by digest. Orphan removal
 * skips them however long the commit takes; the age cutoff stays as a second guard.
 */
const pinnedBlobs = new Map<string, number>();

/** Takes one reference on each digest. Pair every call with `unpinPrepared`. */
export function pinPrepared(digests: Iterable<string>): void {
  for (const sha256 of digests) pinnedBlobs.set(sha256, (pinnedBlobs.get(sha256) ?? 0) + 1);
}

/** Drops the references a write holds and empties the set, so releasing twice does nothing. */
export function unpinPrepared(held: Set<string>): void {
  for (const sha256 of held) {
    const count = (pinnedBlobs.get(sha256) ?? 0) - 1;
    if (count > 0) pinnedBlobs.set(sha256, count);
    else pinnedBlobs.delete(sha256);
  }
  held.clear();
}

/** Removes one blob still older than the cutoff. Never rejects. */
async function removeStaleBlob(target: string, cutoffMs: number): Promise<boolean> {
  const sha256 = NodePath.basename(target);
  if (inFlightWrites.has(target) || pinnedBlobs.has(sha256)) return false;
  const removal = (async () => {
    const stats = await NodeFS.promises.lstat(target);
    if (!stats.isFile() || stats.mtimeMs > cutoffMs || pinnedBlobs.has(sha256)) return false;
    await NodeFS.promises.unlink(target);
    return true;
  })().catch(() => false);
  // A write of the same blob arriving meanwhile is told it is not durable and stays inline.
  inFlightWrites.set(
    target,
    removal.then(() => false),
  );
  try {
    return await removal;
  } finally {
    inFlightWrites.delete(target);
  }
}

/** Unmarked, unheld blob files old enough to remove. Symlinks, directories and temporary files are left. */
async function listStaleBlobs(directory: string, cutoffMs: number): Promise<Set<string>> {
  const entries = await NodeFS.promises.readdir(directory, { withFileTypes: true }).catch(() => []);
  const names = new Set(entries.map((entry) => entry.name));
  const stale = new Set<string>();
  for (const entry of entries) {
    if (!entry.isFile() || !BLOB_NAME.test(entry.name)) continue;
    if (names.has(`${entry.name}${PIN_SUFFIX}`)) continue;
    const stats = await NodeFS.promises
      .lstat(NodePath.join(directory, entry.name))
      .catch(() => undefined);
    if (stats === undefined || stats.mtimeMs > cutoffMs) continue;
    // A blob held now may commit and release after the reference scan has passed its row.
    if (pinnedBlobs.has(entry.name)) continue;
    if (inFlightWrites.has(NodePath.join(directory, entry.name))) continue;
    stale.add(entry.name);
  }
  return stale;
}

/**
 * Deletes blobs that are at least ORPHAN_BLOB_MIN_AGE_MS old and that `readReferenced` does not
 * report. Run it outside SQLite transactions. Returns how many were removed.
 */
export const removeOrphanBlobs = Effect.fn("toolOutputSpill.removeOrphanBlobs")(function* <E, R>(
  directory: string,
  readReferenced: (candidates: ReadonlySet<string>) => Effect.Effect<ReadonlySet<string>, E, R>,
) {
  const cutoffMs = (yield* Clock.currentTimeMillis) - ORPHAN_BLOB_MIN_AGE_MS;
  // Without the epoch, older blobs are unmarked, so its failure removes nothing.
  yield* Effect.tryPromise({
    try: () => ensureGcEpoch(directory),
    catch: (cause) => new ToolOutputEpochError({ cause }),
  });
  const candidates = yield* Effect.promise(() => listStaleBlobs(directory, cutoffMs));
  if (candidates.size === 0) return 0;
  const referenced = yield* readReferenced(candidates);
  let removed = 0;
  for (const sha256 of candidates) {
    if (referenced.has(sha256)) continue;
    const path = NodePath.join(directory, sha256);
    if (yield* Effect.promise(() => removeStaleBlob(path, cutoffMs))) removed += 1;
  }
  return removed;
});

/** Marks blobs that orphan removal must keep, durably. Rejects if a marker cannot be written. */
export async function pinBlobs(directory: string, digests: Iterable<string>): Promise<void> {
  const names = [...digests].filter((sha256) => BLOB_NAME.test(sha256));
  if (names.length === 0) return;
  await NodeFS.promises.mkdir(directory, { recursive: true, mode: 0o700 });
  for (const sha256 of names) {
    await NodeFS.promises.writeFile(NodePath.join(directory, `${sha256}${PIN_SUFFIX}`), "", {
      flag: "a",
      mode: 0o600,
    });
  }
  await syncBlobDirectories(directory);
}

/**
 * Paths of the blobs found durable for the write that provides it. Preparing returns the set and the
 * writer provides it to its stores, so it is collected with that write and nothing accumulates.
 */
export const PreparedToolOutput = Context.Reference<ReadonlySet<string>>(
  "t3/orchestration-v2/toolOutputSpill/PreparedToolOutput",
  { defaultValue: () => new Set<string>() },
);

export const makeToolOutputSpill = Effect.gen(function* () {
  const config = yield* Effect.serviceOption(ServerConfig);
  const directory = Option.getOrUndefined(config)?.toolOutputBlobsDir;
  const threshold = yield* thresholdSetting;
  const previewBytes = (yield* byteSetting(SPILL_PREVIEW_ENV)) ?? DEFAULT_PREVIEW_BYTES;

  /** The bytes an item would move out of SQLite, if it can be moved safely. */
  const spillable = (item: OrchestrationV2TurnItem) => {
    if (threshold === undefined || directory === undefined) return undefined;
    if (item.type !== "command_execution" || isOrchestrationV2WorkActive(item.status)) {
      return undefined;
    }
    const output = item.output;
    // An item that already has a reference holds a preview, not the output.
    if (item.outputRef !== undefined || output === undefined) return undefined;
    if (Buffer.byteLength(output, "utf8") <= threshold) return undefined;
    // MCP Apps are dynamic tool items, already excluded by type; images stay readable inline.
    if (toolOutputImages(output).length > 0) return undefined;
    const bytes = Buffer.from(output, "utf8");
    // A lone surrogate survives JSON but not a UTF-8 file.
    if (bytes.toString("utf8") !== output) return undefined;
    const sha256 = sha256Of(bytes);
    const path = NodePath.join(directory, sha256);
    return { command: item, directory, threshold, bytes, sha256, path };
  };

  const prepareInto = (
    prepared: Set<string>,
    item: OrchestrationV2TurnItem,
    held: Set<string> | undefined,
  ): Effect.Effect<void> =>
    Effect.suspend(() => {
      const blob = spillable(item);
      if (blob === undefined) return Effect.void;
      // Pinned before the write starts, in the same tick the caller learns of the reference.
      if (held !== undefined && !held.has(blob.sha256)) {
        held.add(blob.sha256);
        pinPrepared([blob.sha256]);
      }
      return Effect.flatMap(Clock.currentTimeMillis, (nowMs) =>
        Effect.promise(async () => {
          if (await writeBlob(blob.directory, blob.sha256, blob.bytes, nowMs)) {
            prepared.add(blob.path);
          }
        }),
      );
    });

  /**
   * Writes or verifies the item's blob. Run this before the transaction that stores the item. A
   * caller passing `held` must give it to `unpinPrepared` once the write has committed or failed.
   */
  const prepareItem = (
    item: OrchestrationV2TurnItem,
    held?: Set<string>,
  ): Effect.Effect<ReadonlySet<string>> =>
    Effect.suspend(() => {
      const prepared = new Set<string>();
      return Effect.as(prepareInto(prepared, item, held), prepared);
    });

  const prepareEvents = (
    events: ReadonlyArray<OrchestrationV2DomainEvent>,
    held?: Set<string>,
  ): Effect.Effect<ReadonlySet<string>> =>
    Effect.suspend(() => {
      const prepared = new Set<string>();
      return Effect.as(
        Effect.forEach(
          events,
          (event) =>
            event.type === "turn-item.updated"
              ? prepareInto(prepared, event.payload, held)
              : Effect.void,
          { discard: true },
        ),
        prepared,
      );
    });

  const storedForm = (
    item: OrchestrationV2TurnItem,
    prepared: ReadonlySet<string>,
  ): OrchestrationV2TurnItem => {
    const blob = spillable(item);
    if (blob === undefined || !prepared.has(blob.path)) return item;
    const command = blob.command;
    return {
      ...command,
      output: utf8Head(blob.bytes, Math.min(previewBytes, blob.threshold - 1)),
      outputRef: { sha256: blob.sha256, byteLength: blob.bytes.length },
      // Without an exit code, failure is read from the output, which the preview may cut off.
      ...(command.exitCode === undefined && commandIndicatesFailure(command)
        ? { outputIndicatesFailure: true }
        : {}),
    };
  };

  /**
   * The stored form of an item, with no file I/O. An item whose blob is not in PreparedToolOutput
   * keeps its full output.
   */
  const spillItem = (item: OrchestrationV2TurnItem): Effect.Effect<OrchestrationV2TurnItem> =>
    Effect.map(PreparedToolOutput, (prepared) => storedForm(item, prepared));

  const spillEvent = (
    event: OrchestrationV2DomainEvent,
  ): Effect.Effect<OrchestrationV2DomainEvent> => {
    if (event.type !== "turn-item.updated") return Effect.succeed(event);
    return Effect.map(spillItem(event.payload), (payload) =>
      payload === event.payload ? event : { ...event, payload },
    );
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

  return { prepareItem, prepareEvents, spillItem, spillEvent, restoreItem, canRestore };
});
