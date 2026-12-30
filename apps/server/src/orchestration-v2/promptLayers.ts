import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { parseMarkdownWithMath } from "@t3tools/shared/markdownMath";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Digests the bytes already read by FileSystem.
import * as NodeCrypto from "node:crypto";

const MAX_CORE_CHARS = 4_000;
const MAX_COMBINED_CORE_CHARS = 12_000;
const MAX_TOTAL_CHARS = 15_000;
const MAX_MANIFEST_BYTES = 256_000;
const MAX_REFERENCE_FILE_BYTES = 65_536;
const MAX_REFERENCE_SLICE_CHARS = 3_000;
const SEPARATOR = "\n\n";

const promptFile = {
  path: Schema.String,
  sha256: Schema.String,
};
const decodeManifest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      package_id: Schema.Literal("frontier-native-prompt-suite"),
      package_version: Schema.String,
      entries: Schema.Array(
        Schema.Struct({
          ...promptFile,
          id: Schema.String,
          layer: Schema.String,
          required_ref: Schema.optional(Schema.String),
          closure_ref: Schema.optional(Schema.String),
          references: Schema.optional(
            Schema.Array(
              Schema.Struct({
                ...promptFile,
                trigger_ranges: Schema.optional(Schema.Record(Schema.String, Schema.String)),
              }),
            ),
          ),
        }),
      ),
    }),
  ),
);

function explicitPromptTags(text: string): ReadonlyArray<string> {
  const source = text.replace(/^\uFEFF/, "");
  const tagLines = source.matchAll(
    /(^|\r\n?|\n)(#(?:[A-Z]|[0-9]+(?:\.[0-9]+)?)(?:[ \t]+#(?:[A-Z]|[0-9]+(?:\.[0-9]+)?))*)[ \t]*(?=\r\n?|\n|$)/g,
  );
  let line = tagLines.next().value;
  if (line === undefined) return [];

  // A line without a quote prefix can still belong to a Markdown quote or list.
  const tags = new Set<string>();
  for (const block of parseMarkdownWithMath(source).children) {
    if (block.type !== "paragraph") continue;
    for (const leaf of block.children) {
      const start = leaf.position?.start.offset;
      const end = leaf.position?.end.offset;
      if (leaf.type !== "text" || start === undefined || end === undefined) continue;
      while (line !== undefined) {
        const prefix = line[1] ?? "";
        const value = line[2] ?? "";
        const tagStart = line.index + prefix.length;
        if (tagStart >= end) break;
        if (tagStart >= start && tagStart + value.length <= end) {
          for (const tag of value.split(/[ \t]+/)) tags.add(tag.slice(1));
        }
        line = tagLines.next().value;
      }
      if (line === undefined) return [...tags];
    }
  }
  return [...tags];
}

const sha256 = (data: Uint8Array) => NodeCrypto.createHash("sha256").update(data).digest("hex");
const charCount = (text: string) => [...text].length;

const normalizeCore = (text: string) => text.replaceAll("\r\n", "\n").trim();

type PromptLayer = {
  id: string;
  layer: "core" | "reference";
  sha256: string;
  chars: number;
  range?: string;
};

function sliceReference(
  text: string,
  entryId: string,
  referencePath: string,
  triggerRanges: Readonly<Record<string, string>>,
  closure: boolean,
  remaining: number,
) {
  const limit = Math.min(MAX_REFERENCE_SLICE_CHARS, remaining);
  const lines = text.split(/\r?\n/);
  if (lines.at(-1) === "") lines.pop();
  const ranges = Object.entries(triggerRanges).flatMap(([key, title]) => {
    if (!/^\d+,\d+$/.test(key)) return [];
    const [start, end] = key.split(",").map(Number);
    if (
      start === undefined ||
      end === undefined ||
      start < 1 ||
      end < start ||
      end > lines.length
    ) {
      return [];
    }
    return [{ start, end, preferred: closure && /Closure|Stop|Handback|終結|完了/i.test(title) }];
  });
  ranges.sort(
    (a, b) =>
      Number(b.preferred) - Number(a.preferred) ||
      (a.preferred ? b.end - a.end || b.start - a.start : a.start - b.start || a.end - b.end),
  );

  const header = `<!-- PROMPT_LAYER: reference | id=${entryId} | path=${referencePath} | lines=`;
  const selected: Array<{ start: number; end: number; text: string; label: string }> = [];
  let chars = charCount(`${header} -->\n`);
  for (const { start, end, preferred } of ranges) {
    // For a closure reference, use ordinary sections only as a fallback.
    if (!preferred && closure && selected.length > 0) break;
    if (selected.some((section) => start <= section.end && section.start <= end)) continue;
    const body = lines.slice(start - 1, end).join("\n");
    if (body.trim() === "") continue;
    const label = `${start}-${end}`;
    const nextChars =
      chars + charCount(body) + label.length + (selected.length === 0 ? 0 : 1 + SEPARATOR.length);
    if (nextChars > limit) continue;
    selected.push({ start, end, text: body, label });
    chars = nextChars;
  }
  if (selected.length === 0) return undefined;

  // Read excerpts in document order, even when the later closure sections were picked first.
  selected.sort((a, b) => a.start - b.start);
  const range = selected.map((section) => section.label).join(",");
  const body = selected.map((section) => section.text).join(SEPARATOR);
  return { text: `${header}${range} -->\n${body}`, chars, range };
}

const readRegularFile = Effect.fn("promptLayers.readRegularFile")(function* (
  fileSystem: FileSystem.FileSystem,
  file: string,
  maxBytes: number,
) {
  const info = yield* fileSystem.stat(file);
  if (info.type !== "File" || info.size > BigInt(maxBytes)) return undefined;
  const chunks = yield* Stream.runCollect(fileSystem.stream(file, { bytesToRead: maxBytes + 1 }));
  const bytes = Buffer.concat(chunks);
  if (bytes.length > maxBytes) return undefined;
  return bytes;
});

export const readPromptLayers = Effect.fn("promptLayers.read")(function* (input: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
  readonly homeDir: string;
  readonly message: OrchestrationV2ConversationMessage;
  readonly carriedSteers: ReadonlyArray<Extract<OrchestrationV2TurnItem, { type: "user_message" }>>;
}) {
  const { fileSystem, path, message } = input;
  const sources = [message, ...input.carriedSteers].filter(
    (source) =>
      (!("role" in source) || source.role === "user") &&
      source.createdBy === "user" &&
      (source.creationSource === "web" || source.creationSource === "mobile") &&
      source.senderThreadId === undefined &&
      source.linkedSender === undefined &&
      source.context?.guest === undefined &&
      !source.context?.records.some((record) => record.kind === "response") &&
      !("notification" in source && source.notification !== undefined) &&
      source.scheduledTaskId === undefined &&
      source.workflowScript !== true,
  );
  if (sources.length === 0) return undefined;

  const requested = yield* Effect.try({
    try: () => [...new Set(sources.flatMap((source) => explicitPromptTags(source.text)))],
    catch: () => "markdown_parse_failed" as const,
  }).pipe(
    Effect.catch(() =>
      Effect.logWarning("Prompt layers skipped", {
        threadId: message.threadId,
        reason: "markdown_parse_failed",
      }).pipe(Effect.as([] as ReadonlyArray<string>)),
    ),
  );
  const pastedById = new Map<string, string[]>();
  for (const source of sources) {
    const headers = source.text.matchAll(
      /<!--\s*PROMPT_LAYER:\s*core\s*\|\s*id=([^\s|>]+?)\s*(?:\|[^\r\n]*?)?-->/g,
    );
    let normalized: string | undefined;
    for (const [, id] of headers) {
      if (id === undefined) continue;
      normalized ??= normalizeCore(source.text);
      const pasted = pastedById.get(id);
      if (pasted === undefined) pastedById.set(id, [normalized]);
      else pasted.push(normalized);
    }
  }
  const wanted = new Set([...requested, ...pastedById.keys()]);
  if (wanted.size === 0) return undefined;

  const skipped: Array<{ tag: string; layer: "core" | "reference"; reason: string }> = [];
  const result = {
    requestedTags: requested.map((id) => `#${id}`),
    stalePastedTags: [] as Array<string>,
    layers: [] as Array<PromptLayer>,
    attachedTags: [] as Array<string>,
    manifestVersion: null as string | null,
    manifestSha256: null as string | null,
    referenceTag: null as string | null,
    coreChars: 0,
    chars: 0,
    text: "",
    skipped,
  };
  const prompts = path.join(input.homeDir, ".t3", "ops-main", "docs", "prompts");
  const manifestFile = path.join(prompts, "prompt_suite_manifest.json");
  const manifestRead = yield* Effect.result(
    readRegularFile(fileSystem, manifestFile, MAX_MANIFEST_BYTES),
  );
  const manifestBytes = manifestRead._tag === "Success" ? manifestRead.success : undefined;
  const skipCores = (reason: string) => {
    for (const id of wanted) skipped.push({ tag: `#${id}`, layer: "core", reason });
    return result;
  };
  if (manifestBytes === undefined) {
    return skipCores(
      manifestRead._tag === "Success"
        ? "manifest_size_or_type"
        : manifestRead.failure.reason._tag === "NotFound"
          ? "manifest_missing"
          : "manifest_unreadable",
    );
  }
  const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  const manifestHash = sha256(manifestBytes);
  result.manifestSha256 = manifestHash;
  const manifest = yield* Effect.try({
    try: () => utf8.decode(manifestBytes),
    catch: () => "invalid_utf8" as const,
  }).pipe(Effect.flatMap(decodeManifest), Effect.option);
  if (manifest._tag === "None") return skipCores("manifest_invalid");
  result.manifestVersion = manifest.value.package_version;

  const realPrompts = yield* fileSystem.realPath(prompts).pipe(Effect.option);
  if (realPrompts._tag === "None") return skipCores("prompt_directory_unreadable");

  const load = Effect.fn("promptLayers.loadApprovedFile")(function* (
    entry: { readonly path: string; readonly sha256: string },
    maxBytes: number,
  ) {
    if (!/^docs\/prompts\/(?:[\w-]+\/)*[\w.-]+\.md$/.test(entry.path)) {
      return { reason: "path_invalid" } as const;
    }
    const file = path.join(realPrompts.value, entry.path.slice("docs/prompts/".length));
    const resolved = yield* fileSystem.realPath(file).pipe(Effect.option);
    if (resolved._tag === "None") return { reason: "file_unreadable" } as const;
    if (resolved.value !== file) return { reason: "path_not_canonical" } as const;
    const read = yield* Effect.result(readRegularFile(fileSystem, file, maxBytes));
    if (read._tag === "Failure") return { reason: "file_unreadable" } as const;
    const bytes = read.success;
    if (bytes === undefined) return { reason: "size_limit_or_file_type" } as const;
    if (sha256(bytes) !== entry.sha256) return { reason: "hash_mismatch" } as const;
    const decoded = yield* Effect.try({
      try: () => utf8.decode(bytes),
      catch: () => "invalid_utf8" as const,
    }).pipe(Effect.option);
    if (decoded._tag === "None") return { reason: "invalid_utf8" } as const;
    const chars = charCount(decoded.value);
    if (chars === 0) return { reason: "empty" } as const;
    return { text: decoded.value, chars } as const;
  });

  const entries = manifest.value.entries;
  const references: Array<{
    tag: string;
    entry: (typeof entries)[number];
    referencePath: string;
  }> = [];
  const parts: Array<string> = [];
  for (const id of wanted) {
    const tag = `#${id}`;
    const matches = entries.filter((entry) => entry.id === id);
    const [entry] = matches;
    if (matches.length !== 1 || entry?.layer !== "core") {
      skipped.push({ tag, layer: "core", reason: "no_unique_approved_core" });
      continue;
    }
    const core = yield* load(entry, 4 * MAX_CORE_CHARS);
    if ("reason" in core) {
      skipped.push({ tag, layer: "core", reason: core.reason });
      continue;
    }
    const pasted = pastedById.get(id);
    if (pasted !== undefined) {
      const canonical = normalizeCore(core.text);
      if (pasted.some((text) => text.includes(canonical))) {
        skipped.push({ tag, layer: "core", reason: "already_present" });
        continue;
      }
      result.stalePastedTags.push(tag);
    }
    if (core.chars > MAX_CORE_CHARS) {
      skipped.push({ tag, layer: "core", reason: "character_limit" });
      continue;
    }
    const nextChars = result.coreChars + core.chars + (parts.length === 0 ? 0 : SEPARATOR.length);
    if (nextChars > MAX_COMBINED_CORE_CHARS) {
      skipped.push({ tag, layer: "core", reason: "combined_core_limit" });
      continue;
    }
    parts.push(core.text);
    result.layers.push({ id, layer: "core", sha256: entry.sha256, chars: core.chars });
    result.attachedTags.push(tag);
    result.coreChars = nextChars;
    const referencePath = entry.required_ref ?? entry.closure_ref;
    if (referencePath !== undefined) references.push({ tag, entry, referencePath });
  }

  if (
    requested.length === 0 &&
    skipped.every(({ reason }) => reason === "already_present") &&
    result.stalePastedTags.length === 0
  ) {
    return undefined;
  }

  result.chars = result.coreChars;
  for (const { tag, entry, referencePath } of references) {
    if (result.referenceTag !== null) {
      skipped.push({ tag, layer: "reference", reason: "one_reference_limit" });
      continue;
    }
    const reference = entry.references?.find((candidate) => candidate.path === referencePath);
    if (reference === undefined) {
      skipped.push({ tag, layer: "reference", reason: "reference_not_in_manifest" });
      continue;
    }
    const loaded = yield* load(reference, MAX_REFERENCE_FILE_BYTES);
    if ("reason" in loaded) {
      skipped.push({ tag, layer: "reference", reason: loaded.reason });
      continue;
    }
    const remaining = MAX_TOTAL_CHARS - result.chars - SEPARATOR.length;
    const selected =
      loaded.chars <= remaining
        ? { ...loaded, range: undefined }
        : sliceReference(
            loaded.text,
            entry.id,
            referencePath,
            reference.trigger_ranges ?? {},
            referencePath === entry.closure_ref,
            remaining,
          );
    if (selected === undefined) {
      skipped.push({ tag, layer: "reference", reason: "character_limit" });
      continue;
    }
    parts.push(selected.text);
    result.layers.push({
      id: entry.id,
      layer: "reference",
      sha256: reference.sha256,
      chars: selected.chars,
      ...(selected.range === undefined ? {} : { range: selected.range }),
    });
    result.referenceTag = tag;
    result.chars += SEPARATOR.length + selected.chars;
  }
  result.text = parts.join(SEPARATOR);
  return result;
});
