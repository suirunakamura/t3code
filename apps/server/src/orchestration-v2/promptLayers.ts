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
          references: Schema.optional(Schema.Array(Schema.Struct(promptFile))),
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
  if (requested.length === 0) return undefined;

  const skipped: Array<{ tag: string; layer: "core" | "reference"; reason: string }> = [];
  const result = {
    requestedTags: requested.map((id) => `#${id}`),
    layers: [] as Array<{ id: string; layer: "core" | "reference"; sha256: string; chars: number }>,
    attachedTags: [] as Array<string>,
    manifestVersion: null as string | null,
    manifestSha256: null as string | null,
    referenceTag: null as string | null,
    coreChars: 0,
    chars: 0,
    text: "",
    skipped,
  };
  const alreadyPresent = new Set(
    Array.from(
      sources
        .map((source) => source.text)
        .join("\n\n")
        .matchAll(/<!--\s*PROMPT_LAYER:\s*core\s*\|\s*id=([^\s|>]+?)\s*(?=\||-->)/g),
      (match) => match[1],
    ),
  );
  const wanted = requested.filter((id) => {
    if (!alreadyPresent.has(id)) return true;
    skipped.push({ tag: `#${id}`, layer: "core", reason: "already_present" });
    return false;
  });
  if (wanted.length === 0) return result;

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
    maxChars: number,
  ) {
    if (!/^docs\/prompts\/(?:[\w-]+\/)*[\w.-]+\.md$/.test(entry.path)) {
      return { reason: "path_invalid" } as const;
    }
    const file = path.join(realPrompts.value, entry.path.slice("docs/prompts/".length));
    const resolved = yield* fileSystem.realPath(file).pipe(Effect.option);
    if (resolved._tag === "None") return { reason: "file_unreadable" } as const;
    if (resolved.value !== file) return { reason: "path_not_canonical" } as const;
    const read = yield* Effect.result(readRegularFile(fileSystem, file, 4 * maxChars));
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
    if (chars > maxChars) return { reason: "character_limit" } as const;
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
    const core = yield* load(entry, MAX_CORE_CHARS);
    if ("reason" in core) {
      skipped.push({ tag, layer: "core", reason: core.reason });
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
    const loaded = yield* load(reference, MAX_TOTAL_CHARS - result.chars - SEPARATOR.length);
    if ("reason" in loaded) {
      skipped.push({ tag, layer: "reference", reason: loaded.reason });
      continue;
    }
    parts.push(loaded.text);
    result.layers.push({
      id: entry.id,
      layer: "reference",
      sha256: reference.sha256,
      chars: loaded.chars,
    });
    result.referenceTag = tag;
    result.chars += SEPARATOR.length + loaded.chars;
  }
  result.text = parts.join(SEPARATOR);
  return result;
});
