import * as NodeZlib from "node:zlib";

const outputCompressionKey = "__t3OutputGzipV1";
export const outputCompressionPath = `$.${outputCompressionKey}`;

const MAX_OUTPUT_JSON_BYTES = 8 * 1024 * 1024;

export function decompressTurnItemPayload(payloadJson: string): string {
  if (!payloadJson.includes(`"${outputCompressionKey}"`)) return payloadJson;

  const payload = JSON.parse(payloadJson) as Record<string, unknown>;
  if (payload[outputCompressionKey] !== true) return payloadJson;

  const output = payload.output as { gzip?: unknown; jsonBytes?: unknown } | undefined;
  const jsonBytes = output?.jsonBytes;
  if (
    typeof output?.gzip !== "string" ||
    typeof jsonBytes !== "number" ||
    !Number.isSafeInteger(jsonBytes) ||
    jsonBytes <= 0 ||
    jsonBytes > MAX_OUTPUT_JSON_BYTES
  ) {
    throw new Error("Invalid compressed turn item output");
  }
  const decoded = NodeZlib.gunzipSync(Buffer.from(output.gzip, "base64"), {
    maxOutputLength: jsonBytes,
  });
  if (decoded.length !== jsonBytes) throw new Error("Compressed turn item output length mismatch");
  payload.output = JSON.parse(decoded.toString("utf8"));
  delete payload[outputCompressionKey];
  return JSON.stringify(payload);
}

const MIN_OUTPUT_JSON_BYTES = 4 * 1024;

// Match the text values counted by json_tree. Keep very deep JSON in its original form so
// compression cannot make a payload visible to SQL that would otherwise fail json_valid.
function outputTextBytes(value: unknown, depth = 0): number {
  if (depth >= 990) return -1;
  if (typeof value === "string") return Buffer.byteLength(value);
  if (typeof value !== "object" || value === null) return 0;

  let bytes = 0;
  for (const child of Object.values(value)) {
    const textBytes = outputTextBytes(child, depth + 1);
    if (textBytes === -1) return -1;
    bytes += textBytes;
  }
  return bytes;
}

export function compressTurnItemPayload(payloadJson: string): string | undefined {
  const plainBytes = Buffer.byteLength(payloadJson);
  if (plainBytes < MIN_OUTPUT_JSON_BYTES) return undefined;

  const payload = JSON.parse(payloadJson) as Record<string, unknown>;
  if (payload.output === undefined) return undefined;
  const outputJson = JSON.stringify(payload.output);
  const jsonBytes = Buffer.byteLength(outputJson);
  if (jsonBytes < MIN_OUTPUT_JSON_BYTES || jsonBytes > MAX_OUTPUT_JSON_BYTES) return undefined;

  const textBytes = outputTextBytes(payload.output);
  if (textBytes === -1) return undefined;
  const retentionBytes = typeof payload.output === "string" ? textBytes : jsonBytes;
  const gzip = NodeZlib.gzipSync(outputJson, { level: 1 }).toString("base64");
  payload.output = { gzip, jsonBytes, retentionBytes, textBytes };
  payload[outputCompressionKey] = true;

  const compressed = JSON.stringify(payload);
  return Buffer.byteLength(compressed) < plainBytes ? compressed : undefined;
}
