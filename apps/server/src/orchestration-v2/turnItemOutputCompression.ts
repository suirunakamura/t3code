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
