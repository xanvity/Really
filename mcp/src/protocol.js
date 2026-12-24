export const MCP_PROTOCOL_VERSION = "2025-06-18";
export const MAX_BODY_BYTES = 4 * 1024 * 1024;

export function validSessionId(value) {
  return typeof value === "string" && /^[a-f0-9]{16,64}$/i.test(value);
}

export function bearerToken(header) {
  if (typeof header !== "string") return null;
  const match = /^Bearer\s+(.+)$/i.exec(header.trim());
  return match?.[1]?.trim() || null;
}

export function jsonRpcError(id, code, message) {
  return {
    jsonrpc: "2.0",
    id: id ?? null,
    error: { code, message }
  };
}

export function jsonRpcResult(id, result) {
  return { jsonrpc: "2.0", id: id ?? null, result };
}

export function clientNameFrom(message) {
  const name = message?.params?.clientInfo?.name;
  return typeof name === "string" && name.trim() ? name.trim().slice(0, 100) : "MCP client";
}

export function isNotification(message) {
  return message && typeof message === "object" &&
    typeof message.method === "string" &&
    !Object.hasOwn(message, "id");
}