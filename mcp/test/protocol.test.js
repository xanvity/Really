import test from "node:test";
import assert from "node:assert/strict";
import {
  MCP_PROTOCOL_VERSION,
  bearerToken,
  clientNameFrom,
  isNotification,
  jsonRpcError,
  jsonRpcResult,
  validSessionId
} from "../src/protocol.js";

test("accepts only random hexadecimal session ids", () => {
  assert.equal(validSessionId("0123456789abcdef"), true);
  assert.equal(validSessionId("0123456789ABCDEF"), true);
  assert.equal(validSessionId("short"), false);
  assert.equal(validSessionId("../admin"), false);
});

test("parses bearer tokens without accepting other schemes", () => {
  assert.equal(bearerToken("Bearer secret-token"), "secret-token");
  assert.equal(bearerToken("bearer  secret-token "), "secret-token");
  assert.equal(bearerToken("Basic secret-token"), null);
  assert.equal(bearerToken(undefined), null);
});

test("creates JSON-RPC response envelopes", () => {
  assert.deepEqual(jsonRpcResult(7, { ok: true }), {
    jsonrpc: "2.0",
    id: 7,
    result: { ok: true }
  });
  assert.deepEqual(jsonRpcError(8, -32601, "Missing"), {
    jsonrpc: "2.0",
    id: 8,
    error: { code: -32601, message: "Missing" }
  });
});

test("identifies notifications and bounds client names", () => {
  assert.equal(isNotification({ jsonrpc: "2.0", method: "notifications/initialized" }), true);
  assert.equal(isNotification({ jsonrpc: "2.0", id: 1, method: "initialize" }), false);
  assert.equal(clientNameFrom({ params: { clientInfo: { name: "Claude" } } }), "Claude");
  assert.equal(clientNameFrom({ params: { clientInfo: { name: "x".repeat(150) } } }).length, 100);
});

test("declares a supported MCP protocol version", () => {
  assert.equal(MCP_PROTOCOL_VERSION, "2025-06-18");
});