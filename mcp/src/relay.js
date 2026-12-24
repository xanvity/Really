import { randomUUID } from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";
import {
  MCP_PROTOCOL_VERSION,
  MAX_BODY_BYTES,
  bearerToken,
  clientNameFrom,
  isNotification,
  jsonRpcError,
  validSessionId
} from "./protocol.js";

const REQUEST_TIMEOUT_MS = Number(process.env.MCP_REQUEST_TIMEOUT_MS || 20 * 60 * 1000);
const PUBLIC_ORIGIN = (process.env.PUBLIC_ORIGIN || process.env.RENDER_EXTERNAL_URL || "").replace(/\/$/, "");

function sendJson(socket, value) {
  if (socket.readyState !== WebSocket.OPEN) return false;
  socket.send(JSON.stringify(value));
  return true;
}

function mcpUrl(sessionId) {
  return `${PUBLIC_ORIGIN}/__mcp/${sessionId}`;
}

export class RustudioRelay {
  constructor(httpServer) {
    this.sessions = new Map();
    this.wss = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 });
    httpServer.on("upgrade", (request, socket, head) => {
      const pathname = new URL(request.url, "http://localhost").pathname;
      if (pathname !== "/__mcp_ws") {
        socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
        socket.destroy();
        return;
      }
      this.wss.handleUpgrade(request, socket, head, (ws) => {
        this.wss.emit("connection", ws, request);
      });
    });
    this.wss.on("connection", (socket) => this.acceptEditor(socket));
  }

  acceptEditor(socket) {
    let session = null;
    socket.on("message", (raw) => {
      let message;
      try {
        message = JSON.parse(raw.toString());
      } catch {
        sendJson(socket, { type: "error", message: "Invalid JSON frame" });
        return;
      }

      switch (message.type) {
        case "register": {
          const id = message.session;
          if (!validSessionId(id) || typeof message.token !== "string" || message.token.length < 16) {
            sendJson(socket, { type: "error", message: "Invalid session registration" });
            socket.close(1008, "Invalid registration");
            return;
          }
          const previous = this.sessions.get(id);
          if (previous && previous.socket !== socket) {
            previous.socket.close(1012, "Session reconnected");
            this.rejectPending(previous, "Editor session reconnected");
          }
          session = {
            id,
            token: message.token,
            requireToken: message.require_token !== false,
            info: message.info && typeof message.info === "object" ? message.info : {},
            visible: message.visible !== false,
            socket,
            clients: new Map(),
            pending: new Map(),
            connectedAt: Date.now(),
            lastSeen: Date.now()
          };
          this.sessions.set(id, session);
          sendJson(socket, {
            type: "registered",
            session: id,
            mcp_url: mcpUrl(id)
          });
          this.pushClients(session);
          break;
        }
        case "ping":
          if (session) {
            session.lastSeen = Date.now();
            sendJson(socket, { type: "pong" });
          }
          break;
        case "settings":
          if (session) {
            session.token = typeof message.token === "string" ? message.token : session.token;
            session.requireToken = message.require_token !== false;
            session.info = message.info && typeof message.info === "object" ? message.info : session.info;
          }
          break;
        case "visibility":
          if (session) session.visible = message.visible !== false;
          break;
        case "response": {
          if (!session || typeof message.id !== "string") break;
          const pending = session.pending.get(message.id);
          if (!pending) break;
          session.pending.delete(message.id);
          clearTimeout(pending.timer);
          pending.resolve(message.response ?? jsonRpcError(pending.rpcId, -32603, "Rustudio returned an empty response"));
          break;
        }
        case "auth_decision":
          // Authentication is handled by the session bearer token in this relay.
          // The editor's own confirmation settings still govern write operations.
          break;
        case "revoke_client":
          if (session && typeof message.client_id === "string") {
            session.clients.delete(message.client_id);
            this.pushClients(session);
          }
          break;
        case "revoke_all":
          if (session) {
            session.clients.clear();
            this.pushClients(session);
          }
          break;
        default:
          break;
      }
    });

    socket.on("close", () => {
      if (!session) return;
      if (this.sessions.get(session.id) === session) this.sessions.delete(session.id);
      this.rejectPending(session, "Rustudio editor disconnected");
    });
    socket.on("error", () => {
      if (session && this.sessions.get(session.id) === session) this.sessions.delete(session.id);
      if (session) this.rejectPending(session, "Rustudio editor connection failed");
    });
  }

  pushClients(session) {
    sendJson(session.socket, {
      type: "clients",
      clients: [...session.clients.values()].map((client) => ({ name: client.name })),
      oauth_clients: []
    });
  }

  rejectPending(session, reason) {
    for (const [id, pending] of session.pending) {
      clearTimeout(pending.timer);
      pending.resolve(jsonRpcError(pending.rpcId, -32002, reason));
      session.pending.delete(id);
    }
  }

  async forward(session, message, clientName) {
    if (session.socket.readyState !== WebSocket.OPEN) {
      return jsonRpcError(message.id, -32002, "Rustudio editor is disconnected");
    }

    const requestId = randomUUID();
    const response = new Promise((resolve) => {
      const timer = setTimeout(() => {
        session.pending.delete(requestId);
        resolve(jsonRpcError(message.id, -32001, "Rustudio did not respond before the MCP request timed out"));
      }, REQUEST_TIMEOUT_MS);
      session.pending.set(requestId, { resolve, timer, rpcId: message.id });
    });

    const sent = sendJson(session.socket, {
      type: "request",
      id: requestId,
      client: clientName,
      message
    });
    if (!sent) {
      const pending = session.pending.get(requestId);
      if (pending) {
        clearTimeout(pending.timer);
        session.pending.delete(requestId);
      }
      return jsonRpcError(message.id, -32002, "Could not send the request to Rustudio");
    }
    return response;
  }

  async handleHttp(request, response, sessionId) {
    const session = this.sessions.get(sessionId);
    if (!session || session.socket.readyState !== WebSocket.OPEN) {
      this.writeJson(response, 503, { error: "Rustudio session is offline", session_id: sessionId });
      return;
    }

    const suppliedToken = bearerToken(request.headers.authorization);
    if (session.requireToken && (!suppliedToken || suppliedToken !== session.token)) {
      this.writeJson(response, 401, { error: "Invalid or missing bearer token" });
      return;
    }

    const clientSessionId = request.headers["mcp-session-id"]?.toString();
    if (request.method === "DELETE") {
      if (clientSessionId) session.clients.delete(clientSessionId);
      this.pushClients(session);
      response.writeHead(200, { "Cache-Control": "no-store" });
      response.end();
      return;
    }
    if (request.method !== "POST") {
      response.writeHead(405, {
        "Allow": "POST, DELETE",
        "Cache-Control": "no-store"
      });
      response.end();
      return;
    }

    let body = "";
    for await (const chunk of request) {
      body += chunk;
      if (Buffer.byteLength(body) > MAX_BODY_BYTES) {
        this.writeJson(response, 413, { error: "MCP request body is too large" });
        return;
      }
    }

    let message;
    try {
      message = JSON.parse(body);
    } catch {
      this.writeJson(response, 400, jsonRpcError(null, -32700, "Parse error"));
      return;
    }
    if (!message || message.jsonrpc !== "2.0" || typeof message.method !== "string") {
      this.writeJson(response, 400, jsonRpcError(message?.id, -32600, "Invalid JSON-RPC request"));
      return;
    }

    let assignedSessionId = clientSessionId;
    if (message.method === "initialize") {
      assignedSessionId = randomUUID();
      session.clients.set(assignedSessionId, {
        id: assignedSessionId,
        name: clientNameFrom(message)
      });
      this.pushClients(session);
    }
    const clientName = request.headers["x-mcp-client-name"]?.toString().slice(0, 100) ||
      session.clients.get(assignedSessionId)?.name ||
      "MCP client";
    session.lastSeen = Date.now();

    if (isNotification(message)) {
      void this.forward(session, message, clientName);
      response.writeHead(202, { "Cache-Control": "no-store" });
      response.end();
      return;
    }

    try {
      const result = await this.forward(session, message, clientName);
      const protocolVersion = result?.result?.protocolVersion ||
        request.headers["mcp-protocol-version"] ||
        MCP_PROTOCOL_VERSION;
      const headers = { "Mcp-Protocol-Version": protocolVersion };
      if (message.method === "initialize" && assignedSessionId) {
        headers["Mcp-Session-Id"] = assignedSessionId;
      }
      this.writeJson(response, 200, result, headers);
    } catch (error) {
      this.writeJson(response, 502, jsonRpcError(message.id, -32603, error.message || "Relay failure"));
    }
  }

  writeJson(response, status, value, headers = {}) {
    const payload = JSON.stringify(value);
    response.writeHead(status, {
      "Content-Type": "application/json; charset=utf-8",
      "Content-Length": Buffer.byteLength(payload),
      "Cache-Control": "no-store",
      ...headers
    });
    response.end(payload);
  }

  close() {
    for (const session of this.sessions.values()) {
      this.rejectPending(session, "MCP relay is shutting down");
      session.socket.close(1001, "Server shutting down");
    }
    this.sessions.clear();
    this.wss.close();
  }
}