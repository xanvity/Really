import { randomUUID } from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";
import {
  MCP_PROTOCOL_VERSION,
  bearerToken,
  clientNameFrom,
  isNotification,
  jsonRpcError,
  jsonRpcResult,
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
          pending.resolve(message.response ?? jsonRpcError(null, -32603, "Rustudio returned an empty response"));
          break;
        }
        case "auth_decision":
          // This relay uses the editor's own token and confirmation controls.
          // OAuth pairing is intentionally not advertised by this first version.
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
    if (message.method === "initialize") {
      const clientId = randomUUID();
      session.clients.set(clientId, { id: clientId, name: clientName });
      this.pushClients(session);
    }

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

    if (request.method !== "POST") {
      response.writeHead(request.method === "GET" ? 405 : 404, {
        "Allow": "POST, DELETE",
        "Cache-Control": "no-store"
      });
      response.end();
      return;
    }

    let body = "";
    for await (const chunk of request) {
      body += chunk;
      if (Buffer.byteLength(body) > 4 * 1024 * 1024) {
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

    const clientName = request.headers["x-mcp-client-name"]?.toString().slice(0, 100) ||
      (message.method === "initialize" ? clientNameFrom(message) : "MCP client");
    session.lastSeen = Date.now();

    if (isNotification(message)) {
      // Rustudio's relay protocol still returns a response frame for notifications.
      // Forward it asynchronously and acknowledge the HTTP notification now.
      void this.forward(session, message, clientName);
      response.writeHead(202, { "Cache-Control": "no-store" });
      response.end();
      return;
    }

    try {
      const result = await this.forward(session, message, clientName);
      this.writeJson(response, 200, result, {
        "Mcp-Protocol-Version": MCP_PROTOCOL_VERSION
      });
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