import http from "node:http";
import { RustudioRelay } from "./relay.js";
import { validSessionId } from "./protocol.js";

const port = Number(process.env.PORT || 10000);
const host = "0.0.0.0";

const server = http.createServer(async (request, response) => {
  const url = new URL(request.url, `http://${request.headers.host || "localhost"}`);

  if (request.method === "GET" && url.pathname === "/health") {
    const payload = JSON.stringify({
      ok: true,
      service: "rustudio-cloud-mcp",
      protocol: "MCP Streamable HTTP",
      transport: "WebSocket relay",
      uptime_seconds: Math.floor(process.uptime())
    });
    response.writeHead(200, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store"
    });
    response.end(payload);
    return;
  }

  const match = /^\/__mcp\/([a-f0-9]{16,64})$/i.exec(url.pathname);
  if (match && validSessionId(match[1])) {
    await relay.handleHttp(request, response, match[1]);
    return;
  }

  response.writeHead(404, { "Content-Type": "application/json; charset=utf-8" });
  response.end(JSON.stringify({ error: "Not found" }));
});

const relay = new RustudioRelay(server);

server.listen(port, host, () => {
  console.log(`Rustudio MCP relay listening on ${host}:${port}`);
});

function shutdown() {
  relay.close();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 10_000).unref();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);