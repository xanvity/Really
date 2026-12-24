import http from "node:http";
import { createMcpRelay } from "../../scripts/mcp-relay.mjs";

const port = Number(process.env.PORT || 10000);
const host = "0.0.0.0";

const relay = createMcpRelay();
const server = http.createServer((request, response) => {
  const url = new URL(request.url, `http://${request.headers.host || "localhost"}`);

  if (request.method === "GET" && url.pathname === "/health") {
    const payload = JSON.stringify({
      ok: true,
      service: "rustudio-cloud-mcp",
      protocol: "MCP Streamable HTTP",
      oauth: true,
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

  void relay.serveHttp(request, response);
});

server.on("upgrade", (request, socket, head) => {
  relay.handleUpgrade(request, socket, head);
});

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
