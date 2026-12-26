import { createServer, type Server } from "node:http";
import { register } from "prom-client";

export { Counter, Gauge, Histogram, register } from "prom-client";

/** Serves GET /metrics for Prometheus. Without a port it does nothing. */
export function serveMetrics(port: number | undefined): Server | undefined {
  if (port === undefined) return undefined;
  const server = createServer(async (request, response) => {
    if (request.url !== "/metrics") {
      response.writeHead(404).end();
      return;
    }
    try {
      const body = await register.metrics();
      response.writeHead(200, { "content-type": register.contentType }).end(body);
    } catch (error) {
      response.writeHead(500).end(String(error));
    }
  });
  server.listen(port, process.env.HOST || "127.0.0.1");
  return server;
}
