import type { Client } from "@opensearch-project/opensearch";
import { errors } from "@opensearch-project/opensearch";
import Fastify, {
  type FastifyError,
  type FastifyInstance,
  type FastifyReply,
  type FastifyServerOptions,
} from "fastify";
import { ZodError } from "zod";
import { type BreakerOptions, CircuitBreaker, CircuitOpenError } from "./breaker.ts";
import { searchQuery } from "./request.ts";
import { buildSearch, runSearch, SearchUnavailableError, toResponse } from "./search.ts";

export interface SearchApiOptions {
  timeoutMs?: number;
  breaker?: BreakerOptions;
  logger?: FastifyServerOptions["logger"];
}

export function buildApp(client: Client, options: SearchApiOptions = {}): FastifyInstance {
  const { timeoutMs = 1_000, logger = false } = options;
  const app = Fastify({ logger });
  const breaker = new CircuitBreaker(
    (error) => error instanceof SearchUnavailableError,
    options.breaker,
  );

  // Always 200: restarting this service would not bring OpenSearch back.
  app.get("/healthz", async () => ({ status: "ok", breaker: breaker.state }));

  app.get("/search", async (request, reply) => {
    const query = searchQuery.parse(request.query);
    try {
      const result = await breaker.run(() => runSearch(client, buildSearch(query), timeoutMs));
      return toResponse(query, result);
    } catch (error) {
      // Our own requests are well formed, so only a forged cursor can be at fault.
      if (query.cursor && error instanceof errors.ResponseError && error.statusCode === 400) {
        return refuse(reply, [{ path: "cursor", message: "not a cursor from this API" }]);
      }
      throw error;
    }
  });

  app.setNotFoundHandler((_request, reply) =>
    reply.code(404).send({ error: "not_found", message: "No such route" }),
  );

  app.setErrorHandler<FastifyError | ZodError | CircuitOpenError | SearchUnavailableError>(
    (error, request, reply) => {
      if (error instanceof ZodError) {
        return refuse(
          reply,
          error.issues.map(({ path, message }) => ({ path: path.join("."), message })),
        );
      }
      // There is no fallback to Postgres: search traffic could take the source of truth down too.
      if (error instanceof CircuitOpenError || error instanceof SearchUnavailableError) {
        if (error instanceof SearchUnavailableError) request.log.warn(error);
        const retryAfterMs = error instanceof CircuitOpenError ? error.retryAfterMs : 0;
        return reply
          .code(503)
          .header("retry-after", Math.max(1, Math.ceil(retryAfterMs / 1_000)))
          .send({
            error: "search_unavailable",
            message: "Search is temporarily unavailable. Try again shortly.",
          });
      }
      // A 4xx from OpenSearch is about our request to it, not about the caller's.
      const fromOpenSearch = error instanceof errors.ResponseError;
      if (!fromOpenSearch && error.statusCode !== undefined && error.statusCode < 500) {
        return reply
          .code(error.statusCode)
          .send({ error: "invalid_request", message: error.message });
      }
      request.log.error(error);
      return reply.code(500).send({ error: "internal", message: "Something went wrong" });
    },
  );

  return app;
}

const refuse = (reply: FastifyReply, issues: { path: string; message: string }[]) =>
  reply
    .code(400)
    .send({ error: "invalid_request", message: "The search request is not valid", issues });
