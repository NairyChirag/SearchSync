import type { FastifyError, FastifyInstance } from "fastify";
import { DatabaseError } from "pg";
import { ZodError } from "zod";

/** An answer other than success that the client should see as it is. */
export class HttpError extends Error {
  readonly statusCode: number;
  readonly code: string;

  constructor(statusCode: number, code: string, message: string) {
    super(message);
    this.statusCode = statusCode;
    this.code = code;
  }
}

/** Every error body is `{ error, message }`, plus `issues` when validation failed. */
export function handleErrors(app: FastifyInstance): void {
  app.setNotFoundHandler((_request, reply) =>
    reply.code(404).send({ error: "not_found", message: "No such route" }),
  );

  app.setErrorHandler<FastifyError | HttpError | DatabaseError | ZodError>(
    (error, request, reply) => {
      if (error instanceof ZodError) {
        const issues = error.issues.map(({ path, message }) => ({ path: path.join("."), message }));
        return reply
          .code(400)
          .send({ error: "invalid_request", message: "The request is not valid", issues });
      }
      if (error instanceof HttpError) {
        return reply.code(error.statusCode).send({ error: error.code, message: error.message });
      }
      if (error instanceof DatabaseError) {
        // 23001 is what Postgres 18 raises for ON DELETE RESTRICT; older versions raise 23503,
        // which otherwise means that the row refers to something that does not exist.
        if (error.code === "23001" || (error.code === "23503" && request.method === "DELETE")) {
          return reply.code(409).send({ error: "in_use", message: error.detail });
        }
        if (error.code === "23503") {
          return reply.code(422).send({ error: "unknown_reference", message: error.detail });
        }
      } else if (error.statusCode !== undefined && error.statusCode < 500) {
        // Fastify's own refusals, such as malformed JSON.
        return reply
          .code(error.statusCode)
          .send({ error: "invalid_request", message: error.message });
      }
      request.log.error(error);
      return reply.code(500).send({ error: "internal", message: "Something went wrong" });
    },
  );
}
