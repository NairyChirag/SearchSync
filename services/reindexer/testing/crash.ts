import type { ReindexDeps } from "../src/deps.ts";

export interface CrashPoint {
  when: "before" | "after";
  /** Matched against the call, such as `search.indices.create` or `pool.query SELECT ...`. */
  call: RegExp;
  /** Which of the matching calls. Default: the first. */
  occurrence?: number;
}

/**
 * Dependencies that stop working at one exact call, as if the process had died there: from then
 * on nothing reaches Postgres, OpenSearch or Kafka any more, clean-up code included.
 */
export function crashingAt(
  deps: ReindexDeps,
  { when, call, occurrence = 1 }: CrashPoint,
): ReindexDeps {
  let dead = false;
  let seen = 0;
  const die = (): never => {
    dead = true;
    throw new Error("Crashed");
  };

  const wrap = <T extends object>(target: T, path: string): T =>
    new Proxy(target, {
      get(object, key) {
        const value: unknown = Reflect.get(object, key, object);
        const name = `${path}.${String(key)}`;
        if (name === "search.indices" || name === "search.cluster") {
          return wrap(value as object, name);
        }
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => {
          if (dead) die();
          const text = typeof args[0] === "string" ? `${name} ${args[0]}` : name;
          if (call.test(text)) seen += 1;
          else return value.apply(object, args);
          if (seen !== occurrence) return value.apply(object, args);
          if (when === "before") return die();
          return Promise.resolve(value.apply(object, args)).then(die);
        };
      },
    });

  return {
    ...deps,
    pool: wrap(deps.pool, "pool"),
    search: wrap(deps.search, "search"),
    topics: wrap(deps.topics, "topics"),
  };
}
