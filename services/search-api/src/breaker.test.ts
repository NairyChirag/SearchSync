import { beforeEach, expect, test } from "vitest";
import { CircuitBreaker, CircuitOpenError } from "./breaker.ts";

const down = new Error("down");
const refused = new Error("refused query");
let time: number;
let breaker: CircuitBreaker;

beforeEach(() => {
  time = 1_000;
  breaker = new CircuitBreaker((error) => error === down, {
    failureThreshold: 3,
    openMs: 5_000,
    now: () => time,
  });
});

const fail = (error = down) => expect(breaker.run(() => Promise.reject(error))).rejects.toBe(error);
const succeed = () => breaker.run(async () => "ok");
const open = async () => {
  for (let i = 0; i < 3; i++) await fail();
  expect(breaker.state).toBe("open");
};
/** A call that is still running until it is settled. */
const start = () => {
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  const result = breaker.run(() => promise);
  result.catch(() => {});
  return { result, resolve, reject };
};

test("opens after enough failures in a row", async () => {
  await fail();
  await fail();
  await succeed();
  await fail();
  await fail();
  expect(breaker.state).toBe("closed");
  await fail();
  expect(breaker.state).toBe("open");
});

test("an error that is not a failure counts as an answer", async () => {
  await fail();
  await fail();
  await fail(refused);
  await fail();
  await fail();
  expect(breaker.state).toBe("closed");
});

test("while open, refuses without calling and says how long is left", async () => {
  await open();
  time += 1_500;
  let called = false;
  const attempt = breaker.run(async () => {
    called = true;
  });
  await expect(attempt).rejects.toBeInstanceOf(CircuitOpenError);
  await expect(attempt).rejects.toMatchObject({ retryAfterMs: 3_500 });
  expect(called).toBe(false);
});

test("lets one probe through at a time, and closes when it succeeds", async () => {
  await open();
  time += 5_000;
  const probe = start();
  expect(breaker.state).toBe("half-open");
  await expect(succeed()).rejects.toBeInstanceOf(CircuitOpenError);
  probe.resolve("ok");
  expect(await probe.result).toBe("ok");
  expect(breaker.state).toBe("closed");
  await fail();
  expect(breaker.state).toBe("closed");
});

test("a failed probe opens it again for the full time", async () => {
  await open();
  time += 5_000;
  await fail();
  expect(breaker.state).toBe("open");
  time += 4_999;
  await expect(succeed()).rejects.toMatchObject({ retryAfterMs: 1 });
  time += 1;
  await succeed();
  expect(breaker.state).toBe("closed");
});

test("a probe that gets a refusal still closes it", async () => {
  await open();
  time += 5_000;
  await fail(refused);
  expect(breaker.state).toBe("closed");
});

test("calls from before it opened do not affect it afterwards", async () => {
  const [lateSuccess, lateFailure] = [start(), start()];
  await open();
  lateSuccess.resolve("ok");
  await lateSuccess.result;
  expect(breaker.state).toBe("open");

  time += 5_000;
  const probe = start();
  lateFailure.reject(down);
  await expect(lateFailure.result).rejects.toBe(down);
  expect(breaker.state).toBe("half-open");
  probe.resolve("ok");
  await probe.result;
  expect(breaker.state).toBe("closed");
});
