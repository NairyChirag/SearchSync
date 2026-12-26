import { Gauge, register } from "@searchsync/metrics";
import { expect, test, vi } from "vitest";
import { refresh } from "./index.ts";

test("a source that fails loses its values and does not affect the others", async () => {
  const good = new Gauge({ name: "good", help: "good" });
  const bad = new Gauge({ name: "bad", help: "bad", labelNames: ["part"] });
  const readBad = vi.fn(async () => bad.set({ part: "a" }, 7));
  const sources = {
    good: { gauges: [good], read: async () => good.set(1) },
    bad: { gauges: [bad], read: readBad },
  };
  const onError = vi.fn();
  await refresh(sources, onError);
  expect(await register.metrics()).toContain('bad{part="a"} 7');
  expect(onError).not.toHaveBeenCalled();

  const error = new Error("down");
  readBad.mockRejectedValueOnce(error);
  await refresh(sources, onError);
  const metrics = await register.metrics();
  expect(metrics).not.toContain('bad{part="a"}');
  expect(metrics).toContain("good 1");
  expect(metrics).toContain('searchsync_source_up{source="bad"} 0');
  expect(metrics).toContain('searchsync_source_up{source="good"} 1');
  expect(onError).toHaveBeenCalledExactlyOnceWith("bad", error);
});
