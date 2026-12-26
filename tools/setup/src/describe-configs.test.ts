import { expect, test } from "vitest";
import { decodeResponse, encodeRequest } from "./describe-configs.ts";

const bytes = (hex: string): Buffer => Buffer.from(hex.replaceAll(/\s/g, ""), "hex");
const text = (value: string): string => {
  const length = Buffer.byteLength(value).toString(16).padStart(4, "0");
  return length + Buffer.from(value).toString("hex");
};

test("asks for retention.ms of each topic", () => {
  const body = bytes(`
    0020 0001 00000000 ${text("searchsync-setup")}
    00000002
    02 ${text("a")} 00000001 ${text("retention.ms")}
    02 ${text("b")} 00000001 ${text("retention.ms")}
    00
  `);

  const request = encodeRequest(["a", "b"]);

  expect(request.readInt32BE(0)).toBe(body.length);
  expect(request.subarray(4)).toEqual(body);
});

test("reads retention.ms of each topic", () => {
  const response = bytes(`
    00000000 00000000
    00000002
    0000 ffff 02 ${text("a")} 00000001 ${text("retention.ms")} ${text("86400000")} 00 01 00 00000000
    0000 ffff 02 ${text("b")} 00000001 ${text("retention.ms")} ${text("-1")} 00 05 00
      00000001 ${text("log.retention.ms")} ffff 05
  `);

  expect(decodeResponse(response)).toEqual(
    new Map([
      ["a", 86_400_000],
      ["b", -1],
    ]),
  );
});

test("a topic error names the topic", () => {
  const response = bytes(`
    00000000 00000000 00000001 0003 ${text("no such topic")} 02 ${text("a")} 00000000
  `);

  expect(() => decodeResponse(response)).toThrow("topic a: no such topic");
});
