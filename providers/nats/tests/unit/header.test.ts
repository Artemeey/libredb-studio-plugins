import { describe, expect, test } from "bun:test";
import { lastOf, readHeader, sentPairs } from "../../src/header";

const read = (text: string) => readHeader(Buffer.from(text));

describe("a header block", () => {
  test("has its status and its pairs in their order, equal names kept", () => {
    expect(read("NATS/1.0\r\nA: 1\r\nB:2\r\nA:  3 \r\n\r\n")).toEqual({
      status: 0,
      text: "",
      pairs: [
        ["A", "1"],
        ["B", "2"],
        ["A", "3"],
      ],
    });
    expect(read("NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\n\r\n")).toMatchObject({ status: 204, text: "EOB" });
    expect(read("NATS/1.0 503\r\n\r\n")).toEqual({ status: 503, text: "", pairs: [] });
    expect(readHeader(Buffer.alloc(0))).toEqual({ status: 0, text: "", pairs: [] });
  });

  test("loses the blanks around a value and no other space, which is a character of a subject like any other", () => {
    expect(read("NATS/1.0\r\nA: \t a\u00a0\t \r\nB: \u2003\r\nC: \t\r\n\r\n")?.pairs).toEqual([
      ["A", "a\u00a0"],
      ["B", "\u2003"],
      ["C", ""],
    ]);
  });

  test("is read as far as it goes without its end or a colon", () => {
    expect(read("NATS/1.0\r\nA: 1\r\nnothing\r\n: x\r\nB: a:b")?.pairs).toEqual([
      ["A", "1"],
      ["B", "a:b"],
    ]);
  });

  test("of another protocol is none", () => {
    for (const text of ["HTTP/1.1 200 OK\r\n\r\n", "\r\n", "nats/1.0\r\n\r\n", "A: 1\r\n"]) {
      expect(read(text)).toBeUndefined();
    }
  });

  test("of 64 KiB of the worst characters is read at once", () => {
    const started = performance.now();
    for (const filler of [" ", "\t", ":", "\r\n", "1", " 5"]) {
      const many = filler.repeat(65_536 / filler.length);
      read(`NATS/1.0 503${many}\nx`);
      read(`NATS/1.0${many}\nx`);
      read(`NATS/1.0\r\nA:x${many}x`);
    }
    expect(performance.now() - started).toBeLessThan(500);
  });
});

test("the server's own names are the last ones, and the sender's of the same name stay", () => {
  const header = read(
    "NATS/1.0\r\nNats-Sequence: 7\r\nNats-Subject: mine\r\nX: 1\r\nNats-Stream: S\r\nNats-Subject: a.b\r\nNats-Sequence: 12\r\nNats-Time-Stamp: t\r\nNats-Num-Pending: 3\r\n\r\n",
  );
  if (header === undefined) throw new Error("no header");
  expect(lastOf(header, "Nats-Sequence")).toBe("12");
  expect(lastOf(header, "Nats-Subject")).toBe("a.b");
  expect(lastOf(header, "nothing")).toBeUndefined();
  expect(sentPairs(header)).toEqual([
    ["Nats-Sequence", "7"],
    ["Nats-Subject", "mine"],
    ["X", "1"],
  ]);
});
