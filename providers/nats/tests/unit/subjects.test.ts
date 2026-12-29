import { describe, expect, test } from "bun:test";
import {
  type NatsRequest,
  NATS_READ_SUBJECTS,
  refusesBucketName,
  refusesFilter,
  refusesKey,
  refusesLiteral,
  refusesStreamName,
  shownName,
  subjectsMeet,
  writeRequest,
} from "../../src/subjects";

const API = "$JS.API";
const ONE = BigInt(1);

describe("the closed table", () => {
  test("holds these seven reads and nothing else, and cannot be changed", () => {
    expect(Object.values(NATS_READ_SUBJECTS).map(({ subject }) => subject)).toEqual([
      "INFO",
      "STREAM.LIST",
      "STREAM.INFO.<stream>",
      "STREAM.MSG.GET.<stream>",
      "DIRECT.GET.<stream>",
      "DIRECT.GET.<stream>.<subject>",
      "CONSUMER.LIST.<stream>",
    ]);
    expect(Object.isFrozen(NATS_READ_SUBJECTS)).toBe(true);
  });

  test("is written with the prefix and the payload of each request", () => {
    const big = BigInt("18446744073709551615");
    const cases: readonly (readonly [NatsRequest, string, string])[] = [
      [{ name: "account" }, "INFO", ""],
      [{ name: "streams", offset: 256 }, "STREAM.LIST", '{"offset":256}'],
      [{ name: "stream", stream: "S" }, "STREAM.INFO.S", ""],
      [{ name: "stream", stream: "S", subjects: "a.>" }, "STREAM.INFO.S", '{"subjects_filter":"a.>"}'],
      [
        { name: "message", stream: "S", seq: big, filter: ">" },
        "STREAM.MSG.GET.S",
        '{"seq":18446744073709551615,"next_by_subj":">"}',
      ],
      [
        { name: "message", stream: "S", time: "2026-12-01T00:00:00Z", filter: "a" },
        "STREAM.MSG.GET.S",
        '{"start_time":"2026-12-01T00:00:00Z","next_by_subj":"a"}',
      ],
      [{ name: "message", stream: "S", last: "a.b" }, "STREAM.MSG.GET.S", '{"last_by_subj":"a.b"}'],
      [
        { name: "batch", stream: "S", seq: big, batch: 5, filter: 'a"b' },
        "DIRECT.GET.S",
        '{"seq":18446744073709551615,"batch":5,"max_bytes":1048576,"next_by_subj":"a\\"b"}',
      ],
      [{ name: "lastOf", stream: "S", subject: "$KV.b.k" }, "DIRECT.GET.S.$KV.b.k", ""],
      [{ name: "consumers", stream: "S", offset: 0 }, "CONSUMER.LIST.S", '{"offset":0}'],
    ];
    for (const [request, subject, payload] of cases) {
      expect(writeRequest(API, request)).toEqual({ subject: `${API}.${subject}`, payload });
      expect(writeRequest("$JS.leaf.API", request).subject).toBe(`$JS.leaf.API.${subject}`);
    }
  });

  test("puts a name in as it is, one that reads as a replacement pattern too", () => {
    expect(writeRequest(API, { name: "stream", stream: "$&$'" }).subject).toBe("$JS.API.STREAM.INFO.$&$'");
    expect(writeRequest(API, { name: "lastOf", stream: "$&", subject: "$&.$1" }).subject).toBe(
      "$JS.API.DIRECT.GET.$&.$&.$1",
    );
    expect(writeRequest(API, { name: "lastOf", stream: "<subject>".replace(">", ""), subject: "a" }).subject).toBe(
      "$JS.API.DIRECT.GET.<subject.a",
    );
  });

  test("stays within the line a server reads by default, whatever the names are", () => {
    const longest = writeRequest(`$JS.${"d".repeat(64)}.API`, {
      name: "lastOf",
      stream: "\u{10FFFF}".repeat(127),
      subject: "s".repeat(2_048),
    });
    // Beside the subject the line has the word, the answer's subject and the length of the payload.
    const beside = "PUB ".length + 1 + 128 + 1 + 22 + 1 + 16 + 1 + 10 + 2;
    expect(Buffer.byteLength(longest.subject) + beside).toBeLessThan(4_096);
  });
});

/** `base` with `character` at its start, in its middle and at its end. */
const placed = (base: string, character: string): readonly string[] => {
  const middle = Math.ceil(base.length / 2);
  return [character + base, base.slice(0, middle) + character + base.slice(middle), base + character];
};
const CONTROLS = ["\0", "\t", "\n", "\r", "\r\n", "\u{1f}", "\u{7f}", "\u{85}", " "];

describe("a name that would be another subject", () => {
  test("is no stream", () => {
    for (const character of [...CONTROLS, ".", "*", ">", "/", "\\", "\ud800"]) {
      for (const stream of placed("ORDERS", character)) {
        expect(refusesStreamName(stream)).toEndWith("Nothing was sent.");
        for (const request of [
          { name: "stream", stream },
          { name: "consumers", stream, offset: 0 },
          { name: "message", stream, last: "a" },
          { name: "batch", stream, seq: ONE, batch: 1, filter: ">" },
          { name: "lastOf", stream, subject: "a" },
        ] as const) {
          expect(() => writeRequest(API, request)).toThrow("Nothing was sent.");
        }
      }
    }
    expect(refusesStreamName("")).toBeString();
    expect(refusesStreamName("s".repeat(256))).toBeString();
    for (const name of ["ORDERS", "é", "KV_a", "a-b_c", "$x", "s".repeat(255)]) {
      expect(refusesStreamName(name)).toBeUndefined();
    }
  });

  test("is no bucket and no key", () => {
    for (const character of [...CONTROLS, "*", ">", "\\", "é", "$"]) {
      for (const name of placed("app", character)) {
        expect(refusesBucketName(name)).toBeString();
        expect(refusesKey(name)).toBeString();
      }
    }
    for (const name of ["", "a.b", "a/b", "b".repeat(241)]) expect(refusesBucketName(name)).toBeString();
    for (const key of ["", ".a", "a.", "a..b", ".", "k".repeat(1_025)]) expect(refusesKey(key)).toBeString();
    for (const key of ["a", "a.b/c=d_e-f", "k".repeat(1_024)]) expect(refusesKey(key)).toBeUndefined();
    expect(refusesBucketName("b".repeat(240))).toBeUndefined();
  });

  test("is no filter, and a wildcard is no subject", () => {
    for (const character of CONTROLS) {
      for (const subject of placed("a.b", character)) {
        expect(refusesFilter(subject)).toBeString();
        expect(refusesLiteral(subject)).toBeString();
      }
    }
    for (const subject of ["", ".", "a.", ".a", "a..b", "a*", "*a.b", "a.>.b", ">.a", "a>", "\ud800"]) {
      expect(refusesFilter(subject)).toBeString();
    }
    for (const subject of ["*", ">", "a.*", "a.>", "*.b"]) {
      expect(refusesFilter(subject)).toBeUndefined();
      expect(refusesLiteral(subject)).toBeString();
      expect(() => writeRequest(API, { name: "lastOf", stream: "S", subject })).toThrow("Nothing was sent.");
      expect(() => writeRequest(API, { name: "message", stream: "S", last: subject })).toThrow("Nothing was sent.");
    }
    expect(refusesFilter("é.x")).toBeUndefined();
    expect(refusesLiteral("s".repeat(2_048))).toBeUndefined();
    expect(refusesLiteral("é".repeat(1_025))).toBeString();
    for (const request of [
      { name: "stream", stream: "S", subjects: "a b" },
      { name: "message", stream: "S", seq: ONE, filter: "a\r\nPUB x 0\r\n" },
      { name: "batch", stream: "S", seq: ONE, batch: 1, filter: "" },
    ] as const) {
      expect(() => writeRequest(API, request)).toThrow("Nothing was sent.");
    }
  });
});

test("two patterns meet where one subject can match both", () => {
  const meets: readonly (readonly [string, string])[] = [
    [">", "$JS.API.INFO"],
    ["$JS.>", "$JS.API.STREAM.INFO.*"],
    ["a.*", "*.b"],
    ["a.b", "a.b"],
    ["a.>", "a.*.c"],
  ];
  const parts: readonly (readonly [string, string])[] = [
    ["a", "b"],
    ["a.*", "a"],
    ["a.>", "a"],
    ["a.b", "a.b.c"],
    ["orders.>", "_INBOX.*.*"],
  ];
  for (const [one, other] of meets) {
    expect(subjectsMeet(one, other)).toBe(true);
    expect(subjectsMeet(other, one)).toBe(true);
  }
  for (const [one, other] of parts) {
    expect(subjectsMeet(one, other)).toBe(false);
    expect(subjectsMeet(other, one)).toBe(false);
  }
});

test("a name is shown on one line", () => {
  expect(shownName("a\u202eb")).toBe('"a\\u202eb"');
});
