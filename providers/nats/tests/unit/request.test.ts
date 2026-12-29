import { describe, expect, test } from "bun:test";
import { readRequest } from "../../src/request";

const read = (value: unknown) => readRequest(typeof value === "string" ? value : JSON.stringify(value));
const refusal = (value: unknown): string => {
  const request = read(value);
  if (!("refusal" in request)) throw new Error(`expected a refusal, got ${Bun.inspect(request)}`);
  expect(request.refusal).toEndWith("Nothing was sent.");
  return request.refusal;
};
const EXAMPLE =
  'The editor takes one JSON object with one operation, such as {"messages": {"stream": "ORDERS", "from": "last"}}. Nothing was sent.';

describe("the operations", () => {
  test("are read with what each leaves out filled in", () => {
    const first = { at: "first" };
    const all = { subject: ">", from: first, limit: undefined };
    expect(read({ messages: { stream: "S" } })).toEqual({ operation: "messages", stream: "S", ...all } as never);
    expect(read({ messages: { stream: "S", subject: "a.*", from: "last" } })).toEqual({
      operation: "messages",
      stream: "S",
      subject: "a.*",
      from: { at: "last" },
      limit: 50,
    });
    expect(read({ messages: { stream: "S", from: "last", limit: 7 } })).toMatchObject({ limit: 7 });
    expect(read({ subjects: { stream: "S" } })).toEqual({
      operation: "subjects",
      stream: "S",
      match: ">",
      limit: undefined,
    });
    expect(read({ consumers: { stream: "S", limit: 1 } })).toEqual({ operation: "consumers", stream: "S", limit: 1 });
    expect(read({ keys: { bucket: "b", match: "app.>" } })).toMatchObject({ operation: "keys", match: "app.>" });
    expect(read({ history: { bucket: "b", key: "app.name" } })).toMatchObject({
      operation: "history",
      key: "app.name",
    });
    expect(read({ objects: { bucket: "b", limit: 10_000 } })).toMatchObject({ operation: "objects", limit: 10_000 });
  });

  test("start at a sequence, whose digits are kept, or at a time", () => {
    const from = (text: string) => read(`{"messages":{"stream":"S","from":${text}}}`);
    const at = (sequence: string) => ({ from: { at: "sequence", sequence: BigInt(sequence) } }) as never;
    for (const digits of ["1", "9007199254740993", "18446744073709551615"]) {
      expect(from(`{"seq":${digits}}`)).toMatchObject(at(digits));
      expect(from(`{"seq":"${digits}"}`)).toMatchObject(at(digits));
    }
    expect(from('{"seq":1e3}')).toMatchObject(at("1000"));
    expect(from('{"seq":1.0}')).toMatchObject(at("1"));
    for (const time of ["2026-12-01T00:00:00Z", "2024-02-29T23:59:59.123456789-11:30", "2026-12-31T00:00:00+14:00"]) {
      expect(from(JSON.stringify({ time }))).toMatchObject({ from: { at: "time", time } });
    }
  });
});

describe("a request is refused before anything is sent", () => {
  test("where it is not one JSON object with one operation", () => {
    for (const text of ["", " ", "null", "[]", "1", '"messages"', "{}", "{", "SELECT 1", '{"messages":{}} {}']) {
      expect(refusal(text)).toBe(EXAMPLE);
    }
    expect(refusal({ messages: { stream: "S" }, subjects: { stream: "S" } })).toBe(EXAMPLE);
    expect(refusal("[".repeat(100_000))).toBe(EXAMPLE);
    expect(refusal(`{"messages":{"stream":"S"}}${" ".repeat(1_048_576)}`)).toBe(
      "The text is longer than 1 MiB. Nothing was sent.",
    );
  });

  test("where an operation or a member is none, or is written twice", () => {
    expect(refusal({ publish: { stream: "S" } })).toBe(
      "publish is no operation. The operations are messages, subjects, consumers, keys, history, objects. Nothing was sent.",
    );
    expect(refusal('{"__proto__":{"stream":"S"}}')).toStartWith("__proto__ is no operation.");
    expect(refusal('{"constructor":{"stream":"S"}}')).toStartWith("constructor is no operation.");
    expect(refusal({ "a\u202eb": {} })).toStartWith("a\\u202eb is no operation.");
    expect(refusal({ messages: { stream: "S", offset: 1 } })).toBe(
      "messages takes no member offset. It takes stream, subject, from, limit. Nothing was sent.",
    );
    expect(refusal('{"subjects":{"stream":"S","__proto__":1}}')).toStartWith("subjects takes no member __proto__.");
    expect(refusal('{"messages":{"stream":"S","stream":"T"}}')).toBe(
      "The request writes one member twice. Nothing was sent.",
    );
    expect(refusal('{"messages":{"stream":"S"},"messages":{"stream":"T"}}')).toStartWith("The request writes");
    expect(refusal({ messages: "S" })).toBe("messages takes a JSON object of its members. Nothing was sent.");
    expect(refusal({ messages: {} })).toBe("messages needs stream. Nothing was sent.");
    expect(refusal({ history: { bucket: "b" } })).toBe("history needs key. Nothing was sent.");
  });

  test("where a name would be another subject, or is no text", () => {
    for (const stream of ["a.b", "*", ">", "", "a b", "a\r\nPUB x 0"]) refusal({ messages: { stream } });
    for (const bucket of ["a.b", "", "é"]) for (const each of ["keys", "objects"]) refusal({ [each]: { bucket } });
    for (const key of ["*", "a.>", "a b", ""]) refusal({ history: { bucket: "b", key } });
    for (const match of ["a b", "", "a..b"]) refusal({ keys: { bucket: "b", match } });
    for (const subject of ["a b", "a.>.b"]) refusal({ messages: { stream: "S", subject } });
    for (const value of [1, null, [], {}, true]) {
      expect(refusal({ messages: { stream: value } })).toBe("stream is a text. Nothing was sent.");
      expect(refusal({ subjects: { stream: "S", match: value } })).toBe("match is a text. Nothing was sent.");
    }
  });

  test("where limit or from is of another form", () => {
    for (const limit of [0, -1, 10_001, 1.5, "5", null, true]) {
      expect(refusal({ messages: { stream: "S", limit } })).toBe(
        "limit is a whole number from 1 to 10,000. Nothing was sent.",
      );
    }
    const from = (value: unknown) => refusal({ messages: { stream: "S", from: value } });
    for (const value of ["middle", null, 1, [], {}, { seq: 1, time: "x" }, { at: 1 }])
      expect(from(value)).toStartWith("from is");
    for (const seq of [0, -1, 1.5, "", "x", "1.0", "18446744073709551616", null, "1".repeat(21)]) {
      expect(from({ seq })).toStartWith("seq is a whole number");
    }
    expect(refusal('{"messages":{"stream":"S","from":{"seq":1e400}}}')).toStartWith("seq is a whole number");
    for (const time of [
      "2026-12-01",
      "2026-12-01T00:00:00",
      "2026-02-29T00:00:00Z",
      "2026-13-01T00:00:00Z",
      "2026-12-01T24:00:00Z",
      "2026-12-01T00:00:00.1234567890Z",
      "2026-12-01 00:00:00Z",
      "now",
      1,
    ]) {
      expect(from({ time })).toStartWith("time is a date and a time with a zone");
    }
  });
});
