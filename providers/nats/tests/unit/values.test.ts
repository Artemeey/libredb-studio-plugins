import { describe, expect, test } from "bun:test";
import { parseExact } from "../../src/answer";
import { shownFigure, shownHeaders, shownValue } from "../../src/values";

const KEPT = 262_144;
const whole = (value: string | Buffer) => shownValue(Buffer.from(value), Buffer.byteLength(value));

describe("a value", () => {
  test("is text where its bytes are, and base64 otherwise", () => {
    expect(whole("")).toEqual({ text: "", encoding: null, cut: false });
    expect(whole('{"a": 1}\n')).toEqual({ text: '{"a": 1}\n', encoding: "utf8", cut: false });
    expect(whole("ünï 🙂")).toEqual({ text: "ünï 🙂", encoding: "utf8", cut: false });
    expect(whole("a\0b")).toEqual({ text: "YQBi", encoding: "base64", cut: false });
    expect(whole(Buffer.from([0xff, 0xfe]))).toEqual({ text: "//4=", encoding: "base64", cut: false });
    // Half a character at the end of a whole value is no text.
    expect(whole(Buffer.from([0x61, 0xc3])).encoding).toBe("base64");
  });

  test("that is longer than a cell ends at a whole character", () => {
    for (const [character, bytes] of [
      ["a", 1],
      ["é", 2],
      ["€", 3],
      ["🙂", 4],
    ] as const) {
      for (let before = 0; before < 4; before += 1) {
        const all = Buffer.from("x".repeat(before) + character.repeat(KEPT + 1));
        const { text, encoding, cut } = shownValue(all.subarray(0, KEPT), all.length);
        expect({ encoding, cut }).toEqual({ encoding: "utf8", cut: true });
        expect(text).toBe("x".repeat(before) + character.repeat(Math.floor((KEPT - before) / bytes)));
      }
    }
  });

  test("of a cell's length is whole, and one of bytes has as many characters at most", () => {
    const text = Buffer.alloc(KEPT, "a");
    expect(shownValue(text, KEPT)).toEqual({ text: text.toString(), encoding: "utf8", cut: false });
    const bytes = Buffer.alloc(KEPT, 0xff);
    expect(shownValue(bytes, KEPT)).toMatchObject({ encoding: "base64", cut: true });
    expect(shownValue(bytes, KEPT).text).toHaveLength(KEPT);
    expect(shownValue(bytes.subarray(0, (KEPT / 4) * 3), (KEPT / 4) * 3).cut).toBe(false);
  });
});

test("headers are an object, equal names a list in their order", () => {
  expect(shownHeaders([])).toBeNull();
  const headers = shownHeaders([
    ["A", "1"],
    ["__proto__", "x"],
    ["A", "2"],
  ]);
  expect(JSON.stringify(headers)).toBe('{"A":["1","2"],"__proto__":"x"}');
});

test("a figure past what a number holds is its digits", () => {
  const [big, small, none] = parseExact('[9007199254740993, 12, "x"]') as unknown[];
  expect([shownFigure(big), shownFigure(small), shownFigure(none)]).toEqual(["9007199254740993", 12, null]);
});
