import { describe, expect, test } from "bun:test";
import { NatsError } from "../../src/errors";
import { type Frame, type Keep, Parser } from "../../src/parser";

const ALL: Keep = { header: true, body: Number.MAX_SAFE_INTEGER };

function frames(chunks: readonly (string | Buffer)[], keep: Keep = ALL): Frame[] {
  const parser = new Parser(() => keep);
  return chunks.flatMap((chunk) => [...parser.feed(Buffer.from(chunk))]);
}

/** What a frame says, its bytes as text. */
const told = (frame: Frame) =>
  frame.kind === "message"
    ? { ...frame, header: frame.header.toString(), body: frame.body.toString(), tail: frame.tail.toString() }
    : frame;

const TEXT =
  "INFO {\"a\":1}\r\nPING\r\nPONG\r\n+OK\r\n-ERR 'Some Words'\r\nMSG a.b 1 5\r\nhe\r\no\r\nMSG a.b 1 reply.x 0\r\n\r\nHMSG a.b 1 12 15\r\nNATS/1.0\r\n\r\nabc\r\nPING\r\n";
const FRAMES = [
  { kind: "info", text: '{"a":1}' },
  { kind: "ping" },
  { kind: "pong" },
  { kind: "ok" },
  { kind: "error", text: "'Some Words'" },
  { kind: "message", subject: "a.b", header: "", body: "he\r\no", tail: "", size: 5 },
  { kind: "message", subject: "a.b", header: "", body: "", tail: "", size: 0 },
  { kind: "message", subject: "a.b", header: "NATS/1.0\r\n\r\n", body: "abc", tail: "", size: 3 },
  { kind: "ping" },
];

describe("the bytes of a server", () => {
  test("are the same frames however they are cut", () => {
    expect(frames([TEXT]).map(told)).toEqual(FRAMES as never);
    for (let at = 0; at <= TEXT.length; at += 1) {
      expect(frames([TEXT.slice(0, at), TEXT.slice(at)]).map(told)).toEqual(FRAMES as never);
    }
    expect(frames(TEXT.split("")).map(told)).toEqual(FRAMES as never);
  });

  test("are idle only where no frame is begun", () => {
    const parser = new Parser(() => ALL);
    expect(parser.idle).toBe(true);
    for (const [bytes, idle] of [
      ["P", false],
      ["ING\r\n", true],
      ["MSG a 1 1\r\n", false],
      ["x", false],
      ["\r", false],
      ["\n", true],
    ] as const) {
      expect([...parser.feed(Buffer.from(bytes))].length).toBeLessThan(2);
      expect(parser.idle).toBe(idle);
    }
  });

  test("are kept as far as they are asked for, with the end of a longer body", () => {
    const body = `${"a".repeat(1_000)}${"b".repeat(300)}`;
    const text = `HMSG s 1 12 1312\r\nNATS/1.0\r\n\r\n${body}\r\nPING\r\n`;
    for (const chunks of [[text], text.split(""), [text.slice(0, 40), text.slice(40, 1_100), text.slice(1_100)]]) {
      const [message, ping] = frames(chunks, { header: false, body: 10 });
      expect(told(message as Frame)).toEqual({
        kind: "message",
        subject: "s",
        header: "",
        body: "a".repeat(10),
        tail: "b".repeat(256),
        size: 1_300,
      } as never);
      expect(ping).toEqual({ kind: "ping" });
      expect(told(frames(chunks, { header: true, body: 0 })[0] as Frame)).toMatchObject({
        header: "NATS/1.0\r\n\r\n",
        body: "",
        tail: "",
        size: 1_300,
      } as never);
    }
  });
});

describe("bytes that are not the protocol's", () => {
  const LENGTHS = ["-1", "x", "1.0", "1e3", "0x10", "+1", "", "99999999999", "9007199254740993", "NaN", "٣"];
  const BROKEN = [
    "HELLO\r\n",
    "ping\r\n",
    "PING\n",
    "PING \n",
    "+OK\t\n",
    "\r\n",
    "\n",
    "HTTP/1.1 400 Bad Request\r\n",
    "MSG\r\n",
    "MSG a\r\n",
    "MSG a 1\r\n",
    "MSG a 1 b c 5\r\n",
    "MSG a  1 5\r\n",
    "HMSG a 1 5\r\n",
    "HMSG a 1 13 12\r\n",
    "MSG a 1 134217729\r\n",
    "HMSG a 1 262145 300000\r\n",
    "MSG a 1 2\r\nabc\r\n",
    "MSG a 1 2\r\nabx\n",
    "MSG a 1 2\r\nab\rx",
    ...LENGTHS.map((length) => `MSG a 1 ${length}\r\n`),
    ...LENGTHS.map((length) => `HMSG a 1 ${length} 20\r\n`),
    ...LENGTHS.map((length) => `HMSG a 1 12 ${length}\r\n`),
  ];

  test("are an error, alone, with what follows them and in two parts", () => {
    for (const text of BROKEN) {
      const behind = `${text}PING\r\n`;
      const middle = Math.floor(text.length / 2);
      for (const chunks of [[text], [behind], [text.slice(0, middle), text.slice(middle)]]) {
        let thrown: unknown;
        try {
          frames(chunks);
        } catch (error) {
          thrown = error;
        }
        expect(thrown, JSON.stringify(chunks)).toBeInstanceOf(NatsError);
        expect((thrown as NatsError).kind).toBe("connection");
      }
    }
  });

  test("leave the frames before them told", () => {
    const parser = new Parser(() => ALL);
    const told: Frame[] = [];
    expect(() => {
      for (const frame of parser.feed(Buffer.from("PONG\r\nHELLO\r\n"))) told.push(frame);
    }).toThrow("The answer is not one of NATS. Check Host and Port.");
    expect(told).toEqual([{ kind: "pong" }]);
  });
});
