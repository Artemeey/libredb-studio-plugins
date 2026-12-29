/** The messages of a stream by both ways of reading, against streams that change while they are read. */
import { describe, expect, test } from "bun:test";
import { mostAtOnce } from "../../src/messages";
import { publish, type StreamModel } from "../helpers/jetstream";
import { callContext, refusalOf } from "../helpers/served";
import { session, type TestSession } from "../helpers/session";

const API = "$JS.API.";
const WAYS = [
  ["direct reads", true],
  ["one message for each request", false],
] as const;

function fill(stream: StreamModel, count: number, subjectOf = (at: number) => `s.${at % 4}`): void {
  for (let at = 1; at <= count; at += 1) publish(stream, subjectOf(at), `m${at}`);
}

const remove = (stream: StreamModel, gone: (seq: bigint) => boolean): void => {
  stream.messages = stream.messages.filter(({ seq }) => !gone(seq));
};
const sequences = (rows: readonly Record<string, unknown>[]) => rows.map(({ sequence }) => Number(sequence));
const range = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, at) => from + at);

async function pages(open: TestSession, request: unknown, size: number) {
  const all: number[] = [];
  for (let offset = 0; ; offset += size) {
    // oxlint-disable-next-line no-await-in-loop -- each page goes on from the one before it.
    const { rows, rowCount } = await open.run(request, { limit: size, offset });
    all.push(...sequences(rows));
    if (rows.length < size) return { all, rowCount };
  }
}

describe.each(WAYS)("by %s", (_name, allow_direct) => {
  const made = async (count: number, more = {}) => {
    const open = await session();
    const stream = open.model.add("S", { allow_direct, ...more });
    fill(stream, count);
    return { open, stream };
  };

  test("every message is told once with what it holds", async () => {
    const { open, stream } = await made(0);
    publish(stream, "s.a", '{"id":1}', { headers: ["X: 1", "X: 2", "Nats-Sequence: 99", "Nats-Subject: mine"] });
    publish(stream, "s.b", Buffer.from([0xff]));
    publish(stream, "s.c", "");
    const { rows, rowCount, notices } = await open.run({ messages: { stream: "S" } });
    expect(rows).toEqual([
      {
        sequence: "1",
        time: "2026-12-01T00:00:00.000123456Z",
        subject: "s.a",
        data: '{"id":1}',
        encoding: "utf8",
        size: 8,
        headers: { X: ["1", "2"], "Nats-Sequence": "99", "Nats-Subject": "mine" },
      },
      {
        sequence: "2",
        time: "2026-12-01T00:00:01.000123456Z",
        subject: "s.b",
        data: "/w==",
        encoding: "base64",
        size: 1,
        headers: null,
      },
      {
        sequence: "3",
        time: "2026-12-01T00:00:02.000123456Z",
        subject: "s.c",
        data: "",
        encoding: null,
        size: 0,
        headers: null,
      },
    ]);
    expect({ rowCount, notices }).toEqual({ rowCount: 3, notices: [] });
  });

  test("a read ends at the last sequence of its start, whatever is stored meanwhile", async () => {
    const { open, stream } = await made(700);
    open.model.on = ({ subject }) => {
      if (subject.includes(".GET.")) publish(stream, "s.1", "later");
    };
    expect(sequences((await open.run({ messages: { stream: "S" } }, { unlimited: true })).rows)).toEqual(range(1, 700));
  });

  test("pages miss nothing that stays and repeat nothing while others store and delete", async () => {
    const { open, stream } = await made(300);
    let turn = 0;
    open.model.on = ({ subject }) => {
      if (!subject.includes(".GET.")) return;
      turn += 1;
      publish(stream, "s.1", "later");
      // The oldest is pushed out, and one of the middle is deleted.
      remove(stream, (seq) => seq === BigInt(turn) || seq === BigInt(100 + turn * 7));
    };
    const { all } = await pages(open, { messages: { stream: "S" } }, 40);
    const left = new Set(stream.messages.map(({ seq }) => Number(seq)));
    expect(all).toEqual([...new Set(all)].sort((one, other) => one - other));
    expect(range(1, 300).filter((seq) => left.has(seq) && !all.includes(seq))).toEqual([]);
    expect(all.every((seq) => seq <= 300)).toBe(true);
  });

  test("a filter finds each match over any gap, one in 3,000 too", async () => {
    const open = await session();
    const stream = open.model.add("S", { allow_direct });
    fill(stream, 9_000, (at) => (at % 3_000 === 7 ? "s.rare" : "s.x"));
    remove(stream, (seq) => seq > BigInt(3_100) && seq < BigInt(5_900));
    const { rows, rowCount } = await open.run({ messages: { stream: "S", subject: "s.rare" } });
    expect(sequences(rows)).toEqual([7, 3_007, 6_007]);
    expect(rowCount).toBe(3);
    const none = await open.run({ messages: { stream: "S", subject: "s.none" } });
    expect([none.rows.length, none.rowCount]).toEqual([0, 0]);
  });

  test("starts at a sequence, at the first one where it is lower, and past the end at nothing", async () => {
    const { open, stream } = await made(20);
    remove(stream, (seq) => seq < BigInt(5) || seq === BigInt(10));
    const from = async (seq: unknown) => sequences((await open.run({ messages: { stream: "S", from: { seq } } })).rows);
    expect(await from(1)).toEqual([...range(5, 9), ...range(11, 20)]);
    expect(await from(10)).toEqual(range(11, 20));
    expect(await from(21)).toEqual([]);
    expect(await from("18446744073709551615")).toEqual([]);
  });

  test("starts at a time, which asks one message for its sequence", async () => {
    const { open } = await made(20);
    const from = async (time: string) =>
      sequences((await open.run({ messages: { stream: "S", from: { time } } })).rows);
    expect(await from("2026-12-01T00:00:10Z")).toEqual(range(11, 20));
    expect(await from("2026-11-01T00:00:00Z")).toEqual(range(1, 20));
    expect(await from("2027-01-01T00:00:00Z")).toEqual([]);
  });

  test("keeps every digit of sequences past 2^53", async () => {
    const open = await session();
    const stream = open.model.add("S", { allow_direct });
    const first = BigInt("9007199254740991");
    for (let at = 0; at < 40; at += 1) publish(stream, "s.a", "", { seq: first + BigInt(at) });
    const { rows } = await open.run({ messages: { stream: "S" } }, { unlimited: true });
    expect(rows.map(({ sequence }) => sequence)).toEqual(range(0, 39).map((at) => String(first + BigInt(at))));
    const last = await open.run({ messages: { stream: "S", from: "last", limit: 3 } });
    expect(last.rows.map(({ sequence }) => sequence)).toEqual(range(37, 39).map((at) => String(first + BigInt(at))));
  });

  test("ends at the limit of the text over pages, and says how many rows only a whole result has", async () => {
    const { open } = await made(100);
    const limited = { messages: { stream: "S", limit: 30 } };
    expect((await open.run(limited)).rowCount).toBe(30);
    expect((await open.run(limited, { limit: 30, offset: 0 })).rowCount).toBeUndefined();
    const { all, rowCount } = await pages(open, limited, 20);
    expect(all).toEqual(range(1, 30));
    expect(rowCount).toBeUndefined();
  });

  test("tells how many values it cut, and their whole size", async () => {
    const { open, stream } = await made(0);
    publish(stream, "s.a", "é".repeat(200_000));
    publish(stream, "s.b", "short");
    const { rows, notices } = await open.run({ messages: { stream: "S" } });
    expect(rows[0]).toMatchObject({ size: 400_000, data: "é".repeat(131_072), encoding: "utf8" });
    expect(notices).toEqual(["1 value was cut at 256 KiB; size is the whole."]);
  });
});

test("a result tells of the values a later part cut as more than those it told of", async () => {
  const open = await session();
  const stream = open.model.add("S", { allow_direct: false });
  for (let at = 0; at < 20; at += 1) publish(stream, "s.a", "a".repeat(300_000));
  const { notices, later } = await open.run({ messages: { stream: "S" } }, { unlimited: true });
  expect(notices).toEqual(["16 values were cut at 256 KiB; size is the whole."]);
  expect(later).toEqual(["4 more values were cut at 256 KiB; size is the whole."]);
});

test("a message is read whatever its size is, one whose answer is just longer than what is kept too", async () => {
  const open = await session();
  const stream = open.model.add("S", { allow_direct: false });
  const sizes: unknown[] = [];
  const told: unknown[] = [];
  // The answer passes 1 MiB, the part of it that is kept, within these sizes.
  for (let size = 786_300; size < 786_380; size += 1) {
    stream.messages = [];
    const { time } = publish(stream, "s.x", Buffer.alloc(size, "a"));
    sizes.push([size, time, true]);
    // oxlint-disable-next-line no-await-in-loop -- one size after another.
    const [row] = (await open.run({ messages: { stream: "S" } })).rows;
    told.push([row?.size, row?.time, row?.data === "a".repeat(262_144)]);
  }
  expect(told).toEqual(sizes);
});

test("a message is asked for by itself only where one can be, since the server counts each miss as an error", async () => {
  const open = await session();
  fill(open.model.add("S", { allow_direct: false }), 5);
  open.asked();
  expect((await open.run({ messages: { stream: "S", limit: 100 } })).rows).toHaveLength(5);
  expect(open.asked()).toEqual(["STREAM.INFO.S", ...Array.from({ length: 5 }, () => "STREAM.MSG.GET.S")]);
});

test("a result that is closed while a part of it is out does not wait for that part", async () => {
  let silent = false;
  const open = await session({ answers: (request) => (silent ? undefined : open.model.answers(request)) });
  fill(open.model.add("S"), 2_000);
  const statement = JSON.stringify({ messages: { stream: "S" } });
  const answer = await open.provider.console?.execute?.(
    open.handle,
    { statement, page: { unlimited: true } },
    callContext(),
  );
  const result = answer?.results[0];
  const bound = { maxRows: 10_000, maxBytes: 1_048_576, measure: () => 1 };
  await result?.next(bound);
  silent = true;
  const waits = refusalOf(result?.next(bound));
  await Bun.sleep(20);
  const from = performance.now();
  await result?.close();
  expect(performance.now() - from).toBeLessThan(1_000);
  expect((await waits).kind).toBe("cancelled");
});

describe("the last messages", () => {
  const last = (more = {}) => ({ messages: { stream: "S", from: "last", limit: 10, ...more } });

  test("are found with one request where nothing was deleted", async () => {
    const open = await session();
    fill(open.model.add("S"), 1_000);
    open.asked();
    expect(sequences((await open.run(last())).rows)).toEqual(range(991, 1_000));
    // The stream, one probe, and the batch, behind which the stream itself is asked once.
    expect(open.asked()).toEqual(["STREAM.INFO.S", "DIRECT.GET.S", "DIRECT.GET.S"]);
  });

  test.each([false, true])("are the last of a subject and over gaps, a message counting itself: %p", async (counts) => {
    const open = await session();
    open.model.countsItself = counts;
    const stream = open.model.add("S");
    fill(stream, 2_000, (at) => (at % 37 === 0 ? "s.some" : "s.x"));
    remove(stream, (seq) => seq > BigInt(1_500) && seq < BigInt(1_990));
    const all = stream.messages.map(({ seq, subject }) => ({ seq: Number(seq), subject }));
    const some = all.filter(({ subject }) => subject === "s.some").map(({ seq }) => seq);
    for (const limit of [1, 2, 10, 11, 12, 39, 40, 41, 1_000]) {
      // oxlint-disable-next-line no-await-in-loop -- one read after another.
      const read = await open.run(last({ limit, subject: "s.some" }), { unlimited: true });
      expect(sequences(read.rows)).toEqual(some.slice(-limit));
      // oxlint-disable-next-line no-await-in-loop -- as above.
      const every = await open.run(last({ limit }), { unlimited: true });
      expect(sequences(every.rows)).toEqual(all.map(({ seq }) => seq).slice(-limit));
    }
    expect((await open.run(last({ subject: "s.none" }))).rows).toEqual([]);
  });

  test("are as many as asked for though others store while they are found", async () => {
    const open = await session();
    const stream = open.model.add("S");
    fill(stream, 500, (at) => (at % 5 === 0 ? "s.some" : "s.x"));
    open.model.on = ({ subject }) => {
      if (subject.includes("DIRECT")) publish(stream, "s.some", "later");
    };
    const { rows } = await open.run(last({ subject: "s.some" }));
    expect(rows).toHaveLength(10);
    expect(sequences(rows)).toEqual(sequences(rows).toSorted((one, other) => one - other));
  });

  test("leave no message out where others store between the requests at the end", async () => {
    const open = await session();
    const stream = open.model.add("S");
    fill(stream, 5);
    let asked = 0;
    open.model.on = ({ subject }) => {
      if (!subject.includes("MSG.GET")) return;
      asked += 1;
      if (asked === 1) publish(stream, "s.x", "later");
      if (asked === 3) fill(stream, 2);
    };
    const { rows } = await open.run(last());
    const read = sequences(rows);
    expect(read).toEqual(range(read[0] as number, (read[0] as number) + read.length - 1));
  });

  test("of an empty stream are none", async () => {
    const open = await session();
    open.model.add("S");
    open.model.add("T", { allow_direct: false });
    expect((await open.run(last())).rowCount).toBe(0);
    expect((await open.run({ messages: { stream: "T", from: "last" } })).rowCount).toBe(0);
  });

  test("without direct reads are counted by sequence, and say where that comes short", async () => {
    const open = await session();
    const stream = open.model.add("S", { allow_direct: false });
    fill(stream, 100);
    expect(await open.run(last())).toMatchObject({ notices: [], rowCount: 10 });
    remove(stream, (seq) => seq === BigInt(95));
    const { rows, notices } = await open.run(last());
    expect(sequences(rows)).toEqual([91, 92, 93, 94, 96, 97, 98, 99, 100]);
    expect(notices).toEqual(["Deleted messages in this range make the result shorter than the limit."]);
    await expect(open.run(last({ subject: "s.1" }))).rejects.toThrow(
      "The last messages of a subject need direct reads, which this stream does not allow. Give from a sequence or a time.",
    );
  });
});

describe("a server below 2.11", () => {
  test("is asked for one message at a time, and not from a time", async () => {
    const open = await session({ greeting: { version: "2.10.29" } });
    fill(open.model.add("S"), 30);
    open.asked();
    expect(sequences((await open.run({ messages: { stream: "S" } })).rows)).toEqual(range(1, 30));
    expect(new Set(open.asked())).toEqual(new Set(["STREAM.INFO.S", "STREAM.MSG.GET.S"]));
    await expect(open.run({ messages: { stream: "S", from: { time: "2026-12-01T00:00:00Z" } } })).rejects.toThrow(
      "Reading from a time needs NATS 2.11 or later. Give a sequence. Nothing was read.",
    );
  });
});

describe("a copy that answers in the place of the stream", () => {
  /** What a copy with fewer messages has of `stream`, under its own name or, as a replica, under the stream's. */
  const copyOf = (stream: StreamModel, name: string, kept: (seq: bigint) => boolean): StreamModel => ({
    ...stream,
    config: { ...stream.config, name },
    messages: stream.messages.filter(({ seq }) => kept(seq)),
  });

  test("and is behind ends no read early", async () => {
    const open = await session();
    const stream = open.model.add("S");
    fill(stream, 50);
    const behind = copyOf(stream, "S", (seq) => seq <= BigInt(20));
    open.model.copy = () => behind;
    expect(sequences((await open.run({ messages: { stream: "S" } })).rows)).toEqual(range(1, 50));
    const empty = copyOf(stream, "S", () => false);
    open.model.copy = () => empty;
    expect(sequences((await open.run({ messages: { stream: "S" } })).rows)).toEqual(range(1, 50));
  });

  test("and has limits of its own leaves no hole, whenever it answers", async () => {
    const open = await session();
    const stream = open.model.add("S");
    fill(stream, 1_200);
    const short = copyOf(stream, "COPY", (seq) => seq > BigInt(1_190));
    for (const every of [1, 2, 3]) {
      let asked = 0;
      open.model.copy = () => ((asked += 1) % every === 0 ? short : undefined);
      // oxlint-disable-next-line no-await-in-loop -- one read after another.
      const read = await open.run({ messages: { stream: "S" } }, { unlimited: true });
      expect(sequences(read.rows)).toEqual(range(1, 1_200));
    }
    let asked = 0;
    open.model.copy = () => ((asked += 1) % 2 === 0 ? short : undefined);
    open.asked();
    await open.run({ messages: { stream: "S" } }, { unlimited: true });
    // Only the messages of the batch a copy answered are asked for one by one, and not the rest of the stream.
    expect(open.asked().filter((request) => request.startsWith("STREAM.MSG.GET")).length).toBeLessThan(200);
    const last = { messages: { stream: "S", from: "last", limit: 30, subject: "s.1" } };
    expect(sequences((await open.run(last)).rows)).toEqual(
      range(1, 1_200)
        .filter((seq) => seq % 4 === 1)
        .slice(-30),
    );
    open.model.copy = () => short;
    await expect(open.run(last)).rejects.toThrow("copies of the stream answered in its place");
  });
});

test("a batch whose sequences do not rise ends the read, since a message would be told twice", async () => {
  const open = await session();
  fill(open.model.add("S"), 3);
  const message = (seq: number) => ({
    header: `NATS/1.0\r\nNats-Stream: S\r\nNats-Subject: s.1\r\nNats-Sequence: ${seq}\r\nNats-Time-Stamp: t\r\n\r\n`,
  });
  const end = { header: "NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\n\r\n" };
  for (const order of [
    [2, 2],
    [3, 1],
    [0, 1],
  ]) {
    open.model.instead = ({ subject }) => (subject.includes("DIRECT") ? [...order.map(message), end] : undefined);
    // oxlint-disable-next-line no-await-in-loop -- one read after another.
    await expect(open.run({ messages: { stream: "S" } })).rejects.toThrow("The answer is not one of NATS.");
  }
});

test("the answers that are out together stay within their bytes", () => {
  expect(mostAtOnce(1_048_576)).toBe(16);
  expect(mostAtOnce(8 * 1_048_576)).toBe(4);
  expect(mostAtOnce(64 * 1_048_576)).toBe(1);
});

test("nothing but the requests of the table is published", async () => {
  const open = await session();
  fill(open.model.add("S"), 10);
  await open.run({ messages: { stream: "S" } });
  expect(open.server.requests.every(({ subject }) => subject.startsWith(API))).toBe(true);
  expect(open.server.received()).not.toMatch(/UNSUB|HPUB|ACK|CREATE/);
});
