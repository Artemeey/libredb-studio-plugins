/** The tree, a described object and an object's source. */
import { describe, expect, test } from "bun:test";
import type { TreeRequest } from "@libredb/provider-sdk/calls";
import { readPath } from "../../src/kinds";
import { createStreams, listObjects, listStreams } from "../../src/objects";
import { publish } from "../helpers/jetstream";
import { callContext, refusalOf } from "../helpers/served";
import { session, type TestSession } from "../helpers/session";

const tree = async (open: TestSession, request: TreeRequest) =>
  (await open.provider.objects?.tree?.(open.handle, request, callContext())) as never as Record<string, never>;
const source = async (open: TestSession, path: readonly string[], kind = "stream") =>
  open.provider.objects?.source?.(open.handle, { path, kind }, callContext());

const listOf = (kind: string): TreeRequest => ({ action: "list", container: [], kind });
const LIST = listOf("stream");
const COUNT = { action: "count", container: [] } as never as TreeRequest;

/** Refuses the requests whose subject holds one of `parts`, as a user without the right is refused. */
const refusing = (open: TestSession, ...parts: readonly string[]) => {
  open.model.instead = ({ subject }) =>
    parts.some((part) => subject.includes(part))
      ? Buffer.from(`-ERR 'Permissions Violation for Publish to "${subject}"'\r\n`)
      : undefined;
};

describe("the tree", () => {
  test("shows streams, buckets and stores as what they are, by one listing", async () => {
    const open = await session();
    publish(open.model.add("ORDERS"), "orders.a", "12345");
    open.model.add("KV_app", { sealed: true });
    open.model.add("OBJ_files");
    open.model.add("app", { mirror: { name: "x" } });
    open.asked();
    const counts = await tree(open, COUNT);
    const [streams, buckets, stores] = [
      await tree(open, LIST),
      await tree(open, listOf("bucket")),
      await tree(open, listOf("object_store")),
    ];
    expect(open.asked()).toEqual(["STREAM.LIST"]);
    expect(counts).toEqual({
      counts: { stream: { count: 2 }, bucket: { count: 1 }, object_store: { count: 1 } },
    } as never);
    expect([buckets, stores]).toEqual([
      { objects: [{ path: ["KV_app"], name: "app", kind: "bucket", sizeBytes: 0, status: "sealed" }] },
      { objects: [{ path: ["OBJ_files"], name: "files", kind: "object_store", sizeBytes: 0 }] },
    ] as never);
    expect(streams).toEqual({
      objects: [
        { path: ["ORDERS"], name: "ORDERS", kind: "stream", rowCount: 1, sizeBytes: 5 },
        { path: ["app"], name: "app", kind: "stream", rowCount: 0, sizeBytes: 0 },
      ],
    } as never);
    expect(await tree(open, { action: "containers", parent: [] } as never)).toEqual({ containers: [] } as never);
  });

  test("lists again once the listing is old", async () => {
    let now = 0;
    const streams = createStreams(() => now);
    let asked = 0;
    const reader = {
      json: async () => {
        asked += 1;
        return { total: 0, streams: null };
      },
    } as never;
    for (now of [0, 4_999, 5_000, 5_001]) {
      // oxlint-disable-next-line no-await-in-loop -- each call follows the one before it.
      await streams.list(reader);
    }
    expect(asked).toBe(2);
  });

  test("names each stream once while others are made and deleted between the pages", async () => {
    const names = Array.from({ length: 700 }, (_, at) => `s${1_000 + at}`);
    for (const change of ["made", "deleted"] as const) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session();
      for (const name of names) open.model.add(name);
      let asked = 0;
      open.model.on = ({ subject }) => {
        if (!subject.includes("STREAM.LIST")) return;
        asked += 1;
        if (asked !== 2 && asked !== 3) return;
        for (let at = 0; at < 60; at += 1) {
          if (change === "made") open.model.add(`a${asked}${100 + at}`);
          else open.model.streams.delete(`s${1_000 + at + (asked - 2) * 60}`);
        }
      };
      // oxlint-disable-next-line no-await-in-loop -- as above.
      const { objects } = await tree(open, LIST);
      const told = (objects as { name: string }[]).map(({ name }) => name);
      expect(new Set(told).size).toBe(told.length);
      expect(names.filter((name) => open.model.streams.has(name) && !told.includes(name))).toEqual([]);
    }
  });

  test("comes to its end where the server names streams whose node does not answer, and says so", async () => {
    const names = Array.from({ length: 700 }, (_, at) => `s${1_000 + at}`);
    // Whole pages, both ends of a page, and one here and there.
    for (const isMissing of [
      (at: number) => at % 3 === 0,
      (at: number) => at < 256,
      (at: number) => at > 200 && at < 600,
      (at: number) => at === 255 || at === 256,
      () => true,
    ]) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session();
      let asked = 0;
      open.model.instead = ({ payload }) => {
        asked += 1;
        if (asked > 20) return Buffer.from("-ERR 'asked too often'\r\n");
        const { offset } = JSON.parse(payload) as { offset: number };
        const page = names.slice(offset, offset + 256).map((name, at) => ({ name, missing: isMissing(offset + at) }));
        const streams = page.filter((each) => !each.missing).map(({ name }) => ({ config: { name }, state: {} }));
        const missing = page.filter((each) => each.missing).map(({ name }) => name);
        return [{ body: JSON.stringify({ total: names.length, streams, missing }) }];
      };
      const count = names.filter((_, at) => !isMissing(at)).length;
      const sampledFrom = "the streams whose node answers";
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const { counts } = await tree(open, COUNT);
      expect(counts).toMatchObject({ stream: { count, sampledFrom } } as never);
      expect(asked).toBe(3);
    }
  });

  test.each([
    ["small values", `{"config":{"name":"NAME"},"x":[${"{},".repeat(480_000)}{}]}`],
    ["long texts", `{"config":{"name":"NAME","metadata":{"a":"${"a".repeat(15_728_640)}"}}}`],
  ])("ends where the pages of its list hold too much together: %s", async (_name, stream) => {
    const open = await session();
    let asked = 0;
    open.model.instead = () => {
      asked += 1;
      const total = asked < 5 ? 1_000 : 0;
      return [{ body: `{"total":${total},"streams":[${stream.replace("NAME", `s${asked}`)}]}` }];
    };
    expect(await refusalOf(tree(open, COUNT))).toMatchObject({
      kind: "byte-budget-refusal",
      message:
        "The answers to this call are larger than 64 MiB together, or hold too many values. Studio cannot list this much.",
    });
  });

  test("says of a user that may not list why there are no numbers, and refuses the list", async () => {
    const open = await session();
    refusing(open, "STREAM.LIST");
    const unavailable = "This user may not list streams.";
    expect(await tree(open, COUNT)).toEqual({
      counts: { stream: { unavailable }, bucket: { unavailable }, object_store: { unavailable } },
    } as never);
    expect(await refusalOf(tree(open, LIST))).toMatchObject({ kind: "permission", message: unavailable });
  });

  test("takes no level above its streams", async () => {
    const list = listObjects(createStreams(), undefined as never, ["x"], "stream");
    await expect(list).rejects.toThrow("The tree of NATS has no level above its streams. Nothing was sent.");
  });

  test("says where a list is not whole", async () => {
    const page = (offset: number) =>
      Array.from({ length: 256 }, (_, at) => ({ config: { name: `s${100_000 + offset + at}` }, state: {} }));
    const { entries, more } = await listStreams({
      json: async ({ offset }: { offset: number }) => ({ total: 50_000, streams: page(offset) }),
    } as never);
    expect([entries.length, more]).toEqual([10_000, true]);
  });
});

describe("a described object", () => {
  test("has the columns of what a click reads", async () => {
    const open = await session();
    publish(open.model.add("ORDERS"), "orders.a", "1");
    publish(open.model.add("KV_app"), "$KV.app.a", "1");
    publish(open.model.add("OBJ_files"), "$O.files.M.YQ==", '{"name":"a"}');
    const clicks = [
      ["ORDERS", "stream", { messages: { stream: "ORDERS" } }],
      ["KV_app", "bucket", { keys: { bucket: "app" } }],
      ["OBJ_files", "object_store", { objects: { bucket: "files" } }],
    ] as const;
    for (const [name, kind, request] of clicks) {
      // oxlint-disable-next-line no-await-in-loop -- one object after another.
      const { detail } = await tree(open, { action: "describe", path: [name], kind } as never);
      const columns = (detail as { columns: { name: string }[] }).columns.map((column) => column.name);
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect(columns).toEqual(Object.keys((await open.run(request)).rows[0] ?? {}));
    }
    const refused = await refusalOf(tree(open, { action: "describe", path: ["gone"], kind: "stream" } as never));
    expect(refused.message).toBe('The stream "gone" does not exist.');
  });

  test("comes with 200 others at most, and says so", async () => {
    const open = await session();
    for (let at = 0; at < 230; at += 1) open.model.add(`s${100 + at}`);
    open.model.add("KV_app");
    const all = await tree(open, { action: "describeMany", container: [], kind: "stream" } as never);
    expect((all.details as unknown[]).length).toBe(200);
    expect(all.truncated).toEqual({
      limit: 200,
      reason: "The first 200 of 230 by name are described.",
    } as never);
    const few = await tree(open, { action: "describeMany", container: [], kind: "stream", limit: 5 } as never);
    expect((few.details as unknown[]).length).toBe(5);
  });

  test("is never asked for under a name that is another subject", async () => {
    const open = await session();
    open.asked();
    for (const path of [["a.b"], [">"], ["*"], ["a b"], ["a\r\nPUB x 0"]]) {
      // oxlint-disable-next-line no-await-in-loop -- one refusal after another.
      expect((await refusalOf(tree(open, { action: "describe", path, kind: "stream" } as never))).message).toEndWith(
        "sent.",
      );
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect((await refusalOf(source(open, path))).message).toEndWith("sent.");
    }
    expect(open.asked()).toEqual([]);
    for (const path of [[], ["a", "b"], [""]]) expect(() => readPath(path)).toThrow("Nothing was sent.");
  });
});

describe("a source", () => {
  test("is what the server says of the stream and of its consumers, and no message", async () => {
    const open = await session();
    const stream = open.model.add("ORDERS", { mirror: { name: "origin" } });
    publish(stream, "orders.a", "the words of a message");
    stream.consumers = [{ name: "one", config: { durable_name: "one" } }];
    const document = await source(open, ["ORDERS"]);
    expect(document?.parts.map(({ id }) => id)).toEqual(["configuration", "state", "consumers"]);
    const texts = document?.parts.map((part) => JSON.parse(("text" in part && part.text) || "null")) ?? [];
    expect(texts[0]).toMatchObject({ name: "ORDERS", mirror: { name: "origin" } });
    expect(texts[1]).toEqual({
      state: { messages: 1, bytes: 22, first_seq: 1, last_seq: 1, consumer_count: 1 },
      cluster: { leader: "one" },
      mirror: { name: "origin", lag: 0 },
    });
    expect(texts[2]).toEqual([{ name: "one", config: { durable_name: "one" } }]);
    expect(JSON.stringify(document)).not.toContain("the words of a message");
  });

  test("keeps the digits of a large number, and says where a part is too long or not whole", async () => {
    const open = await session();
    const stream = open.model.add("ORDERS", { max_bytes: BigInt("9223372036854775807") });
    stream.consumers = Array.from({ length: 300 }, (_, at) => ({ name: `c${at}` }));
    const document = await source(open, ["ORDERS"]);
    expect(JSON.stringify(document)).toContain("9223372036854775807");
    expect(document?.parts.at(-1)).toMatchObject({
      id: "more-consumers",
      unavailable: 'The first 256 of 300 consumers are shown. A request {"consumers": ...} lists them all.',
    });
    const long = open.model.add("LONG", { metadata: { note: "x".repeat(1_100_000) } });
    long.consumers = [];
    const [configuration, ...rest] = (await source(open, ["LONG"]))?.parts ?? [];
    expect(configuration).toMatchObject({ unavailable: "This is longer than 1 MiB of JSON, the most that is shown." });
    expect(rest).toHaveLength(2);
  });

  test("shows the part the user may read, and is refused where there is none", async () => {
    const open = await session();
    open.model.add("ORDERS");
    refusing(open, "CONSUMER.LIST");
    expect((await source(open, ["ORDERS"]))?.parts.at(-1)).toEqual({
      id: "consumers",
      label: "Consumers",
      unavailable: "This user may not list a stream's consumers.",
    });
    refusing(open, "CONSUMER.LIST", "STREAM.INFO");
    expect((await refusalOf(source(open, ["ORDERS"]))).kind).toBe("permission");
    open.model.instead = () => undefined;
    expect((await refusalOf(source(open, ["gone"]))).message).toBe('The stream "gone" does not exist.');
  });
});
