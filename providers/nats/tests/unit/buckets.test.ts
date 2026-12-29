/** Key-value buckets, object stores, subjects and consumers, as the editor reads them. */
import { describe, expect, test } from "bun:test";
import { publish, refused } from "../helpers/jetstream";
import { session } from "../helpers/session";

const bucketOf = async (config = {}) => {
  const open = await session();
  const stream = open.model.add("KV_app", { subjects: ["$KV.app.>"], ...config });
  const put = (key: string, value: string | Buffer = "", headers: readonly string[] = []) =>
    publish(stream, `$KV.app.${key}`, value, { headers });
  return { open, stream, put };
};

describe.each([true, false])("the keys of a bucket, with direct reads: %p", (allow_direct) => {
  test("have their value, their revision and what the last one did", async () => {
    const { open, put } = await bucketOf({ allow_direct });
    put("b.name", "one");
    put("b.name", '{"n":2}');
    put("a", Buffer.from([0xff]));
    put("deleted", "", ["KV-Operation: DEL"]);
    put("purged", "", ["KV-Operation: PURGE", "Nats-Rollup: sub"]);
    put("expired", "", ["Nats-Marker-Reason: MaxAge"]);
    put("removed", "", ["Nats-Marker-Reason: Remove"]);
    put("other", "x", ["KV-Operation: constructor"]);
    const { rows, rowCount, notices } = await open.run({ keys: { bucket: "app" } });
    const at = (second: number) => `2026-12-01T00:00:0${second}.000123456Z`;
    const marker = { value: "", encoding: null, size: 0, revisions: 1 };
    expect(rows).toEqual([
      {
        key: "a",
        value: "/w==",
        encoding: "base64",
        size: 1,
        revision: "3",
        created: at(2),
        operation: "put",
        revisions: 1,
      },
      {
        key: "b.name",
        value: '{"n":2}',
        encoding: "utf8",
        size: 7,
        revision: "2",
        created: at(1),
        operation: "put",
        revisions: 2,
      },
      { key: "deleted", ...marker, revision: "4", created: at(3), operation: "delete" },
      { key: "expired", ...marker, revision: "6", created: at(5), operation: "expired" },
      {
        key: "other",
        value: "x",
        encoding: "utf8",
        size: 1,
        revision: "8",
        created: at(7),
        operation: "put",
        revisions: 1,
      },
      { key: "purged", ...marker, revision: "5", created: at(4), operation: "purge" },
      { key: "removed", ...marker, revision: "7", created: at(6), operation: "delete" },
    ]);
    expect({ rowCount, notices }).toEqual({ rowCount: 7, notices: [] });
    expect((await open.run({ keys: { bucket: "app", match: "b.>" } })).rows.map(({ key }) => key)).toEqual(["b.name"]);
  });

  test("are listed once and read page by page, one that vanishes left out", async () => {
    const { open, stream, put } = await bucketOf({ allow_direct });
    const names = Array.from({ length: 250 }, (_, at) => `k${String(at).padStart(3, "0")}`);
    for (const name of names) put(name, name);
    open.asked();
    const first = await open.run({ keys: { bucket: "app" } }, { limit: 100, offset: 0 });
    stream.messages = stream.messages.filter(({ subject }) => subject !== "$KV.app.k120");
    const second = await open.run({ keys: { bucket: "app" } }, { limit: 100, offset: 100 });
    const third = await open.run({ keys: { bucket: "app" } }, { limit: 100, offset: 200 });
    const told = [first, second, third].flatMap(({ rows }) => rows.map(({ key }) => key));
    expect(told).toEqual(names.filter((name) => name !== "k120"));
    expect(open.asked().filter((each) => each.startsWith("STREAM.INFO"))).toHaveLength(2);
  });

  test("have a history, oldest first", async () => {
    const { open, put } = await bucketOf({ allow_direct });
    put("a", "1");
    put("ab", "no");
    put("a", "", ["KV-Operation: DEL"]);
    put("a", "3");
    const { rows } = await open.run({ history: { bucket: "app", key: "a" } });
    expect(rows.map(({ revision, operation, value }) => [revision, operation, value])).toEqual([
      ["1", "put", "1"],
      ["3", "delete", ""],
      ["4", "put", "3"],
    ]);
    expect(Object.keys(rows[0] ?? {})).toEqual(["revision", "created", "operation", "value", "encoding", "size"]);
    expect((await open.run({ history: { bucket: "app", key: "none" } })).rows).toEqual([]);
  });
});

test.each([
  [1_048_576, 32],
  [8_388_608, 4],
  [67_108_864, 1],
])("the values asked for together are fewer where a message may have %i bytes: %i", async (max_payload, most) => {
  let [out, top] = [0, 0];
  const open = await session({
    greeting: { max_payload },
    answers: async (request) => {
      out += 1;
      top = Math.max(top, out);
      await Bun.sleep(2);
      out -= 1;
      return open.model.answers(request);
    },
  });
  const stream = open.model.add("KV_app", { subjects: ["$KV.app.>"] });
  for (let at = 0; at < 64; at += 1) publish(stream, `$KV.app.k${at}`, "v");
  expect((await open.run({ keys: { bucket: "app" } })).rows).toHaveLength(64);
  expect(top).toBe(most);
});

describe("a bucket", () => {
  test("that copies another one has the keys of that one", async () => {
    const open = await session();
    const copy = open.model.add("KV_copy", { subjects: undefined, mirror: { name: "KV_app" } });
    publish(copy, "$KV.app.a", "1");
    expect((await open.run({ keys: { bucket: "copy" } })).rows).toMatchObject([{ key: "a", value: "1" }]);
    expect((await open.run({ history: { bucket: "copy", key: "a" } })).rows).toHaveLength(1);
  });

  test("shows a key that no request can ask for, and says so", async () => {
    const { open, put } = await bucketOf();
    put("good", "1");
    put("a\u{FFFD}b", "2");
    const { rows, notices } = await open.run({ keys: { bucket: "app" } });
    expect(rows).toMatchObject([
      { key: "a\u{FFFD}b", value: null, revision: null, revisions: 1 },
      { key: "good", value: "1" },
    ]);
    expect(notices).toEqual(["1 entry could not be read."]);
  });

  test("that is not there, or a store, is named as what it is", async () => {
    const open = await session();
    const refusal = (request: object) => open.run(request).then(String, (error: Error) => error.message);
    expect(await refusal({ keys: { bucket: "no" } })).toBe('The bucket "no" does not exist.');
    expect(await refusal({ history: { bucket: "no", key: "a" } })).toBe('The bucket "no" does not exist.');
    expect(await refusal({ objects: { bucket: "no" } })).toBe('The object store "no" does not exist.');
    expect(await refusal({ messages: { stream: "no" } })).toBe('The stream "no" does not exist.');
    expect(await refusal({ subjects: { stream: "no" } })).toBe('The stream "no" does not exist.');
    expect(await refusal({ consumers: { stream: "no" } })).toBe('The stream "no" does not exist.');
  });
});

describe("the objects of a store", () => {
  const encoded = (name: string) => Buffer.from(name).toString("base64").replaceAll("+", "-").replaceAll("/", "_");

  test("are told by what the store says of each, and one it says nothing of by its name", async () => {
    const open = await session();
    const stream = open.model.add("OBJ_files", { subjects: ["$O.files.C.>", "$O.files.M.>"] });
    const meta = (name: string, value: unknown) =>
      publish(stream, `$O.files.M.${encoded(name)}`, typeof value === "string" ? value : JSON.stringify(value));
    publish(stream, "$O.files.C.n1", "a part of an object");
    meta("a/b one.txt", {
      name: "a/b one.txt",
      size: 3,
      chunks: 1,
      digest: "SHA-256=x",
      description: "a file",
      mtime: "0001-01-01T00:00:00Z",
      metadata: { k: "v" },
    });
    meta("big", '{"name":"big","size":9007199254740993,"chunks":2,"metadata":{"n":9007199254740993}}');
    meta("gone", { name: "gone", size: 0, chunks: 0, deleted: true });
    meta("link", { name: "link", size: 0, chunks: 0, options: { link: { bucket: "other", name: "x" } } });
    meta("store", { name: "store", options: { link: { bucket: "other" } } });
    meta("ünï", "{not json");
    meta("list", "[]");
    const { rows, notices } = await open.run({ objects: { bucket: "files" } });
    const byName = Object.fromEntries(rows.map((row) => [row.name, row]));
    expect(byName["a/b one.txt"]).toEqual({
      name: "a/b one.txt",
      size: 3,
      chunks: 1,
      modified: "2026-12-01T00:00:01.000123456Z",
      digest: "SHA-256=x",
      description: "a file",
      deleted: false,
      link: null,
      metadata: { k: "v" },
    });
    expect(byName.big).toMatchObject({ size: "9007199254740993", chunks: 2 });
    expect(byName.gone).toMatchObject({ deleted: true, digest: null });
    expect([byName.link?.link, byName.store?.link]).toEqual(["other/x", "other"]);
    expect([byName["ünï"]?.size, byName.list?.deleted]).toEqual([null, null]);
    expect(rows).toHaveLength(7);
    expect(notices).toEqual(["2 entries could not be read."]);
  });
});

describe("the subjects of a stream", () => {
  test("are told by name with the number of their messages", async () => {
    const open = await session();
    const stream = open.model.add("S");
    for (const subject of ["b", "a.1", "a.2", "a.1", "__proto__"]) publish(stream, subject);
    const read = await open.run({ subjects: { stream: "S" } });
    expect(read.rows).toEqual([
      { subject: "__proto__", messages: 1 },
      { subject: "a.1", messages: 2 },
      { subject: "a.2", messages: 1 },
      { subject: "b", messages: 1 },
    ]);
    expect(read.rowCount).toBe(4);
    expect((await open.run({ subjects: { stream: "S", match: "a.*" } })).rows).toHaveLength(2);
    expect((await open.run({ subjects: { stream: "S", match: "none" } })).rowCount).toBe(0);
    const second = await open
      .run({ subjects: { stream: "S" } }, { limit: 2, offset: 2 })
      .catch((error: Error) => error);
    expect(String(second)).toContain("can no longer be continued");
  });

  test("are paged out of one listing, which says where it is not whole", async () => {
    const open = await session();
    open.model.add("S");
    const subjects = Object.fromEntries(Array.from({ length: 300 }, (_, at) => [`s.${1_000 + at}`, 1]));
    open.model.instead = ({ payload }) =>
      payload.includes("subjects_filter")
        ? [{ body: JSON.stringify({ total: 5_000, state: { subjects } }) }]
        : undefined;
    const first = await open.run({ subjects: { stream: "S" } }, { limit: 200, offset: 0 });
    open.asked();
    const second = await open.run({ subjects: { stream: "S" } }, { limit: 200, offset: 200 });
    expect(open.asked()).toEqual([]);
    expect([...first.rows, ...second.rows].map(({ subject }) => subject)).toEqual(Object.keys(subjects));
    expect(first.notices).toEqual(["Only the first 300 are listed. Narrow the list with match."]);
  });
});

test("a value that cannot be read ends the read, and no other one is asked for", async () => {
  const { open, put } = await bucketOf();
  for (let at = 0; at < 100; at += 1) put(`k${String(at).padStart(3, "0")}`, "v");
  open.model.instead = ({ subject }) => (subject.endsWith(".k000") ? refused(500, 1, "broken") : undefined);
  open.asked();
  await expect(open.run({ keys: { bucket: "app" } })).rejects.toThrow();
  await Bun.sleep(20);
  expect(open.asked().length).toBeLessThan(80);
});

describe("the consumers of a stream", () => {
  const consumer = (name: string, more = {}) => ({
    stream_name: "S",
    name,
    created: "2026-12-01T00:00:00.5Z",
    config: { durable_name: name, ack_policy: "explicit" },
    delivered: { consumer_seq: 1, stream_seq: 4 },
    ack_floor: { consumer_seq: 1, stream_seq: 3 },
    num_ack_pending: 1,
    num_redelivered: 0,
    num_pending: 6,
    ...more,
  });

  test("are told with how far each has come", async () => {
    const open = await session();
    const stream = open.model.add("S");
    stream.consumers = [
      consumer("one", { config: { ack_policy: "explicit", filter_subjects: ["a", "b"] }, paused: true }),
      consumer("two", { config: { ack_policy: "none", filter_subject: "a", deliver_subject: "x" } }),
    ];
    const { rows, rowCount } = await open.run({ consumers: { stream: "S" } });
    expect(rows).toEqual([
      {
        name: "one",
        type: "pull",
        filters: ["a", "b"],
        ack_policy: "explicit",
        delivered: "4",
        acknowledged: "3",
        ack_pending: 1,
        redelivered: 0,
        pending: 6,
        paused: true,
        created: "2026-12-01T00:00:00.5Z",
      },
      expect.objectContaining({ name: "two", type: "push", filters: ["a"], ack_policy: "none", paused: false }),
    ] as never);
    expect(rowCount).toBe(2);
    stream.consumers = [];
    expect((await open.run({ consumers: { stream: "S" } })).rowCount).toBe(0);
  });

  test("are each told once while others are made and deleted between the pages", async () => {
    const names = Array.from({ length: 900 }, (_, at) => `c${1_000 + at}`);
    for (const change of ["made", "deleted"] as const) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session();
      const stream = open.model.add("S");
      stream.consumers = names.map((name) => consumer(name));
      let asked = 0;
      open.model.on = ({ subject }) => {
        if (!subject.includes("CONSUMER.LIST")) return;
        asked += 1;
        if (asked === 1 || asked > 6) return;
        if (change === "deleted") stream.consumers.splice(0, 90);
        else stream.consumers.unshift(...Array.from({ length: 90 }, (_, at) => consumer(`a${9 - asked}${100 + at}`)));
      };
      // oxlint-disable-next-line no-await-in-loop -- as above.
      const { rows } = await open.run({ consumers: { stream: "S" } }, { unlimited: true });
      expect(rows.map(({ name }) => name)).toEqual(names);
    }
  });
});

test("the consumers whose node does not answer are left out, and a notice counts them", async () => {
  const open = await session();
  open.model.add("S");
  open.model.instead = ({ subject }) =>
    subject.includes("CONSUMER.LIST")
      ? [{ body: '{"total":3,"consumers":[{"name":"b","config":{}}],"missing":["a","c"]}' }]
      : undefined;
  const { rows, notices } = await open.run({ consumers: { stream: "S" } });
  expect(rows.map(({ name }) => name)).toEqual(["b"]);
  expect(notices).toEqual(["Consumers whose node does not answer are left out: 2."]);
});

test("an answer that is not the API's ends the read and no more", async () => {
  const open = await session();
  open.model.add("S");
  const bodies = ["{", "[]", "{}", '{"state":{"messages":1}}', '{"state":{"messages":-1,"first_seq":1,"last_seq":1}}'];
  for (const body of bodies) {
    open.model.instead = () => [{ body }];
    // oxlint-disable-next-line no-await-in-loop -- one read after another.
    const error = await open.run({ messages: { stream: "S" } }).catch((thrown: Error) => thrown);
    expect((error as Error).message).toBe("The answer is not one of NATS. Check Host and Port.");
  }
  open.model.instead = () => refused(500, 1, "the words of the server");
  const error = await open.run({ messages: { stream: "S" } }).catch((thrown: Error) => thrown);
  expect((error as Error).message).toBe("The server refused the request: the words of the server.");
  open.model.instead = () => undefined;
  expect((await open.run({ messages: { stream: "S" } })).rowCount).toBe(0);
  expect(open.server.connections).toBe(2);
});
