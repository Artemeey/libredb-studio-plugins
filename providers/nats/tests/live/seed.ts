/** What the live check reads: streams, buckets and object stores, each form of value among them. */
import { openWriter, type Writer } from "./writer";

const DAY = 86_400_000_000_000;
const HIGH = "9007199254740993";
const encoded = (name: string) => Buffer.from(name).toString("base64").replaceAll("+", "-").replaceAll("/", "_");

const make = (writer: Writer, name: string, config: object = {}) =>
  writer.api(`STREAM.CREATE.${name}`, { name, storage: "file", retention: "limits", discard: "old", ...config });
const consumer = (writer: Writer, stream: string, name: string, config: object = {}) =>
  writer.api(`CONSUMER.DURABLE.CREATE.${stream}.${name}`, {
    stream_name: stream,
    config: { durable_name: name, ack_policy: "explicit", deliver_policy: "all", replay_policy: "instant", ...config },
  });
const several = <T>(count: number, of: (at: number) => T): readonly T[] =>
  Array.from({ length: count }, (_, at) => of(at + 1));

export async function seed(port: number, openPort: number): Promise<void> {
  const writer = await openWriter(port);
  const direct = { allow_direct: true };
  await make(writer, "ORDERS", { subjects: ["orders.>"], description: "Orders", max_age: 30 * DAY, ...direct });
  await make(writer, "PLAIN", { subjects: ["plain.>"] });
  await make(writer, "WORK", { subjects: ["work.>"], retention: "workqueue" });
  await make(writer, "EDGE", { subjects: ["edge.>"], ...direct });
  await make(writer, "BIG", { subjects: ["big.>"], ...direct });
  await make(writer, "BIGPLAIN", { subjects: ["bigplain.>"] });
  await make(writer, "EMPTY", { subjects: ["empty.>"], ...direct });
  await make(writer, "COPY", { mirror: { name: "ORDERS" }, mirror_direct: true, max_msgs: 10, ...direct });
  await writer.api(
    "STREAM.CREATE.HIGH",
    `{"name":"HIGH","subjects":["high.>"],"storage":"file","retention":"limits","discard":"old","allow_direct":true,"first_seq":${HIGH}}`,
  );
  await writer.storeAll([
    ...several(1_000, (at): [string, string, string[]] => [
      `orders.${["asia", "eu", "us"][at % 3]}`,
      JSON.stringify({ id: at, total: at * 1.5 }),
      at % 10 === 0 ? [`Trace: t${at}`] : [],
    ]),
    ...several(300, (at): [string, string] => [`plain.${at % 4}`, `plain ${at}`]),
    ...several(20, (at): [string, string] => ["work.job", `job ${at}`]),
    ...several(3, (at): [string, string] => ["high.x", `high ${at}`]),
    ["edge.text", "grüße, 世界"],
    ["edge.json", '{"n":9007199254740993,"f":1.10}'],
    ["edge.bytes", Buffer.from([0, 255, 254, 1])],
    ["edge.empty", ""],
    ["edge.headers", "x", ["A: 1", "A: 2", "a: 3", "Empty:", "Nats-Stream: mine", "Nats-Sequence: 1"]],
    ['edge.quote"x', "q"],
    ["edge.üñí", "u"],
  ]);
  for (const kind of ["big", "bigplain"]) {
    // oxlint-disable-next-line no-await-in-loop -- 1 MiB for each message, and few of them at once.
    await writer.storeAll(several(6, (at): [string, Buffer] => [`${kind}.x`, Buffer.alloc(1_000_000, 64 + at)]));
  }
  // A few holes, and one that is long.
  for (const seq of [3, 4, 5, 500, ...several(80, (at) => 700 + at)]) {
    // oxlint-disable-next-line no-await-in-loop -- one deletion after another.
    await writer.api("STREAM.MSG.DELETE.ORDERS", { seq });
  }
  await consumer(writer, "ORDERS", "audit", { filter_subjects: ["orders.eu", "orders.us"], description: "Audit" });
  await consumer(writer, "WORK", "worker", { ack_wait: 600_000_000_000 });
  await writer.take("WORK", "worker");

  const bucket = { max_msgs_per_subject: 5, discard: "new", allow_rollup_hdrs: true, deny_delete: true, ...direct };
  await make(writer, "KV_config", { subjects: ["$KV.config.>"], description: "Settings", ...bucket });
  await make(writer, "KV_none", { subjects: ["$KV.none.>"], ...bucket });
  await writer.storeAll([
    ["$KV.config.app.name", "studio"],
    ["$KV.config.app.name", "Studio"],
    ["$KV.config.app.limit", "10"],
    ["$KV.config.app.gone", "x"],
    ["$KV.config.app.gone", "", ["KV-Operation: DEL"]],
    ["$KV.config.app.purged", "1"],
    ["$KV.config.app.purged", "", ["KV-Operation: PURGE", "Nats-Rollup: sub"]],
    ["$KV.config.json", '{"a":[1,2]}'],
    ["$KV.config.odd/key=1_-x", Buffer.from([0, 200])],
  ]);

  const store = { subjects: ["$O.files.C.>", "$O.files.M.>"], discard: "new", allow_rollup_hdrs: true, ...direct };
  await make(writer, "OBJ_files", store);
  const object = (name: string, more: object): [string, string, string[]] => [
    `$O.files.M.${encoded(name)}`,
    JSON.stringify({ name, bucket: "files", nuid: "n", mtime: "0001-01-01T00:00:00Z", size: 0, chunks: 0, ...more }),
    ["Nats-Rollup: sub"],
  ];
  await writer.storeAll([
    ["$O.files.C.n", "hello"],
    object("readme.txt", { size: 5, chunks: 1, digest: "SHA-256=LPJNul-wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=" }),
    object("folder/größe 1.bin", { size: 300_000, chunks: 3, description: "A file", metadata: { by: "me" } }),
    object("gone.txt", { deleted: true }),
    object("alias", { options: { link: { bucket: "files", name: "readme.txt" } } }),
  ]);
  writer.close();

  // The server without a sign-in also has streams that store what other clients of the API ask and are answered.
  const second = await openWriter(openPort);
  await make(second, "SEEN", { subjects: ["$JS.API.>"], no_ack: true });
  await make(second, "ANSWERS", { subjects: ["_INBOX.>"] });
  second.close();
}
