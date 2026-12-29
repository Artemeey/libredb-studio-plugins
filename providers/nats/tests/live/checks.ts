/**
 * The live check's own checks: the package's built bundle against the servers of one release, run once under Bun and
 * once under Node.js. It reads the package as Studio does, from the bundle alone.
 *
 * Its one argument is a JSON file (nats-live.ts writes it) with the bundle's path, the servers' ports, the authorities
 * and the sign-ins. It prints one line for each check, never a secret, and exits with 1 when one failed.
 */
import { lookup } from "node:dns";
import { readFileSync } from "node:fs";
import { connect, createServer, type Socket } from "node:net";
import { pathToFileURL } from "node:url";
import type { ServerName, Stack } from "./stack";
import { openWriter } from "./writer";

// oxlint-disable-next-line typescript/no-explicit-any -- the bundle is read as JavaScript, as Studio reads it.
type Loose = any;

const input = JSON.parse(readFileSync(process.argv[2] as string, "utf8")) as Stack & { readonly bundle: string };
const { default: record } = (await import(pathToFileURL(input.bundle).href)) as { default: Loose };
const { impl } = record;
const { version, ports } = input;

const runtime = process.versions.bun === undefined ? `Node.js ${process.versions.node}` : `Bun ${process.versions.bun}`;
/** Everything the package answered or refused, to look for secrets in. */
const seen: string[] = [];
const unhandled: unknown[] = [];
process.on("unhandledRejection", (error) => unhandled.push(error));
let failed = 0;
let passed = 0;

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const context = (signal: AbortSignal = AbortSignal.timeout(30_000)) => ({
  deadline: Date.now() + 30_000,
  signal,
  env: { get: () => undefined },
  socketEgress: { lookup: () => lookup },
});
const policy = {
  readOnly: false,
  sendsStatements: true,
  allowExternalFileAccess: false,
  refuseWrites: false,
  managed: false,
  literalSeedFile: false,
};
const as = (user: string) => ({ user, password: `live-${user}` });

async function open(server: ServerName | number, connection: object = as("admin"), rest: object = {}): Promise<Loose> {
  const { handle } = await impl.open({
    ...context(),
    engine: "nats",
    connectionId: "live",
    connection: { host: "127.0.0.1", port: typeof server === "number" ? server : ports[server], ...connection },
    egress: { blocksPrivateHosts: false, source: "default" },
    trust: { certificates: [] },
    policy,
    ...rest,
  });
  return handle;
}

const measure = (row: Loose) => JSON.stringify(row).length;

/** Runs `request` and reads its page, or the whole result without one. */
async function run(
  handle: Loose,
  request: object,
  { page = { unlimited: true }, runId, signal }: { page?: object; runId?: string; signal?: AbortSignal } = {},
) {
  const statement = JSON.stringify(request);
  const answer = await impl.console.execute(handle, { statement, page, runId }, context(signal));
  const [result] = answer.results;
  const rows: Record<string, Loose>[] = [];
  try {
    for (let done = false; !done;) {
      // oxlint-disable-next-line no-await-in-loop -- each pull goes on from the one before it.
      const batch = await result.next({ maxRows: 1_000, maxBytes: 4_194_304, measure });
      for (const row of batch.rows) {
        rows.push(Object.fromEntries(result.columns.map(({ name }: Loose, at: number) => [name, row[at]])));
      }
      ({ done } = batch);
    }
  } finally {
    await result.close();
  }
  seen.push(JSON.stringify(rows.slice(0, 50)));
  return { rows, warnings: answer.warnings.map(({ message }: Loose) => message) };
}

const close = (handle: Loose) => impl.close(handle, context());
const refusal = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "answered",
    ({ message }: Error) => {
      seen.push(message);
      return message;
    },
  );
const cautions = async (handle: Loose): Promise<string[]> => {
  const { cautions: list } = await impl.testConnection.check(handle, context());
  seen.push(JSON.stringify(list));
  return list.map(({ id }: Loose) => id);
};

function equal(actual: unknown, expected: unknown): void {
  const [left, right] = [JSON.stringify(actual), JSON.stringify(expected)];
  if (left !== right) throw new Error(`expected ${right?.slice(0, 600)}, got ${left?.slice(0, 600)}`);
}

async function check(name: string, work: () => Promise<unknown>): Promise<void> {
  const started = performance.now();
  try {
    await work();
    passed += 1;
    console.log(`ok      ${name} (${Math.round(performance.now() - started)} ms)`);
  } catch (error) {
    failed += 1;
    console.log(`FAILED  ${name}: ${(error as Error).message}`);
  }
}

/** A relay to `port` of this machine that holds every byte for `ms` each way. */
async function relay(port: number, ms: number) {
  const server = createServer((from) => {
    const to = connect({ host: "127.0.0.1", port, noDelay: true });
    const pairs: readonly (readonly [Socket, Socket])[] = [
      [from, to],
      [to, from],
    ];
    for (const [one, other] of pairs) {
      one.on("data", (bytes) => setTimeout(() => other.write(bytes), ms));
      one.on("close", () => setTimeout(() => other.destroy(), ms));
      one.on("error", () => undefined);
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { port: (server.address() as { port: number }).port, close: () => server.close() };
}

const range = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, at) => from + at);
const sequences = (rows: readonly Record<string, Loose>[]) => rows.map(({ sequence }) => Number(sequence));
const hole = new Set([3, 4, 5, 500, ...range(701, 780)]);
const ORDERS = range(1, 1_000).filter((seq) => !hole.has(seq));
const messages = (stream: string, more: object = {}) => ({ messages: { stream, ...more } });
const verify = { mode: "verify-full", caCert: input.ca };

console.log(`NATS ${version} under ${runtime}`);

if (version === "2.10.29") {
  await check("a release below 2.11 is read one message at a time, and not from a time", async () => {
    const handle = await open("main");
    equal(await cautions(handle), ["version-not-tested", "time-not-read"]);
    equal(sequences((await run(handle, messages("ORDERS"))).rows), ORDERS);
    equal(
      await refusal(run(handle, messages("ORDERS", { from: { time: "2026-01-01T00:00:00Z" } }))),
      "Reading from a time needs NATS 2.11 or later. Give a sequence. Nothing was read.",
    );
    await close(handle);
  });
  console.log(`${passed} passed, ${failed} failed`);
  process.exit(failed === 0 ? 0 : 1);
}

const writer = await openWriter(ports.main);
/** The state of every stream and its consumers, as a client beside the package sees it. */
async function stateOf(streams: readonly string[]): Promise<string> {
  const states = [];
  for (const name of streams) {
    // oxlint-disable-next-line no-await-in-loop -- one stream after another.
    const { config, state } = await writer.api(`STREAM.INFO.${name}`);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    const { consumers } = await writer.api(`CONSUMER.LIST.${name}`, { offset: 0 });
    const left = (consumers ?? []).map(({ ts: _ts, ...consumer }: Loose) => consumer);
    states.push({ config, state, consumers: left });
  }
  return JSON.stringify(states);
}
const STREAMS = ["ORDERS", "PLAIN", "WORK", "EDGE", "BIG", "BIGPLAIN", "HIGH", "KV_config", "OBJ_files"];
const before = await stateOf(STREAMS);

await check("each form of sign-in opens and reads", async () => {
  const forms: readonly (readonly [ServerName, object, object?])[] = [
    ["main", as("admin")],
    ["main", { privateKey: input.nkeySeed }],
    ["token", { password: "live-token" }],
    ["operator", { privateKey: input.creds }],
    ["open", {}],
    ["guest", {}],
    ["tls", as("admin"), { tls: verify }],
    ["tls", { ...as("admin"), host: "localhost" }, { tls: { mode: "require" } }],
    ["first", { ...as("admin"), tlsHandshake: "first" }, { tls: verify }],
    ["mapped", {}, { tls: { ...verify, clientCert: input.clientCert, clientKey: input.clientKey } }],
  ];
  for (const [server, connection, rest] of forms) {
    // oxlint-disable-next-line no-await-in-loop -- one server after another.
    const handle = await open(server, connection, rest);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    const { counts } = await impl.objects.tree(handle, { action: "count", container: [] }, context());
    equal(typeof counts.stream.count, "number");
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await close(handle);
  }
});

await check("each wrong sign-in is refused in its own words", async () => {
  const wrong = "The server refused the sign-in: it is wrong, missing or has expired.";
  equal(await refusal(open("main", { user: "admin", password: "another" })), wrong);
  equal(await refusal(open("main", {})), wrong);
  equal(await refusal(open("token", { password: "another" })), wrong);
  equal(await refusal(open("guest", { user: "admin", password: "another" })), wrong);
  equal(await refusal(open("operator", { privateKey: input.expiredCreds })), wrong);
  equal(
    await refusal(open("main", as("admin"), { tls: verify })),
    "The server offers no TLS, and an SSL mode is set. Nothing of the sign-in was sent.",
  );
  equal(await refusal(open("tls")), "The server needs TLS. Choose an SSL mode. Nothing of the sign-in was sent.");
  const unknown = await refusal(open("tls", as("admin"), { tls: { ...verify, caCert: input.otherCa } }));
  equal(unknown.includes("could not be verified"), true);
  const inbox = await refusal(open("main", as("inbox")));
  equal(inbox, "This user may not subscribe to _INBOX.>. Fill in Inbox prefix.");
});

await check("Test Connection says what is missing, and nothing where all is there", async () => {
  const cases: readonly (readonly [ServerName, object, readonly string[]])[] = [
    ["main", as("admin"), []],
    ["main", as("reader"), []],
    ["main", { ...as("inbox"), inboxPrefix: "_INBOX_live" }, []],
    ["main", as("one"), ["account-not-read", "streams-not-listed"]],
    ["main", as("second"), ["no-streams"]],
    ["main", as("without"), ["jetstream-not-enabled"]],
    ["main", { ...as("admin"), jetstreamDomain: "other" }, ["domain-unknown"]],
    ["off", as("admin"), ["jetstream-off"]],
    ["open", {}, ["stores-requests", "no-sign-in-asked"]],
    ["open", { jetstreamDomain: "live" }, ["stores-requests", "no-sign-in-asked"]],
    ["open", as("admin"), ["stores-requests", "sign-in-not-asked"]],
  ];
  for (const [server, connection, expected] of cases) {
    // oxlint-disable-next-line no-await-in-loop -- one connection after another.
    const handle = await open(server, connection);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    equal([server, connection, await cautions(handle)], [server, connection, expected]);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await close(handle);
  }
});

const admin = await open("main");

await check("messages are read in order, by either way, from each start", async () => {
  equal(sequences((await run(admin, messages("ORDERS"))).rows), ORDERS);
  const eu = ORDERS.filter((seq) => seq % 3 === 1);
  equal(sequences((await run(admin, messages("ORDERS", { subject: "orders.eu" }))).rows), eu);
  equal(sequences((await run(admin, messages("ORDERS", { from: "last", limit: 250 }))).rows), ORDERS.slice(-250));
  const last = messages("ORDERS", { subject: "orders.eu", from: "last", limit: 120 });
  equal(sequences((await run(admin, last)).rows), eu.slice(-120));
  equal(
    sequences((await run(admin, messages("ORDERS", { from: { seq: 700 } }))).rows),
    ORDERS.filter((n) => n >= 700),
  );
  equal((await run(admin, messages("PLAIN"))).rows.length, 300);
  equal(sequences((await run(admin, messages("PLAIN", { from: "last", limit: 7 }))).rows), range(294, 300));
  const { rows } = await run(admin, messages("ORDERS", { limit: 1, from: { seq: 10 } }));
  equal([rows[0]?.subject, rows[0]?.data, rows[0]?.headers], ["orders.eu", '{"id":10,"total":15}', { Trace: "t10" }]);
  const [first] = (await run(admin, messages("ORDERS", { limit: 1, from: { time: rows[0]?.time } }))).rows;
  equal(Number(first?.sequence) <= 10, true);
  equal(
    (await run(admin, messages("HIGH"))).rows.map(({ sequence }) => sequence),
    ["9007199254740993", "9007199254740994", "9007199254740995"],
  );
});

await check("each form of value is told as what it is", async () => {
  const { rows } = await run(admin, messages("EDGE"));
  equal(
    rows.map(({ subject, data, encoding, size }) => [subject, data, encoding, size]),
    [
      ["edge.text", "grüße, 世界", "utf8", 15],
      ["edge.json", '{"n":9007199254740993,"f":1.10}', "utf8", 31],
      ["edge.bytes", "AP/+AQ==", "base64", 4],
      ["edge.empty", "", null, 0],
      ["edge.headers", "x", "utf8", 1],
      ['edge.quote"x', "q", "utf8", 1],
      ["edge.üñí", "u", "utf8", 1],
    ],
  );
  equal(rows[4]?.headers, { A: ["1", "2"], a: "3", Empty: "", "Nats-Stream": "mine", "Nats-Sequence": "1" });
});

await check("messages of 1 MB are cut at 256 KiB by either way", async () => {
  for (const stream of ["BIG", "BIGPLAIN"]) {
    // oxlint-disable-next-line no-await-in-loop -- one stream after another.
    const { rows, warnings } = await run(admin, messages(stream));
    equal(
      rows.map(({ size, data }) => [size, data.length, data[0]]),
      range(65, 70).map((code) => [1_000_000, 262_144, String.fromCodePoint(code)]),
    );
    equal(
      warnings.some((message: string) => message.includes("cut at 256 KiB")),
      true,
    );
  }
});

await check("buckets, stores, subjects and consumers", async () => {
  const keys = (await run(admin, { keys: { bucket: "config" } })).rows;
  equal(
    keys.map(({ key, value, operation, revisions }) => [key, value, operation, revisions]),
    [
      ["app.gone", "", "delete", 2],
      ["app.limit", "10", "put", 1],
      ["app.name", "Studio", "put", 2],
      ["app.purged", "", "purge", 1],
      ["json", '{"a":[1,2]}', "put", 1],
      ["odd/key=1_-x", "AMg=", "put", 1],
    ],
  );
  equal((await run(admin, { keys: { bucket: "none" } })).rows, []);
  const { rows: history } = await run(admin, { history: { bucket: "config", key: "app.name" } });
  equal(
    history.map(({ revision, value }) => [revision, value]),
    [
      ["1", "studio"],
      ["2", "Studio"],
    ],
  );
  const { rows: objects } = await run(admin, { objects: { bucket: "files" } });
  equal(objects.map(({ name, size, deleted, link }) => [name, size, deleted, link]).sort(), [
    ["alias", 0, false, "files/readme.txt"],
    ["folder/größe 1.bin", 300_000, false, null],
    ["gone.txt", 0, true, null],
    ["readme.txt", 5, false, null],
  ]);
  equal((await run(admin, { subjects: { stream: "ORDERS" } })).rows, [
    { subject: "orders.asia", messages: ORDERS.filter((seq) => seq % 3 === 0).length },
    { subject: "orders.eu", messages: ORDERS.filter((seq) => seq % 3 === 1).length },
    { subject: "orders.us", messages: ORDERS.filter((seq) => seq % 3 === 2).length },
  ]);
  const [worker] = (await run(admin, { consumers: { stream: "WORK" } })).rows;
  equal([worker?.name, worker?.type, worker?.ack_pending, worker?.pending], ["worker", "pull", 1, 19]);
});

await check("the tree, a source and the panels", async () => {
  const tree = (request: object) => impl.objects.tree(admin, request, context());
  const { counts } = await tree({ action: "count", container: [] });
  equal(counts, { stream: { count: 9 }, bucket: { count: 2 }, object_store: { count: 1 } });
  const { objects } = await tree({ action: "list", container: [], kind: "stream" });
  equal(objects.find(({ name }: Loose) => name === "COPY").status, undefined);
  const source = await impl.objects.source(admin, { path: ["ORDERS"], kind: "stream" }, context());
  equal(
    source.parts.map(({ id }: Loose) => id),
    ["configuration", "state", "consumers"],
  );
  seen.push(JSON.stringify(source));
  const { overview } = await impl.monitoring.panel(admin, { panel: "overview" }, context());
  equal([overview.version, overview.tableCount], [version, 12]);
  const { tables } = await impl.monitoring.panel(admin, { panel: "tables" }, context());
  equal(tables.length, 12);
  equal((await impl.health(admin, context())).description, `NATS ${version}`);
});

await check("a user of one stream reads it, and is told what they may not", async () => {
  const handle = await open("main", as("one"));
  equal((await run(handle, messages("ORDERS", { limit: 3 }))).rows.length, 3);
  const list = impl.objects.tree(handle, { action: "list", container: [], kind: "stream" }, context());
  equal(await refusal(list), "This user may not list streams.");
  equal(
    await refusal(run(handle, { consumers: { stream: "ORDERS" } })),
    "This user may not list a stream's consumers.",
  );
  equal((await run(handle, messages("ORDERS", { limit: 3 }))).rows.length, 3);
  await close(handle);
});

await check("a mirror with fewer messages leaves no hole in the reads of its origin", async () => {
  for (const _ of range(1, 20)) {
    // oxlint-disable-next-line no-await-in-loop -- either of the two may answer each time.
    equal(sequences((await run(admin, messages("ORDERS", { from: { seq: 950 } }))).rows), range(950, 1_000));
    // oxlint-disable-next-line no-await-in-loop -- as above.
    const { rows } = await run(admin, messages("ORDERS", { from: "last", limit: 60 }));
    equal(sequences(rows), range(941, 1_000));
  }
});

await check("pages miss nothing and repeat nothing while others store and delete", async () => {
  const other = await openWriter(ports.main);
  const config = { storage: "memory", retention: "limits", discard: "old" };
  for (const allow_direct of [true, false]) {
    // oxlint-disable-next-line no-await-in-loop -- one stream after another.
    await other.api("STREAM.CREATE.MOVING", { name: "MOVING", subjects: ["moving.>"], ...config, allow_direct });
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await other.storeAll(range(1, 600).map((at): [string, string] => [`moving.${at % 3}`, String(at)]));
    const deleted = new Set<number>();
    const writing = new AbortController();
    const busy = (async () => {
      for (let at = 0; !writing.signal.aborted; at += 1) {
        const seq = at % 2 === 0 ? at / 2 + 1 : 300 + at;
        if (seq <= 600 && !deleted.has(seq)) {
          deleted.add(seq);
          // oxlint-disable-next-line no-await-in-loop -- one write after another, beside the reads.
          await other.api("STREAM.MSG.DELETE.MOVING", { seq });
        }
        // oxlint-disable-next-line no-await-in-loop -- as above.
        await other.store("moving.new", "later");
        // oxlint-disable-next-line no-await-in-loop -- as above.
        await pause(2);
      }
    })();
    const read: number[] = [];
    for (let offset = 0; ; offset += 50) {
      // oxlint-disable-next-line no-await-in-loop -- each page goes on from the one before it.
      const { rows } = await run(admin, messages("MOVING"), { page: { limit: 50, offset } });
      read.push(...sequences(rows));
      if (rows.length < 50) break;
      // oxlint-disable-next-line no-await-in-loop -- as above.
      await pause(10);
    }
    writing.abort();
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await busy;
    equal(
      read,
      [...new Set(read)].sort((one, two) => one - two),
    );
    const got = new Set(read);
    equal(
      range(1, 600).filter((seq) => !got.has(seq) && !deleted.has(seq)),
      [],
    );
    equal(deleted.size > 10, true);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await other.api("STREAM.DELETE.MOVING");
  }
  other.close();
});

await check("a stream that stores what it is asked and answered is read to where it began", async () => {
  const handle = await open("open", {});
  for (const stream of ["SEEN", "ANSWERS"]) {
    // oxlint-disable-next-line no-await-in-loop -- one stream after another.
    const { rows } = await run(handle, messages(stream));
    equal(rows.length > 0 && rows.length < 5_000, true);
  }
  await close(handle);
});

await check("a stop in each of its four orders ends the run and nothing else, with 20 ms each way", async () => {
  const slow = await relay(ports.main, 20);
  const handle = await open(slow.port);
  await run(handle, messages("PLAIN", { limit: 5 }));
  const state = await stateOf(["PLAIN", "WORK"]);
  for (const order of [["cancel"], ["abort", "cancel"], ["cancel", "abort"], ["abort"]]) {
    for (const at of range(0, 19)) {
      const stop = new AbortController();
      const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(30_000)]);
      const ended = refusal(run(handle, messages("PLAIN"), { runId: "one", signal }));
      // oxlint-disable-next-line no-await-in-loop -- one run after another, each stopped at another moment.
      await pause(at * 5);
      const started = performance.now();
      for (const step of order) {
        if (step === "abort") stop.abort();
        // oxlint-disable-next-line no-await-in-loop -- the order is what is checked.
        else await impl.console.cancel(handle, { runId: "one" }, context());
      }
      // oxlint-disable-next-line no-await-in-loop -- as above.
      equal([order, at, await ended], [order, at, "The run was stopped."]);
      equal(performance.now() - started < 15, true);
    }
    // oxlint-disable-next-line no-await-in-loop -- the connection goes on.
    equal((await run(handle, messages("PLAIN", { limit: 5 }))).rows.length, 5);
  }
  equal(await stateOf(["PLAIN", "WORK"]), state);
  await close(handle);
  slow.close();
});

await close(admin);

await check("nothing on the server changed: no message, no setting, no consumer, no acknowledgement", async () => {
  equal(await stateOf(STREAMS), before);
});
writer.close();

await check("no secret is in anything the package said, and no rejection was left", async () => {
  const text = seen.join("\n");
  const secrets = [
    "live-admin",
    "live-token",
    "live-one",
    input.nkeySeed,
    ...input.creds.split("\n").filter((line) => /^(?:eyJ|SU)/.test(line)),
  ];
  equal(secrets.length, 6);
  equal(secrets.filter((secret) => text.includes(secret)).length, 0);
  equal(unhandled.map(String), []);
});

console.log(`${passed} passed, ${failed} failed`);
process.exit(failed === 0 ? 0 : 1);
