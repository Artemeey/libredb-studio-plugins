/**
 * The served record against a server that answers as JetStream: an open and what it is refused for, a run and the ways
 * it is stopped, and what may never leave the package: a secret, a write, a rejection nobody waits for.
 */
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { loopbackEgress, throwingEgress } from "../helpers/egress";
import { credsFile, makeJwt, makeSeed } from "../helpers/keys";
import { publish } from "../helpers/jetstream";
import { callContext, type Opening, openContext, refusalOf, served, SIGN_IN } from "../helpers/served";
import { scripted, session, type TestSession, until } from "../helpers/session";

const API =
  /^\$JS\.API\.(INFO|STREAM\.LIST|STREAM\.INFO\.[^.]+|STREAM\.MSG\.GET\.[^.]+|DIRECT\.GET\..+|CONSUMER\.LIST\.[^.]+)$/;
const READ = { messages: { stream: "S" } };

const unhandled: unknown[] = [];
const seen = (error: unknown) => unhandled.push(error);
beforeEach(() => {
  unhandled.length = 0;
  process.on("unhandledRejection", seen);
});
afterEach(async () => {
  await Bun.sleep(5);
  process.off("unhandledRejection", seen);
  expect(unhandled).toEqual([]);
});

const opening = async (port: number, more?: Opening) => served().open(openContext(port, more));

describe("an open", () => {
  test("signs in on one connection, and asks nothing of JetStream", async () => {
    const { server } = await session();
    expect([server.connections, server.requests.length]).toEqual([1, 0]);
  });

  test("that is refused leaves no connection behind", async () => {
    const server = await scripted({ refusesSignIn: () => "Authorization Violation" });
    expect(await refusalOf(opening(server.port))).toMatchObject({ kind: "authentication" });
    await Bun.sleep(20);
    expect([server.connections, server.open]).toEqual([1, 0]);
  });

  test("that is stopped, or whose time is over, ends at once", async () => {
    const server = await scripted({ silentTo: "CONNECT" });
    const stop = new AbortController();
    setTimeout(() => stop.abort(), 20);
    expect((await refusalOf(opening(server.port, { signal: stop.signal }))).kind).toBe("cancelled");
    const started = performance.now();
    expect((await refusalOf(opening(server.port, { deadlineMs: 60 }))).kind).toBe("timeout");
    expect(performance.now() - started).toBeLessThan(1_000);
    await Bun.sleep(20);
    expect(server.open).toBe(0);
  });

  test("dials through the egress service, whose refusal is the one the caller sees", async () => {
    const server = await scripted();
    const refusal = new Error("This address is blocked.");
    const thrown = await opening(server.port, { egress: throwingEgress(refusal) }).then(
      String,
      (error: Error) => error,
    );
    expect(thrown).toBe(refusal);
    expect((await refusalOf(opening(server.port, { egress: null }))).kind).toBe("config");
    expect(server.connections).toBe(0);
    await opening(server.port, { egress: loopbackEgress(), connection: { ...SIGN_IN, host: "localhost" } });
    expect(server.connections).toBe(1);
  });
});

describe("a stop", () => {
  const ORDERS = {
    "a cancel alone": ["cancel"],
    "an abort alone": ["abort"],
    "an abort, then a cancel": ["abort", "cancel"],
    "a cancel, then an abort": ["cancel", "abort"],
  } as const;

  /** A stream whose reading takes a while, one request after another. */
  async function slow(): Promise<TestSession> {
    const open = await session();
    const stream = open.model.add("S", { allow_direct: false });
    for (let at = 0; at < 400; at += 1) publish(stream, "s.a", "x");
    const answers = open.model.answers.bind(open.model);
    open.model.answers = ((request: never) => Bun.sleep(5).then(() => answers(request))) as never;
    return open;
  }

  test.each(Object.entries(ORDERS))(
    "by %s ends the run and what it asks, and the session goes on",
    async (_name, order) => {
      const open = await slow();
      for (let at = 0; at < 5; at += 1) {
        const stop = new AbortController();
        // One name for all of them, which a run that was stopped must have given back.
        const runId = "one";
        const run = refusalOf(open.run(READ, { unlimited: true }, runId, stop.signal));
        // oxlint-disable-next-line no-await-in-loop -- one run after another.
        await Bun.sleep(at * 9);
        for (const step of order) {
          if (step === "abort") stop.abort();
          // oxlint-disable-next-line no-await-in-loop -- the order is what is tested.
          else await open.provider.console?.cancel?.(open.handle, { runId }, callContext());
        }
        // oxlint-disable-next-line no-await-in-loop -- as above.
        expect(await run).toEqual({ kind: "cancelled", message: "The run was stopped." });
        // oxlint-disable-next-line no-await-in-loop -- answers that are out may still come.
        await Bun.sleep(15);
        const before = open.server.requests.length;
        // oxlint-disable-next-line no-await-in-loop -- as above.
        await Bun.sleep(20);
        expect(open.server.requests.length).toBe(before);
      }
      expect((await open.run({ messages: { stream: "S", limit: 5 } })).rows).toHaveLength(5);
      expect(open.server.connections).toBe(2);
    },
  );

  test("of a run that is not there, or is over, says so", async () => {
    const open = await slow();
    const cancel = () => open.provider.console?.cancel?.(open.handle, { runId: "one" }, callContext());
    expect(await cancel()).toEqual({ cancelled: false });
    await open.run({ messages: { stream: "S", limit: 5 } }, undefined, "one");
    expect(await cancel()).toEqual({ cancelled: false });
  });

  test("by the close ends every call that waits", async () => {
    const open = await slow();
    const run = refusalOf(open.run(READ, { unlimited: true }));
    await Bun.sleep(20);
    await open.close();
    expect((await run).message).toBe("The connection was closed.");
    await until(() => open.server.open === 0);
  });

  test("by the statement timeout is a failure of the time, and no stop", async () => {
    const open = await session({}, { statementTimeoutMs: 30 });
    open.model.instead = () => [];
    expect((await refusalOf(open.run(READ))).kind).toBe("timeout");
  });
});

describe("a connection that is lost", () => {
  test("while a run waits ends the run, and the next one dials again", async () => {
    const open = await session();
    publish(open.model.add("S"), "s.a", "x");
    open.model.on = () => open.server.drop();
    expect((await refusalOf(open.run(READ))).message).toBe("The server closed the connection.");
    open.model.on = () => undefined;
    expect((await open.run(READ)).rows).toHaveLength(1);
  });

  test("between two pages leaves the second one where the first ended", async () => {
    const open = await session();
    const stream = open.model.add("S");
    for (let at = 0; at < 40; at += 1) publish(stream, "s.a", String(at));
    await open.run(READ, { limit: 15, offset: 0 });
    open.server.drop();
    await Bun.sleep(20);
    const { rows } = await open.run(READ, { limit: 15, offset: 15 });
    expect(rows.map(({ data }) => Number(data))).toEqual(Array.from({ length: 15 }, (_, at) => 15 + at));
  });
});

test("a later page that failed is asked for again from its first row", async () => {
  const open = await session();
  const stream = open.model.add("S");
  for (let at = 0; at < 2_400; at += 1) publish(stream, "s.a", String(at));
  const page = (offset: number) => open.run(READ, { limit: 1_100, offset });
  await page(0);
  let asked = 0;
  open.model.on = () => {
    asked += 1;
    if (asked === 3) open.server.drop();
  };
  expect((await refusalOf(page(1_100))).message).toBe("The server closed the connection.");
  open.model.on = () => undefined;
  expect((await page(1_100)).rows.map(({ data }) => Number(data))).toEqual(
    Array.from({ length: 1_100 }, (_, at) => 1_100 + at),
  );
});

describe("nothing", () => {
  test("but the seven reads is sent by any call Studio makes", async () => {
    const open = await session();
    publish(open.model.add("S"), "s.a", "1");
    publish(open.model.add("KV_b"), "$KV.b.k", "1");
    publish(open.model.add("OBJ_o"), "$O.o.M.YQ==", '{"name":"a"}');
    const context = callContext();
    const { provider, handle } = open;
    for (const kind of ["stream", "bucket", "object_store"]) {
      for (const action of ["count", "list", "describeMany"] as const) {
        // oxlint-disable-next-line no-await-in-loop -- one call after another.
        await provider.objects?.tree?.(
          handle,
          { action, container: [], ...(action === "count" ? {} : { kind }) } as never,
          context,
        );
      }
    }
    await provider.objects?.source?.(handle, { path: ["S"], kind: "stream" }, context);
    await Promise.all(
      (["overview", "tables"] as const).map((panel) => provider.monitoring?.panel?.(handle, { panel }, context)),
    );
    await provider.testConnection?.check?.(handle, context);
    await provider.health?.(handle, context);
    for (const request of [
      READ,
      { messages: { stream: "S", from: "last" } },
      { messages: { stream: "S", from: { time: "2026-12-01T00:00:00Z" } } },
      { subjects: { stream: "S" } },
      { consumers: { stream: "S" } },
      { keys: { bucket: "b" } },
      { history: { bucket: "b", key: "k" } },
      { objects: { bucket: "o" } },
    ]) {
      // oxlint-disable-next-line no-await-in-loop -- one run after another.
      await open.run(request);
    }
    expect(open.server.requests.length).toBeGreaterThan(15);
    expect(open.server.requests.filter(({ subject }) => !API.test(subject))).toEqual([]);
    // Every word of the connection beside the requests, whose lines are taken out with their payloads.
    const words = open.server
      .received()
      .replaceAll(/PUB [^\r]*\r\n[^\r]*\r\n/g, "")
      .split("\r\n")
      .map((line) => line.split(" ")[0]);
    expect(new Set(words)).toEqual(new Set(["CONNECT", "PING", "SUB", ""]));
  });

  test("is sent for a request that is not read", async () => {
    const open = await session();
    for (const text of ["{}", "SELECT 1", '{"publish":{"subject":"a"}}', '{"messages":{"stream":"a.b"}}']) {
      // oxlint-disable-next-line no-await-in-loop -- one run after another.
      const refused = await refusalOf(open.run(text));
      expect(refused).toMatchObject({ kind: "refused-before-send", outcome: "not-sent" });
    }
    expect(open.server.requests).toEqual([]);
  });

  test("of a sign-in is in an answer, an error or a caution, though the server says it", async () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    for (const [connection, secrets] of [
      [SIGN_IN, [SIGN_IN.password]],
      [{ password: SIGN_IN.password }, [SIGN_IN.password]],
      [{ privateKey: credsFile(jwt, seed) }, [jwt, seed]],
    ] as const) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session({ greeting: { nonce: "n" } }, { connection });
      const { provider, handle } = open;
      for (const secret of secrets) {
        open.model.instead = () => [
          { body: JSON.stringify({ error: { code: 500, err_code: 1, description: `no: ${secret}` } }) },
        ];
        const said = [
          refusalOf(open.run(READ)),
          refusalOf(provider.objects?.tree?.(handle, { action: "count", container: [] }, callContext())),
          refusalOf(provider.testConnection?.check?.(handle, callContext())),
        ];
        // oxlint-disable-next-line no-await-in-loop -- as above.
        const text = JSON.stringify(await Promise.all(said));
        expect(text).toContain("withheld");
        expect(text).not.toContain(secret);
      }
    }
  });
});
