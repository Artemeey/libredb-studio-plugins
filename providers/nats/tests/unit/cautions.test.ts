/** Test Connection: what a user is told of a connection that works. And the panels, and health. */
import { describe, expect, test } from "bun:test";
import { NO_RESPONDERS, publish, refused } from "../helpers/jetstream";
import { callContext, type Opening, refusalOf } from "../helpers/served";
import { session, type TestSession } from "../helpers/session";
import { makeTlsMaterial } from "../helpers/tls-material";

const check = async (open: TestSession) =>
  (await open.provider.testConnection?.check?.(open.handle, callContext()))?.cautions ?? [];
const ids = async (open: TestSession) => (await check(open)).map(({ id }) => id);
const withStream = async (greeting = {}, opening?: Opening) => {
  const open = await session({ greeting }, opening);
  open.model.add("ORDERS");
  return open;
};

describe("the cautions", () => {
  test("are none where nothing is to be said", async () => {
    expect(await check(await withStream())).toEqual([]);
  });

  test("tell a server without a sign-in, which may take in everyone", async () => {
    const [caution] = await check(await withStream({ auth_required: false }, { connection: {} }));
    expect(caution).toEqual({
      id: "no-sign-in-asked",
      text: "The server asks for no sign-in, so everyone who reaches it may be able to read and change it.",
    });
    expect(await ids(await withStream({ auth_required: false }))).toEqual(["sign-in-not-asked"]);
  });

  test("tell it also where only the greeting behind the sign-in asks for one", async () => {
    const behindSignIn = `INFO ${JSON.stringify({ version: "2.15.4", headers: true, auth_required: true })}\r\n`;
    for (const [connection, id] of [
      [{}, "no-sign-in-asked"],
      [undefined, "sign-in-not-asked"],
    ] as const) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session(
        { greeting: { auth_required: false }, behindSignIn },
        connection === undefined ? undefined : { connection },
      );
      open.model.add("ORDERS");
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect(await ids(open)).toEqual([id]);
    }
  });

  test("tell no missing sign-in where the server asks for a certificate, and tell it where one is only given", async () => {
    const { ca, server } = makeTlsMaterial();
    for (const tls_verify of [true, false]) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session(
        { greeting: { auth_required: false, tls_verify }, tls: server },
        { connection: {}, tls: { mode: "verify-ca", caCert: ca, clientCert: server.cert, clientKey: server.key } },
      );
      open.model.add("ORDERS");
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect(await ids(open)).toEqual(tls_verify ? [] : ["no-sign-in-asked"]);
    }
  });

  test("tell a version that was not tested, on one line and not whole", async () => {
    const [caution] = await check(await withStream({ version: "3.0.0" }));
    expect(caution?.text).toBe(
      "This server is NATS 3.0.0. The provider has been tested with 2.11.17, 2.14.11 and 2.15.4.",
    );
    expect(await ids(await withStream({ version: "2.10.29" }))).toEqual(["version-not-tested", "time-not-read"]);
    expect(await ids(await withStream({ version: "2.11.0-RC.1" }))).toEqual([]);
    const [unread] = await check(await withStream({ version: `x\n${"y".repeat(5_000)}` }));
    expect(unread?.text.length).toBeLessThan(200);
    expect(unread?.text).not.toContain("\n");
    expect((await check(await withStream({ version: 7 })))[0]?.text).toContain("of an unknown version");
  });

  test("tell where JetStream does not answer", async () => {
    const cases = [
      ["jetstream-off", NO_RESPONDERS, {}],
      ["domain-unknown", NO_RESPONDERS, { jetstreamDomain: "leaf" }],
      ["jetstream-not-enabled", refused(503, 10_039, "jetstream not enabled for account"), {}],
      ["jetstream-not-ready", refused(503, 10_008, "jetstream system temporarily unavailable"), {}],
    ] as const;
    for (const [id, answers, connection] of cases) {
      // oxlint-disable-next-line no-await-in-loop -- one session after another.
      const open = await session({}, { connection });
      open.model.instead = () => answers;
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect(await ids(open)).toEqual([id]);
    }
    const open = await session({}, { statementTimeoutMs: 30 });
    open.model.instead = () => [];
    expect(await ids(open)).toEqual(["jetstream-not-ready"]);
  });

  test("tell what the user may not read, each by itself", async () => {
    const open = await withStream();
    const refusing = (part: string) => {
      open.model.instead = ({ subject }) =>
        subject.includes(part)
          ? Buffer.from(`-ERR 'Permissions Violation for Publish to "${subject}"'\r\n`)
          : undefined;
    };
    refusing("API.INFO");
    expect(await ids(open)).toEqual(["account-not-read"]);
    refusing("STREAM.LIST");
    expect(await ids(open)).toEqual(["streams-not-listed"]);
    refusing("API");
    expect(await ids(open)).toEqual(["account-not-read", "streams-not-listed"]);
  });

  test("tell an account without a stream", async () => {
    expect(await ids(await session())).toEqual(["no-streams"]);
  });

  test("tell where the node of a stream does not answer, and never that there is none then", async () => {
    const open = await session();
    open.model.instead = ({ subject }) =>
      subject.includes("STREAM.LIST") ? [{ body: '{"total":1,"streams":[],"missing":["ORDERS"]}' }] : undefined;
    expect(await ids(open)).toEqual(["streams-not-answered"]);
  });

  test("tell a stream that stores what this connection asks or is answered", async () => {
    const open = await withStream({}, { connection: { inboxPrefix: "cap" } });
    open.model.add("OTHER", { subjects: ["$JS.EVENT.ADVISORY.CONSUMER.>", "$KV.>", "_INBOX.>"] });
    expect(await check(open)).toEqual([]);
    const subjects = [">", "$JS.>", "$JS.API.*.LIST", "cap.>", "*.*.*"];
    for (const [at, subject] of subjects.entries()) open.model.add(`TAKES${at}`, { subjects: ["a", subject] });
    const [caution] = await check(open);
    expect(caution).toEqual({
      id: "stores-requests",
      text: 'The subjects of "TAKES0", "TAKES1", "TAKES2" and 2 more take in the requests of clients or their answers, so what Studio asks and is answered is stored there too.',
    });
  });
});

test.each([
  ["what the server tells of each request", {}, "$JS.EVENT.ADVISORY.>"],
  ["the API's own subjects, which a request to a domain has there", { jetstreamDomain: "leaf" }, "$JS.API.>"],
  ["the subjects of the domain", { jetstreamDomain: "leaf" }, "$JS.leaf.API.>"],
])("a stream that takes in %s is told", async (_name, connection, subject) => {
  const open = await withStream({}, { connection });
  open.model.add("TAKES", { subjects: [subject] });
  expect(await ids(open)).toEqual(["stores-requests"]);
});

describe("the panels", () => {
  const panel = async (open: TestSession, name: string) =>
    (await open.provider.monitoring?.panel?.(open.handle, { panel: name } as never, callContext())) as never as Record<
      string,
      never
    >;

  test("show the account's own figures", async () => {
    const open = await withStream();
    const { overview } = await panel(open, "overview");
    expect(overview).toEqual({
      version: "2.15.4",
      uptime: "N/A",
      maxConnections: 0,
      databaseSize: "2 KB",
      databaseSizeBytes: 2_048,
      tableCount: 1,
      indexCount: 0,
      metrics: [
        { id: "consumers", label: "Consumers", value: 1 },
        { id: "file-used", label: "File storage used", value: "2 KB" },
        { id: "file-limit", label: "File storage limit", value: "1 MB" },
        { id: "memory-used", label: "Memory storage used", value: "0 B" },
        { id: "memory-limit", label: "Memory storage limit", value: "no limit" },
        { id: "stream-limit", label: "Stream limit", value: "10" },
        { id: "consumer-limit", label: "Consumer limit", value: "no limit" },
        { id: "api-requests", label: "API requests", value: 7 },
        { id: "api-errors", label: "API errors", value: 1 },
      ],
    } as never);
  });

  test("show each tier by its name", async () => {
    const open = await session();
    const tiers = { R1: {}, R3: { storage: 5, limits: { max_storage: 1_024 } } };
    open.model.instead = () => [{ body: JSON.stringify({ storage: 5, streams: 1, tiers }) }];
    const { overview } = await panel(open, "overview");
    expect((overview as { metrics: object[] }).metrics).toEqual([
      { id: "file-used", label: "File storage used", value: "5 B" },
      { id: "tier-1-file", label: "File storage of R1", value: "N/A, no limit" },
      { id: "tier-2-file", label: "File storage of R3", value: "5 B, limit 1 KB" },
      { id: "api-requests", label: "API requests", value: 0 },
      { id: "api-errors", label: "API errors", value: 0 },
    ]);
  });

  test("show the largest streams first, 100 at most", async () => {
    const open = await session();
    for (let at = 0; at < 120; at += 1) publish(open.model.add(`s${at}`), "a", "x".repeat(at));
    const tables = (await panel(open, "tables")).tables as { tableName: string; totalSizeBytes: number }[];
    expect(tables).toHaveLength(100);
    expect(tables[0]).toEqual({
      schemaName: "",
      tableName: "s119",
      rowCount: 1,
      tableSize: "119 B",
      tableSizeBytes: 119,
      totalSize: "119 B",
      totalSizeBytes: 119,
    } as never);
  });
});

test("health is a PING, and names the version and nothing else", async () => {
  const open = await session();
  open.asked();
  const health = await open.provider.health?.(open.handle, callContext());
  expect(health).toMatchObject({ description: "NATS 2.15.4", activeSessions: [], slowQueries: [] });
  expect(health?.roundTripMs).toBeNumber();
  expect(open.asked()).toEqual([]);
  const silent = await session({ silentTo: "PING" }, { statementTimeoutMs: 40 });
  expect((await refusalOf(silent.provider.health?.(silent.handle, callContext()))).kind).toBe("timeout");
});
