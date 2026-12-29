/** One connection against a scripted server: its steps, what ends it, and that nothing of a sign-in leaves too early. */
import { describe, expect, test } from "bun:test";
import type { ConnectionFieldValues } from "@libredb/provider-sdk/calls";
import { REFUSED_LOOPBACK_PORT } from "@libredb/provider-sdk/testing";
import { type Client, createClient } from "../../src/client";
import { readConnectionOptions } from "../../src/connection-options";
import { openConnection } from "../../src/connection";
import { egressLookup } from "../../src/egress";
import type { NatsError } from "../../src/errors";
import { passThroughEgress } from "../helpers/egress";
import { credsFile, makeJwt, makeSeed } from "../helpers/keys";
import { jetStream } from "../helpers/jetstream";
import type { Script, ScriptedServer } from "../helpers/nats-server";
import { scripted, until } from "../helpers/session";
import { makeTlsMaterial } from "../helpers/tls-material";

const PASSWORD = "a-password-of-a-test";
const USER = { user: "reader", password: PASSWORD };

function clientTo(port: number, connection: Record<string, unknown> = USER, more = {}): Client {
  const values = { host: "127.0.0.1", port, ...connection } as ConnectionFieldValues;
  return createClient(readConnectionOptions({ connection: values, ...more }), passThroughEgress(), {
    greetingMs: 300,
    openMs: 600,
  });
}

const readerOf = (client: Client, signal = new AbortController().signal, timeoutMs = 2_000) =>
  client.reader("browse", signal, () => timeoutMs);

const failure = (work: Promise<unknown>): Promise<NatsError> =>
  work.then(
    (value) => {
      throw new Error(`expected a failure, got ${JSON.stringify(value)}`);
    },
    (error: NatsError) => error,
  );

/** Ends every connection of `server`, and lets the client see it. */
async function dropped(server: ScriptedServer): Promise<void> {
  server.drop();
  await Bun.sleep(20);
}

/** How an open against `script` fails, with what the server received. */
async function refusedBy(script: Script, connection?: Record<string, unknown>, more?: object) {
  const server = await scripted(script);
  const client = clientTo(server.port, connection, more);
  const { kind, message } = await failure(readerOf(client).greeting());
  client.close();
  return { kind, message, server };
}

describe("the sign-in", () => {
  test("sends what the user gave, once, and what the client is", async () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    const forms = [
      [{}, {}],
      [USER, { user: "reader", pass: PASSWORD }],
      [{ password: PASSWORD }, { auth_token: PASSWORD }],
      [{ privateKey: seed }, { nkey: expect.stringMatching(/^U[A-Z2-7]{55}$/), sig: expect.any(String) }],
      [{ privateKey: credsFile(jwt, seed) }, { jwt, sig: expect.any(String) }],
    ] as const;
    await Promise.all(
      forms.map(async ([connection, sent]) => {
        const server = await scripted({ greeting: { nonce: "a-nonce" } });
        const client = clientTo(server.port, connection);
        expect(await readerOf(client).greeting()).toEqual({
          version: "2.15.4",
          asksSignIn: true,
          asksCertificate: false,
          maxPayload: 1_048_576,
        });
        expect(server.signIns).toEqual([
          {
            verbose: false,
            pedantic: false,
            tls_required: false,
            name: "LibreDB Studio",
            lang: "libredb",
            protocol: 1,
            headers: true,
            no_responders: true,
            echo: false,
            ...sent,
          },
        ] as never);
        expect(server.received()).toMatch(/PING\r\nSUB _INBOX\.[0-9a-f]{22}\.\* 1\r\nPING\r\n$/);
        client.close();
      }),
    );
  });

  test("signs the nonce of the first greeting, though a second one has none", async () => {
    const second = `INFO ${JSON.stringify({ version: "2.15.4", headers: true, auth_required: true, max_payload: 5 })}\r\n`;
    const server = await scripted({ greeting: { nonce: "a-nonce" }, behindSignIn: second });
    const client = clientTo(server.port, { privateKey: makeSeed() });
    expect((await readerOf(client).greeting()).maxPayload).toBe(5);
    expect(server.signIns).toHaveLength(1);
    client.close();
  });

  test("with a seed needs a server that asks for a signature, and goes without one where none is asked for", async () => {
    const refused = await refusedBy({}, { privateKey: makeSeed() });
    expect(refused.message).toBe(
      "The server asks for no signature, so a credentials file or a seed cannot sign in here.",
    );
    expect(refused.server.signIns).toEqual([]);
    const open = await scripted({ greeting: { auth_required: false } });
    const client = clientTo(open.port, { privateKey: makeSeed() });
    expect((await readerOf(client).greeting()).asksSignIn).toBe(false);
    expect(Object.keys(open.signIns[0] ?? {})).not.toContain("nkey");
    client.close();
  });

  test.each([
    ["Authorization Violation", "The server refused the sign-in: it is wrong, missing or has expired."],
    ["Authentication Timeout", "The server refused the sign-in: it is wrong, missing or has expired."],
    ["User Authentication Expired", "The server ended the sign-in: the credentials have expired or were revoked."],
    ["User Authentication Revoked", "The server ended the sign-in: the credentials have expired or were revoked."],
    ["Account Authentication Expired", "The server ended the sign-in: the credentials have expired or were revoked."],
  ])("refused with %s says so", async (words, message) => {
    expect(await refusedBy({ refusesSignIn: () => words })).toMatchObject({ kind: "authentication", message });
  });

  test("tells no secret that a greeting behind the sign-in repeats as its version", async () => {
    const second = (version: string) => `INFO ${JSON.stringify({ version, headers: true, auth_required: true })}\r\n`;
    for (const version of [PASSWORD, `2.15.4-${PASSWORD}`, Buffer.from(PASSWORD).toString("base64")]) {
      // oxlint-disable-next-line no-await-in-loop -- one server after another.
      const server = await scripted({ behindSignIn: second(version) });
      const client = clientTo(server.port);
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect((await readerOf(client).greeting()).version).toStartWith("(the server's text was withheld");
      client.close();
    }
    const server = await scripted({ behindSignIn: second("9".repeat(5_000)) });
    const client = clientTo(server.port);
    expect((await readerOf(client).greeting()).version).toHaveLength(128);
    client.close();
  });

  test("tells no secret that a server repeats", async () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    for (const connection of [
      USER,
      { password: PASSWORD },
      { privateKey: credsFile(jwt, seed) },
      { privateKey: seed },
    ]) {
      for (const member of ["pass", "auth_token", "jwt", "sig"]) {
        // oxlint-disable-next-line no-await-in-loop -- each server is asked alone.
        const { message, server } = await refusedBy(
          { greeting: { nonce: "n" }, refusesSignIn: (connect) => `Said ${String(connect[member] ?? "nothing")}` },
          connection,
        );
        const said = server.signIns[0]?.[member];
        if (said === undefined) expect(message).toContain("Said nothing");
        else expect(message).not.toContain(String(said));
      }
    }
  });
});

describe("nothing of a sign-in leaves", () => {
  const cases: readonly (readonly [string, Script, object, string])[] = [
    [
      "where the server offers no TLS and an SSL mode is set",
      {},
      { tls: { mode: "require" } },
      "The server offers no TLS, and an SSL mode is set. Nothing of the sign-in was sent.",
    ],
    [
      "where the server needs TLS and no SSL mode is set",
      { greeting: { tls_required: true } },
      {},
      "The server needs TLS. Choose an SSL mode. Nothing of the sign-in was sent.",
    ],
    [
      "where a frame follows the greeting before TLS",
      { greeting: { tls_required: true }, behindGreeting: "PONG\r\n" },
      { tls: { mode: "require" } },
      "The server sent more than its greeting before TLS. Nothing of the sign-in was sent.",
    ],
    [
      "where a part of a frame follows the greeting before TLS",
      { greeting: { tls_available: true }, behindGreeting: "+" },
      { tls: { mode: "require" } },
      "The server sent more than its greeting before TLS. Nothing of the sign-in was sent.",
    ],
    [
      "to a server without headers",
      { greeting: { headers: false } },
      {},
      "This server is too old for Studio: it sends no headers. Nothing of the sign-in was sent.",
    ],
    [
      "to a server whose greeting is no JSON",
      { greeting: "{" },
      {},
      "The answer is not one of NATS. Check Host and Port.",
    ],
    [
      "to a server whose greeting is a list",
      { greeting: "[]" },
      {},
      "The answer is not one of NATS. Check Host and Port.",
    ],
    [
      "to a server that does not greet",
      { greeting: null },
      {},
      "The server sent no greeting. It may be no NATS server, or expect TLS first.",
    ],
    [
      "to a server that does not greet and an SSL mode is set",
      { greeting: null },
      { tls: { mode: "require" } },
      "The server sent no greeting. It may be no NATS server, or expect TLS first.",
    ],
  ];
  test.each(cases)("%s", async (_name, script, more, sentence) => {
    const { kind, message, server } = await refusedBy(script, USER, more);
    expect({ kind, message }).toEqual({ kind: "connection", message: sentence });
    expect(server.received()).toBe("");
  });
});

describe("an open", () => {
  test("dials nothing with a client certificate that cannot be read or is another key's", async () => {
    const [one, other] = [makeTlsMaterial().server, makeTlsMaterial().server];
    const server = await scripted();
    for (const [clientCert, clientKey] of [
      ["no PEM", one.key],
      [one.cert, "no PEM"],
      [one.cert, other.key],
    ]) {
      const client = clientTo(server.port, USER, { tls: { mode: "require", clientCert, clientKey } });
      // oxlint-disable-next-line no-await-in-loop -- one pair after another.
      expect(await failure(readerOf(client).greeting())).toMatchObject({
        kind: "config",
        message:
          "The client certificate and its key under SSL / TLS cannot be used: give both as PEM text, and the key that belongs to the certificate.",
      });
    }
    expect(server.connections).toBe(0);
  });

  test("ends with the server's word on the subscription", async () => {
    const refused = await refusedBy(
      { refusesSubscription: 'Permissions Violation for Subscription to "_INBOX.x.*"' },
      { ...USER, inboxPrefix: "_INBOX_studio" },
    );
    expect(refused).toMatchObject({
      kind: "permission",
      message: "This user may not subscribe to _INBOX_studio.>. Fill in Inbox prefix.",
    });
  });

  test("ends in its time where the server falls silent", async () => {
    for (const silentTo of ["CONNECT", "SUB"] as const) {
      // oxlint-disable-next-line no-await-in-loop -- each server is asked alone.
      expect(await refusedBy({ silentTo })).toMatchObject({
        kind: "timeout",
        message: "The server did not answer in 1 second.",
      });
    }
  });

  test("ends where the server closes the connection", async () => {
    for (const closesAt of ["CONNECT", "SUB"] as const) {
      // oxlint-disable-next-line no-await-in-loop -- each server is asked alone.
      expect(await refusedBy({ closesAt })).toMatchObject({
        kind: "connection",
        message: "The server closed the connection.",
      });
    }
  });

  test("to a port nobody listens on, and without the egress service, dials nothing", async () => {
    const closed = clientTo(REFUSED_LOOPBACK_PORT);
    expect((await failure(readerOf(closed).greeting())).message).toBe(
      `Nothing listens on 127.0.0.1:${REFUSED_LOOPBACK_PORT}: check Host and Port.`,
    );
    const options = readConnectionOptions({ connection: { host: "127.0.0.1", port: 1 } });
    const { kind, message } = await failure(readerOf(createClient(options, undefined)).greeting());
    expect(kind).toBe("config");
    expect(message).toContain("no socket egress service");
  });

  test("never dials an address that a greeting names", async () => {
    const other = await scripted();
    const urls = { connect_urls: [`127.0.0.1:${other.port}`], cluster: "c" };
    const server = await scripted({ greeting: urls, answers: () => [{ body: "{}" }] });
    const client = clientTo(server.port);
    await readerOf(client).json({ name: "account" });
    await dropped(server);
    await readerOf(client).json({ name: "account" });
    expect([server.connections, other.connections]).toEqual([2, 0]);
    client.close();
  });
});

describe("an open connection", () => {
  const ACCOUNT = { name: "account" } as const;

  test("answers the server's PING, and passes over +OK, a stray PONG and a message nobody asked for", async () => {
    const server = await scripted({ answers: () => [{ body: '{"streams":1}' }] });
    const client = clientTo(server.port);
    const reader = readerOf(client);
    await reader.greeting();
    server.send("PING\r\n+OK\r\nPONG\r\nMSG other.subject 1 2\r\nhi\r\nMSG _INBOX.x.0 1 0\r\n\r\n");
    expect(await reader.json(ACCOUNT)).toEqual({ streams: 1 });
    expect(server.received()).toContain("PONG\r\n");
    await reader.ping();
    client.close();
  });

  test("answers each request with its own answer, whatever their order", async () => {
    const held: (() => void)[] = [];
    const server = await scripted({
      answers: ({ payload }) =>
        new Promise((resolve) => {
          held.push(() => resolve([{ body: payload }]));
          if (held.length === 5) for (const answer of held.reverse()) answer();
        }),
    });
    const client = clientTo(server.port);
    const offsets = [0, 1, 2, 3, 4];
    const reader = readerOf(client);
    const answers = await Promise.all(offsets.map((offset) => reader.json({ name: "streams", offset })));
    expect(answers).toEqual(offsets.map((offset) => ({ offset })));
    client.close();
  });

  test("tells a refused subject to the requests that wait on it alone", async () => {
    const server = await scripted({
      answers: ({ subject }) =>
        subject.endsWith("INFO")
          ? Buffer.from(`-ERR 'Permissions Violation for Publish to "${subject}"'\r\n`)
          : [{ body: "{}" }],
    });
    const client = clientTo(server.port);
    const reader = readerOf(client);
    const [refused, answered] = await Promise.all([
      failure(reader.json(ACCOUNT)),
      reader.json({ name: "streams", offset: 0 }),
    ]);
    expect({ kind: refused.kind, message: refused.message }).toEqual({
      kind: "permission",
      message: "This user may not read the account's figures.",
    });
    expect(answered).toEqual({});
    expect(server.connections).toBe(1);
    client.close();
  });

  test.each([
    ["-ERR 'Slow Consumer'\r\n", "The server ended the connection: 'Slow Consumer'"],
    [
      "-ERR 'User Authentication Expired'\r\n",
      "The server ended the sign-in: the credentials have expired or were revoked.",
    ],
    ["HELLO\r\n", "The answer is not one of NATS. Check Host and Port."],
    ["INFO []\r\n", "The answer is not one of NATS. Check Host and Port."],
    ["INFO {\r\n", "The answer is not one of NATS. Check Host and Port."],
    ["MSG a 1 99999999999\r\n", "The answer is not one of NATS. Check Host and Port."],
    ["MSG a 1 2\r\nabcd", "The answer is not one of NATS. Check Host and Port."],
  ])("that receives %j ends every request that waits, and the next one dials again", async (bytes, message) => {
    let sent = 0;
    const server = await scripted({ answers: () => ((sent += 1) > 2 ? [{ body: "{}" }] : undefined) });
    const client = clientTo(server.port);
    const reader = readerOf(client);
    const waiting = [failure(reader.json(ACCOUNT)), failure(reader.json(ACCOUNT))];
    await until(() => sent >= 2);
    server.send(bytes);
    for (const error of await Promise.all(waiting)) expect(error.message).toBe(message);
    expect(await reader.json(ACCOUNT)).toEqual({});
    expect([server.connections, server.requests.length]).toEqual([2, 3]);
    client.close();
  });

  test("is checked again on a second dial: a server that offers no TLS then gets no sign-in", async () => {
    let greets = 0;
    const greeting = {
      get tls_required() {
        greets += 1;
        return greets > 1;
      },
    };
    const server = await scripted({ greeting, answers: () => [{ body: "{}" }] });
    const client = clientTo(server.port);
    await readerOf(client).json(ACCOUNT);
    await dropped(server);
    const before = server.signIns.length;
    expect((await failure(readerOf(client).json(ACCOUNT))).message).toStartWith("The server needs TLS.");
    expect([before, server.signIns.length, server.connections]).toEqual([1, 1, 2]);
    client.close();
  });

  test("ends a request by the caller's stop, by its time and by the close, each told as what it is", async () => {
    const server = await scripted({ answers: () => undefined });
    const client = clientTo(server.port);
    const stop = new AbortController();
    const waits = failure(readerOf(client, stop.signal).json(ACCOUNT));
    await until(() => server.requests.length >= 1);
    stop.abort();
    expect(await waits).toMatchObject({ kind: "cancelled", message: "The run was stopped." });
    expect(await failure(readerOf(client, stop.signal).json(ACCOUNT))).toMatchObject({ kind: "cancelled" });
    const late = failure(readerOf(client, AbortSignal.timeout(20)).json(ACCOUNT));
    expect(await late).toMatchObject({
      kind: "timeout",
      message: "The server did not answer within the time of the call.",
    });
    expect(await failure(readerOf(client, undefined, 20).json(ACCOUNT))).toMatchObject({
      kind: "timeout",
      message: "The server did not answer in 1 second.",
    });
    const closed = failure(readerOf(client).json(ACCOUNT));
    await until(() => server.requests.length >= 4);
    client.close();
    expect((await closed).message).toBe("The connection was closed.");
    expect(server.connections).toBe(1);
  });

  test("is not dialled for a call that is over, so that no failed dial is left without a listener", async () => {
    const server = await scripted({ answers: () => [{ body: "{}" }] });
    const client = clientTo(server.port);
    await readerOf(client).json(ACCOUNT);
    await server.close();
    await Bun.sleep(20);
    const unheard: unknown[] = [];
    const hear = (error: unknown) => unheard.push(error);
    process.on("unhandledRejection", hear);
    try {
      expect(await failure(readerOf(client, AbortSignal.abort()).json(ACCOUNT))).toMatchObject({ kind: "cancelled" });
      await Bun.sleep(50);
      expect(unheard).toEqual([]);
    } finally {
      process.off("unhandledRejection", hear);
    }
    expect(server.connections).toBe(1);
    client.close();
  });

  test("is dialled again once the server answers no PING either, and stays where it does", async () => {
    for (const silentTo of ["PING", undefined] as const) {
      // oxlint-disable-next-line no-await-in-loop -- one server after another.
      const server = await scripted({ ...(silentTo === undefined ? {} : { silentTo }), answers: () => undefined });
      const client = clientTo(server.port);
      const waits = failure(readerOf(client).json(ACCOUNT));
      // oxlint-disable-next-line no-await-in-loop -- as above.
      const late = await failure(readerOf(client, undefined, 30).json(ACCOUNT));
      expect(late.message).toBe("The server did not answer in 1 second.");
      // oxlint-disable-next-line no-await-in-loop -- as above, for longer than the server has to answer in.
      await Bun.sleep(400);
      // oxlint-disable-next-line no-await-in-loop -- as above.
      await failure(readerOf(client, undefined, 30).json(ACCOUNT));
      expect(server.connections).toBe(silentTo === undefined ? 1 : 2);
      if (silentTo === undefined) client.close();
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect((await waits).message).toBe(
        silentTo === undefined
          ? "The connection was closed."
          : "The server does not answer any more. The connection was closed.",
      );
      client.close();
    }
  });

  test.each([
    ['k"1', 'k\\"1'],
    ["k\\1", "k\\\\1"],
    ["k\u00ad1", "k\\u00ad1"],
    ["k\u{e0001}1", "k\\U000e00011"],
  ])("tells at once that a user may not ask for a name the server quotes: %s", async (name, quoted) => {
    const server = await scripted({
      answers: () => Buffer.from(`-ERR 'Permissions Violation for Publish to "$JS.API.DIRECT.GET.S.${quoted}"'\r\n`),
    });
    const client = clientTo(server.port);
    const refused = await failure(readerOf(client).lastOf({ name: "lastOf", stream: "S", subject: name }));
    expect(refused.kind).toBe("permission");
    client.close();
  });

  test("drops an answer that comes after its request was stopped", async () => {
    const server = await scripted({ answers: () => undefined });
    const options = readConnectionOptions({ connection: { host: "127.0.0.1", port: server.port, ...USER } });
    const open = await openConnection(
      options,
      egressLookup(passThroughEgress(), options.host),
      new AbortController().signal,
    );
    const stop = new AbortController();
    let took = 0;
    const count = () => (took += 1) > 0;
    const receiver = { keep: () => ({ header: count(), body: 10 }), take: count };
    const stopped = failure(
      open.request("a.b", "", receiver, { signal: stop.signal, timeoutMs: 1_000 }) as Promise<unknown>,
    );
    await until(() => server.requests.length === 1);
    stop.abort();
    await stopped;
    server.send(`MSG ${server.requests[0]?.reply} 1 2\r\nhi\r\n`);
    await open.ping({ signal: new AbortController().signal, timeoutMs: 1_000 });
    expect(took).toBe(0);
    open.close();
  });

  test("tells a wait for a PONG at once that the connection ended", async () => {
    const server = await scripted({ silentTo: "PING" });
    const client = clientTo(server.port);
    const waits = failure(readerOf(client, undefined, 60_000).ping());
    await until(() => server.open === 1);
    await Bun.sleep(20);
    server.drop();
    expect(await waits).toMatchObject({ kind: "connection", message: "The server closed the connection." });
    client.close();
  });

  test("refuses an answer that nests deeper than any of NATS", async () => {
    const nested = (depth: number) => `{"a":${"[".repeat(depth)}${"]".repeat(depth)}}`;
    let depth = 99;
    const server = await scripted({ answers: () => [{ body: nested(depth) }] });
    const client = clientTo(server.port);
    await readerOf(client).json(ACCOUNT);
    depth = 100;
    expect((await failure(readerOf(client).json(ACCOUNT))).kind).toBe("byte-budget-refusal");
    client.close();
  });

  test("keeps a stopped wait for a PONG from taking the next one", async () => {
    const server = await scripted({ silentTo: "PING" });
    const client = clientTo(server.port);
    const first = failure(readerOf(client, undefined, 30).ping());
    expect((await first).kind).toBe("timeout");
    let told = false;
    const second = readerOf(client)
      .ping()
      .then(() => (told = true));
    server.send("PONG\r\n");
    await Bun.sleep(20);
    expect(told).toBe(false);
    server.send("PONG\r\n");
    await second;
    client.close();
  });

  test("is dialled once for the callers that come together, and again for the editor alone", async () => {
    const model = jetStream();
    const server = await scripted({ answers: (request) => model.answers(request) });
    const client = clientTo(server.port);
    const never = new AbortController().signal;
    await Promise.all([1, 2, 3].map(() => readerOf(client).json(ACCOUNT)));
    expect(server.connections).toBe(1);
    await Promise.all([1, 2].map(() => client.reader("editor", never, () => 1_000).json(ACCOUNT)));
    expect(server.connections).toBe(2);
    client.close();
    await until(() => server.open === 0);
  });
});
