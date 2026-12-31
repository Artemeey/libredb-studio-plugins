/**
 * The package's built bundle under Node.js, as Studio's released image runs it, beside the Bun this suite runs under:
 * a child loads the bundle, signs in over TLS after the greeting and first and in the clear, reads through every
 * operation, stops a run, and sees a server that goes away while it waits. The child is bounded in memory and in time.
 */
import { afterAll, beforeAll, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { buildPackage } from "../../build-steps.mjs";
import { type JetStream, jetStream, publish } from "../helpers/jetstream";
import type { Script } from "../helpers/nats-server";
import { SIGN_IN } from "../helpers/served";
import { scripted } from "../helpers/session";
import { makeTlsMaterial } from "../helpers/tls-material";

const BOUND_MS = 60_000;
let scratch = "";

beforeAll(async () => {
  scratch = mkdtempSync(path.join(tmpdir(), "nats-node-runtime-"));
  await buildPackage({ outdir: path.join(scratch, "out"), metafile: undefined });
}, BOUND_MS);

afterAll(() => rmSync(scratch, { recursive: true, force: true }));

/** Opens as the host does after admission, with Node's own lookup as the egress service. */
const PROGRAM = `
import { lookup } from "node:dns";
import { pathToFileURL } from "node:url";
const [, , entry, given] = process.argv;
const { connection, tls } = JSON.parse(given);
const { default: { impl } } = await import(pathToFileURL(entry).href);
const context = () => ({
  deadline: Date.now() + 20000, signal: AbortSignal.timeout(20000), env: { get: () => undefined },
  socketEgress: { lookup: () => lookup },
});
const ended = (work) => work.then(() => "answered", ({ message }) => message);
const opened = await impl.open({
  ...context(), engine: "nats", connectionId: "node-runtime", connection, tls,
  egress: { blocksPrivateHosts: false, source: "default" }, trust: { certificates: [] },
  policy: { readOnly: false, sendsStatements: true, allowExternalFileAccess: false, refuseWrites: false, managed: false, literalSeedFile: false },
}).catch(({ message }) => ({ message }));
if (opened.handle === undefined) {
  console.log(JSON.stringify({ refused: opened.message }));
  process.exit(0);
}
const { handle } = opened;
const read = async (request, runId) => {
  const { results: [result] } = await impl.console.execute(
    handle, { statement: JSON.stringify(request), page: { limit: 500, offset: 0 }, runId }, context());
  const { rows } = await result.next({ maxRows: 1000, maxBytes: 1000000, measure: () => 1 });
  await result.close();
  return rows.map(([first]) => first);
};
const rows = [];
for (const request of [
  { messages: { stream: "S" } }, { messages: { stream: "S", from: "last", limit: 1 } }, { subjects: { stream: "S" } },
  { consumers: { stream: "S" } }, { keys: { bucket: "b" } }, { history: { bucket: "b", key: "k" } },
  { objects: { bucket: "o" } },
]) rows.push(await read(request));
const stopped = ended(read({ subjects: { stream: "SILENT" } }, "one"));
await new Promise((resolve) => setTimeout(resolve, 50));
await impl.console.cancel(handle, { runId: "one" }, context());
const lost = await ended(read({ subjects: { stream: "LOST" } }));
const again = await read({ history: { bucket: "b", key: "k" } });
await impl.close(handle, context());
console.log(JSON.stringify({ bun: process.versions.bun ?? null, rows, stopped: await stopped, lost, again }));
`;

function filled(): JetStream {
  const model = jetStream();
  const stream = model.add("S");
  for (const at of [1, 2, 3]) publish(stream, `s.${at}`, String(at));
  stream.consumers = [{ name: "c", config: {}, delivered: {}, ack_floor: {} }];
  publish(model.add("KV_b"), "$KV.b.k", "1");
  publish(model.add("OBJ_o"), "$O.o.M.YQ==", '{"name":"a"}');
  model.instead = ({ subject, socket }) => {
    if (subject.endsWith("LOST")) socket.destroy();
    return subject.endsWith("SILENT") || subject.endsWith("LOST") ? [] : undefined;
  };
  return model;
}

async function printed(script: Script, more: object): Promise<unknown> {
  const node = Bun.which("node");
  if (node === null) throw new Error("node is not on PATH: Studio runs the package under Node.js");
  const model = filled();
  const server = await scripted({ ...script, answers: (request) => model.answers(request) });
  const file = path.join(scratch, "program.mjs");
  writeFileSync(file, PROGRAM);
  const entry = path.join(scratch, "out", "dist", "index.mjs");
  const given = { connection: { host: "127.0.0.1", port: server.port, ...SIGN_IN }, tls: { mode: "disable" } };
  const child = Bun.spawn([node, "--max-old-space-size=128", file, entry, JSON.stringify(merged(given, more))], {
    stdout: "pipe",
    stderr: "pipe",
    timeout: 30_000,
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect({ exitCode, stderr }).toEqual({ exitCode: 0, stderr: "" });
  return JSON.parse(stdout);
}

const merged = (given: { readonly connection: object }, more: { readonly connection?: object }) => ({
  ...given,
  ...more,
  connection: { ...given.connection, ...more.connection },
});

const READ = {
  bun: null,
  rows: [["1", "2", "3"], ["3"], ["s.1", "s.2", "s.3"], ["c"], ["k"], ["1"], ["a"]],
  stopped: "The run was stopped.",
  lost: "The server closed the connection.",
  again: ["1"],
};

test(
  "the built bundle under Node.js signs in and reads in the clear and over TLS",
  async () => {
    const { ca, otherCa, server } = makeTlsMaterial();
    expect(await printed({}, {})).toEqual(READ);
    const verify = { mode: "verify-full", caCert: ca };
    expect(await printed({ tls: server }, { tls: verify })).toEqual(READ);
    const first = { connection: { tlsHandshake: "first" } };
    expect(await printed({ tls: { ...server, first: true } }, { tls: verify, ...first })).toEqual(READ);
    expect(await printed({ tls: server }, { tls: { ...verify, caCert: otherCa } })).toEqual({
      refused: expect.stringContaining("could not be verified"),
    });
    expect(await printed({}, { tls: verify })).toEqual({
      refused: "The server offers no TLS, and an SSL mode is set. Nothing of the sign-in was sent.",
    });
    expect(await printed({ greeting: { tls_required: true }, closesAtHello: true }, { tls: verify })).toEqual({
      refused: expect.stringMatching(/^The TLS handshake with 127\.0\.0\.1:\d+ failed: the server closed it\.$/),
    });
  },
  BOUND_MS,
);
