/**
 * The fixtures the tests replay: the package's own calls against a server that hands each request to a real one and
 * writes down what it answers, as the server wrote it, since a parse would change a number.
 */
import { mkdirSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { join } from "node:path";
import { type CapturedAnswer, everyCall, FIXTURES, keyOf, wireOf } from "../helpers/captured";
import { natsServer } from "../helpers/nats-server";
import { callContext, openContext, served } from "../helpers/served";
import { type Answer, openWriter } from "./writer";

function written({ header, body }: Answer): CapturedAnswer {
  const text = body.toString("utf8");
  return {
    ...(header === "" ? {} : { header }),
    ...(Buffer.from(text).equals(body) ? { body: text } : { base64: body.toString("base64") }),
  };
}

/** Requests the API refuses or has no message for, each by what is wrong with it. */
const REFUSED: Readonly<Record<string, readonly [subject: string, payload: string, user?: string]>> = {
  "no such stream": ["$JS.API.STREAM.INFO.NONE", ""],
  "no such stream for its consumers": ["$JS.API.CONSUMER.LIST.NONE", '{"offset":0}'],
  "no such stream for a message": ["$JS.API.STREAM.MSG.GET.NONE", '{"seq":1,"next_by_subj":">"}'],
  "no message": ["$JS.API.STREAM.MSG.GET.EMPTY", '{"seq":1,"next_by_subj":">"}'],
  "a text that is no JSON": ["$JS.API.STREAM.INFO.ORDERS", "{"],
  "a request without its members": ["$JS.API.STREAM.MSG.GET.ORDERS", "{}"],
  "an account without JetStream": ["$JS.API.INFO", "", "without"],
  "no direct reads": ["$JS.API.DIRECT.GET.PLAIN", '{"seq":1,"batch":1,"next_by_subj":">"}'],
  "no message to read directly": ["$JS.API.DIRECT.GET.EMPTY", '{"seq":1,"batch":1,"next_by_subj":">"}'],
  "a direct read without its members": ["$JS.API.DIRECT.GET.ORDERS", "{}"],
};

const signIn = (user: string, password = `live-${user}`) =>
  `CONNECT ${JSON.stringify({ verbose: false, headers: true, no_responders: true, user, pass: password })}\r\n`;
/** What a client sends that the server answers with an error of the connection. */
const SAID: Readonly<Record<string, string>> = {
  "a wrong password": signIn("admin", "another"),
  "a subject the user may not publish to": `${signIn("one")}PUB $JS.API.STREAM.LIST _INBOX.a 0\r\n\r\nPING\r\n`,
  "a subject the user may not subscribe to": `${signIn("inbox")}SUB _INBOX.a.* 1\r\nPING\r\n`,
  "a word that is none": `${signIn("admin")}HELLO\r\n`,
};

/** The errors the server sends to a client that sends `bytes`. */
async function errorsOf(port: number, bytes: string): Promise<readonly string[]> {
  const socket = connect({ host: "127.0.0.1", port });
  let received = "";
  socket.setEncoding("utf8");
  socket.on("data", (text: string) => (received += text));
  socket.write(bytes);
  const { promise, resolve } = Promise.withResolvers<void>();
  // A refused subject leaves the connection open, and the server says it within this time.
  const time = setTimeout(() => socket.destroy(), 500);
  socket.on("error", () => undefined).on("close", () => resolve());
  await promise;
  clearTimeout(time);
  return received.split("\r\n").filter((line) => line.startsWith("-ERR"));
}

async function refusalsOf(port: number): Promise<object> {
  const api: Record<string, object> = {};
  for (const [what, [subject, payload, user]] of Object.entries(REFUSED)) {
    // oxlint-disable-next-line no-await-in-loop -- one request at a time, in the order of the list.
    const client = await openWriter(port, user);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    api[what] = { subject, payload, answers: (await client.collect(subject, payload)).map(written) };
    client.close();
  }
  const errors: Record<string, readonly string[]> = {};
  // oxlint-disable-next-line no-await-in-loop -- as above.
  for (const [what, bytes] of Object.entries(SAID)) errors[what] = await errorsOf(port, bytes);
  return { api, errors };
}

export async function capture(version: string, port: number): Promise<void> {
  const real = await openWriter(port);
  const answers: Record<string, readonly CapturedAnswer[]> = {};
  const server = await natsServer({
    greeting: { version },
    async answers(request) {
      const isBatch = request.payload.includes('"batch"');
      const received = await real.collect(
        request.subject,
        request.payload,
        ({ header }) => !isBatch || /^NATS\/1\.0 \d/.test(header),
      );
      answers[keyOf(request)] = received.map(written);
      return wireOf(answers[keyOf(request)] ?? []);
    },
  });
  const provider = served();
  const { handle } = await provider.open(openContext(server.port));
  await everyCall(provider, handle);
  await provider.close(handle, callContext());
  await server.close();
  real.close();
  const directory = join(FIXTURES, `nats-${version}`);
  mkdirSync(directory, { recursive: true });
  const write = (name: string, content: object) =>
    writeFileSync(join(directory, name), `${JSON.stringify(content, null, 2)}\n`);
  write("answers.json", answers);
  write("refusals.json", await refusalsOf(port));
}
