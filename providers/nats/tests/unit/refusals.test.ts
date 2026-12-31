/** What each release says when it does not answer, in the words the package tells a user. */
import { describe, expect, test } from "bun:test";
import { CAPTURED_VERSIONS, capturedRefusals, wireOf } from "../helpers/captured";
import { refused } from "../helpers/jetstream";
import type { Answers } from "../helpers/nats-server";
import { callContext, openContext, refusalOf, served } from "../helpers/served";
import { scripted, session } from "../helpers/session";

const READ = { subjects: { stream: "ORDERS" } };
const OFF =
  "JetStream is not running on this server, or in a domain of its own. Studio shows only what JetStream stores.";

/** How a read ends that is answered with `answers`. */
async function toldOf(answers: Answers) {
  const open = await session();
  open.model.instead = () => answers;
  return refusalOf(open.run(READ));
}

describe.each(CAPTURED_VERSIONS)("NATS %s", (version) => {
  const { api, errors } = capturedRefusals(version);

  test.each([
    ["no such stream", 'The stream "ORDERS" does not exist.'],
    ["no such stream for its consumers", 'The stream "ORDERS" does not exist.'],
    ["no such stream for a message", 'The stream "ORDERS" does not exist.'],
    ["a request without its members", "The server refused the request: bad request."],
    ["an account without JetStream", "JetStream is not enabled for this account."],
    ["no direct reads", OFF],
  ])("%s", async (what, message) => {
    expect((await toldOf(wireOf(api[what]?.answers ?? []))).message).toBe(message);
  });

  test("a text that is no JSON is refused in the server's words", async () => {
    const { message } = await toldOf(wireOf(api["a text that is no JSON"]?.answers ?? []));
    expect(message).toStartWith("The server refused the request: invalid JSON: unexpected");
  });

  test("a message that is not there is no failure", async () => {
    const open = await session();
    open.model.add("S", { allow_direct: false }).last = BigInt(3);
    const answers = wireOf(api["no message"]?.answers ?? []);
    open.model.instead = ({ subject }) => (subject.includes("MSG.GET") ? answers : undefined);
    expect((await open.run({ messages: { stream: "S" } })).rows).toEqual([]);
  });

  test("an error of the connection", async () => {
    const saying = async (what: string) => {
      const [line = ""] = errors[what] ?? [];
      const open = await session({ answers: () => Buffer.from(`${line}\r\n`) });
      const { provider, handle } = open;
      const list = { action: "list", container: [], kind: "stream" } as const;
      return refusalOf(provider.objects?.tree?.(handle, list, callContext()));
    };
    expect(await saying("a subject the user may not publish to")).toEqual({
      kind: "permission",
      message: "This user may not list streams.",
    });
    expect((await saying("a word that is none")).message).toBe(
      "The server ended the connection: 'Unknown Protocol Operation'",
    );
    const words = (what: string) => /'(.*)'$/.exec(errors[what]?.[0] ?? "")?.[1] ?? "";
    const wrong = await scripted({ refusesSignIn: () => words("a wrong password") });
    expect((await refusalOf(served().open(openContext(wrong.port)))).kind).toBe("authentication");
    const inbox = await scripted({ refusesSubscription: words("a subject the user may not subscribe to") });
    expect(await refusalOf(served().open(openContext(inbox.port)))).toEqual({
      kind: "permission",
      message: "This user may not subscribe to _INBOX.>. Fill in Inbox prefix.",
    });
  });
});

test("a reason that is missing, long or of more than one line is told as one short line", async () => {
  expect((await toldOf(refused(500, 1, ""))).message).toBe("The server refused the request: no reason was given.");
  const { message } = await toldOf(refused(500, 1, `a\nb${"c".repeat(100_000)}`));
  expect(message).not.toContain("\n");
  expect(message.length).toBeLessThan(2_200);
});

test("a cluster that has no leader now, and a domain nobody answers for", async () => {
  expect((await toldOf(refused(503, 10_008, "JetStream system temporarily unavailable"))).message).toBe(
    "JetStream does not answer now. The cluster may be without a leader.",
  );
  const open = await session({}, { connection: { jetstreamDomain: "leaf" } });
  open.model.instead = () => [{ header: "NATS/1.0 503\r\n\r\n" }];
  expect((await refusalOf(open.run(READ))).message).toBe("No JetStream answers in this domain.");
});
