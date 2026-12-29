/**
 * A client that writes, for the live check alone: it makes the streams and stores what the package then reads, writes
 * and deletes while a read is under way, and looks at a stream's state from outside. The package has none of this.
 */
import { randomBytes } from "node:crypto";
import { connect, type Socket } from "node:net";

export interface Answer {
  readonly header: string;
  readonly body: Buffer;
}

export interface Writer {
  /** The answers to a request until `isLast` takes one. */
  collect(subject: string, payload: string, isLast?: (answer: Answer) => boolean): Promise<readonly Answer[]>;
  /** A request of the JetStream API, whose refusal is thrown. */
  // oxlint-disable-next-line typescript/no-explicit-any -- the server's answer, read as it is.
  api(name: string, payload?: unknown): Promise<any>;
  /** Stores a message, and answers once it is stored. */
  store(subject: string, data?: string | Buffer, headers?: readonly string[]): Promise<void>;
  /** Stores many, each sent before the one before it was answered. */
  storeAll(messages: readonly (readonly [string, (string | Buffer)?, (readonly string[])?])[]): Promise<void>;
  /** Asks for the next message of a consumer, which stays without its acknowledgement. */
  take(stream: string, consumer: string): Promise<void>;
  close(): void;
}

const LINE = /^(MSG|HMSG) (\S+) \S+ (?:(\d+) )?(\d+)$/;

export async function openWriter(port: number, user = "admin"): Promise<Writer> {
  const socket: Socket = connect({ host: "127.0.0.1", port, noDelay: true });
  const inbox = `_INBOX.${randomBytes(8).toString("hex")}`;
  const waiting = new Map<string, (answer: Answer) => void>();
  const ready = Promise.withResolvers<void>();
  let held = Buffer.alloc(0);
  let next = 0;

  socket.on("error", ready.reject);
  socket.on("data", (chunk: Buffer) => {
    held = Buffer.concat([held, chunk]);
    for (;;) {
      const end = held.indexOf("\r\n");
      if (end === -1) return;
      const line = held.toString("latin1", 0, end);
      const [, , subject = "", head = "0", size = ""] = LINE.exec(line) ?? [];
      if (size === "") {
        held = held.subarray(end + 2);
        if (line === "PING") socket.write("PONG\r\n");
        if (line === "PONG") ready.resolve();
        if (line.startsWith("-ERR")) throw new Error(`the server refused the writer: ${line}`);
        continue;
      }
      const start = end + 2;
      if (held.length < start + Number(size) + 2) return;
      const [header, body] = [
        held.toString("utf8", start, start + Number(head)),
        Buffer.from(held.subarray(start + Number(head), start + Number(size))),
      ];
      held = held.subarray(start + Number(size) + 2);
      waiting.get(subject)?.({ header, body });
    }
  });

  function send(subject: string, reply: string, payload: string | Buffer, headers: readonly string[] = []): void {
    const body = Buffer.from(payload);
    const head = headers.length === 0 ? Buffer.alloc(0) : Buffer.from(`NATS/1.0\r\n${headers.join("\r\n")}\r\n\r\n`);
    const sizes = head.length === 0 ? String(body.length) : `${head.length} ${head.length + body.length}`;
    const line = `${head.length === 0 ? "PUB" : "HPUB"} ${subject} ${reply} ${sizes}\r\n`;
    socket.write(Buffer.concat([Buffer.from(line), head, body, Buffer.from("\r\n")]));
  }

  function asked(
    subject: string,
    payload: string | Buffer,
    isLast: (answer: Answer) => boolean = () => true,
    headers: readonly string[] = [],
  ): Promise<readonly Answer[]> {
    const { promise, resolve, reject } = Promise.withResolvers<readonly Answer[]>();
    const reply = `${inbox}.${(next += 1)}`;
    const answers: Answer[] = [];
    const time = setTimeout(() => reject(new Error(`no answer to the writer's ${subject}`)), 10_000);
    waiting.set(reply, (answer) => {
      answers.push(answer);
      if (!isLast(answer)) return;
      clearTimeout(time);
      waiting.delete(reply);
      resolve(answers);
    });
    send(subject, reply, payload, headers);
    return promise;
  }

  const read = (answers: readonly Answer[], what: string) => {
    const answer = JSON.parse(answers[0]?.body.toString() ?? "");
    if (answer.error !== undefined) throw new Error(`${what}: ${JSON.stringify(answer.error)}`);
    return answer;
  };
  const store: Writer["store"] = async (subject, data = "", headers = []) => {
    read(await asked(subject, data, undefined, headers), subject);
  };

  const options = { verbose: false, pedantic: false, headers: true, no_responders: true, user, pass: `live-${user}` };
  socket.write(`CONNECT ${JSON.stringify(options)}\r\nSUB ${inbox}.* 1\r\nPING\r\n`);
  await ready.promise;
  return {
    collect: asked,
    api: async (name, payload = "") =>
      read(await asked(`$JS.API.${name}`, typeof payload === "string" ? payload : JSON.stringify(payload)), name),
    store,
    async storeAll(messages) {
      for (let at = 0; at < messages.length; at += 200) {
        // oxlint-disable-next-line no-await-in-loop -- a bounded number of messages is out at once.
        await Promise.all(messages.slice(at, at + 200).map((message) => store(...message)));
      }
    },
    async take(stream, consumer) {
      // The message comes under its own subject, so the consumer is asked whether it went out.
      send(`$JS.API.CONSUMER.MSG.NEXT.${stream}.${consumer}`, `${inbox}.taken`, '{"batch":1}');
      const name = `$JS.API.CONSUMER.INFO.${stream}.${consumer}`;
      for (let pending = 0; pending === 0;) {
        // oxlint-disable-next-line no-await-in-loop -- asked again only after it had not gone out.
        pending = read(await asked(name, ""), name).num_ack_pending;
      }
    },
    close: () => socket.destroy(),
  };
}
