/**
 * A server on 127.0.0.1 that speaks the server's side of the protocol as a test scripts it, and records what it was
 * sent: every byte, every sign-in and every request with its subject.
 */
import { createServer, type Server, type Socket } from "node:net";
import { createServer as createTlsServer, TLSSocket } from "node:tls";

export interface WireMessage {
  readonly header?: string;
  readonly body?: string | Buffer;
}

export interface SentRequest {
  readonly subject: string;
  readonly payload: string;
  readonly reply: string;
  readonly socket: Socket;
}

/** The answers to one request, bytes as they are, or nothing where the server stays silent. */
export type Answers = readonly WireMessage[] | Buffer | undefined;

export interface Script {
  /** The greeting's members beside the usual ones, a text in the place of its JSON, or null for none. */
  readonly greeting?: Readonly<Record<string, unknown>> | string | null;
  /** What follows the greeting in the same write. */
  readonly behindGreeting?: string;
  readonly tls?: { readonly cert: string; readonly key: string; readonly ca?: string; readonly first?: boolean };
  /** The error a sign-in is refused with. */
  readonly refusesSignIn?: (connect: Readonly<Record<string, unknown>>) => string | undefined;
  /** What the server sends after a sign-in, before the PONG. */
  readonly behindSignIn?: string;
  readonly refusesSubscription?: string;
  readonly silentTo?: "CONNECT" | "SUB" | "PING";
  /** Closes the connection at this word of the client. */
  readonly closesAt?: "CONNECT" | "SUB";
  /** Closes the connection once the client starts its TLS handshake. */
  readonly closesAtHello?: boolean;
  readonly answers?: (request: SentRequest) => Answers | Promise<Answers>;
}

export interface ScriptedServer {
  readonly port: number;
  /** The connections that were made, the open ones among them. */
  readonly connections: number;
  readonly open: number;
  /** Everything received, the bytes of a connection before TLS and inside it alike. */
  received(): string;
  readonly signIns: readonly Readonly<Record<string, unknown>>[];
  readonly requests: readonly SentRequest[];
  /** Writes to every connection. */
  send(bytes: string | Buffer): void;
  /** Ends every connection. */
  drop(): void;
  close(): Promise<void>;
}

const INFO = {
  server_id: "TEST",
  version: "2.15.4",
  proto: 1,
  headers: true,
  max_payload: 1_048_576,
  auth_required: true,
};

function wire({ header, body = "" }: WireMessage, subject: string): Buffer {
  const [head, bytes] = [Buffer.from(header ?? ""), Buffer.from(body)];
  const line =
    header === undefined
      ? `MSG ${subject} 1 ${bytes.length}\r\n`
      : `HMSG ${subject} 1 ${head.length} ${head.length + bytes.length}\r\n`;
  return Buffer.concat([Buffer.from(line), head, bytes, Buffer.from("\r\n")]);
}

export async function natsServer(script: Script = {}): Promise<ScriptedServer> {
  const received: string[] = [];
  const signIns: Readonly<Record<string, unknown>>[] = [];
  const requests: SentRequest[] = [];
  const sockets = new Set<Socket>();
  let connections = 0;

  function serve(socket: Socket): void {
    let text = "";
    let pings = 0;
    socket.on("data", (chunk: Buffer) => {
      received.push(chunk.toString("latin1"));
      text += chunk.toString("latin1");
      for (;;) {
        const end = text.indexOf("\r\n");
        if (end === -1) return;
        const [word = "", ...rest] = text.slice(0, end).split(" ");
        if (word === "PUB") {
          const size = Number(rest.at(-1));
          if (text.length < end + 4 + size) return;
          const payload = Buffer.from(text.slice(end + 2, end + 2 + size), "latin1").toString("utf8");
          text = text.slice(end + 4 + size);
          const [subject = "", reply = ""] = [Buffer.from(rest[0] ?? "", "latin1").toString("utf8"), rest[1]];
          const request = { subject, payload, reply, socket };
          requests.push(request);
          void answer(request);
          continue;
        }
        const line = text.slice(0, end);
        text = text.slice(end + 2);
        if (script.closesAt === word) {
          socket.destroy();
          return;
        }
        if (word === "CONNECT") {
          const connect = JSON.parse(line.slice(8)) as Record<string, unknown>;
          signIns.push(connect);
          const refusal = script.refusesSignIn?.(connect);
          if (refusal !== undefined) socket.end(`-ERR '${refusal}'\r\n`);
          else if (script.behindSignIn !== undefined) socket.write(script.behindSignIn);
        }
        if (word === "SUB" && script.refusesSubscription !== undefined) {
          socket.write(`-ERR '${script.refusesSubscription}'\r\n`);
        }
        if (word !== "PING") continue;
        pings += 1;
        const silent =
          (script.silentTo === "CONNECT" && pings === 1) ||
          (script.silentTo === "SUB" && pings === 2) ||
          (script.silentTo === "PING" && pings > 2);
        if (!silent && !socket.writableEnded) socket.write("PONG\r\n");
      }
    });
  }

  async function answer(request: SentRequest): Promise<void> {
    const answers = await script.answers?.(request);
    if (answers === undefined || request.socket.destroyed) return;
    request.socket.write(
      Buffer.isBuffer(answers)
        ? answers
        : Buffer.concat((answers as readonly WireMessage[]).map((each) => wire(each, request.reply))),
    );
  }

  function greet(socket: Socket): void {
    const { greeting, tls } = script;
    if (greeting === null) return;
    const info =
      typeof greeting === "string"
        ? greeting
        : JSON.stringify({ ...INFO, ...(tls === undefined || tls.first ? {} : { tls_required: true }), ...greeting });
    socket.write(`INFO ${info}\r\n${script.behindGreeting ?? ""}`);
  }

  function accept(socket: Socket): void {
    connections += 1;
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => undefined);
    const { tls } = script;
    greet(socket);
    if (script.closesAtHello === true) return void socket.once("data", () => socket.destroy());
    if (tls === undefined || tls.first === true) return serve(socket);
    socket.once("data", (hello: Buffer) => {
      received.push(hello.toString("latin1"));
      socket.pause();
      socket.unshift(hello);
      const secured = new TLSSocket(socket, {
        isServer: true,
        cert: tls.cert,
        key: tls.key,
        ...(tls.ca === undefined ? {} : { ca: tls.ca, requestCert: true, rejectUnauthorized: true }),
      });
      secured.on("error", () => undefined);
      serve(secured);
    });
  }

  const server: Server =
    script.tls?.first === true
      ? createTlsServer({ cert: script.tls.cert, key: script.tls.key }, accept)
      : createServer(accept);
  server.on("tlsClientError", () => undefined);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("the server has no port");
  return {
    port: address.port,
    get connections() {
      return connections;
    },
    get open() {
      return sockets.size;
    },
    received: () => received.join(""),
    signIns,
    requests,
    send: (bytes) => {
      for (const socket of sockets) socket.write(bytes);
    },
    drop: () => {
      for (const socket of sockets) socket.destroy();
    },
    close: () =>
      new Promise((resolve) => {
        for (const socket of sockets) socket.destroy();
        server.close(() => resolve());
      }),
  };
}
