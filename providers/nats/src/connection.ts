/**
 * One connection to the server, and the only module of the package that imports a socket: its dial, its greeting, its
 * TLS, its sign-in, and the requests that wait on it.
 *
 * What signs in is written once, by `#signIn`, and every way to it passes the checks of the greeting: that it is one,
 * that the server sends headers, and that the connection is protected as its SSL mode says. The first dial of a session
 * and a later one run the same steps.
 *
 * Whatever goes wrong on the socket ends the connection with one error, which every request that waits is refused
 * with, and nothing leaves a socket event. The addresses a greeting names are not read: Studio checked one address.
 */
import { randomBytes } from "node:crypto";
import { connect as netConnect, type Socket } from "node:net";
import { connect as tlsConnect, createSecureContext } from "node:tls";
import { type TlsMaterial, tlsConnectOptions } from "@libredb/provider-sdk/net";
import { isObject, isReadable, parseExact } from "./answer";
import type { ConnectionOptions } from "./connection-options";
import type { EgressLookup } from "./egress";
import { configError, connectionError, isEgressRefusal, NatsError, noAnswerIn, notNats, stopped } from "./errors";
import { signNonce } from "./nkey";
import { type Frame, type Keep, type Message, Parser } from "./parser";
import { shownText } from "./refusals";
import { secretForms } from "./server-text";
import { tlsFailure } from "./tls-failure";

/** What the package reads of a greeting. */
export interface Greeting {
  readonly version: string;
  /** Whether the server says that it asks for a sign-in. */
  readonly asksSignIn: boolean;
  /** Whether it takes only a client with a certificate it knows. */
  readonly asksCertificate: boolean;
  /** The largest message the server takes. */
  readonly maxPayload: number;
}

/** What takes the messages that answer one request. */
export interface Receiver {
  /** What of a message to keep, from the bytes of its headers and of its body. */
  keep(headerSize: number, size: number): Keep;
  /** Takes one message, and answers whether it was the last. */
  take(message: Message): boolean;
}

export interface Connection {
  readonly greeting: Greeting;
  /** Settles once `receiver` took the last message. */
  request(subject: string, payload: string, receiver: Receiver, wait: Wait): Promise<void>;
  ping(wait: Wait): Promise<void>;
  /** Whether it can take another request. */
  readonly open: boolean;
  close(): void;
}

/** How long a request waits, and what stops it before that. */
export interface Wait {
  readonly signal: AbortSignal;
  readonly timeoutMs: number;
}

interface Waiting {
  readonly subject: string;
  readonly receiver: Receiver;
  readonly settle: (error?: Error) => void;
}

type Stage = "greeting" | "handshake" | "signing-in" | "subscribing" | "open" | "ended";

const NOTHING: Keep = { header: false, body: 0 };
const DEFAULT_MAX_PAYLOAD = 1_048_576;

const NO_GREETING = "The server sent no greeting. It may be no NATS server, or expect TLS first.";
const NO_TLS = "The server offers no TLS, and an SSL mode is set. Nothing of the sign-in was sent.";
const NEEDS_TLS = "The server needs TLS. Choose an SSL mode. Nothing of the sign-in was sent.";
const BYTES_BEFORE_TLS = "The server sent more than its greeting before TLS. Nothing of the sign-in was sent.";
const NO_HEADERS = "This server is too old for Studio: it sends no headers. Nothing of the sign-in was sent.";
const NO_NONCE = "The server asks for no signature, so a credentials file or a seed cannot sign in here.";
const REFUSED = "The server refused the sign-in: it is wrong, missing or has expired.";
const SIGN_IN_ENDED = "The server ended the sign-in: the credentials have expired or were revoked.";
const CLOSED = "The server closed the connection.";

const CLIENT_UNUSABLE =
  "The client certificate and its key under SSL / TLS cannot be used: give both as PEM text, and the key that belongs to the certificate.";
const SILENT = "The server does not answer any more. The connection was closed.";

const PUBLISH_REFUSED = /^'?Permissions Violation for Publish to "((?:[^"\\]|\\.)*)"/i;
/** The characters of a subject that the server quotes in another form. */
const QUOTED = /\\(?:x([0-9a-f]{2})|u([0-9a-f]{4})|U([0-9a-f]{8})|(["\\]))/g;
const SUBSCRIBE_REFUSED = /^'?Permissions Violation for Subscription to "/i;
const SIGN_IN_REFUSED = /^'?(?:Authorization Violation|Authentication Timeout)/i;
const SIGN_IN_OVER = /^'?(?:User |Account )?Authentication (?:Expired|Revoked)/i;

interface Info {
  readonly greeting: Greeting;
  readonly tls: "none" | "available" | "required";
  readonly headers: boolean;
  readonly nonce: string | undefined;
}

/** The longest version that is told; a release names itself in fewer. */
const MAX_VERSION = 128;

function readInfo(text: string, forms: readonly string[]): Info {
  let info: unknown;
  try {
    info = isReadable(text) ? parseExact(text) : undefined;
  } catch {
    throw notNats();
  }
  if (!isObject(info)) throw notNats();
  const { version: named, auth_required, max_payload, tls_required, tls_available, tls_verify, headers, nonce } = info;
  return {
    greeting: {
      // A server's own words like any other: a greeting that follows the sign-in may repeat it.
      version: typeof named === "string" ? shownText(named, forms).slice(0, MAX_VERSION) : "",
      asksSignIn: auth_required === true,
      asksCertificate: tls_verify === true,
      maxPayload:
        typeof max_payload === "number" && Number.isSafeInteger(max_payload) && max_payload > 0
          ? max_payload
          : DEFAULT_MAX_PAYLOAD,
    },
    tls: tls_required === true ? "required" : tls_available === true ? "available" : "none",
    headers: headers === true,
    nonce: typeof nonce === "string" && nonce !== "" ? nonce : undefined,
  };
}

/** `text` as it was before the server quoted it. */
const unquoted = (text: string): string =>
  text.replace(QUOTED, (_, x?: string, u?: string, long?: string, as?: string) => {
    return as ?? String.fromCodePoint(Math.min(Number.parseInt(x ?? u ?? long ?? "0", 16), 0x10_ffff));
  });

function codeOf(error: Error | undefined): string | undefined {
  const { code } = (error ?? {}) as { code?: unknown };
  return typeof code === "string" ? code : undefined;
}

class NatsConnection implements Connection {
  readonly #options: ConnectionOptions;
  readonly #inbox: string;
  readonly #parser: Parser;
  readonly #waiting = new Map<string, Waiting>();
  /** What waits for each PONG that is out, in order. */
  readonly #pongs: ((error?: Error) => void)[] = [];
  readonly #settleOpen: (error?: Error) => void;
  #socket: Socket;
  #stage: Stage;
  #greeting: Greeting = {
    version: "",
    asksSignIn: false,
    asksCertificate: false,
    maxPayload: DEFAULT_MAX_PAYLOAD,
  };
  #error: Error | undefined;
  /** Every form of what signs in, the signature of this connection included. */
  #secretForms: readonly string[];
  #reached = false;
  #next = 0;
  readonly #proofMs: number;
  /** Runs while the server has to show that it still answers. */
  #proof: ReturnType<typeof setTimeout> | undefined;

  constructor(options: ConnectionOptions, lookup: EgressLookup, settleOpen: (error?: Error) => void, proofMs: number) {
    this.#options = options;
    this.#proofMs = proofMs;
    this.#secretForms = options.secretForms;
    this.#settleOpen = settleOpen;
    this.#inbox = `${options.inboxPrefix}.${randomBytes(11).toString("hex")}`;
    this.#parser = new Parser((subject, headerSize, size) => this.#keep(subject, headerSize, size));
    const { host, port, tls, tlsFirst } = options;
    const target = { host, port, noDelay: true, lookup };
    this.#stage = "greeting";
    this.#socket = tls !== null && tlsFirst ? tlsConnect({ ...target, ...tlsConnectOptions(tls) }) : netConnect(target);
    this.#socket.once("connect", () => {
      this.#reached = true;
    });
    this.#listen(this.#socket);
  }

  get greeting(): Greeting {
    return this.#greeting;
  }

  get open(): boolean {
    return this.#stage === "open";
  }

  close(): void {
    this.end(connectionError("The connection was closed."));
  }

  /** Ends the connection; the first error is the one that stands. */
  end(error: Error): void {
    if (this.#stage === "ended") return;
    this.#stage = "ended";
    this.#error = error;
    clearTimeout(this.#proof);
    this.#socket.destroy();
    this.#settleOpen(error);
    for (const { settle } of [...this.#waiting.values()]) settle(error);
    for (const settle of this.#pongs.splice(0)) settle(error);
  }

  /** Ends the connection where the server has not greeted yet. */
  greetingOverdue(): void {
    if (this.#stage === "greeting") this.#lost();
  }

  request(subject: string, payload: string, receiver: Receiver, wait: Wait): Promise<void> {
    const number = String(this.#next++);
    const ask = (): void => {
      this.#pongs.push(() => undefined);
      this.#socket.write("PING\r\n");
    };
    return this.#wait(wait, ask, (settle) => {
      this.#waiting.set(number, { subject, receiver, settle });
      const bytes = Buffer.byteLength(payload, "utf8");
      this.#socket.write(`PUB ${subject} ${this.#inbox}.${number} ${bytes}\r\n${payload}\r\n`);
      return () => this.#waiting.delete(number);
    });
  }

  ping(wait: Wait): Promise<void> {
    const asked = (): void => undefined;
    return this.#wait(wait, asked, (settle) => {
      this.#pongs.push(settle);
      this.#socket.write("PING\r\n");
      // The place stays when the wait is over, since the server still answers it.
      return () => undefined;
    });
  }

  /**
   * Ends the connection where the server does not answer a PING either, which `ask` sends. A path that went silent is
   * not told by the socket for many minutes, and every call until then would wait its whole time.
   */
  #prove(ask: () => void): void {
    if (this.#stage !== "open" || this.#proof !== undefined) return;
    this.#proof = setTimeout(() => this.end(connectionError(SILENT)), this.#proofMs);
    ask();
  }

  /** Waits for what `start` began, until it settles, the time is over or the signal fires. */
  #wait(
    { signal, timeoutMs }: Wait,
    ask: () => void,
    start: (settle: (error?: Error) => void) => () => void,
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      if (signal.aborted) throw stopped(signal);
      if (this.#error !== undefined) throw this.#error;
      let release = (): unknown => undefined;
      const settle = (error?: Error): void => {
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        release();
        if (error === undefined) resolve();
        else reject(error);
      };
      const onAbort = (): void => settle(stopped(signal));
      const timer = setTimeout(() => {
        settle(noAnswerIn(timeoutMs));
        this.#prove(ask);
      }, timeoutMs);
      signal.addEventListener("abort", onAbort, { once: true });
      release = start(settle);
    });
  }

  #listen(socket: Socket): void {
    socket.on("data", (chunk: Buffer) => {
      if (socket === this.#socket) this.#receive(chunk);
    });
    // Both stay for the life of the socket, so that a late error is never unhandled.
    socket.on("error", (error: Error) => {
      if (socket === this.#socket) this.#lost(error);
    });
    socket.on("close", () => {
      if (socket === this.#socket) this.#lost();
    });
  }

  #receive(chunk: Buffer): void {
    clearTimeout(this.#proof);
    this.#proof = undefined;
    try {
      const frames = this.#parser.feed(chunk);
      if (this.#stage === "greeting") {
        this.#greet([...frames]);
        return;
      }
      for (const frame of frames) {
        this.#take(frame);
        if (this.#stage === "ended") return;
      }
    } catch (error) {
      this.end(error as Error);
    }
  }

  #greet(frames: readonly Frame[]): void {
    const [first, ...others] = frames;
    if (first === undefined) return;
    if (first.kind === "error") throw this.#refusal(first.text);
    if (first.kind !== "info") throw notNats();
    const { tls, tlsFirst } = this.#options;
    const info = readInfo(first.text, this.#secretForms);
    this.#greeting = info.greeting;
    if (!info.headers) throw connectionError(NO_HEADERS);
    if (tls === null && info.tls === "required") throw connectionError(NEEDS_TLS);
    if (tls === null || tlsFirst) {
      this.#signIn(info.nonce);
      for (const frame of others) this.#take(frame);
      return;
    }
    if (info.tls === "none") throw connectionError(NO_TLS);
    // What came with the greeting came in the clear, so it cannot pass for an answer that TLS protects.
    if (others.length > 0 || !this.#parser.idle) throw connectionError(BYTES_BEFORE_TLS);
    this.#protect(tls, info.nonce);
  }

  /** Goes on in TLS on the socket the greeting came over, in the event that brought it. */
  #protect(tls: TlsMaterial, nonce: string | undefined): void {
    const plain = this.#socket;
    this.#stage = "handshake";
    plain.removeAllListeners("data");
    this.#socket = tlsConnect({ socket: plain, ...tlsConnectOptions(tls) });
    this.#listen(this.#socket);
    this.#socket.once("secureConnect", () => {
      if (this.#stage !== "handshake") return;
      try {
        this.#signIn(nonce);
      } catch (error) {
        this.end(error as Error);
      }
    });
  }

  #signIn(nonce: string | undefined): void {
    const { signIn, tls } = this.#options;
    const line = {
      verbose: false,
      pedantic: false,
      tls_required: tls !== null,
      name: "LibreDB Studio",
      lang: "libredb",
      protocol: 1,
      headers: true,
      no_responders: true,
      echo: false,
      ...(signIn === undefined ? {} : this.#signed(signIn, nonce)),
    };
    this.#stage = "signing-in";
    this.#socket.write(`CONNECT ${JSON.stringify(line)}\r\nPING\r\n`);
  }

  #signed(signIn: NonNullable<ConnectionOptions["signIn"]>, nonce: string | undefined): Record<string, string> {
    if ("token" in signIn) return { auth_token: signIn.token };
    if ("password" in signIn) return { user: signIn.user, pass: signIn.password };
    // A server that asks for no sign-in sends no nonce, and takes the connection as it is.
    if (nonce === undefined) {
      if (this.#greeting.asksSignIn) throw configError(NO_NONCE);
      return {};
    }
    const { publicKey, signature } = signNonce(signIn.seed, nonce);
    this.#secretForms = [...this.#secretForms, ...secretForms([signature])];
    return { ...(signIn.jwt === undefined ? { nkey: publicKey } : { jwt: signIn.jwt }), sig: signature };
  }

  #take(frame: Frame): void {
    switch (frame.kind) {
      case "ping":
        this.#socket.write("PONG\r\n");
        return;
      case "pong":
        this.#ponged();
        return;
      case "info":
        // A greeting behind the sign-in may ask for one where the first did not, as with a user for everyone who gives none.
        this.#greeting = {
          ...readInfo(frame.text, this.#secretForms).greeting,
          asksSignIn: this.#greeting.asksSignIn,
        };
        return;
      case "error":
        this.#refused(frame.text);
        return;
      case "message": {
        const waiting = this.#waitingFor(frame.subject);
        if (waiting?.receiver.take(frame) === true) waiting.settle();
      }
    }
  }

  #ponged(): void {
    if (this.#stage === "signing-in") {
      this.#stage = "subscribing";
      this.#socket.write(`SUB ${this.#inbox}.* 1\r\nPING\r\n`);
    } else if (this.#stage === "subscribing") {
      this.#stage = "open";
      this.#settleOpen();
    } else this.#pongs.shift()?.();
  }

  #waitingFor(subject: string): Waiting | undefined {
    return subject.startsWith(`${this.#inbox}.`) ? this.#waiting.get(subject.slice(this.#inbox.length + 1)) : undefined;
  }

  #keep(subject: string, headerSize: number, size: number): Keep {
    return this.#waitingFor(subject)?.receiver.keep(headerSize, size) ?? NOTHING;
  }

  #refused(text: string): void {
    const quoted = PUBLISH_REFUSED.exec(text)?.[1];
    if (quoted === undefined) {
      this.end(this.#refusal(text));
      return;
    }
    const subject = unquoted(quoted);
    const error = new NatsError("permission", "This user may not publish to a subject of the request.");
    for (const waiting of [...this.#waiting.values()]) if (waiting.subject === subject) waiting.settle(error);
  }

  /** The server's reason to end the connection. */
  #refusal(text: string): NatsError {
    if (SIGN_IN_REFUSED.test(text)) return new NatsError("authentication", REFUSED);
    if (SIGN_IN_OVER.test(text)) return new NatsError("authentication", SIGN_IN_ENDED);
    if (SUBSCRIBE_REFUSED.test(text)) {
      return new NatsError(
        "permission",
        `This user may not subscribe to ${this.#options.inboxPrefix}.>. Fill in Inbox prefix.`,
      );
    }
    return connectionError(`The server ended the connection: ${shownText(text, this.#secretForms)}`);
  }

  /** The socket failed, or the server closed it. */
  #lost(error?: Error): void {
    if (this.#stage === "ended") return;
    if (isEgressRefusal(error)) return this.end(error);
    const code = codeOf(error);
    const { display, tls } = this.#options;
    const failure = tls === null || code === undefined ? undefined : tlsFailure(this.#options, code);
    if (failure !== undefined) return this.end(failure);
    this.end(connectionError(this.#lostAt(code, display)));
  }

  #lostAt(code: string | undefined, display: string): string {
    if (code === "ECONNREFUSED") return `Nothing listens on ${display}: check Host and Port.`;
    if (!this.#reached) return `${display} could not be reached: check Host, Port and the network between.`;
    if (this.#stage === "greeting") return NO_GREETING;
    return this.#stage === "handshake" ? `The TLS handshake with ${display} failed: the server closed it.` : CLOSED;
  }
}

/** How long the greeting may take, and how long a whole open. */
const GREETING_MS = 5_000;
const OPEN_MS = 10_000;

export interface OpenTimes {
  readonly greetingMs?: number;
  readonly openMs?: number;
}

/** Refuses a client certificate TLS cannot use, before the server is dialled and not in OpenSSL's words. */
function refuseUnusable(tls: TlsMaterial | null): void {
  if (tls?.cert === undefined) return;
  try {
    createSecureContext({ cert: tls.cert, key: tls.key });
  } catch {
    throw configError(CLIENT_UNUSABLE);
  }
}

/** A connection that is signed in and takes its answers. `signal` ends the dial. */
export function openConnection(
  options: ConnectionOptions,
  lookup: EgressLookup,
  signal: AbortSignal,
  { greetingMs = GREETING_MS, openMs = OPEN_MS }: OpenTimes = {},
): Promise<Connection> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) throw stopped(signal);
    refuseUnusable(options.tls);
    const settle = (error?: Error): void => {
      clearTimeout(greetingTimer);
      clearTimeout(openTimer);
      signal.removeEventListener("abort", onAbort);
      if (error === undefined) resolve(connection);
      else reject(error);
    };
    const connection = new NatsConnection(options, lookup, settle, greetingMs);
    const onAbort = (): void => connection.end(stopped(signal));
    const greetingTimer = setTimeout(() => connection.greetingOverdue(), greetingMs);
    const openTimer = setTimeout(() => connection.end(noAnswerIn(openMs)), openMs);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}
