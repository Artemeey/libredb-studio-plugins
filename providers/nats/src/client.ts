/**
 * The only module that sends a request. It takes one of the closed table by its name (subjects.ts), sends it on a
 * connection of the session, and reads what answers it.
 *
 * A session has at most two connections, so that a long answer in the editor does not hold up the tree. Each is dialled
 * when it is first needed and again after it ended, always to the address of the connection and through the same
 * steps. A request that was out as its connection ended is not sent again.
 *
 * An answer is held to its bound at its first line, before a byte of it is kept.
 */
import type { SocketEgress } from "@libredb/provider-sdk/calls";
import { isObject, type JsonObject, memberOf, ONE, parseExact, partsOf, wholeOf } from "./answer";
import { type Connection, type Greeting, openConnection, type OpenTimes, type Wait } from "./connection";
import type { ConnectionOptions } from "./connection-options";
import { egressLookup } from "./egress";
import { connectionError, isPermissionRefusal, NatsError, noAnswerIn, notNats, stopped } from "./errors";
import { type Header, lastOf, readHeader, sentPairs } from "./header";
import type { Keep, Message } from "./parser";
import { apiRefusal, mayNot, noResponders } from "./refusals";
import {
  type AccountRequest,
  type BatchRequest,
  type ConsumersRequest,
  type LastOfRequest,
  type MessageRequest,
  type NatsRequest,
  type StreamRequest,
  type StreamsRequest,
  writeRequest,
} from "./subjects";

/** The most of a stored value that is kept, which is the most a cell shows. */
export const VALUE_BYTES = 262_144;
const MAX_ANSWER_MIB = 32;
const MIB = 1_048_576;
/** What is kept of the JSON around a stored message: its headers and as much of its value as a cell shows, in base64. */
const MESSAGE_KEPT = MIB;
/** The most of one batch that is kept. The server ends a batch at about 1 MiB. */
const BATCH_KEPT = 8 * MIB;
/** The most bytes the answers of one call may have. */
const CALL_MIB = 256;
/** The most the JSON answers of one call may have together, since a list is held until its last page came. */
const CALL_JSON_MIB = 64;
const CALL_PARTS = 2_000_000;

const TOO_LARGE = `The answer is larger than ${MAX_ANSWER_MIB} MiB, the most one request may take.`;
const TOO_MANY = "The answer holds more values than one request may take.";
const LIST_TOO_LARGE = `The answers to this call are larger than ${CALL_JSON_MIB} MiB together, or hold too many values. Studio cannot list this much.`;
const CALL_TOO_LARGE = `The answers to this call are larger than ${CALL_MIB} MiB together. Lower the limit, or narrow what is read.`;
const MAY_BE_TOO_LARGE = " A message above 32 MiB may be too large to read this way.";

/** A message as a stream holds it. */
export interface StoredMessage {
  readonly sequence: bigint;
  readonly subject: string;
  /** When it was stored, as the server writes it. */
  readonly time: string;
  /** The headers its sender wrote. */
  readonly headers: Header["pairs"];
  /** Its value, or the first `VALUE_BYTES` of it. */
  readonly value: Buffer;
  /** The bytes of the whole value. */
  readonly size: number;
}

export interface Batch {
  readonly messages: readonly StoredMessage[];
  /** How many matches are left behind the last message. */
  readonly left: bigint;
  /** Whether a copy of the stream answered and not the stream itself. */
  readonly fromCopy: boolean;
}

/** The requests of one call. */
export interface Reader {
  /** The greeting of the connection the requests go over. */
  greeting(): Promise<Greeting>;
  ping(): Promise<void>;
  /** An answer that is one JSON object. */
  json(request: AccountRequest | StreamsRequest | StreamRequest | ConsumersRequest): Promise<JsonObject>;
  /** One message, or undefined where none is left. */
  message(request: MessageRequest): Promise<StoredMessage | undefined>;
  /** The last message of a subject, or undefined where it has none. */
  lastOf(request: LastOfRequest): Promise<StoredMessage | undefined>;
  batch(request: BatchRequest): Promise<Batch>;
}

export type ConnectionUse = "editor" | "browse";

export interface Client {
  /** The requests of one call, which end with `signal` and each within what `timeoutMs` answers as it is sent. */
  reader(use: ConnectionUse, signal: AbortSignal, timeoutMs: () => number): Reader;
  close(): void;
}

/** `promise`, or the end of the wait where that comes first. */
function within<T>(promise: Promise<T>, { signal, timeoutMs }: Wait): Promise<T> {
  return new Promise((resolve, reject) => {
    const onAbort = (): void => done(() => reject(stopped(signal)));
    const timer = setTimeout(() => done(() => reject(noAnswerIn(timeoutMs))), timeoutMs);
    const done = (settle: () => void): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      settle();
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => done(() => resolve(value)),
      (error: unknown) => done(() => reject(error)),
    );
  });
}

/** One of the session's connections, dialled when it is needed. */
class Line {
  #connection: Connection | undefined;
  #dialling: Promise<Connection> | undefined;

  constructor(readonly dial: () => Promise<Connection>) {}

  /** The connection, which every caller that comes while it is dialled waits for in its own time. */
  connected(wait: Wait): Promise<Connection> {
    if (this.#connection?.open === true) return Promise.resolve(this.#connection);
    // A call that is over dials nothing, since nobody would wait for how that ends.
    if (wait.signal.aborted) return Promise.reject(stopped(wait.signal));
    this.#dialling ??= this.dial().then(
      (connection) => {
        this.#dialling = undefined;
        this.#connection = connection;
        return connection;
      },
      (error: unknown) => {
        this.#dialling = undefined;
        throw error;
      },
    );
    return within(this.#dialling, wait);
  }

  close(): void {
    this.#connection?.close();
  }
}

/** Whether an answer is a message: a stored one may carry a status its sender wrote, and always has its sequence. */
const isMessage = (header: Header): boolean => lastOf(header, "Nats-Sequence") !== undefined;
const COUNT = /^\d{1,20}$/;

/** A count or a sequence of a header, which a server of NATS always writes. */
function numberIn(header: Header, name: string): bigint {
  const digits = lastOf(header, name);
  if (digits === undefined || !COUNT.test(digits)) throw notNats();
  return BigInt(digits);
}

/** A message a direct read answered: its place in the stream stands in its headers. */
function directMessage(header: Header, message: Message): StoredMessage {
  const [subject, time] = [lastOf(header, "Nats-Subject"), lastOf(header, "Nats-Time-Stamp")];
  if (subject === undefined || time === undefined) throw notNats();
  return {
    sequence: numberIn(header, "Nats-Sequence"),
    subject,
    time,
    headers: sentPairs(header),
    value: message.body,
    size: message.size,
  };
}

/** The JSON of an answer, whose number of values `count` is told before they are made. */
function parsed(text: string, count: (parts: number) => void = () => undefined): JsonObject {
  const parts = partsOf(text);
  if (parts === undefined) throw new NatsError("byte-budget-refusal", TOO_MANY);
  count(parts);
  let value: unknown;
  try {
    value = parseExact(text);
  } catch {
    throw notNats();
  }
  if (!isObject(value)) throw notNats();
  return value;
}

const DATA = Buffer.from('"data":"');
const QUOTE = 0x22;
const EQUALS = 0x3d;

/** The bytes a base64 text of `length` characters stands for, which ends in `end`. */
function decodedSize(length: number, end: Buffer): number {
  const padding = end.at(-1) !== EQUALS ? 0 : end.at(-2) === EQUALS ? 2 : 1;
  return Math.floor((length * 3) / 4) - padding;
}

/** The answer around a stored message, its value taken out and only as much of it decoded as is kept. */
function withoutValue({ body: head, tail, size }: Message): { text: string; value: Buffer; size: number } {
  // Where what was kept holds every byte, the end of the value may stand on either side of the cut.
  const cut = head.length + tail.length < size;
  const body = cut || tail.length === 0 ? head : Buffer.concat([head, tail]);
  const at = body.indexOf(DATA);
  if (at === -1) {
    // An empty value is left out of the answer, and so is every value of an answer that is a refusal.
    if (cut) throw notNats();
    return { text: body.toString("utf8"), value: Buffer.alloc(0), size: 0 };
  }
  const start = at + DATA.length;
  const rest = cut ? tail : body;
  const end = rest.indexOf(QUOTE, cut ? 0 : start);
  if (end === -1) throw notNats();
  const length = cut ? size - start - (tail.length - end) : end - start;
  const shown = body.subarray(start, start + Math.min(length, Math.ceil(VALUE_BYTES / 3) * 4));
  const last = rest.subarray(Math.max(cut ? 0 : start, end - 2), end);
  return {
    text: body.toString("utf8", 0, start) + rest.toString("utf8", end),
    value: Buffer.from(shown.toString("latin1"), "base64").subarray(0, VALUE_BYTES),
    size: decodedSize(length, last),
  };
}

/** A message the API answered, its headers and its value in base64. */
function apiMessage(answer: JsonObject, value: Buffer, size: number): StoredMessage {
  const message = memberOf(answer, "message");
  const sequence = wholeOf(memberOf(message, "seq"));
  const [subject, time, block] = ["subject", "time", "hdrs"].map((name) => memberOf(message, name));
  if (sequence === undefined || typeof subject !== "string" || typeof time !== "string") throw notNats();
  const headers = typeof block === "string" ? (readHeader(Buffer.from(block, "base64"))?.pairs ?? []) : [];
  return { sequence, subject, time, headers, value, size };
}

export function createClient(
  options: ConnectionOptions,
  egress: SocketEgress | undefined,
  times: OpenTimes = {},
): Client {
  const closing = new AbortController();
  const dial = async (): Promise<Connection> =>
    openConnection(options, egressLookup(egress, options.host), closing.signal, times);
  const lines: Readonly<Record<ConnectionUse, Line>> = { editor: new Line(dial), browse: new Line(dial) };
  const { apiPrefix, secretForms } = options;

  function reader(use: ConnectionUse, signal: AbortSignal, timeoutMs: () => number): Reader {
    let received = 0;
    let listed = 0;
    let parts = 0;
    const wait = (): Wait => ({ signal, timeoutMs: Math.max(0, timeoutMs()) });

    /** Counts what comes, kept or not, before any of it is kept. */
    function counted(bytes: number): void {
      received += bytes;
      if (received > CALL_MIB * MIB) throw new NatsError("byte-budget-refusal", CALL_TOO_LARGE);
    }

    async function send(
      request: NatsRequest,
      keep: (headerSize: number, size: number) => Keep,
      take: (message: Message, header: Header) => boolean,
    ): Promise<void> {
      const { subject, payload } = writeRequest(apiPrefix, request);
      const connection = await lines[use].connected(wait());
      /** A failure of this request alone, told once the message that brought it is over, so the connection stays. */
      let failure: unknown;
      const attempt = <T>(work: () => T, otherwise: T): T => {
        if (failure !== undefined) return otherwise;
        try {
          return work();
        } catch (error) {
          failure = error;
          return otherwise;
        }
      };
      const receiver = {
        keep: (headerSize: number, size: number): Keep =>
          attempt(
            () => {
              counted(headerSize + size);
              return keep(headerSize, size);
            },
            { header: false, body: 0 },
          ),
        take: (message: Message): boolean =>
          attempt(() => {
            const header = readHeader(message.header);
            if (header === undefined) throw notNats();
            if (header.status === 503 && message.size === 0) throw noResponders(apiPrefix);
            return take(message, header);
          }, true),
      };
      try {
        await connection.request(subject, payload, receiver, wait());
      } catch (error) {
        throw isPermissionRefusal(error) ? mayNot(request) : error;
      }
      if (failure !== undefined) throw failure;
    }

    async function one(request: NatsRequest, most: number): Promise<{ message: Message; header: Header }> {
      let answer: { message: Message; header: Header } | undefined;
      await send(
        request,
        (_, size) => ({ header: true, body: Math.min(size, most) }),
        (message, header) => {
          answer = { message, header };
          return true;
        },
      );
      if (answer === undefined) throw notNats();
      return answer;
    }

    return {
      greeting: async () => (await lines[use].connected(wait())).greeting,
      ping: async () => (await lines[use].connected(wait())).ping(wait()),
      async json(request) {
        let text = "";
        await send(
          request,
          (_, size) => {
            if (size > MAX_ANSWER_MIB * MIB) throw new NatsError("byte-budget-refusal", TOO_LARGE);
            listed += size;
            if (listed > CALL_JSON_MIB * MIB) throw new NatsError("byte-budget-refusal", LIST_TOO_LARGE);
            return { header: true, body: size };
          },
          (message) => {
            text = message.body.toString("utf8");
            return true;
          },
        );
        const answer = parsed(text, (own) => {
          parts += own;
          if (parts > CALL_PARTS) throw new NatsError("byte-budget-refusal", LIST_TOO_LARGE);
        });
        const error = memberOf(answer, "error");
        if (error === undefined) return answer;
        throw apiRefusal(error, request, secretForms) ?? notNats();
      },
      async message(request) {
        const { message } = await one(request, MESSAGE_KEPT).catch((error: unknown) => {
          throw closedInAnswer(error);
        });
        const { text, value, size } = withoutValue(message);
        const answer = parsed(text);
        const error = memberOf(answer, "error");
        if (error === undefined) return apiMessage(answer, value, size);
        const refusal = apiRefusal(error, request, secretForms);
        if (refusal !== undefined) throw refusal;
        return undefined;
      },
      async lastOf(request) {
        const { message, header } = await one(request, VALUE_BYTES);
        if (isMessage(header)) return directMessage(header, message);
        if (header.status !== 404) throw refusedDirect(header);
        return undefined;
      },
      async batch(request) {
        const messages: StoredMessage[] = [];
        let left: bigint | undefined;
        let kept = 0;
        let source: string | undefined;
        await send(
          request,
          (headerSize, size) => {
            const body = Math.min(size, VALUE_BYTES);
            kept += headerSize + body;
            if (kept > BATCH_KEPT || messages.length > request.batch) throw notNats();
            return { header: true, body };
          },
          (message, header) => {
            if (isMessage(header)) {
              const next = directMessage(header, message);
              const after = messages.at(-1)?.sequence ?? request.seq - ONE;
              // Only a rising sequence says where to go on from, and that a message is not told twice.
              if (next.sequence <= after || messages.length === request.batch) throw notNats();
              messages.push(next);
              source = lastOf(header, "Nats-Stream");
              return false;
            }
            if (header.status === 404) left = BigInt(0);
            else if (header.status === 204) left = numberIn(header, "Nats-Num-Pending");
            else throw refusedDirect(header);
            return true;
          },
        );
        if (left === undefined) throw notNats();
        return { messages, left, fromCopy: source !== undefined && source !== request.stream };
      },
    };
  }

  function refusedDirect({ status, text }: Header): NatsError {
    if (status === 0) return notNats();
    return apiRefusal({ description: `${status} ${text}`.trim() }, { name: "account" }, secretForms) ?? notNats();
  }

  /** The end of a connection while a message was out may be the size of that message. */
  function closedInAnswer(error: unknown): unknown {
    if (
      !(error instanceof NatsError) ||
      error.kind !== "connection" ||
      !error.message.endsWith("closed the connection.")
    ) {
      return error;
    }
    return connectionError(error.message + MAY_BE_TOO_LARGE);
  }

  return {
    reader,
    close() {
      closing.abort();
      for (const line of Object.values(lines)) line.close();
    },
  };
}
