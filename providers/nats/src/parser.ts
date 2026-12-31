/**
 * The bytes a NATS server sends as the frames they are: a greeting, a question whether this side is there and its
 * answer, an error, and a message.
 *
 * Every length the server states is held to its bound before memory is taken for it, and memory is taken for what came
 * and not for what was announced. How much of a message is kept is asked at its first line; the rest is counted as it
 * comes and dropped. The parser throws, and its one caller ends the connection.
 */
import { notNats } from "./errors";

/** The longest line, a greeting included. */
const MAX_LINE = 65_536;
/** The longest header block: JetStream stores at most 64 KiB of headers, and the server adds a few names of its own. */
const MAX_HEADER = 262_144;
/** The longest message: a server takes at most 64 MiB, and a stored one arrives in base64 inside JSON. */
const MAX_MESSAGE = 134_217_728;
/** What is kept of the end of a body whose head alone was kept. */
const TAIL = 256;

/** What of a message its receiver wants: its header block or not, and how many bytes of the body. */
export interface Keep {
  readonly header: boolean;
  readonly body: number;
}

export interface Message {
  readonly kind: "message";
  readonly subject: string;
  /** The header block; empty where the message has none, or where it was not wanted. */
  readonly header: Buffer;
  /** The body, or its first bytes where it is longer than what was wanted. */
  readonly body: Buffer;
  /** The last bytes of a body that is longer than what was wanted; empty otherwise. */
  readonly tail: Buffer;
  /** The bytes of the whole body. */
  readonly size: number;
}

export type Frame =
  | { readonly kind: "info"; readonly text: string }
  | { readonly kind: "error"; readonly text: string }
  | { readonly kind: "ping" }
  | { readonly kind: "pong" }
  | { readonly kind: "ok" }
  | Message;

/** The first `most` bytes of what is added, in memory that grows with what came. */
class Kept {
  #bytes = Buffer.alloc(0);
  #length = 0;

  constructor(readonly most: number) {}

  /** Adds what fits, and answers how many bytes did. */
  add(chunk: Buffer): number {
    const taken = Math.min(chunk.length, this.most - this.#length);
    if (taken <= 0) return 0;
    const needed = this.#length + taken;
    if (needed > this.#bytes.length) {
      const grown = Buffer.allocUnsafeSlow(Math.min(this.most, Math.max(needed, this.#bytes.length * 2)));
      this.#bytes.copy(grown, 0, 0, this.#length);
      this.#bytes = grown;
    }
    chunk.copy(this.#bytes, this.#length, 0, taken);
    this.#length = needed;
    return taken;
  }

  get length(): number {
    return this.#length;
  }

  value(): Buffer {
    return this.#bytes.subarray(0, this.#length);
  }
}

interface Incoming {
  readonly subject: string;
  readonly headerSize: number;
  readonly size: number;
  readonly header: Kept;
  readonly body: Kept;
  tail: Buffer;
  /** How many bytes of header and body came. */
  came: number;
  /** How many of the two bytes that end it came. */
  ended: number;
}

const LENGTH = /^\d{1,10}$/;
const LINE_FEED = 10;
const RETURN = 13;

const lengthOf = (digits: string | undefined): number =>
  digits !== undefined && LENGTH.test(digits) ? Number(digits) : Number.NaN;

export class Parser {
  readonly #keep: (subject: string, headerSize: number, size: number) => Keep;
  #line = new Kept(MAX_LINE);
  #incoming: Incoming | undefined;

  /** `keep` is asked once for each message, with the bytes of its headers and of its body. */
  constructor(keep: (subject: string, headerSize: number, size: number) => Keep) {
    this.#keep = keep;
  }

  /** Whether no frame is begun. */
  get idle(): boolean {
    return this.#incoming === undefined && this.#line.length === 0;
  }

  /** The frames that `chunk` ends. */
  *feed(chunk: Buffer): Generator<Frame> {
    let at = 0;
    while (at < chunk.length) {
      if (this.#incoming !== undefined) {
        at = this.#take(this.#incoming, chunk, at);
        const whole = this.#whole(this.#incoming);
        if (whole !== undefined) yield whole;
        continue;
      }
      const end = chunk.indexOf(LINE_FEED, at);
      const stop = end === -1 ? chunk.length : end + 1;
      if (this.#line.add(chunk.subarray(at, stop)) < stop - at) {
        throw notNats("The server sent a line that is too long.");
      }
      at = stop;
      if (end === -1) return;
      const line = this.#line.value();
      this.#line = new Kept(MAX_LINE);
      if (line.at(-2) !== RETURN) throw notNats();
      const frame = this.#control(line.toString("utf8", 0, line.length - 2));
      if (frame !== undefined) yield frame;
    }
  }

  #control(line: string): Frame | undefined {
    const space = line.indexOf(" ");
    const word = space === -1 ? line : line.slice(0, space);
    const rest = space === -1 ? "" : line.slice(space + 1).trim();
    switch (word) {
      case "INFO":
        return { kind: "info", text: rest };
      case "-ERR":
        return { kind: "error", text: rest };
      case "PING":
        return { kind: "ping" };
      case "PONG":
        return { kind: "pong" };
      case "+OK":
        return { kind: "ok" };
      case "MSG":
      case "HMSG":
        this.#incoming = this.#begin(rest.split(" "), word === "HMSG");
        return undefined;
      default:
        throw notNats();
    }
  }

  /** A message of `<subject> <subscription> [reply] [header bytes] <all bytes>`. */
  #begin(parts: readonly string[], hasHeader: boolean): Incoming {
    const lengths = hasHeader ? 2 : 1;
    const total = lengthOf(parts.at(-1));
    const headerSize = hasHeader ? lengthOf(parts.at(-2)) : 0;
    const subject = parts[0] ?? "";
    const named = parts.length - lengths;
    if ((named !== 2 && named !== 3) || parts.includes("") || !(headerSize <= total)) throw notNats();
    if (headerSize > MAX_HEADER) throw notNats("The server sent headers that are too large.");
    if (total > MAX_MESSAGE) throw notNats("The server sent a message that is too large.");
    const size = total - headerSize;
    const keep = this.#keep(subject, headerSize, size);
    return {
      subject,
      headerSize,
      size,
      header: new Kept(keep.header ? headerSize : 0),
      body: new Kept(Math.min(size, keep.body)),
      tail: Buffer.alloc(0),
      came: 0,
      ended: 0,
    };
  }

  /** Takes what of `chunk` from `at` on belongs to the message, and answers where the rest starts. */
  #take(incoming: Incoming, chunk: Buffer, at: number): number {
    const { headerSize, size } = incoming;
    if (incoming.came < headerSize) {
      const part = chunk.subarray(at, at + headerSize - incoming.came);
      incoming.header.add(part);
      incoming.came += part.length;
      return at + part.length;
    }
    if (incoming.came < headerSize + size) {
      const part = chunk.subarray(at, at + headerSize + size - incoming.came);
      const kept = incoming.body.add(part);
      if (kept < part.length && incoming.body.most > 0) {
        incoming.tail = Buffer.concat([incoming.tail, part.subarray(kept).subarray(-TAIL)]).subarray(-TAIL);
      }
      incoming.came += part.length;
      return at + part.length;
    }
    if (chunk[at] !== (incoming.ended === 0 ? RETURN : LINE_FEED)) throw notNats();
    incoming.ended += 1;
    return at + 1;
  }

  #whole(incoming: Incoming): Message | undefined {
    if (incoming.ended < 2) return undefined;
    this.#incoming = undefined;
    const { subject, header, body, tail, size } = incoming;
    return { kind: "message", subject, header: header.value(), body: body.value(), tail, size };
  }
}
