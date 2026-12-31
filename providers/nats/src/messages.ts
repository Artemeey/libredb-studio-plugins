/**
 * Reading the messages of a stream, by either of two requests: a batch of direct reads where the stream allows them,
 * and one message for each request everywhere else. A read goes on from the last sequence plus one, so whatever is
 * stored or deleted meanwhile, no message that stays is missed and none is told twice.
 *
 * It ends at the last sequence the stream had as it began. A read of the last messages counts them instead, since a
 * stream that is written to has other last messages by the time they are found.
 */
import { MAX_SEQUENCE, ONE } from "./answer";
import type { Reader, StoredMessage } from "./client";
import { NatsError } from "./errors";
import type { Part, Reading, Row } from "./pages";
import type { Start } from "./request";
import type { StreamState } from "./streams";
import { readsBatches } from "./versions";

/** The rows one batch asks for at most. */
const BATCH = 500;
/** The requests for one message each that are out together. */
const AT_ONCE = 16;
/** What the answers that are out together may have, each a message in base64. */
const AT_ONCE_BYTES = 50_331_648;
/** How often a batch is asked for again where a copy of the stream answered it. */
const TRIES = 64;

const NO_TIME = "Reading from a time needs NATS 2.11 or later. Give a sequence. Nothing was read.";
const NO_LAST =
  "The last messages of a subject need direct reads, which this stream does not allow. Give from a sequence or a time.";
const COPIES =
  "The last messages could not be counted, because copies of the stream answered in its place. Give from a sequence or a time.";
const SHORTER = "Deleted messages in this range make the result shorter than the limit.";

/** One message as the row that shows it, and what the row does not show whole. */
export interface MessageRow {
  readonly row: Row;
  readonly cut: boolean;
}

export interface MessageRead {
  readonly state: StreamState;
  /** The subjects read, `>` for all. */
  readonly filter: string;
  readonly rowOf: (message: StoredMessage) => MessageRow;
  /** The last sequence read. */
  readonly end: bigint;
}

function partOf({ rowOf }: MessageRead, messages: readonly StoredMessage[], next: Reading | undefined): Part {
  const rows = messages.map(rowOf);
  const headers = (message: StoredMessage) =>
    message.headers.reduce((sum, [name, value]) => sum + name.length + value.length, 0);
  return {
    rows: rows.map(({ row }) => row),
    next,
    cut: rows.filter(({ cut }) => cut).length,
    weight: messages.reduce((sum, message) => sum + 256 + message.value.length * 2 + headers(message) * 2, 0),
  };
}

/** How many answers of one message each may be out together, `most` or fewer by the largest message the server takes. */
export function mostAtOnce(maxPayload: number, most = AT_ONCE): number {
  return Math.max(1, Math.min(most, Math.floor(AT_ONCE_BYTES / ((maxPayload * 4) / 3))));
}

/**
 * The messages from `sequence` on, one for each request, or only the first few where `then` reads on behind them. The
 * requests ask from one sequence after another, side by side: together they find every message up to the last one they
 * found.
 */
function byMessage(
  read: MessageRead,
  sequence: bigint,
  width = AT_ONCE,
  then?: (sequence: bigint) => Reading,
): Reading {
  return async (reader, count) => {
    if (sequence > read.end) return partOf(read, [], undefined);
    const { maxPayload } = await reader.greeting();
    const asked = Math.min(width, count, mostAtOnce(maxPayload));
    const answers = await Promise.all(
      Array.from({ length: asked }, (_, at) => sequence + BigInt(at))
        .filter((seq) => seq <= read.end)
        .map((seq) => reader.message({ name: "message", stream: read.state.stream, seq, filter: read.filter })),
    );
    const found = new Map<bigint, StoredMessage>();
    for (const message of answers) {
      // Nothing was left for this request, so what a later one found was stored since, perhaps not as the first.
      if (message === undefined) break;
      found.set(message.sequence, message);
    }
    const messages = [...found.values()].sort((one, other) => (one.sequence < other.sequence ? -1 : 1));
    const last = messages.at(-1);
    const kept = messages.filter((message) => message.sequence <= read.end);
    if (last === undefined || last.sequence >= read.end) return partOf(read, kept, undefined);
    const next = last.sequence + ONE;
    return partOf(read, kept, then?.(next) ?? byMessage(read, next, Math.min(AT_ONCE, messages.length * 2)));
  };
}

/**
 * The messages from `sequence` on, in batches. A replica of the stream may answer that is behind, so where a batch
 * says that nothing is left before the end, one message is asked of the stream itself. A copy with limits of its own
 * may have fewer messages than the stream, so its batch is not used: a few messages are read one by one in its place,
 * and the next batch is asked for behind them.
 */
function byBatch(read: MessageRead, sequence: bigint): Reading {
  return async (reader, count) => {
    if (sequence > read.end) return partOf(read, [], undefined);
    const { stream } = read.state;
    const asked = Math.min(count, BATCH);
    const answer = await reader.batch({ name: "batch", stream, seq: sequence, batch: asked, filter: read.filter });
    if (answer.fromCopy) return byMessage(read, sequence, AT_ONCE, (from) => byBatch(read, from))(reader, count);
    const kept = answer.messages.filter((message) => message.sequence <= read.end);
    const last = answer.messages.at(-1);
    if (last !== undefined && last.sequence >= read.end) return partOf(read, kept, undefined);
    const next = last === undefined ? sequence : last.sequence + ONE;
    return partOf(read, kept, answer.left < ONE ? byMessage(read, next, 1) : byBatch(read, next));
  };
}

/** The first match from `sequence` on, and how many there are from it on. */
async function countFrom(reader: Reader, { state: { stream }, filter }: MessageRead, sequence: bigint) {
  for (let tries = 0; tries < TRIES; tries += 1) {
    // oxlint-disable-next-line no-await-in-loop -- asked again only where a copy answered, whose count is its own.
    const { messages, left, fromCopy } = await reader.batch({ name: "batch", stream, seq: sequence, batch: 1, filter });
    if (fromCopy) continue;
    const [message] = messages;
    return message === undefined ? undefined : { sequence: message.sequence, count: left + ONE };
  }
  throw new NatsError("query", COPIES);
}

/**
 * The sequence from which `limit` matches are left, or the first one where there are fewer. Without a gap it is found
 * with the first request, and otherwise by halving.
 */
async function startOfLast(reader: Reader, read: MessageRead, limit: number): Promise<bigint> {
  const { first, last } = read.state;
  const wanted = BigInt(limit);
  let low = first;
  let high = last - wanted + ONE;
  let probe = high;
  while (low < high) {
    // oxlint-disable-next-line no-await-in-loop -- each step halves what the one before it left.
    const found = await countFrom(reader, read, probe);
    if (found?.count === wanted) return found.sequence;
    if (found !== undefined && found.count > wanted) low = found.sequence + ONE;
    else high = probe - ONE;
    probe = (low + high + ONE) / BigInt(2);
  }
  return low;
}

/** `reading`, with a sentence the user has to know of its rows. */
function noted(reading: Reading, notice: string): Reading {
  return async (reader, count) => {
    const part = await reading(reader, count);
    return { ...part, notices: [...(part.notices ?? []), notice] };
  };
}

async function lastMessages(reader: Reader, read: MessageRead, limit: number): Promise<Reading> {
  const { first, last, direct, gaps } = read.state;
  // The rows are counted by the limit, so messages stored after the search are read rather than missed.
  if (direct) return byBatch({ ...read, end: MAX_SEQUENCE }, await startOfLast(reader, read, limit));
  if (read.filter !== ">") throw new NatsError("query", NO_LAST);
  const start = last - BigInt(limit) + ONE;
  const reading = byMessage(read, start < first ? first : start);
  return gaps && start > first ? noted(reading, SHORTER) : reading;
}

/** The reading of `read` from where the request says. */
export async function messagesFrom(
  reader: Reader,
  read: MessageRead,
  from: Start,
  limit: number | undefined,
): Promise<Reading> {
  const { stream, first, direct } = read.state;
  const goingOn = (sequence: bigint): Reading => (direct ? byBatch(read, sequence) : byMessage(read, sequence));
  switch (from.at) {
    case "first":
      return goingOn(first);
    case "sequence":
      return goingOn(from.sequence < first ? first : from.sequence);
    case "time": {
      const { version } = await reader.greeting();
      if (!readsBatches(version)) throw new NatsError("query", NO_TIME);
      const message = await reader.message({ name: "message", stream, time: from.time, filter: read.filter });
      return goingOn(message === undefined ? read.end + ONE : message.sequence);
    }
    case "last":
      return lastMessages(reader, read, limit ?? BATCH);
  }
}
