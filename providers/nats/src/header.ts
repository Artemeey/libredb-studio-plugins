/**
 * The header block of a message: a line that may carry a status, then a name and a value on each line. A name may
 * stand several times, and what the server adds to a stored message stands after what its sender wrote.
 */

export interface Header {
  /** The status of an answer that is no message, such as 404, or 0. */
  readonly status: number;
  /** The words behind the status. */
  readonly text: string;
  readonly pairs: readonly (readonly [name: string, value: string])[];
}

const NONE: Header = { status: 0, text: "", pairs: [] };
const FIRST = "NATS/1.0";
const STATUS = /^\d{3}/;

/** What the server adds to a message it answers a direct read with. */
const ADDED: readonly string[] = [
  "Nats-Stream",
  "Nats-Subject",
  "Nats-Sequence",
  "Nats-Time-Stamp",
  "Nats-Num-Pending",
  "Nats-Last-Sequence",
];

const isBlank = (text: string, at: number): boolean => text[at] === " " || text[at] === "\t";

/** `text` without the blanks around it, which are no part of a value. */
function unpadded(text: string): string {
  let [start, end] = [0, text.length];
  while (start < end && isBlank(text, start)) start += 1;
  while (end > start && isBlank(text, end - 1)) end -= 1;
  return text.slice(start, end);
}

/**
 * The block's status and pairs, or undefined where it is none of NATS. A line that is no pair is left out, since a
 * sender writes the block and the server stores it as it came.
 */
export function readHeader(block: Buffer): Header | undefined {
  if (block.length === 0) return NONE;
  const [first = "", ...lines] = block.toString("utf8").split("\r\n");
  if (!first.startsWith(FIRST)) return undefined;
  const rest = first.slice(FIRST.length).trim();
  const status = STATUS.exec(rest)?.[0];
  const pairs = lines.flatMap((line): (readonly [string, string])[] => {
    const colon = line.indexOf(":");
    return colon < 1 ? [] : [[line.slice(0, colon), unpadded(line.slice(colon + 1))]];
  });
  return { status: Number(status ?? 0), text: status === undefined ? "" : rest.slice(status.length).trim(), pairs };
}

/** The last value of `name`, which is the server's own where its sender wrote one too. */
export function lastOf(header: Header, name: string): string | undefined {
  return header.pairs.findLast(([each]) => each === name)?.[1];
}

/** The pairs the sender of a message read directly wrote: each name the server adds is left out once, from the end. */
export function sentPairs(header: Header): Header["pairs"] {
  const added = new Set(ADDED);
  return header.pairs
    .toReversed()
    .filter(([name]) => !added.delete(name))
    .toReversed();
}
