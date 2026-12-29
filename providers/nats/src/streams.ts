/** What the server says of one stream, as far as a read of its messages needs it. */
import { isObject, type JsonObject, memberOf, ONE, wholeOf } from "./answer";
import type { Reader } from "./client";
import { NatsError, notNats } from "./errors";
import type { ObjectKind } from "./kinds";
import { shownName } from "./subjects";
import { readsBatches } from "./versions";

export interface StreamState {
  readonly stream: string;
  /** The first and the last sequence, the last one 0 where the stream never had a message. */
  readonly first: bigint;
  readonly last: bigint;
  /** Whether messages between the first and the last were deleted. */
  readonly gaps: boolean;
  /** Whether the stream answers direct reads, and the server a batch of them. */
  readonly direct: boolean;
  /** The stream this one is a copy of, or undefined. */
  readonly mirrored: string | undefined;
}

export async function readStream(reader: Reader, stream: string): Promise<StreamState> {
  const answer = await reader.json({ name: "stream", stream });
  const [config, state] = [memberOf(answer, "config"), memberOf(answer, "state")];
  const [messages, first, last] = ["messages", "first_seq", "last_seq"].map((name) => wholeOf(memberOf(state, name)));
  if (messages === undefined || first === undefined || last === undefined) throw notNats();
  const { version } = await reader.greeting();
  const mirrored = memberOf(memberOf(config, "mirror"), "name");
  return {
    stream,
    first: first < ONE ? ONE : first,
    last,
    gaps: last - first + ONE > messages,
    direct: memberOf(config, "allow_direct") === true && readsBatches(version),
    mirrored: typeof mirrored === "string" ? mirrored : undefined,
  };
}

/** `error` in the words of what the user named: a bucket or a store that is not there is no missing stream. */
export function named(error: unknown, kind: Exclude<ObjectKind, "stream">, name: string): unknown {
  if (!(error instanceof NatsError) || error.about !== "no-stream") return error;
  const word = kind === "bucket" ? "bucket" : "object store";
  return new NatsError("query", `The ${word} ${shownName(name)} does not exist.`, "no-stream");
}

/** The most entries of a listing, and how many of them one answer has at most. */
export const MAX_LISTED = 10_000;
const PAGE = 256;

export interface Listing {
  readonly entries: readonly JsonObject[];
  /** Whether the server has more than were listed. */
  readonly more: boolean;
  /** How many the server names without a word of them, because the node that holds them does not answer. */
  readonly unanswered: number;
}

const inOrder = (one: string, other: string): number => Buffer.compare(Buffer.from(one), Buffer.from(other));

/**
 * The entries of a list the server answers by offset and sorted by name, once each. An entry that is made or deleted
 * while the list is read moves the ones behind it, so each page starts at the last name that is held: where another
 * one stands there first, the page before it is asked for.
 *
 * A cluster answers without the entries whose node is down and names them beside the others. They have their place in
 * the list all the same, so a page counts them.
 */
export async function listAll(
  ask: (offset: number) => Promise<JsonObject>,
  member: string,
  nameOf: (entry: JsonObject) => unknown,
): Promise<Listing> {
  const entries: JsonObject[] = [];
  let last: string | undefined;
  let unanswered = 0;
  let offset = 0;
  for (;;) {
    // oxlint-disable-next-line no-await-in-loop -- where a page starts is known from the one before it.
    const answer = await ask(offset);
    const [list, missing] = [memberOf(answer, member) ?? [], memberOf(answer, "missing") ?? []];
    const total = memberOf(answer, "total");
    if (!Array.isArray(list) || !Array.isArray(missing) || typeof total !== "number") throw notNats();
    const named = new Map<string, JsonObject | undefined>();
    for (const name of missing as readonly unknown[]) if (typeof name === "string") named.set(name, undefined);
    for (const entry of list as readonly unknown[]) {
      const name = isObject(entry) ? nameOf(entry) : undefined;
      if (typeof name !== "string") throw notNats();
      named.set(name, entry as JsonObject);
    }
    const page = Array.from(named, ([name, entry]) => ({ name, entry }));
    if (missing.length > 0) page.sort((one, other) => inOrder(one.name, other.name));
    const [first] = page;
    if (last !== undefined && offset > 0 && (first === undefined || inOrder(first.name, last) > 0)) {
      offset = Math.max(0, offset - PAGE);
      continue;
    }
    for (const { name, entry } of page) {
      if (last !== undefined && inOrder(name, last) <= 0) continue;
      if (entries.length === MAX_LISTED) return { entries, more: true, unanswered };
      if (entry === undefined) unanswered += 1;
      else entries.push(entry);
      last = name;
    }
    if (page.length === 0 || offset + page.length >= total) return { entries, more: false, unanswered };
    // One entry alone cannot overlap with the next page, and a page of one would be asked for again and again.
    offset += Math.max(1, page.length - 1);
  }
}
