/** The subjects a stream holds, each with its number of messages. The server answers them all at once. */
import { figureOf, isObject, memberOf } from "./answer";
import type { Reader } from "./client";
import { NatsError, notNats } from "./errors";
import type { Reading, Row } from "./pages";

export interface NamedSubject {
  readonly subject: string;
  readonly messages: unknown;
}

export interface Names {
  /** By name. */
  readonly names: readonly NamedSubject[];
  /** What the user has to know of a listing that is not whole. */
  readonly notices: readonly string[];
}

const TOO_LARGE = "The list is too large to read. Narrow it with match.";
/** What a name takes in memory beside its text. */
const NAME_BYTES = 128;

export async function listSubjects(reader: Reader, stream: string, filter: string): Promise<Names> {
  let answer;
  try {
    answer = await reader.json({ name: "stream", stream, subjects: filter });
  } catch (error) {
    if (error instanceof NatsError && error.kind === "byte-budget-refusal") throw new NatsError(error.kind, TOO_LARGE);
    throw error;
  }
  const subjects = memberOf(memberOf(answer, "state"), "subjects") ?? {};
  if (!isObject(subjects)) throw notNats();
  const names = Object.entries(subjects)
    .map(([subject, messages]) => ({ subject, messages }))
    .sort((one, other) => (one.subject < other.subject ? -1 : 1));
  const total = figureOf(memberOf(answer, "total")) ?? 0;
  const first = names.length.toLocaleString("en-US");
  return {
    names,
    notices: total > names.length ? [`Only the first ${first} are listed. Narrow the list with match.`] : [],
  };
}

export const namesWeight = (names: readonly NamedSubject[]): number =>
  names.reduce((sum, { subject }) => sum + NAME_BYTES + subject.length * 2, 0);

/** The rows of a listing that is held whole, which a page is a slice of. */
export function heldRows(rows: readonly Row[], notices: readonly string[], weight: number): Reading {
  return async () => ({ rows, next: undefined, notices, weight });
}
