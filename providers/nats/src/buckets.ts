/**
 * Key-value buckets and object stores. Both are streams: a key and an object are each a subject whose last message
 * says what it is now, so a page lists the subjects and reads the last message of each.
 *
 * A copy of a bucket has the subjects of the bucket it copies, so its keys are looked for under that one's name.
 */
import { isObject, isReadable, type JsonObject, memberOf, parseExact } from "./answer";
import type { Reader, StoredMessage } from "./client";
import { kindOf, streamOf } from "./kinds";
import { eachOf } from "./lanes";
import { type MessageRead, type MessageRow, messagesFrom, mostAtOnce } from "./messages";
import { listSubjects, type NamedSubject, namesWeight } from "./names";
import type { Part, Reading, Row } from "./pages";
import { named, readStream, type StreamState } from "./streams";
import { refusesLiteral } from "./subjects";
import { shownFigure, shownValue } from "./values";

/** The values read for one part, and how many requests for them are out together. */
const PART = 96;
const AT_ONCE = 32;

export const KEY_COLUMNS = ["key", "value", "encoding", "size", "revision", "created", "operation", "revisions"];
export const HISTORY_COLUMNS = ["revision", "created", "operation", "value", "encoding", "size"];
export const OBJECT_COLUMNS = [
  "name",
  "size",
  "chunks",
  "modified",
  "digest",
  "description",
  "deleted",
  "link",
  "metadata",
];

const REPLACED = "\u{FFFD}";
const unreadable = (count: number): string =>
  `${count.toLocaleString("en-US")} ${count === 1 ? "entry" : "entries"} could not be read.`;

const MARKERS: Readonly<Record<string, string>> = { MaxAge: "expired", Purge: "purge", Remove: "delete" };
const OPERATIONS: Readonly<Record<string, string>> = { DEL: "delete", PURGE: "purge" };

/** What a revision did: put a value, or mark the key as deleted, purged or expired. */
function operationOf({ headers }: StoredMessage): string {
  const valueOf = (name: string) => headers.findLast(([each]) => each === name)?.[1] ?? "";
  const operation = valueOf("KV-Operation");
  const marker = valueOf("Nats-Marker-Reason");
  if (Object.hasOwn(OPERATIONS, operation)) return OPERATIONS[operation] as string;
  return Object.hasOwn(MARKERS, marker) ? (MARKERS[marker] as string) : "put";
}

/** The last message of a subject, or undefined where it is gone. */
async function lastValue(reader: Reader, { stream, direct }: StreamState, subject: string) {
  const answered = direct ? await reader.lastOf({ name: "lastOf", stream, subject }) : undefined;
  // A copy may answer a direct read and not have what the stream has.
  return answered ?? reader.message({ name: "message", stream, last: subject });
}

/** A row for a subject and its last message, which is undefined where the subject cannot be asked for. */
type RowOf = (name: NamedSubject, last: StoredMessage | undefined) => MessageRow & { readonly unread: boolean };

/** The rows of `names` from `at` on, each with the last message of its subject. */
function lastValues(
  state: StreamState,
  names: readonly NamedSubject[],
  at: number,
  rowOf: RowOf,
  notices: readonly string[],
  held = namesWeight(names),
): Reading {
  return async (reader, count): Promise<Part> => {
    const { maxPayload } = await reader.greeting();
    const asked = names.slice(at, at + Math.min(count, PART));
    let weight = held;
    const rows = await eachOf(asked, mostAtOnce(maxPayload, state.direct ? AT_ONCE : undefined), async (name) => {
      // A name that is no text of its own came with a character replaced, so no request can ask for it.
      const asks = refusesLiteral(name.subject) === undefined && !name.subject.includes(REPLACED);
      if (!asks) return rowOf(name, undefined);
      const last = await lastValue(reader, state, name.subject);
      weight += (last?.value.length ?? 0) * 2;
      return last === undefined ? undefined : rowOf(name, last);
    });
    const shown = rows.filter((row) => row !== undefined);
    const unread = shown.filter((row) => row.unread).length;
    const next = at + asked.length;
    return {
      rows: shown.map(({ row }) => row),
      next: next < names.length ? lastValues(state, names, next, rowOf, [], held) : undefined,
      notices: unread === 0 ? notices : [...notices, unreadable(unread)],
      cut: shown.filter(({ cut }) => cut).length,
      weight,
    };
  };
}

/** The name whose subjects the bucket or store has: its own, or that of the one it copies. */
function originOf({ mirrored }: StreamState, kind: "bucket" | "object_store", name: string): string {
  const origin = mirrored === undefined ? undefined : kindOf(mirrored);
  return origin?.kind === kind ? origin.name : name;
}

async function readBucket(reader: Reader, kind: "bucket" | "object_store", name: string): Promise<StreamState> {
  try {
    return await readStream(reader, streamOf(kind, name));
  } catch (error) {
    throw named(error, kind, name);
  }
}

export function readKeys(bucket: string, match: string): Reading {
  return async (reader, count) => {
    const state = await readBucket(reader, "bucket", bucket);
    const prefix = `$KV.${originOf(state, "bucket", bucket)}.`;
    const { names, notices } = await listSubjects(reader, state.stream, prefix + match);
    const rowOf: RowOf = ({ subject, messages }, last) => {
      const key = subject.slice(prefix.length);
      const revisions = shownFigure(messages);
      if (last === undefined) {
        return { row: [key, null, null, null, null, null, null, revisions], cut: false, unread: true };
      }
      const { text, encoding, cut } = shownValue(last.value, last.size);
      const revision = String(last.sequence);
      return {
        row: [key, text, encoding, last.size, revision, last.time, operationOf(last), revisions],
        cut,
        unread: false,
      };
    };
    return lastValues(state, names, 0, rowOf, notices)(reader, count);
  };
}

function revisionRow(message: StoredMessage): MessageRow {
  const { text, encoding, cut } = shownValue(message.value, message.size);
  const { sequence, time, size } = message;
  return { row: [String(sequence), time, operationOf(message), text, encoding, size], cut };
}

export function readHistory(bucket: string, key: string): Reading {
  return async (reader, count) => {
    const state = await readBucket(reader, "bucket", bucket);
    const filter = `$KV.${originOf(state, "bucket", bucket)}.${key}`;
    const read: MessageRead = { state, filter, rowOf: revisionRow, end: state.last };
    return (await messagesFrom(reader, read, { at: "first" }, undefined))(reader, count);
  };
}

/** What a store says of an object, or undefined where the message is no JSON object. */
function metaOf({ value, size }: StoredMessage): JsonObject | undefined {
  const text = value.toString("utf8");
  if (size > value.length || !isReadable(text)) return undefined;
  try {
    const meta = parseExact(text);
    return isObject(meta) ? meta : undefined;
  } catch {
    return undefined;
  }
}

const textOf = (value: unknown): string | null => (typeof value === "string" ? value : null);

/** The object or the store a link leads to. */
function linkOf(meta: JsonObject): string | null {
  const link = memberOf(memberOf(meta, "options"), "link");
  const [bucket, name] = [textOf(memberOf(link, "bucket")), textOf(memberOf(link, "name"))];
  if (bucket === null) return null;
  return name === null || name === "" ? bucket : `${bucket}/${name}`;
}

function objectRow(meta: JsonObject, name: string, { time }: StoredMessage): Row {
  const { size, chunks, digest, description, deleted, metadata } = meta;
  return [
    textOf(meta.name) ?? name,
    shownFigure(size),
    shownFigure(chunks),
    time,
    textOf(digest),
    textOf(description),
    deleted === true,
    linkOf(meta),
    // Written again as JSON, so a number a cell cannot hold is a plain one there.
    isObject(metadata) ? (JSON.parse(JSON.stringify(metadata)) as JsonObject) : null,
  ];
}

export function readObjects(bucket: string): Reading {
  return async (reader, count) => {
    const state = await readBucket(reader, "object_store", bucket);
    const prefix = `$O.${originOf(state, "object_store", bucket)}.M.`;
    const { names, notices } = await listSubjects(reader, state.stream, `${prefix}>`);
    const rowOf: RowOf = ({ subject }, last) => {
      const name = Buffer.from(subject.slice(prefix.length), "base64url").toString("utf8");
      const meta = last === undefined ? undefined : metaOf(last);
      if (last === undefined || meta === undefined) {
        return { row: [name, null, null, null, null, null, null, null, null], cut: false, unread: true };
      }
      return { row: objectRow(meta, name, last), cut: false, unread: false };
    };
    return lastValues(state, names, 0, rowOf, notices)(reader, count);
  };
}
