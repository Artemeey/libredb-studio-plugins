/**
 * The editor's text as one read: a JSON object with one of six operations. The reading is pure and refuses whatever the
 * run would pass over or take otherwise than it was written: a member the operation does not have, a member written
 * twice, a name that would be another subject.
 */
import { repeatsAKey } from "@libredb/provider-sdk/values";
import { isObject, isReadable, type JsonObject, MAX_SEQUENCE, ONE, parseExact, wholeOf } from "./answer";
import { shownSentence } from "./shown";
import { refusesBucketName, refusesFilter, refusesKey, refusesStreamName } from "./subjects";

/** Where a read of messages starts. */
export type Start =
  | { readonly at: "first" }
  | { readonly at: "last" }
  | { readonly at: "sequence"; readonly sequence: bigint }
  | { readonly at: "time"; readonly time: string };

interface Limited {
  /** The most rows of the whole result, or undefined for as many as there are. */
  readonly limit: number | undefined;
}

export type EditorRequest = Limited &
  (
    | { readonly operation: "messages"; readonly stream: string; readonly subject: string; readonly from: Start }
    | { readonly operation: "subjects"; readonly stream: string; readonly match: string }
    | { readonly operation: "consumers"; readonly stream: string }
    | { readonly operation: "keys"; readonly bucket: string; readonly match: string }
    | { readonly operation: "history"; readonly bucket: string; readonly key: string }
    | { readonly operation: "objects"; readonly bucket: string }
  );

type Operation = EditorRequest["operation"];

/** The members of each operation, the first ones needed. */
const OPERATIONS: Readonly<
  Record<Operation, { readonly needs: readonly string[]; readonly takes: readonly string[] }>
> = Object.freeze({
  messages: { needs: ["stream"], takes: ["stream", "subject", "from", "limit"] },
  subjects: { needs: ["stream"], takes: ["stream", "match", "limit"] },
  consumers: { needs: ["stream"], takes: ["stream", "limit"] },
  keys: { needs: ["bucket"], takes: ["bucket", "match", "limit"] },
  history: { needs: ["bucket", "key"], takes: ["bucket", "key", "limit"] },
  objects: { needs: ["bucket"], takes: ["bucket", "limit"] },
});

const MAX_TEXT_BYTES = 1_048_576;
const MAX_NAME_SHOWN = 64;
const MAX_LIMIT = 10_000;
const DEFAULT_LAST = 50;

const NOT_A_REQUEST =
  'The editor takes one JSON object with one operation, such as {"messages": {"stream": "ORDERS", "from": "last"}}. Nothing was sent.';
const FROM = 'from is "first", "last", {"seq": 1} or {"time": "2026-12-01T00:00:00Z"}. Nothing was sent.';
const SEQUENCE = "seq is a whole number from 1 to 18446744073709551615. Nothing was sent.";
const TIME =
  'time is a date and a time with a zone, such as "2026-12-01T00:00:00Z" or "2026-12-01T03:00:00.5+03:00". Nothing was sent.';

export interface Refusal {
  readonly refusal: string;
}

const isRefusal = (value: object): value is Refusal => Object.hasOwn(value, "refusal");
const refused = (sentence: string): Refusal => ({ refusal: `${sentence} Nothing was sent.` });

const RFC_3339 =
  /^(\d{4})-(\d{2})-(\d{2})T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/;

/** Whether `text` is a moment as RFC 3339 writes one, with a day its month has. */
function isMoment(text: string): boolean {
  const [, year, month, day] = RFC_3339.exec(text) ?? [];
  if (year === undefined) return false;
  const at = new Date(`${year}-${month}-${day}T00:00:00Z`);
  return !Number.isNaN(at.getTime()) && at.getUTCDate() === Number(day);
}

const DIGITS = /^\d{1,20}$/;

function startOf(value: unknown): Start | Refusal {
  if (value === undefined || value === "first") return { at: "first" };
  if (value === "last") return { at: "last" };
  if (!isObject(value) || Object.keys(value).length !== 1) return { refusal: FROM };
  if (Object.hasOwn(value, "seq")) {
    const { seq } = value;
    const sequence = typeof seq === "string" && DIGITS.test(seq) ? BigInt(seq) : wholeOf(seq);
    if (sequence === undefined || sequence < ONE || sequence > MAX_SEQUENCE) return { refusal: SEQUENCE };
    return { at: "sequence", sequence };
  }
  if (!Object.hasOwn(value, "time")) return { refusal: FROM };
  const { time } = value;
  return typeof time === "string" && isMoment(time) ? { at: "time", time } : { refusal: TIME };
}

/** Why a member that names something is not taken, or undefined where it is. */
function refusesNames(members: JsonObject): string | undefined {
  const rules: readonly (readonly [string, (text: string) => string | undefined])[] = [
    ["stream", refusesStreamName],
    ["bucket", refusesBucketName],
    ["key", refusesKey],
    ["subject", refusesFilter],
    ["match", refusesFilter],
  ];
  for (const [name, refuses] of rules) {
    if (!Object.hasOwn(members, name)) continue;
    const value = members[name];
    if (typeof value !== "string") return `${name} is a text. Nothing was sent.`;
    const refusal = refuses(value);
    if (refusal !== undefined) return refusal;
  }
  return undefined;
}

function limitOf(members: JsonObject): Limited | Refusal {
  if (!Object.hasOwn(members, "limit")) return { limit: undefined };
  const { limit } = members;
  if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
    return refused("limit is a whole number from 1 to 10,000.");
  }
  return { limit };
}

function parsed(text: string): JsonObject | undefined {
  if (!isReadable(text)) return undefined;
  try {
    const value = parseExact(text);
    return isObject(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

const shown = (name: string): string => shownSentence(name.slice(0, MAX_NAME_SHOWN).toWellFormed());
const isOperation = (name: string): name is Operation => Object.hasOwn(OPERATIONS, name);

export function readRequest(text: string): EditorRequest | Refusal {
  if (Buffer.byteLength(text, "utf8") > MAX_TEXT_BYTES) return refused("The text is longer than 1 MiB.");
  const request = parsed(text);
  if (request === undefined) return { refusal: NOT_A_REQUEST };
  if (repeatsAKey(text)) return refused("The request writes one member twice.");
  const [entry, ...others] = Object.entries(request);
  if (entry === undefined || others.length > 0) return { refusal: NOT_A_REQUEST };
  const [operation, members] = entry;
  if (!isOperation(operation)) {
    return refused(`${shown(operation)} is no operation. The operations are ${Object.keys(OPERATIONS).join(", ")}.`);
  }
  if (!isObject(members)) return refused(`${operation} takes a JSON object of its members.`);
  const { needs, takes } = OPERATIONS[operation];
  const unknown = Object.keys(members).find((name) => !takes.includes(name));
  if (unknown !== undefined) {
    return refused(`${operation} takes no member ${shown(unknown)}. It takes ${takes.join(", ")}.`);
  }
  const missing = needs.find((name) => !Object.hasOwn(members, name));
  if (missing !== undefined) return refused(`${operation} needs ${missing}.`);
  const named = refusesNames(members);
  if (named !== undefined) return { refusal: named };
  const limited = limitOf(members);
  if (isRefusal(limited)) return limited;
  const { stream, bucket, key, subject = ">", match = ">" } = members as Readonly<Record<string, string>>;
  switch (operation) {
    case "messages": {
      const from = startOf(members.from);
      if (isRefusal(from)) return from;
      const limit = limited.limit ?? (from.at === "last" ? DEFAULT_LAST : undefined);
      return { operation, stream: stream as string, subject, from, limit };
    }
    case "subjects":
      return { operation, stream: stream as string, match, ...limited };
    case "consumers":
      return { operation, stream: stream as string, ...limited };
    case "keys":
      return { operation, bucket: bucket as string, match, ...limited };
    case "history":
      return { operation, bucket: bucket as string, key: key as string, ...limited };
    case "objects":
      return { operation, bucket: bucket as string, ...limited };
  }
}
