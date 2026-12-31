/**
 * The closed table of the subjects the package may publish to: seven requests of the JetStream API, every one of which
 * reads. The client takes a request by its name here and there is no other way to publish, so no request that creates,
 * changes, deletes, takes or acknowledges anything can be formed.
 *
 * What stands in a subject comes from the user's text or from the server's lists, and a name that holds a separator or
 * a wildcard would be another subject. So every name is held to its rule here, right before the subject is written.
 */
import { refusedBeforeSend } from "./errors";
import { shownSentence } from "./shown";

/** Each request's subject behind the prefix of the API, and what it does, for a refusal. */
export const NATS_READ_SUBJECTS = Object.freeze({
  account: { subject: "INFO", does: "read the account's figures" },
  streams: { subject: "STREAM.LIST", does: "list streams" },
  stream: { subject: "STREAM.INFO.<stream>", does: "read a stream's state" },
  message: { subject: "STREAM.MSG.GET.<stream>", does: "read a stream's messages" },
  batch: { subject: "DIRECT.GET.<stream>", does: "read a stream's messages directly" },
  lastOf: { subject: "DIRECT.GET.<stream>.<subject>", does: "read a subject's last message directly" },
  consumers: { subject: "CONSUMER.LIST.<stream>", does: "list a stream's consumers" },
} satisfies Record<string, { readonly subject: string; readonly does: string }>);

type RequestName = keyof typeof NATS_READ_SUBJECTS;

export type AccountRequest = { readonly name: "account" };
export type StreamsRequest = { readonly name: "streams"; readonly offset: number };
/** A stream's configuration and state, and with `subjects` the names that match it, each with its messages. */
export type StreamRequest = { readonly name: "stream"; readonly stream: string; readonly subjects?: string };
/** One message: the next one of `filter` from a sequence or a time on, or the last of a subject. */
export type MessageRequest = { readonly name: "message"; readonly stream: string } & (
  | { readonly seq: bigint; readonly filter: string }
  | { readonly time: string; readonly filter: string }
  | { readonly last: string }
);
/** The next `batch` messages of `filter` from a sequence on. */
export type BatchRequest = {
  readonly name: "batch";
  readonly stream: string;
  readonly seq: bigint;
  readonly batch: number;
  readonly filter: string;
};
export type LastOfRequest = { readonly name: "lastOf"; readonly stream: string; readonly subject: string };
export type ConsumersRequest = { readonly name: "consumers"; readonly stream: string; readonly offset: number };

export type NatsRequest =
  AccountRequest | StreamsRequest | StreamRequest | MessageRequest | BatchRequest | LastOfRequest | ConsumersRequest;

/** About how many bytes of messages one batch holds; the message that passes it is the last. */
const BATCH_BYTES = 1_048_576;

const STREAM_NAME = /^[^\p{Cc} .*>/\\]{1,255}$/u;
const BUCKET_NAME = /^[A-Za-z0-9_-]{1,240}$/;
const KEY = /^(?!\.)(?!.*\.\.)[A-Za-z0-9_=./-]{1,1024}(?<!\.)$/;
/** One part of a subject; a wildcard is a part of its own. */
const PART = /^[^\p{Cc} .*>]+$/u;
const MAX_SUBJECT_BYTES = 2_048;

/** Why `name` names no stream, or undefined where it may. */
export function refusesStreamName(name: string): string | undefined {
  if (name.isWellFormed() && STREAM_NAME.test(name)) return undefined;
  return "The name of a stream has 1 to 255 characters and no dot, space, *, >, /, \\ or control character. Nothing was sent.";
}

export function refusesBucketName(name: string): string | undefined {
  return BUCKET_NAME.test(name)
    ? undefined
    : "The name of a bucket has 1 to 240 letters, digits, - and _. Nothing was sent.";
}

export function refusesKey(key: string): string | undefined {
  return KEY.test(key)
    ? undefined
    : "A key has 1 to 1,024 letters, digits and - _ = . /, no dot at an end and no two dots together. Nothing was sent.";
}

function refusesSubject(subject: string, wildcards: boolean): string | undefined {
  const parts = subject.split(".");
  const fits = subject.isWellFormed() && Buffer.byteLength(subject, "utf8") <= MAX_SUBJECT_BYTES;
  const reads = parts.every(
    (part, at) => PART.test(part) || (wildcards && (part === "*" || (part === ">" && at === parts.length - 1))),
  );
  if (fits && reads) return undefined;
  const wild = wildcards ? ", * alone in its part and > alone at the end" : ", and no * or >";
  return `A subject has parts joined by dots, none empty and none with a space or a control character${wild}, at most 2,048 bytes. Nothing was sent.`;
}

/** Why `filter` is no subject a read can be narrowed to, where `*` and `>` are wildcards. */
export const refusesFilter = (filter: string): string | undefined => refusesSubject(filter, true);

/** Why `subject` names no one subject. */
export const refusesLiteral = (subject: string): string | undefined => refusesSubject(subject, false);

function held(refusal: string | undefined): void {
  if (refusal !== undefined) throw refusedBeforeSend(refusal);
}

function payloadOf(request: NatsRequest): string {
  switch (request.name) {
    case "account":
    case "lastOf":
      return "";
    case "streams":
    case "consumers":
      return JSON.stringify({ offset: request.offset });
    case "stream":
      if (request.subjects === undefined) return "";
      held(refusesFilter(request.subjects));
      return JSON.stringify({ subjects_filter: request.subjects });
    case "message":
      if ("last" in request) {
        held(refusesLiteral(request.last));
        return JSON.stringify({ last_by_subj: request.last });
      }
      held(refusesFilter(request.filter));
      // A sequence is written from its digits: a number would lose some past 2^53.
      return "seq" in request
        ? `{"seq":${request.seq},"next_by_subj":${JSON.stringify(request.filter)}}`
        : JSON.stringify({ start_time: request.time, next_by_subj: request.filter });
    case "batch":
      held(refusesFilter(request.filter));
      return `{"seq":${request.seq},"batch":${request.batch},"max_bytes":${BATCH_BYTES},"next_by_subj":${JSON.stringify(request.filter)}}`;
  }
}

/** The subject and the payload of `request`, for an API whose subjects start with `prefix`. */
export function writeRequest(
  prefix: string,
  request: NatsRequest,
): { readonly subject: string; readonly payload: string } {
  let { subject }: { subject: string } = NATS_READ_SUBJECTS[request.name];
  if ("stream" in request) {
    held(refusesStreamName(request.stream));
    subject = subject.replace("<stream>", () => request.stream);
  }
  if (request.name === "lastOf") {
    held(refusesLiteral(request.subject));
    subject = subject.replace("<subject>", () => request.subject);
  }
  return { subject: `${prefix}.${subject}`, payload: payloadOf(request) };
}

/** A name as a sentence shows it. */
export const shownName = (name: string): string => `"${shownSentence(name)}"`;

/** Whether a subject can match both `one` and `other`, each of which may hold wildcards. */
export function subjectsMeet(one: string, other: string): boolean {
  const [left, right] = [one.split("."), other.split(".")];
  for (let at = 0; at < Math.max(left.length, right.length); at += 1) {
    const [a, b] = [left[at], right[at]];
    if (a === undefined || b === undefined) return false;
    if (a === ">" || b === ">") return true;
    if (a !== b && a !== "*" && b !== "*") return false;
  }
  return true;
}
