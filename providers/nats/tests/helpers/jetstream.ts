/**
 * JetStream as far as the package asks it: streams held in memory, answered for the seven requests in the form the
 * server gives them. `on` is called before each answer, so a test changes a stream between two requests.
 */
import { Buffer } from "node:buffer";
import type { Answers, SentRequest } from "./nats-server";

export interface Stored {
  readonly seq: bigint;
  readonly subject: string;
  readonly data: Buffer;
  /** The header block's lines, each a name, a colon and a value. */
  readonly headers: readonly string[];
  readonly time: string;
}

export interface StreamModel {
  readonly config: Record<string, unknown> & { readonly name: string };
  messages: Stored[];
  last: bigint;
  consumers: Record<string, unknown>[];
}

export interface JetStream {
  readonly streams: Map<string, StreamModel>;
  add(name: string, config?: Record<string, unknown>): StreamModel;
  /** Whether a batch's messages count themselves in their own pending number, as 2.11 does. */
  countsItself: boolean;
  /** Answers a direct read in the place of the stream, or undefined. */
  copy: ((stream: string, request: number) => StreamModel | undefined) | undefined;
  on: (request: SentRequest, number: number) => void;
  /** An answer in the place of the model's own. */
  instead: (request: SentRequest) => Answers;
  answers(request: SentRequest): Answers;
}

function matches(pattern: string, subject: string): boolean {
  const [left, right] = [pattern.split("."), subject.split(".")];
  for (const [at, part] of left.entries()) {
    if (part === ">") return right.length > at;
    if (right[at] === undefined || (part !== "*" && part !== right[at])) return false;
  }
  return left.length === right.length;
}

export function publish(
  stream: StreamModel,
  subject: string,
  data: string | Buffer = "",
  { headers = [], seq }: { readonly headers?: readonly string[]; readonly seq?: bigint } = {},
): Stored {
  const next = seq ?? stream.last + BigInt(1);
  const time = new Date(Date.UTC(2026, 11, 1) + stream.messages.length * 1_000).toISOString();
  const stored = { seq: next, subject, data: Buffer.from(data), headers, time: time.replace("000Z", "000123456Z") };
  stream.messages.push(stored);
  stream.last = next;
  return stored;
}

const LIST_PAGE = 256;
const json = (value: unknown): Answers => [{ body: written(value) }];

/** JSON with each bigint as its digits. */
function written(value: unknown): string {
  return JSON.stringify(value, (_key, each: unknown) =>
    typeof each === "bigint" ? (JSON as unknown as { rawJSON(text: string): unknown }).rawJSON(String(each)) : each,
  );
}

export const refused = (code: number, err_code: number, description: string): Answers =>
  json({ type: "io.nats.jetstream.api.v1.error", error: { code, err_code, description } });

const noStream = () => refused(404, 10_059, "stream not found");
const noMessage = () => refused(404, 10_037, "no message found");
export const NO_RESPONDERS: Answers = [{ header: "NATS/1.0 503\r\n\r\n" }];

export function jetStream(): JetStream {
  const streams = new Map<string, StreamModel>();
  let number = 0;

  function stateOf(stream: StreamModel) {
    const { messages, last } = stream;
    const first = messages[0]?.seq ?? last + BigInt(1);
    return {
      messages: messages.length,
      bytes: messages.reduce((sum, { data }) => sum + data.length, 0),
      first_seq: last === BigInt(0) ? 0 : first,
      last_seq: last,
      consumer_count: stream.consumers.length,
    };
  }

  const infoOf = (stream: StreamModel) => ({
    config: stream.config,
    created: "2026-12-01T00:00:00Z",
    state: stateOf(stream),
    cluster: { leader: "one" },
    ...(stream.config.mirror === undefined ? {} : { mirror: { name: "origin", lag: 0 } }),
  });

  function direct(stream: StreamModel, message: Stored, more: readonly string[]): { header: string; body: Buffer } {
    const own = [
      `Nats-Stream: ${stream.config.name}`,
      `Nats-Subject: ${message.subject}`,
      `Nats-Sequence: ${message.seq}`,
      `Nats-Time-Stamp: ${message.time}`,
      ...more,
    ];
    return { header: `NATS/1.0\r\n${[...message.headers, ...own].join("\r\n")}\r\n\r\n`, body: message.data };
  }

  function batch(stream: StreamModel, payload: string): Answers {
    const seq = BigInt(/"seq":(\d+)/.exec(payload)?.[1] ?? "0");
    const { batch: wanted, next_by_subj: filter } = JSON.parse(payload) as { batch: number; next_by_subj: string };
    const found = stream.messages.filter((each) => each.seq >= seq && matches(filter, each.subject));
    if (found.length === 0) return [{ header: "NATS/1.0 404 Message Not Found\r\n\r\n" }];
    const taken = found.slice(0, wanted);
    const left = (at: number) => found.length - at - (model.countsItself ? 0 : 1);
    return [
      ...taken.map((message, at) => direct(stream, message, [`Nats-Num-Pending: ${left(at)}`])),
      {
        header: `NATS/1.0 204 EOB\r\nNats-Num-Pending: ${found.length - taken.length}\r\nNats-Last-Sequence: ${taken.at(-1)?.seq}\r\n\r\n`,
      },
    ];
  }

  function message(stream: StreamModel, payload: string): Answers {
    const asked = JSON.parse(payload) as { next_by_subj?: string; last_by_subj?: string; start_time?: string };
    const seq = BigInt(/"seq":(\d+)/.exec(payload)?.[1] ?? "0");
    const found =
      asked.last_by_subj === undefined
        ? stream.messages.find(
            (each) =>
              each.seq >= seq &&
              matches(asked.next_by_subj ?? ">", each.subject) &&
              (asked.start_time === undefined || Date.parse(each.time) >= Date.parse(asked.start_time)),
          )
        : stream.messages.findLast(({ subject }) => subject === asked.last_by_subj);
    if (found === undefined) return noMessage();
    const block = `NATS/1.0\r\n${found.headers.join("\r\n")}\r\n\r\n`;
    return json({
      type: "io.nats.jetstream.api.v1.stream_msg_get_response",
      message: {
        subject: found.subject,
        seq: found.seq,
        ...(found.headers.length === 0 ? {} : { hdrs: Buffer.from(block).toString("base64") }),
        ...(found.data.length === 0 ? {} : { data: found.data.toString("base64") }),
        time: found.time,
      },
    });
  }

  function info(stream: StreamModel, payload: string): Answers {
    const filter = payload === "" ? undefined : (JSON.parse(payload) as { subjects_filter?: string }).subjects_filter;
    if (filter === undefined) return json(infoOf(stream));
    const subjects = new Map<string, number>();
    for (const { subject } of stream.messages) {
      if (matches(filter, subject)) subjects.set(subject, (subjects.get(subject) ?? 0) + 1);
    }
    const listed = [...subjects].slice(0, 100_000);
    const known = infoOf(stream);
    return json({
      total: subjects.size,
      offset: 0,
      limit: 100_000,
      ...known,
      state: { ...known.state, ...(listed.length === 0 ? {} : { subjects: Object.fromEntries(listed) }) },
    });
  }

  function list(member: string, all: readonly unknown[], payload: string): Answers {
    const { offset } = JSON.parse(payload) as { offset: number };
    const page = all.slice(offset, offset + LIST_PAGE);
    return json({ total: all.length, offset, limit: LIST_PAGE, [member]: page.length === 0 ? null : page });
  }

  function answered(request: SentRequest): Answers {
    const { subject, payload } = request;
    const name = subject.replace(/^\$JS\.(?:[^.]+\.)?API\./, "");
    if (name === "INFO") {
      return json({
        type: "io.nats.jetstream.api.v1.account_info_response",
        memory: 0,
        storage: 2_048,
        streams: streams.size,
        consumers: 1,
        limits: { max_memory: -1, max_storage: 1_048_576, max_streams: 10, max_consumers: -1 },
        api: { total: 7, errors: 1 },
      });
    }
    if (name === "STREAM.LIST") {
      const byName = [...streams.values()].sort((one, other) =>
        Buffer.compare(Buffer.from(one.config.name), Buffer.from(other.config.name)),
      );
      return list("streams", byName.map(infoOf), payload);
    }
    const [, kind = "", stream = "", literal] =
      /^(STREAM\.INFO|STREAM\.MSG\.GET|DIRECT\.GET|CONSUMER\.LIST)\.([^.]+)(?:\.(.+))?$/.exec(name) ?? [];
    const own = streams.get(stream);
    if (kind === "DIRECT.GET") {
      if (own === undefined || own.config.allow_direct !== true) return NO_RESPONDERS;
      const from = model.copy?.(stream, number) ?? own;
      if (literal === undefined) return batch(from, payload);
      const last = from.messages.findLast((each) => each.subject === literal);
      return last === undefined ? [{ header: "NATS/1.0 404 Message Not Found\r\n\r\n" }] : [direct(from, last, [])];
    }
    if (own === undefined) return noStream();
    if (kind === "STREAM.INFO") return info(own, payload);
    if (kind === "STREAM.MSG.GET") return message(own, payload);
    if (kind === "CONSUMER.LIST") return list("consumers", own.consumers, payload);
    throw new Error(`no such request: ${subject}`);
  }

  const model: JetStream = {
    streams,
    countsItself: false,
    copy: undefined,
    on: () => undefined,
    instead: () => undefined,
    add(name, config = {}) {
      const stream: StreamModel = {
        config: { name, subjects: [`${name.toLowerCase()}.>`], allow_direct: true, ...config },
        messages: [],
        last: BigInt(0),
        consumers: [],
      };
      streams.set(name, stream);
      return stream;
    },
    answers(request) {
      number += 1;
      model.on(request, number);
      return model.instead(request) ?? answered(request);
    },
  };
  return model;
}
