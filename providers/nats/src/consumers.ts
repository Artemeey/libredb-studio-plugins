/** The consumers of a stream: what each takes, and how far it has come. */
import { type JsonObject, memberOf } from "./answer";
import type { Reader } from "./client";
import { heldRows } from "./names";
import type { Reading, Row } from "./pages";
import { type Listing, listAll, MAX_LISTED } from "./streams";
import { shownFigure } from "./values";

export const CONSUMER_COLUMNS = [
  "name",
  "type",
  "filters",
  "ack_policy",
  "delivered",
  "acknowledged",
  "ack_pending",
  "redelivered",
  "pending",
  "paused",
  "created",
];

/** What a row of a consumer takes in memory. */
const ROW_BYTES = 1_024;

/** A sequence as text, as every sequence of a result is. */
const sequenceOf = (value: unknown): string | null => {
  const figure = shownFigure(value);
  return figure === null ? null : String(figure);
};

function filtersOf(config: unknown): readonly string[] {
  const several = memberOf(config, "filter_subjects");
  const all = Array.isArray(several) ? (several as readonly unknown[]) : [memberOf(config, "filter_subject")];
  return all.filter((filter): filter is string => typeof filter === "string" && filter !== "");
}

const textOf = (value: unknown): string | null => (typeof value === "string" ? value : null);

function rowOf(consumer: JsonObject): Row {
  const { config } = consumer;
  return [
    textOf(consumer.name),
    typeof memberOf(config, "deliver_subject") === "string" ? "push" : "pull",
    filtersOf(config),
    textOf(memberOf(config, "ack_policy")),
    sequenceOf(memberOf(consumer.delivered, "stream_seq")),
    sequenceOf(memberOf(consumer.ack_floor, "stream_seq")),
    shownFigure(consumer.num_ack_pending),
    shownFigure(consumer.num_redelivered),
    shownFigure(consumer.num_pending),
    consumer.paused === true,
    textOf(consumer.created),
  ];
}

const listConsumers = (reader: Reader, stream: string): Promise<Listing> =>
  listAll(
    (offset) => reader.json({ name: "consumers", stream, offset }),
    "consumers",
    ({ name }) => name,
  );

export function readConsumers(stream: string): Reading {
  return async (reader, count) => {
    const { entries, more, unanswered } = await listConsumers(reader, stream);
    const notices = [
      ...(more ? [`Only the first ${MAX_LISTED.toLocaleString("en-US")} consumers are listed.`] : []),
      ...(unanswered > 0
        ? [`Consumers whose node does not answer are left out: ${unanswered.toLocaleString("en-US")}.`]
        : []),
    ];
    return heldRows(entries.map(rowOf), notices, entries.length * ROW_BYTES)(reader, count);
  };
}
