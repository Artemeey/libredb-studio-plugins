/** One run of the editor's text: read, and answered part by part by the operation it names. */
import type { ExecuteAnswer, PageBound } from "@libredb/provider-sdk/calls";
import { HISTORY_COLUMNS, KEY_COLUMNS, OBJECT_COLUMNS, readHistory, readKeys, readObjects } from "./buckets";
import type { Reader, StoredMessage } from "./client";
import { CONSUMER_COLUMNS, readConsumers } from "./consumers";
import { refusedBeforeSend } from "./errors";
import { type MessageRow, messagesFrom } from "./messages";
import { heldRows, listSubjects, namesWeight } from "./names";
import { pagedRead, type Reading } from "./pages";
import type { Positions } from "./positions";
import { type EditorRequest, readRequest } from "./request";
import type { Run } from "./runs";
import { readStream } from "./streams";
import { shownFigure, shownHeaders, shownValue } from "./values";

export const MESSAGE_COLUMNS = ["sequence", "time", "subject", "data", "encoding", "size", "headers"];
const SUBJECT_COLUMNS = ["subject", "messages"];

export interface RunInput {
  readonly reader: Reader;
  readonly positions: Positions;
  readonly run: Run;
  readonly statement: string;
  readonly page: PageBound;
}

function messageRow({ sequence, time, subject, headers, value, size }: StoredMessage): MessageRow {
  const { text, encoding, cut } = shownValue(value, size);
  return { row: [String(sequence), time, subject, text, encoding, size, shownHeaders(headers)], cut };
}

function readMessages({ stream, subject, from, limit }: Extract<EditorRequest, { operation: "messages" }>): Reading {
  return async (reader, count) => {
    const state = await readStream(reader, stream);
    const read = { state, filter: subject, rowOf: messageRow, end: state.last };
    return (await messagesFrom(reader, read, from, limit))(reader, count);
  };
}

function readSubjects(stream: string, match: string): Reading {
  return async (reader, count) => {
    const { names, notices } = await listSubjects(reader, stream, match);
    const rows = names.map(({ subject, messages }) => [subject, shownFigure(messages)]);
    return heldRows(rows, notices, namesWeight(names))(reader, count);
  };
}

function readingOf(request: EditorRequest): { readonly columns: readonly string[]; readonly first: Reading } {
  switch (request.operation) {
    case "messages":
      return { columns: MESSAGE_COLUMNS, first: readMessages(request) };
    case "subjects":
      return { columns: SUBJECT_COLUMNS, first: readSubjects(request.stream, request.match) };
    case "consumers":
      return { columns: CONSUMER_COLUMNS, first: readConsumers(request.stream) };
    case "keys":
      return { columns: KEY_COLUMNS, first: readKeys(request.bucket, request.match) };
    case "history":
      return { columns: HISTORY_COLUMNS, first: readHistory(request.bucket, request.key) };
    case "objects":
      return { columns: OBJECT_COLUMNS, first: readObjects(request.bucket) };
  }
}

export async function runStatement(input: RunInput): Promise<Omit<ExecuteAnswer, "executionTimeMs">> {
  const { statement, page, run } = input;
  try {
    const request = readRequest(statement);
    if ("refusal" in request) throw refusedBeforeSend(request.refusal);
    const { result, notices } = await pagedRead({
      ...input,
      text: statement,
      limit: request.limit,
      ...readingOf(request),
    });
    return {
      results: [result],
      warnings: notices.map((message) => ({ message })),
      pageApplied: !("unlimited" in page),
    };
  } catch (error) {
    // A read that began lets go of its run as it is closed.
    run.end();
    throw error;
  }
}
