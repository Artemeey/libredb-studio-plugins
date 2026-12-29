/**
 * A read answered part by part, as Studio asks for its rows. A part is asked for only where no row is held, and what a
 * part has beyond the page is kept for the next one (positions.ts), with the reading that goes on from there.
 */
import {
  type BatchLimit,
  type Column,
  type PageBound,
  readerSource,
  type ResultSource,
  type RowBatch,
  type SourceEnd,
} from "@libredb/provider-sdk/calls";
import type { Reader } from "./client";
import type { Position, Positions } from "./positions";
import type { Run } from "./runs";

export type Row = readonly unknown[];

/** The next rows of a result, about `count` of them, and how it goes on. */
export type Reading = (reader: Reader, count: number) => Promise<Part>;

export interface Part {
  readonly rows: readonly Row[];
  /** The reading of the rows behind these, or undefined after the last. */
  readonly next: Reading | undefined;
  /** What the user has to know of these rows. */
  readonly notices?: readonly string[];
  /** How many values of these rows are not shown whole. */
  readonly cut?: number;
  /** About what the rows and the next reading hold in memory. */
  readonly weight: number;
}

export interface PagedReadInput {
  readonly reader: Reader;
  readonly positions: Positions;
  readonly run: Run;
  /** The editor's text, by which a later page finds this one. */
  readonly text: string;
  readonly page: PageBound;
  readonly columns: readonly string[];
  /** The most rows of the whole result, as the text says. */
  readonly limit: number | undefined;
  /** The reading of the first rows, which only the first page of a result does. */
  readonly first: Reading;
}

export interface PagedRead {
  readonly result: ResultSource;
  /** What is known once the first part is read. What a later part brings is told as the result is closed. */
  readonly notices: readonly string[];
}

/** Says that `count` values were cut, beside `told` of which the user knows. */
function cutNotice(count: number, told: number): string {
  const values = `${told === 0 ? "" : "more "}${count === 1 ? "value was" : "values were"}`;
  return `${count.toLocaleString("en-US")} ${values} cut at 256 KiB; size is the whole.`;
}

export async function pagedRead(input: PagedReadInput): Promise<PagedRead> {
  const { reader, positions, run, text, page, limit: most = Number.POSITIVE_INFINITY } = input;
  const { limit: wanted, offset } = "unlimited" in page ? { limit: Number.POSITIVE_INFINITY, offset: 0 } : page;
  const end = Math.min(offset + wanted, most);
  /** The part the rows are taken from, undefined before the first one. */
  let held: Position | undefined;
  if (offset === 0) positions.drop(text);
  else held = positions.find(text, offset);
  /** The number of the next row to answer. */
  let row = offset;
  /** The rows the host took. It may close before it took every row that was read. */
  let answered = 0;
  let closing = false;
  /** Whether a part failed while the host still asked: it is told of a failure then, and not of the rows before. */
  let failed = false;
  /** The part that is out, for the close to wait for. */
  let out: Promise<unknown> = Promise.resolve();
  const said = new Set<string>();
  let cut = 0;

  const unread = (): readonly Row[] => (held === undefined ? [] : held.rows.slice(row - held.from, end - held.from));
  const goesOn = (): boolean => held === undefined || held.next !== undefined;
  const mayAsk = (): boolean => row < end && goesOn();

  /** Asks for parts until a row is held or the read is over: a part may have no row. */
  async function fill(): Promise<void> {
    while (unread().length === 0 && mayAsk()) {
      const asked = (held?.next ?? input.first)(reader, end - row);
      out = asked;
      try {
        // oxlint-disable-next-line no-await-in-loop -- each part starts where the one before it ended.
        const { rows, next, notices: more = [], cut: values = 0, weight } = await asked;
        const from = held === undefined ? 0 : held.from + held.rows.length;
        held = { statement: text, from, rows, next: from + rows.length >= most ? undefined : next, weight };
        for (const notice of more) said.add(notice);
        cut += values;
      } catch (error) {
        failed = !closing;
        throw error;
      }
    }
  }

  await fill();
  const toldCut = cut;
  const told = [...said, ...(cut === 0 ? [] : [cutNotice(cut, 0)])];

  async function read(): Promise<RowBatch> {
    await fill();
    const rows = unread();
    row += rows.length;
    return { rows, done: !mayAsk() };
  }

  async function close(): Promise<SourceEnd> {
    closing = true;
    run.stop();
    // The pull that waits for this part is told how it failed; the close only waits until it is over.
    await out.catch(() => undefined);
    run.end();
    const whole = !goesOn() && unread().length === 0 && row < offset + wanted && answered === row - offset;
    // A later page that failed is asked for again from its first row, which the page kept before it leads to.
    const askedAgain = failed && offset > 0;
    if (held !== undefined && !whole && !askedAgain) positions.keep(held);
    const later = [
      ...[...said].filter((notice) => !told.includes(notice)),
      ...(cut === toldCut ? [] : [cutNotice(cut - toldCut, toldCut)]),
    ];
    return {
      ...(whole && offset === 0 ? { rowCount: answered } : {}),
      ...(later.length === 0 ? {} : { warnings: later.map((message) => ({ message })) }),
    };
  }

  const columns: readonly Column[] = input.columns.map((name) => ({ name }));
  const source = readerSource(columns, { read, close });
  const result = Object.freeze({
    ...source,
    async next(asked: BatchLimit) {
      const batch = await source.next(asked);
      answered += batch.rows.length;
      return batch;
    },
  });
  return { result, notices: told };
}
