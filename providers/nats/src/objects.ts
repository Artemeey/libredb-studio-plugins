/**
 * The tree: every stream of the account, the key-value buckets and the object stores among them as what they are. The
 * server lists them with their settings and state in one answer after another, so the counts of the three kinds and
 * their lists are one read, which is kept for a moment for the calls of one refresh.
 */
import type {
  ColumnSchema,
  DatabaseObject,
  KindCount,
  ObjectDetail,
  ObjectDetailBatch,
  TreeDescribeManyRequest,
} from "@libredb/provider-sdk/calls";
import { figureOf, type JsonObject, memberOf } from "./answer";
import { KEY_COLUMNS, OBJECT_COLUMNS } from "./buckets";
import type { Reader } from "./client";
import { isPermissionRefusal, notNats, refusedBeforeSend } from "./errors";
import { MESSAGE_COLUMNS } from "./execute";
import { kindOf, OBJECT_KINDS, type ObjectKind, readPath } from "./kinds";
import { type Listing, listAll, MAX_LISTED } from "./streams";

/** How long a listing stands for the calls that follow it. */
const KEPT_MS = 5_000;
const MAX_DESCRIBED = 200;
const FIRST_LISTED = `the first ${MAX_LISTED.toLocaleString("en-US")} streams by name`;
const ANSWERED = "the streams whose node answers";

export const streamName = (stream: JsonObject): string => {
  const name = memberOf(stream.config, "name");
  if (typeof name !== "string") throw notNats();
  return name;
};

export const listStreams = (reader: Reader): Promise<Listing> =>
  listAll((offset) => reader.json({ name: "streams", offset }), "streams", streamName);

export interface Streams {
  /** Every stream, as the last listing had them where it is recent. */
  list(reader: Reader): Promise<Listing>;
}

export function createStreams(now: () => number = () => performance.now()): Streams {
  let kept: { readonly listing: Listing; readonly at: number } | undefined;
  return {
    async list(reader) {
      if (kept !== undefined && now() - kept.at < KEPT_MS) return kept.listing;
      const listing = await listStreams(reader);
      kept = { listing, at: now() };
      return listing;
    },
  };
}

function requireRoot(container: readonly string[]): void {
  if (container.length > 0)
    throw refusedBeforeSend("The tree of NATS has no level above its streams. Nothing was sent.");
}

export async function countObjects(
  streams: Streams,
  reader: Reader,
  container: readonly string[],
): Promise<Readonly<Record<string, KindCount>>> {
  requireRoot(container);
  try {
    const { entries, more, unanswered } = await streams.list(reader);
    const sampledFrom = more ? FIRST_LISTED : unanswered > 0 ? ANSWERED : undefined;
    const counts = Map.groupBy(entries, (stream) => kindOf(streamName(stream)).kind);
    return Object.fromEntries(
      OBJECT_KINDS.map((kind) => [
        kind,
        { count: counts.get(kind)?.length ?? 0, ...(sampledFrom === undefined ? {} : { sampledFrom }) },
      ]),
    );
  } catch (error) {
    if (!isPermissionRefusal(error)) throw error;
    return Object.fromEntries(OBJECT_KINDS.map((kind) => [kind, { unavailable: error.message }]));
  }
}

/** Studio marks a status as something to look at, so a mirror, which works as it should, has none. */
const statusOf = ({ config }: JsonObject): string | undefined =>
  memberOf(config, "sealed") === true ? "sealed" : undefined;

function objectOf(stream: JsonObject): DatabaseObject {
  const name = streamName(stream);
  const { kind, name: shown } = kindOf(name);
  const messages = figureOf(memberOf(stream.state, "messages"));
  const bytes = figureOf(memberOf(stream.state, "bytes"));
  const status = statusOf(stream);
  return {
    path: [name],
    name: shown,
    kind,
    // A bucket counts every revision and a store every part, so neither number is one of keys or objects.
    ...(kind === "stream" && messages !== undefined ? { rowCount: messages } : {}),
    ...(bytes === undefined ? {} : { sizeBytes: bytes }),
    ...(status === undefined ? {} : { status }),
  };
}

export async function listObjects(
  streams: Streams,
  reader: Reader,
  container: readonly string[],
  kind: string,
): Promise<readonly DatabaseObject[]> {
  requireRoot(container);
  return (await streams.list(reader)).entries.map(objectOf).filter((object) => object.kind === kind);
}

/** The type of each column whose cells are not text. */
const TYPES: Readonly<Record<string, string>> = {
  size: "integer",
  revisions: "integer",
  chunks: "integer",
  headers: "json",
  metadata: "json",
  deleted: "boolean",
};
const COLUMNS: Readonly<Record<ObjectKind, readonly string[]>> = {
  stream: MESSAGE_COLUMNS,
  bucket: KEY_COLUMNS,
  object_store: OBJECT_COLUMNS,
};
/** The columns every row has a value in. */
const FILLED: ReadonlySet<string> = new Set([
  "sequence",
  "time",
  "subject",
  "data",
  "size",
  "key",
  "name",
  "revisions",
]);

/** The columns of what a click on an object reads, the same for every object of its kind. */
function columnsOf(kind: ObjectKind): readonly ColumnSchema[] {
  return COLUMNS[kind].map((name, at) => ({
    name,
    type: Object.hasOwn(TYPES, name) ? (TYPES[name] as string) : "string",
    nullable: !(FILLED.has(name) && (name !== "size" || kind === "stream")),
    isPrimary: at === 0,
  }));
}

function detailOf(stream: string): ObjectDetail {
  return { path: [stream], columns: columnsOf(kindOf(stream).kind), indexes: [], foreignKeys: [] };
}

/** One object, which the server is asked for: a name in a path may be gone. */
export async function describeOne(reader: Reader, path: readonly string[]): Promise<ObjectDetail> {
  const stream = readPath(path);
  await reader.json({ name: "stream", stream });
  return detailOf(stream);
}

export async function describeAll(
  streams: Streams,
  reader: Reader,
  { container, kind, limit = MAX_DESCRIBED }: Omit<TreeDescribeManyRequest, "action">,
): Promise<ObjectDetailBatch> {
  requireRoot(container);
  const names = (await streams.list(reader)).entries.map(streamName).filter((name) => kindOf(name).kind === kind);
  const most = Math.min(limit, MAX_DESCRIBED);
  return {
    details: names.slice(0, most).map(detailOf),
    ...(names.length > most
      ? { truncated: { limit: most, reason: `The first ${most} of ${names.length} by name are described.` } }
      : {}),
  };
}
