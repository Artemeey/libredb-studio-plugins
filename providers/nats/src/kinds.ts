/**
 * What a stream of the server is to a user, read from its name: a key-value bucket and an object store are streams
 * whose names start with `KV_` and `OBJ_`. The tree's path is the stream's own name, so a stream `config` and a bucket
 * `config` stay two objects.
 */
import { refusedBeforeSend } from "./errors";
import { refusesStreamName } from "./subjects";

export type ObjectKind = "stream" | "bucket" | "object_store";

const PREFIXES = { bucket: "KV_", object_store: "OBJ_" } as const;

export const OBJECT_KINDS: readonly ObjectKind[] = ["stream", "bucket", "object_store"];

export interface Named {
  readonly kind: ObjectKind;
  /** The name a user knows it by. */
  readonly name: string;
}

export function kindOf(stream: string): Named {
  for (const kind of ["bucket", "object_store"] as const) {
    const prefix = PREFIXES[kind];
    if (stream.startsWith(prefix) && stream.length > prefix.length) return { kind, name: stream.slice(prefix.length) };
  }
  return { kind: "stream", name: stream };
}

/** The stream that holds the bucket or the store `name`. */
export const streamOf = (kind: keyof typeof PREFIXES, name: string): string => PREFIXES[kind] + name;

/** The stream an object of the tree is. */
export function readPath(path: readonly string[]): string {
  const [stream, ...rest] = path;
  if (stream === undefined || rest.length > 0) {
    throw refusedBeforeSend("An object of NATS is named by its stream alone. Nothing was sent.");
  }
  const refusal = refusesStreamName(stream);
  if (refusal !== undefined) throw refusedBeforeSend(refusal);
  return stream;
}
