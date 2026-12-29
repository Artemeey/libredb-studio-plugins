/**
 * What each release answered to the requests of the package, and the calls those requests come from: the live check
 * makes the calls against a real server and writes the answers down (tests/live/captures.ts), and a test makes them
 * again against the answers.
 */
import { readFileSync } from "node:fs";
import path from "node:path";
import type { WireMessage } from "./nats-server";
import { callContext, readAll, type served } from "./served";

export const CAPTURED_VERSIONS = ["2.11.17", "2.14.11", "2.15.4"] as const;

/** A body is text, or base64 where its bytes are none. */
export type CapturedAnswer = { readonly header?: string } & ({ readonly body: string } | { readonly base64: string });
export type Captured = Readonly<Record<string, readonly CapturedAnswer[]>>;

export const FIXTURES = path.join(import.meta.dir, "..", "fixtures");
export const keyOf = ({ subject, payload }: { readonly subject: string; readonly payload: string }): string =>
  payload === "" ? subject : `${subject} ${payload}`;

export function captured(version: string): Captured {
  return JSON.parse(readFileSync(path.join(FIXTURES, `nats-${version}`, "answers.json"), "utf8")) as Captured;
}

export interface CapturedRefusals {
  readonly api: Readonly<Record<string, { readonly answers: readonly CapturedAnswer[] }>>;
  readonly errors: Readonly<Record<string, readonly string[]>>;
}

export function capturedRefusals(version: string): CapturedRefusals {
  return JSON.parse(readFileSync(path.join(FIXTURES, `nats-${version}`, "refusals.json"), "utf8")) as CapturedRefusals;
}

export function wireOf(answers: readonly CapturedAnswer[]): readonly WireMessage[] {
  return answers.map((answer) => ({
    ...(answer.header === undefined ? {} : { header: answer.header }),
    body: "base64" in answer ? Buffer.from(answer.base64, "base64") : answer.body,
  }));
}

export const REQUESTS: Readonly<Record<string, object>> = {
  orders: { messages: { stream: "ORDERS", limit: 20 } },
  "last of a subject": { messages: { stream: "ORDERS", subject: "orders.eu", from: "last", limit: 3 } },
  "from a time": { messages: { stream: "ORDERS", from: { time: "2026-01-01T00:00:00Z" }, limit: 2 } },
  "without direct reads": { messages: { stream: "PLAIN", subject: "plain.1", limit: 3 } },
  "large numbers": { messages: { stream: "HIGH" } },
  values: { messages: { stream: "EDGE" } },
  nothing: { messages: { stream: "EMPTY" } },
  "no stream": { messages: { stream: "NONE" } },
  subjects: { subjects: { stream: "ORDERS" } },
  consumers: { consumers: { stream: "WORK" } },
  keys: { keys: { bucket: "config" } },
  "no keys": { keys: { bucket: "none" } },
  history: { history: { bucket: "config", key: "app.gone" } },
  objects: { objects: { bucket: "files" } },
};

/** Every call Studio makes of the package, and what each came to, by its name. */
export async function everyCall(
  provider: ReturnType<typeof served>,
  handle: Awaited<ReturnType<ReturnType<typeof served>["open"]>>["handle"],
): Promise<Record<string, unknown>> {
  const told: Record<string, unknown> = {};
  const call = async (name: string, work: () => Promise<unknown> | undefined) => {
    told[name] = await (work() ?? Promise.reject(new Error(`${name} is not served`))).catch(
      ({ message }: Error) => message,
    );
  };
  const context = callContext();
  const tree = (request: object) => () => provider.objects?.tree?.(handle, request as never, context);
  await call("count", tree({ action: "count", container: [] }));
  for (const kind of ["stream", "bucket", "object_store"]) {
    // oxlint-disable-next-line no-await-in-loop -- one call after another, as they are written down.
    await call(`list ${kind}`, tree({ action: "list", container: [], kind }));
  }
  await call("describe", tree({ action: "describe", path: ["ORDERS"], kind: "stream" }));
  await call("source", () => provider.objects?.source?.(handle, { path: ["ORDERS"], kind: "stream" }, context));
  await call("overview", () => provider.monitoring?.panel?.(handle, { panel: "overview" }, context));
  await call("tables", () => provider.monitoring?.panel?.(handle, { panel: "tables" }, context));
  await call("check", () => provider.testConnection?.check?.(handle, context));
  for (const [name, request] of Object.entries(REQUESTS)) {
    const statement = JSON.stringify(request);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await call(name, async () => {
      const page = { limit: 500, offset: 0 };
      const answer = await provider.console?.execute?.(handle, { statement, page }, context);
      if (answer === undefined) throw new Error("execute is not served");
      return readAll(answer, 500);
    });
  }
  return told;
}
