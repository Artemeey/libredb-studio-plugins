/** Every call Studio makes, answered as each release answered it, which must come to the same on all of them. */
import { describe, expect, test } from "bun:test";
import { CAPTURED_VERSIONS, captured, everyCall, keyOf, REQUESTS, wireOf } from "../helpers/captured";
import { session } from "../helpers/session";

type Told = Record<string, Record<string, unknown>>;

async function told(version: string): Promise<Told> {
  const answers = captured(version);
  const { provider, handle } = await session({
    greeting: { version },
    answers: (request) => {
      const known = answers[keyOf(request)];
      if (known === undefined) throw new Error(`nothing was captured for ${keyOf(request)}`);
      return wireOf(known);
    },
  });
  return (await everyCall(provider, handle)) as Told;
}

const rowsOf = (of: Told, name: string) => of[name]?.rows as Record<string, unknown>[];

describe.each(CAPTURED_VERSIONS)("NATS %s", (version) => {
  test("answers every call, a stream that is not there in words", async () => {
    const calls = await told(version);
    expect(calls["no stream"]).toBe('The stream "NONE" does not exist.' as never);
    const texts = Object.entries(calls).filter(([, answer]) => typeof answer === "string");
    expect(texts.map(([name]) => name)).toEqual(["no stream"]);
    expect(calls.check).toEqual({ cautions: [] });
    expect(calls.count).toEqual({
      counts: { stream: { count: 9 }, bucket: { count: 2 }, object_store: { count: 1 } },
    });
    expect(calls.overview?.overview).toMatchObject({ version, tableCount: 12 });
  });

  test("answers each request of the editor with its rows", async () => {
    const calls = await told(version);
    const first = (name: string) => rowsOf(calls, name).map((row) => Object.values(row)[0]);
    const range = (from: number, count: number) => Array.from({ length: count }, (_, at) => String(from + at));
    expect(first("orders")).toEqual(["1", "2", ...range(6, 18)]);
    expect(first("last of a subject")).toEqual(["994", "997", "1000"]);
    expect(first("from a time")).toEqual(["1", "2"]);
    expect(first("without direct reads")).toEqual(["1", "5", "9"]);
    expect(first("large numbers")).toEqual(["9007199254740993", "9007199254740994", "9007199254740995"]);
    expect(rowsOf(calls, "values").map(({ encoding }) => encoding)).toEqual([
      "utf8",
      "utf8",
      "base64",
      null,
      "utf8",
      "utf8",
      "utf8",
    ]);
    expect([rowsOf(calls, "nothing"), rowsOf(calls, "no keys")]).toEqual([[], []]);
    expect(first("subjects")).toEqual(["orders.asia", "orders.eu", "orders.us"]);
    expect(rowsOf(calls, "consumers")).toMatchObject([{ name: "worker", ack_pending: 1, pending: 19 }]);
    expect(first("keys")).toEqual(["app.gone", "app.limit", "app.name", "app.purged", "json", "odd/key=1_-x"]);
    expect(rowsOf(calls, "history").map(({ operation }) => operation)).toEqual(["put", "delete"]);
    expect(first("objects").toSorted()).toEqual(["alias", "folder/größe 1.bin", "gone.txt", "readme.txt"]);
    expect(Object.keys(REQUESTS).filter((name) => !(name in calls))).toEqual([]);
  });
});

test("the releases answer the editor alike but for the times", async () => {
  const [one, ...others] = await Promise.all(CAPTURED_VERSIONS.map(told));
  const timeless = (calls: Told | undefined) =>
    Object.keys(REQUESTS).map((name) =>
      JSON.stringify(calls?.[name])?.replaceAll(/"\d{4}-\d\d-\d\dT[^"]*Z"/g, '"a time"'),
    );
  for (const other of others) expect(timeless(other)).toEqual(timeless(one));
});
