/** Health, and the two panels the server's own answers fill. */
import type { DatabaseOverview, HealthInfo, TableStats } from "@libredb/provider-sdk/calls";
import { formatBytes } from "@libredb/provider-sdk/values";
import { figureOf, isObject, type JsonObject, memberOf } from "./answer";
import type { Reader } from "./client";
import { type Streams, streamName } from "./objects";
import { shownSentence } from "./shown";

const MAX_TABLES = 100;
/** An overview takes twelve figures: five of the account's own stand beside these. */
const MAX_TIERS = 7;
const MAX_TIER_NAME = 16;

export async function readHealth(reader: Reader): Promise<HealthInfo> {
  const { version } = await reader.greeting();
  const started = performance.now();
  await reader.ping();
  return {
    databaseSize: "N/A",
    cacheHitRatio: "N/A",
    slowQueries: [],
    activeSessions: [],
    description: `NATS ${version}`,
    roundTripMs: Math.round(performance.now() - started),
  };
}

type Metric = NonNullable<DatabaseOverview["metrics"]>[number];

const count = (value: number): string => value.toLocaleString("en-US");

/** A limit as it is shown. The server writes none as -1. */
function limitOf(from: unknown, name: string, shown: (value: number) => string): string | undefined {
  const value = figureOf(memberOf(memberOf(from, "limits"), name));
  return value === undefined ? undefined : value < 0 ? "no limit" : shown(value);
}

function usedOf(from: unknown, name: string): string | undefined {
  const value = figureOf(memberOf(from, name));
  return value === undefined ? undefined : formatBytes(value);
}

/** What the account uses, and its limits. Where it has tiers, each has limits of its own and the account's say nothing. */
function usage(account: JsonObject): readonly Metric[] {
  const tiers = isObject(account.tiers) ? Object.entries(account.tiers).slice(0, MAX_TIERS) : [];
  const limit = (name: string, shown: (value: number) => string) =>
    tiers.length > 0 ? undefined : limitOf(account, name, shown);
  const metrics: readonly (readonly [string, string, number | string | undefined])[] = [
    ["consumers", "Consumers", figureOf(account.consumers)],
    ["file-used", "File storage used", usedOf(account, "storage")],
    ["file-limit", "File storage limit", limit("max_storage", formatBytes)],
    ["memory-used", "Memory storage used", usedOf(account, "memory")],
    ["memory-limit", "Memory storage limit", limit("max_memory", formatBytes)],
    ["stream-limit", "Stream limit", limit("max_streams", count)],
    ["consumer-limit", "Consumer limit", limit("max_consumers", count)],
    ...tiers.map(([name, tier], at): readonly [string, string, string] => [
      `tier-${at + 1}-file`,
      `File storage of ${shownSentence(name.slice(0, MAX_TIER_NAME))}`,
      `${usedOf(tier, "storage") ?? "N/A"}, ${limitOf(tier, "max_storage", (value) => `limit ${formatBytes(value)}`) ?? "no limit"}`,
    ]),
  ];
  return metrics.flatMap(([id, label, value]) => (value === undefined ? [] : [{ id, label, value }]));
}

export async function readOverview(reader: Reader): Promise<DatabaseOverview> {
  const account = await reader.json({ name: "account" });
  const { version } = await reader.greeting();
  const figure = (name: string): number => figureOf(account[name]) ?? 0;
  const { api } = account;
  const requests: readonly Metric[] = [
    { id: "api-requests", label: "API requests", value: figureOf(memberOf(api, "total")) ?? 0 },
    { id: "api-errors", label: "API errors", value: figureOf(memberOf(api, "errors")) ?? 0 },
  ];
  const stored = figure("storage") + figure("memory");
  return {
    version,
    uptime: "N/A",
    maxConnections: 0,
    databaseSize: formatBytes(stored),
    databaseSizeBytes: stored,
    tableCount: figure("streams"),
    indexCount: 0,
    metrics: [...usage(account), ...requests],
  };
}

/** The streams with the most bytes. */
export async function readTables(streams: Streams, reader: Reader): Promise<readonly TableStats[]> {
  const { entries } = await streams.list(reader);
  return entries
    .map((stream) => {
      const bytes = figureOf(memberOf(stream.state, "bytes")) ?? 0;
      const size = formatBytes(bytes);
      return {
        schemaName: "",
        tableName: streamName(stream),
        rowCount: figureOf(memberOf(stream.state, "messages")) ?? 0,
        // A stream has no index, so both sizes are the same one; Studio shows the first.
        tableSize: size,
        tableSizeBytes: bytes,
        totalSize: size,
        totalSizeBytes: bytes,
      };
    })
    .sort((one, other) => other.totalSizeBytes - one.totalSizeBytes)
    .slice(0, MAX_TABLES);
}
