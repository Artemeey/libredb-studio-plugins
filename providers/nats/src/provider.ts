/**
 * The provider record of NATS: what JetStream stores, read and never consumed. This module holds the session, each
 * call's time and the one way a failure leaves; what a call asks for is in the module of its name.
 *
 * A session is one open: its client with at most two connections, which dial through the open's egress service, the
 * runs that are out, the pages a result can go on from and the last listing of the streams. A close ends the
 * connections and with them every request that waits.
 *
 * A request ends at the earliest of its own bound, the connection's statement timeout and the call's deadline, and
 * with the call, the session or a cancel. The later parts of a result are asked for within the time of the execute
 * call.
 */
import {
  type CallContext,
  CallRefusalError,
  type ExecuteAnswer,
  type ExecuteRequest,
  type MonitoringPanelAnswer,
  type MonitoringPanelRequest,
  type OpenAnswer,
  type OpenContext,
  type ProviderImpl,
  type ResultSource,
  type TreeAnswer,
  type TreeRequest,
} from "@libredb/provider-sdk/calls";
import { checkCautions } from "./cautions";
import { type Client, createClient, type Reader } from "./client";
import { type ConnectionOptions, readConnectionOptions } from "./connection-options";
import { toThrown } from "./errors";
import { runStatement } from "./execute";
import { readHealth, readOverview, readTables } from "./monitoring";
import { countObjects, createStreams, describeAll, describeOne, listObjects, type Streams } from "./objects";
import { createPositions, type Positions } from "./positions";
import { createRuns, type Runs } from "./runs";
import { readSource } from "./source";

/** The most one request takes, whatever its call allows, and the most one takes that only asks how the server is. */
const REQUEST_MS = 30_000;
const STATE_MS = 5_000;

export interface NatsSession {
  readonly client: Client;
  readonly options: ConnectionOptions;
  readonly runs: Runs;
  readonly positions: Positions;
  readonly streams: Streams;
  readonly statementTimeoutMs: number | undefined;
}

/** How long a request of a call may take from now on. */
function timeOf(ctx: CallContext, statementTimeoutMs: number | undefined, most: number): () => number {
  const bound = Math.min(most, statementTimeoutMs ?? most);
  return () => Math.min(bound, ctx.deadline - Date.now());
}

async function open(ctx: OpenContext): Promise<OpenAnswer<NatsSession>> {
  let client: Client | undefined;
  try {
    const options = readConnectionOptions(ctx);
    const { statementTimeoutMs, socketEgress } = ctx;
    client = createClient(options, socketEgress);
    await client.reader("browse", ctx.signal, timeOf(ctx, undefined, REQUEST_MS)).greeting();
    return {
      handle: {
        client,
        options,
        runs: createRuns(),
        positions: createPositions(),
        streams: createStreams(),
        statementTimeoutMs,
      },
    };
  } catch (error) {
    client?.close();
    throw toThrown(error);
  }
}

/** Does the work of a call that is not the editor's. */
async function call<T>(
  { client, statementTimeoutMs }: NatsSession,
  ctx: CallContext,
  work: (reader: Reader) => Promise<T>,
  most = REQUEST_MS,
): Promise<T> {
  try {
    return await work(client.reader("browse", ctx.signal, timeOf(ctx, statementTimeoutMs, most)));
  } catch (error) {
    throw toThrown(error);
  }
}

/** A result whose later pages fail as a call does. */
function thrownFrom(source: ResultSource): ResultSource {
  return Object.freeze({
    ...source,
    next: (limit: Parameters<ResultSource["next"]>[0]) =>
      source.next(limit).catch((error: unknown) => {
        throw toThrown(error);
      }),
  });
}

async function execute(
  { client, runs, positions, statementTimeoutMs }: NatsSession,
  { statement, page, runId }: ExecuteRequest,
  ctx: CallContext,
): Promise<ExecuteAnswer> {
  const started = performance.now();
  try {
    const run = runs.start(runId);
    const signal = AbortSignal.any([ctx.signal, run.signal]);
    const reader = client.reader("editor", signal, timeOf(ctx, statementTimeoutMs, REQUEST_MS));
    const answer = await runStatement({ reader, positions, run, statement, page });
    return {
      ...answer,
      results: answer.results.map(thrownFrom),
      executionTimeMs: Math.round(performance.now() - started),
    };
  } catch (error) {
    throw toThrown(error);
  }
}

function tree(session: NatsSession, request: TreeRequest, ctx: CallContext): Promise<TreeAnswer> {
  const { streams } = session;
  return call<TreeAnswer>(session, ctx, async (reader) => {
    switch (request.action) {
      case "containers":
        return { containers: [] };
      case "count":
        return { counts: await countObjects(streams, reader, request.container) };
      case "list":
        return { objects: await listObjects(streams, reader, request.container, request.kind) };
      case "describe":
        return { detail: await describeOne(reader, request.path) };
      case "describeMany":
        return describeAll(streams, reader, request);
    }
  });
}

function panel(
  session: NatsSession,
  request: MonitoringPanelRequest,
  ctx: CallContext,
): Promise<MonitoringPanelAnswer> {
  return call<MonitoringPanelAnswer>(session, ctx, async (reader) => {
    if (request.panel === "overview") return { overview: await readOverview(reader) };
    if (request.panel === "tables") return { tables: await readTables(session.streams, reader) };
    // The host sends only a panel the manifest offers, so another one is a caller that skipped that check.
    throw new CallRefusalError([{ rule: "request-panel-not-offered", pointer: "/panel" }]);
  });
}

export function natsProviderImpl(): ProviderImpl<NatsSession> {
  return {
    open,
    async close({ client }) {
      client.close();
    },
    health: (session, ctx) => call(session, ctx, readHealth, STATE_MS),
    console: {
      execute,
      cancel: async ({ runs }, { runId }) => ({ cancelled: runs.cancel(runId) }),
    },
    objects: {
      tree,
      source: (session, { path, kind }, ctx) => call(session, ctx, (reader) => readSource(reader, path, kind)),
    },
    monitoring: { panel },
    testConnection: {
      check: (session, ctx) =>
        call(session, ctx, async (reader) => ({ cautions: await checkCautions(reader, session.options) }), STATE_MS),
    },
  };
}
