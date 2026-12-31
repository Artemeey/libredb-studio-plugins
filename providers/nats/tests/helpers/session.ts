/** An open connection of the served record to a scripted server that answers as JetStream, and its editor. */
import { afterEach } from "bun:test";
import type { PageBound } from "@libredb/provider-sdk/calls";
import { type JetStream, jetStream } from "./jetstream";
import { natsServer, type Script, type ScriptedServer } from "./nats-server";
import { callContext, openContext, type Opening, type ReadResult, readAll, served } from "./served";

export interface TestSession {
  readonly server: ScriptedServer;
  readonly model: JetStream;
  readonly provider: ReturnType<typeof served>;
  readonly handle: Awaited<ReturnType<ReturnType<typeof served>["open"]>>["handle"];
  /** Runs `request` as the editor does, and reads the rows of its page. */
  run(request: unknown, page?: PageBound, runId?: string, signal?: AbortSignal): Promise<ReadResult>;
  close(): Promise<void>;
  /** The subjects asked for, without the prefix of the API, since the last call of this. */
  asked(): readonly string[];
}

const ends: (() => Promise<unknown>)[] = [];

afterEach(async () => {
  await Promise.all(ends.splice(0).map((end) => end()));
});

/** Waits until `holds` answers true, which the time of the test bounds. */
export async function until(holds: () => boolean): Promise<void> {
  // oxlint-disable-next-line no-await-in-loop -- each look follows a pause.
  while (!holds()) await Bun.sleep(1);
}

/** Closes `server` after the test. */
export async function scripted(script: Script = {}): Promise<ScriptedServer> {
  const server = await natsServer(script);
  ends.push(() => server.close());
  return server;
}

/** The server answers as the model does, or as `script` says. */
export async function session(script: Script = {}, opening: Opening = {}): Promise<TestSession> {
  const model = jetStream();
  const server = await scripted({ answers: (request) => model.answers(request), ...script });
  const provider = served();
  const { handle } = await provider.open(openContext(server.port, opening));
  let isOpen = true;
  const close = async (): Promise<void> => {
    if (isOpen) await provider.close(handle, callContext());
    isOpen = false;
  };
  ends.push(close);
  let seen = 0;
  return {
    server,
    model,
    provider,
    handle,
    close,
    async run(request, page = { limit: 500, offset: 0 }, runId, signal) {
      const statement = typeof request === "string" ? request : JSON.stringify(request);
      const answer = await provider.console?.execute?.(
        handle,
        { statement, page, ...(runId === undefined ? {} : { runId }) },
        callContext(signal === undefined ? {} : { signal }),
      );
      if (answer === undefined) throw new Error("execute is not served");
      return readAll(answer, "unlimited" in page ? undefined : page.limit);
    },
    asked() {
      const subjects = server.requests.slice(seen).map(({ subject }) => subject.replace("$JS.API.", ""));
      seen = server.requests.length;
      return subjects;
    },
  };
}
