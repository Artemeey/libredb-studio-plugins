/** Test Connection's cautions: a connection that works, and what will not be there or may fail. */
import type { CheckCaution } from "@libredb/provider-sdk/calls";
import { type JsonObject, memberOf } from "./answer";
import type { Reader } from "./client";
import type { ConnectionOptions } from "./connection-options";
import { NatsError } from "./errors";
import { listStreams, streamName } from "./objects";
import { DOMAIN_UNKNOWN, JETSTREAM_NOT_ENABLED, JETSTREAM_NOT_READY, JETSTREAM_OFF } from "./refusals";
import { shownSentence } from "./shown";
import { NATS_READ_SUBJECTS, shownName, subjectsMeet } from "./subjects";
import { readsBatches, versionOf } from "./versions";

const NO_TIME = "Reading from a time needs NATS 2.11 or later.";
const NO_ACCOUNT = "This user may not read the account's limits.";
const NO_LIST = "This user may not list streams, so the tree stays empty. Name the stream in the request.";
const NO_STREAMS = "This account has no stream.";
const NOT_ANSWERED = "A node of the cluster does not answer, so the streams it holds alone are not shown.";
const NO_SIGN_IN = "The server asks for no sign-in, so everyone who reaches it may be able to read and change it.";
const SIGN_IN_NOT_ASKED =
  "The server did not ask for the sign-in of this connection, so it may take connections without one.";
const MAX_VERSION_SHOWN = 64;
const MAX_NAMED = 3;

/** The caution of `error`, or `error` itself where it is not about what the user will find missing. */
function cautionOf(error: unknown, permission: CheckCaution): CheckCaution {
  if (!(error instanceof NatsError)) throw error;
  if (error.kind === "permission") return permission;
  if (error.about === "off") {
    return error.message === DOMAIN_UNKNOWN
      ? { id: "domain-unknown", text: DOMAIN_UNKNOWN }
      : { id: "jetstream-off", text: JETSTREAM_OFF };
  }
  if (error.about === "not-enabled") return { id: "jetstream-not-enabled", text: JETSTREAM_NOT_ENABLED };
  if (error.about === "not-ready" || error.kind === "timeout") {
    return { id: "jetstream-not-ready", text: JETSTREAM_NOT_READY };
  }
  throw error;
}

function versionCautions(version: string): readonly CheckCaution[] {
  const read = versionOf(version);
  const tested = read !== undefined && read[0] === 2 && read[1] >= 11;
  const shown = version === "" ? "of an unknown version" : shownSentence(version.slice(0, MAX_VERSION_SHOWN));
  return [
    ...(tested
      ? []
      : [
          {
            id: "version-not-tested",
            text: `This server is NATS ${shown}. The provider has been tested with 2.11.17, 2.14.11 and 2.15.4.`,
          },
        ]),
    ...(readsBatches(version) ? [] : [{ id: "time-not-read", text: NO_TIME }]),
  ];
}

/** Where the server tells of each request of the API it answered, with the request and its answer. */
const API_AUDIT = "$JS.EVENT.ADVISORY.API";

/**
 * What this connection publishes to and is answered on, as patterns, and where the server tells of it. A request to a
 * domain also arrives under the API's own prefix there.
 */
function ownSubjects({ apiPrefix, inboxPrefix }: ConnectionOptions): readonly string[] {
  const reads = Object.values(NATS_READ_SUBJECTS).map(({ subject }) =>
    subject.replace("<stream>", "*").replace("<subject>", ">"),
  );
  const requests = ["$JS.API", apiPrefix].flatMap((prefix) => reads.map((subject) => `${prefix}.${subject}`));
  return [...requests, `${inboxPrefix}.${"0".repeat(22)}.*`, API_AUDIT];
}

/** Streams whose subjects take in what this connection sends or is answered. */
function storing(streams: readonly JsonObject[], options: ConnectionOptions): readonly CheckCaution[] {
  const own = ownSubjects(options);
  const names = streams
    .filter(({ config }) => {
      const subjects = memberOf(config, "subjects");
      return (
        Array.isArray(subjects) &&
        subjects.some((subject) => typeof subject === "string" && own.some((each) => subjectsMeet(subject, each)))
      );
    })
    .map(streamName);
  if (names.length === 0) return [];
  const more = names.length > MAX_NAMED ? ` and ${names.length - MAX_NAMED} more` : "";
  const text = `The subjects of ${names.slice(0, MAX_NAMED).map(shownName).join(", ")}${more} take in the requests of clients or their answers, so what Studio asks and is answered is stored there too.`;
  return [{ id: "stores-requests", text }];
}

async function jetStreamCautions(reader: Reader, options: ConnectionOptions): Promise<readonly CheckCaution[]> {
  const cautions: CheckCaution[] = [];
  try {
    await reader.json({ name: "account" });
  } catch (error) {
    const caution = cautionOf(error, { id: "account-not-read", text: NO_ACCOUNT });
    // Without JetStream there is no list to ask for either.
    if (caution.id !== "account-not-read") return [caution];
    cautions.push(caution);
  }
  try {
    const { entries, unanswered } = await listStreams(reader);
    if (unanswered > 0) cautions.push({ id: "streams-not-answered", text: NOT_ANSWERED });
    else if (entries.length === 0) cautions.push({ id: "no-streams", text: NO_STREAMS });
    cautions.push(...storing(entries, options));
  } catch (error) {
    cautions.push(cautionOf(error, { id: "streams-not-listed", text: NO_LIST }));
  }
  return cautions;
}

export async function checkCautions(reader: Reader, options: ConnectionOptions): Promise<readonly CheckCaution[]> {
  const { version, asksSignIn, asksCertificate } = await reader.greeting();
  const jetStream = await jetStreamCautions(reader, options);
  const signIn = (): readonly CheckCaution[] => {
    if (asksSignIn || asksCertificate) return [];
    return options.signIn === undefined
      ? [{ id: "no-sign-in-asked", text: NO_SIGN_IN }]
      : [{ id: "sign-in-not-asked", text: SIGN_IN_NOT_ASKED }];
  };
  return [...versionCautions(version), ...jetStream, ...signIn()];
}
