/**
 * What the server answers a request of the JetStream API with when it does not answer it, as the package's failure.
 */
import { figureOf, memberOf } from "./answer";
import { asSentence, NatsError } from "./errors";
import { serverText } from "./server-text";
import { shownSentence } from "./shown";
import { NATS_READ_SUBJECTS, type NatsRequest, shownName } from "./subjects";

/** The most of a server's text that is read, and the most that is shown. */
const MAX_READ = 65_536;
const MAX_SHOWN = 2_000;

const NO_MESSAGE = 10_037;
const NO_STREAM = 10_059;
const NOT_ENABLED = 10_039;
const NOT_READY = 10_008;

export const JETSTREAM_OFF =
  "JetStream is not running on this server, or in a domain of its own. Studio shows only what JetStream stores.";
export const DOMAIN_UNKNOWN = "No JetStream answers in this domain.";
export const JETSTREAM_NOT_ENABLED = "JetStream is not enabled for this account.";
export const JETSTREAM_NOT_READY = "JetStream does not answer now. The cluster may be without a leader.";

/** A text of the server's as a sentence quotes it: bounded, on one line, and withheld where it holds a secret. */
export function shownText(text: string, forms: readonly string[]): string {
  return shownSentence(serverText(text.slice(0, MAX_READ), forms).slice(0, MAX_SHOWN).toWellFormed());
}

/** Nobody took the request. */
export function noResponders(prefix: string): NatsError {
  return prefix === "$JS.API"
    ? new NatsError("database", JETSTREAM_OFF, "off")
    : new NatsError("database", DOMAIN_UNKNOWN, "off");
}

/** The server says that the user may not send `request`. */
export function mayNot(request: NatsRequest): NatsError {
  return new NatsError("permission", `This user may not ${NATS_READ_SUBJECTS[request.name].does}.`);
}

/** The failure an answer's `error` member states, or undefined where it says that no message is left. */
export function apiRefusal(error: unknown, request: NatsRequest, forms: readonly string[]): NatsError | undefined {
  const code = figureOf(memberOf(error, "err_code"));
  if (code === NO_MESSAGE) return undefined;
  if (code === NO_STREAM && "stream" in request) {
    return new NatsError("query", `The stream ${shownName(request.stream)} does not exist.`, "no-stream");
  }
  if (code === NOT_ENABLED) return new NatsError("database", JETSTREAM_NOT_ENABLED, "not-enabled");
  if (code === NOT_READY) return new NatsError("database", JETSTREAM_NOT_READY, "not-ready");
  const description = memberOf(error, "description");
  const words = typeof description === "string" && description !== "" ? description : "no reason was given";
  return new NatsError("database", asSentence(`The server refused the request: ${shownText(words, forms)}`));
}
