/**
 * The requests Studio writes for an object of the tree, and the package's function table. A click on a stream reads
 * its last messages; a bucket and a store list what they hold.
 */
import { kindOf } from "./kinds";
import { shownSentence } from "./shown";

/** `name` in JSON's quotes, with each character that would be drawn as nothing or move the text written as its escape. */
const quoted = (name: string): string => shownSentence(JSON.stringify(name));

function listed(stream: string): string | undefined {
  const { kind, name } = kindOf(stream);
  if (kind === "stream") return undefined;
  return `{"${kind === "bucket" ? "keys" : "objects"}": {"bucket": ${quoted(name)}}}`;
}

export function natsTableRequest([stream = ""]: readonly string[]): string {
  return listed(stream) ?? `{"messages": {"stream": ${quoted(stream)}, "from": "last", "limit": 50}}`;
}

export function natsSelectRequest([stream = ""]: readonly string[]): string {
  return listed(stream) ?? `{"messages": {"stream": ${quoted(stream)}, "subject": ">", "from": "first"}}`;
}

/** The request of a row's action, called with an action the manifest states for the object's kind. */
export function natsRowActionRequest([stream = ""]: readonly string[], actionId: string): string {
  if ((actionId !== "subjects" && actionId !== "consumers") || kindOf(stream).kind !== "stream") {
    throw new Error("The tree of NATS has no such action for this object.");
  }
  return `{"${actionId}": {"stream": ${quoted(stream)}}}`;
}

/** The package's function table, by engine id and by the name the manifest states. */
export const NATS_FUNCTIONS = Object.freeze({
  nats: Object.freeze({ natsTableRequest, natsSelectRequest, natsRowActionRequest }),
});
