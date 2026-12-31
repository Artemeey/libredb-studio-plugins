/**
 * An object's source: what the server itself says of its stream, as JSON. No text of it makes the stream again, and
 * nothing in it is a stored message.
 */
import { indentedJson, type ObjectSourceDocument, type ObjectSourcePart } from "@libredb/provider-sdk/calls";
import { type JsonObject, memberOf } from "./answer";
import type { Reader } from "./client";
import { isPermissionRefusal } from "./errors";
import { readPath } from "./kinds";

/** The most characters of one part, with its indentation or without. */
const MAX_SHOWN = 1_048_576;
const TOO_LONG = "This is longer than 1 MiB of JSON, the most that is shown.";
const STATED_WITH_STATE = ["cluster", "mirror", "sources"];

function rendered(id: string, label: string, value: unknown): ObjectSourcePart {
  const text = indentedJson(value, MAX_SHOWN);
  if (text.length > MAX_SHOWN) return { id, label, unavailable: TOO_LONG };
  return { id, label, text, language: "json", form: "partial", origin: "rendered" };
}

type Parts = ObjectSourceDocument["parts"];

/** What `work` reads as parts, or why the user may not read it. */
async function partsOf(
  id: string,
  label: string,
  work: () => Promise<Parts>,
): Promise<{ readonly parts: Parts; readonly refusal?: unknown }> {
  try {
    return { parts: await work() };
  } catch (error) {
    if (!isPermissionRefusal(error)) throw error;
    return { parts: [{ id, label, unavailable: error.message }], refusal: error };
  }
}

function stateOf(answer: JsonObject): JsonObject {
  const more = STATED_WITH_STATE.filter((name) => Object.hasOwn(answer, name)).map((name) => [name, answer[name]]);
  return { state: answer.state, ...Object.fromEntries(more) };
}

export async function readSource(reader: Reader, path: readonly string[], kind: string): Promise<ObjectSourceDocument> {
  const stream = readPath(path);
  const own = await partsOf("configuration", "Configuration", async () => {
    const answer = await reader.json({ name: "stream", stream });
    return [rendered("configuration", "Configuration", answer.config), rendered("state", "State", stateOf(answer))];
  });
  const consumers = await partsOf("consumers", "Consumers", async () => {
    const answer = await reader.json({ name: "consumers", stream, offset: 0 });
    const list = memberOf(answer, "consumers");
    const [listed, total] = [Array.isArray(list) ? list.length : 0, memberOf(answer, "total")];
    const more: ObjectSourcePart = {
      id: "more-consumers",
      label: "More consumers",
      unavailable: `The first ${listed} of ${String(total)} consumers are shown. A request {"consumers": ...} lists them all.`,
      statement: true,
    };
    return [
      rendered("consumers", "Consumers", list ?? []),
      ...(typeof total === "number" && total > listed ? [more] : []),
    ];
  });
  if (own.refusal !== undefined && consumers.refusal !== undefined) throw own.refusal;
  return { path, kind, parts: [...own.parts, ...consumers.parts] };
}
