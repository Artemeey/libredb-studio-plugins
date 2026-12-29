/**
 * The package's structural rules, read from its source: one module opens sockets, one writes to them, one builds a
 * sign-in, one sends requests, and one puts a server's words into a sentence.
 */
import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

const ROOT = path.join(import.meta.dir, "..", "..", "src");

const MODULES = readdirSync(ROOT, { recursive: true, encoding: "utf8" })
  .map((name) => name.split(path.sep).join("/"))
  .filter((name) => name.endsWith(".ts"));

/** The source of a module without its comments, so that words in one are no use of what they name. */
function code(module: string): string {
  return readFileSync(path.join(ROOT, module), "utf8")
    .replaceAll(/\/\*[\s\S]*?\*\//g, "")
    .replaceAll(/^\s*\/\/.*$/gm, "");
}

const holding = (pattern: RegExp): string[] => MODULES.filter((module) => pattern.test(code(module))).toSorted();

test("the walk sees the package", () => {
  expect(MODULES).toContain("connection.ts");
  expect(MODULES.length).toBeGreaterThan(25);
});

test("only connection.ts opens a socket and writes to it", () => {
  expect(holding(/from "(?:node:)?(?:net|tls)"/)).toEqual(["connection.ts"]);
  expect(holding(/from "(?:node:)?(?:https?|http2|dns|dgram|child_process|fs)[/"]/)).toEqual([]);
  expect(holding(/\.write\(/)).toEqual(["connection.ts"]);
  expect(holding(/\bcreate(?:Byte|Text)Transport\b/)).toEqual([]);
});

test("the words of the protocol a client may send are these, and only one place writes a request", () => {
  expect(holding(/`PUB |"PUB /)).toEqual(["connection.ts"]);
  expect(holding(/HPUB|UNSUB|CREATE|\+ACK|\+NXT/)).toEqual([]);
  expect(holding(/\bwriteRequest\(/)).toEqual(["client.ts", "subjects.ts"]);
  expect(holding(/\bopenConnection\(/)).toEqual(["client.ts", "connection.ts"]);
});

test("the subjects of the API are written in the table alone", () => {
  expect(holding(/STREAM\.(?:LIST|INFO|MSG)|DIRECT\.GET|CONSUMER\.LIST/)).toEqual(["subjects.ts"]);
});

test("a server's words are read by the module that cleans them", () => {
  expect(holding(/\bserverText\(/)).toEqual(["refusals.ts", "server-text.ts"]);
});
