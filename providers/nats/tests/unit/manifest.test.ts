/**
 * The manifest: that the SDK admits it and the record serves what it offers, that its grants say what the package does,
 * and that what it tells a user agrees with what the source refuses.
 */
import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { checkProviderModule, readFunctionSlots } from "@libredb/provider-sdk/calls";
import { composeEngineGrant } from "@libredb/provider-sdk/compose";
import { engineDigests } from "@libredb/provider-sdk/digests";
import { compileManifestValidator, type ProviderManifest } from "@libredb/provider-sdk/manifest";
import manifestJson from "../../libredb-provider.json" with { type: "json" };
import { readConnectionOptions } from "../../src/connection-options";
import { NATS_FUNCTIONS } from "../../src/functions";
import record from "../../src/index";
import { OBJECT_KINDS } from "../../src/kinds";
import * as subjects from "../../src/subjects";

const manifest = manifestJson as unknown as ProviderManifest;
const engine = manifest.engines[0] as ProviderManifest["engines"][number];

test("the SDK's validator admits it", () => {
  const schema = readFileSync(Bun.resolveSync("@libredb/provider-sdk/manifest.schema.json", import.meta.dir));
  expect(compileManifestValidator(schema).validate(manifestJson)).toMatchObject({ admitted: true });
});

test("the record serves what it offers, its functions included", () => {
  expect(checkProviderModule(record)).toEqual([]);
  const { names, unread } = readFunctionSlots(engine);
  expect(unread).toEqual([]);
  expect(names.map(({ name }) => name).sort()).toEqual(Object.keys(NATS_FUNCTIONS.nats).sort());
});

describe("the grants", () => {
  const { grants } = composeEngineGrant(engine.grants as NonNullable<typeof engine.grants>);

  test("open nothing to a machine, and state that nothing writes", () => {
    expect(grants).toMatchObject({
      writeReach: "none",
      exposable: false,
      statementRead: false,
      agentExecution: false,
      agentCredential: null,
      agentReadings: ["health"],
    });
    expect(engine.agent).toBeUndefined();
    expect(manifest.calls.agent).toBeUndefined();
  });

  test("hold the digests of the manifest's own data", () => {
    expect(grants).toMatchObject(engineDigests(engine));
  });

  test("prove the write path by a table that is there", () => {
    expect(engine.safeguards?.writePaths.editor).toEqual({
      reach: "absent",
      proof: { module: "src/subjects.ts", symbol: "NATS_READ_SUBJECTS" },
    });
    expect(subjects.NATS_READ_SUBJECTS).toBeDefined();
  });
});

test("the kinds of the tree are the ones the package tells apart", () => {
  expect(engine.objects?.objectKinds.map(({ id }) => id)).toEqual([...OBJECT_KINDS]);
});

describe("the dialog's rules take and refuse what the source does", () => {
  const VALUES = ["leaf", "a-b_c", "_INBOX", "_INBOX_studio", "a.b.c.d", "a.b.c.d.e", "a..b", ".a", "a.", "*", "a.>"];
  const MORE = ["a b", "é", "a\r\nb", "a\n", "x".repeat(64), "x".repeat(65), "x".repeat(128), "x".repeat(129)];
  for (const field of ["jetstreamDomain", "inboxPrefix"]) {
    test(field, () => {
      const rule = engine.connection.fieldRules?.find((each) => each.field === field) as {
        format: { pattern: { source: string }; sentence: string };
      };
      const pattern = new RegExp(rule.format.pattern.source);
      for (const value of [...VALUES, ...MORE]) {
        const taken = () => readConnectionOptions({ connection: { host: "localhost", [field]: value } as never });
        if (pattern.test(value)) expect(taken, value).not.toThrow();
        else expect(taken, value).toThrow(rule.format.sentence);
      }
    });
  }
});
