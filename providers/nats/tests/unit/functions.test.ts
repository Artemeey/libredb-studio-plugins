/** The requests Studio writes for a click, which its editor sends as they are: each must be one the package reads. */
import { describe, expect, test } from "bun:test";
import { natsRowActionRequest, natsSelectRequest, natsTableRequest } from "../../src/functions";
import { kindOf } from "../../src/kinds";
import { readRequest } from "../../src/request";

describe("a request written for an object", () => {
  test("reads the last messages of a stream, and what a bucket and a store hold", () => {
    expect(natsTableRequest(["ORDERS"])).toBe('{"messages": {"stream": "ORDERS", "from": "last", "limit": 50}}');
    expect(natsSelectRequest(["ORDERS"])).toBe('{"messages": {"stream": "ORDERS", "subject": ">", "from": "first"}}');
    for (const write of [natsTableRequest, natsSelectRequest]) {
      expect(write(["KV_app"])).toBe('{"keys": {"bucket": "app"}}');
      expect(write(["OBJ_files"])).toBe('{"objects": {"bucket": "files"}}');
    }
    expect(natsRowActionRequest(["ORDERS"], "subjects")).toBe('{"subjects": {"stream": "ORDERS"}}');
    expect(natsRowActionRequest(["ORDERS"], "consumers")).toBe('{"consumers": {"stream": "ORDERS"}}');
    expect(() => natsRowActionRequest(["ORDERS"], "delete")).toThrow("no such action");
    expect(() => natsRowActionRequest(["KV_app"], "subjects")).toThrow("no such action");
  });

  test("names the stream it was written for, whatever the name holds", () => {
    for (const name of ["a", 'a"b', "$&", "ünï", "a\u202eb", "a\u200bb", "KV_", "OBJ_", "kv_a", "🙂", "__proto__"]) {
      for (const text of [
        natsTableRequest([name]),
        natsSelectRequest([name]),
        natsRowActionRequest([name], "subjects"),
        natsRowActionRequest([name], "consumers"),
      ]) {
        expect(readRequest(text)).toMatchObject({ stream: name });
        expect(text).not.toMatch(/[\u200b\u202e\n]/);
      }
    }
  });
});

test("a stream is a bucket or a store by its prefix and a name behind it", () => {
  expect(["KV_a", "OBJ_a", "KV_", "OBJ_", "a", "kv_a", "KV_OBJ_a"].map(kindOf)).toEqual([
    { kind: "bucket", name: "a" },
    { kind: "object_store", name: "a" },
    { kind: "stream", name: "KV_" },
    { kind: "stream", name: "OBJ_" },
    { kind: "stream", name: "a" },
    { kind: "stream", name: "kv_a" },
    { kind: "bucket", name: "OBJ_a" },
  ]);
});
