/**
 * Lengths a server states, each in a process of its own with a limit on its memory and its time: what is stated takes
 * no memory, what is dropped is dropped as it comes, and what is kept stays within its bound.
 */
import { describe, expect, test } from "bun:test";
import type { Socket } from "node:net";
import path from "node:path";
import { runUnderNode } from "../helpers/node-child";
import type { SentRequest } from "../helpers/nats-server";
import { scripted } from "../helpers/session";

const CHILD = path.join(import.meta.dir, "..", "helpers", "bounds-child.ts");
const MIB = 1_048_576;
const BOUND_MS = 30_000;

async function child(name: string, port = 0): Promise<{ readonly outcome: string; readonly grew: number }> {
  return (await runUnderNode(CHILD, [name, String(port)], { heapMiB: 256, timeoutMs: 20_000 })) as never;
}

describe("a length a server states", () => {
  test.each([
    ["line", "The server sent a line that is too long.", 24],
    ["header", "The server sent headers that are too large.", 24],
    ["body", "The server sent a message that is too large.", 24],
    ["dropped", `${128 * MIB} 0 0`, 48],
    ["head", `${128 * MIB} 262144 256`, 48],
    ["stated", "open", 48],
  ])(
    "%s",
    async (name, outcome, most) => {
      const { grew, ...told } = await child(name);
      expect(told).toEqual({ outcome });
      expect(grew).toBeLessThan(most);
    },
    BOUND_MS,
  );
});

describe("an answer", () => {
  const CHUNK = Buffer.alloc(MIB, "a");

  /** Settles once what was written left, or the connection ended. */
  async function writable(socket: Socket): Promise<void> {
    const { promise, resolve } = Promise.withResolvers<void>();
    socket.once("drain", resolve).once("close", resolve);
    await promise;
    socket.off("drain", resolve).off("close", resolve);
  }

  /** Writes `head`, `size` bytes and `tail` in chunks, each once the one before it left. */
  async function pour({ socket }: SentRequest, head: string, size: number, tail: string): Promise<void> {
    socket.write(head);
    for (let left = size; left > 0; left -= CHUNK.length) {
      if (socket.destroyed) return;
      const part = CHUNK.subarray(0, Math.min(left, CHUNK.length));
      // oxlint-disable-next-line no-await-in-loop -- the test holds one chunk at a time.
      if (!socket.write(part)) await writable(socket);
    }
    if (!socket.destroyed) socket.write(tail);
  }

  test(
    "of 100 MiB of JSON is refused by its length, and none of it is kept",
    async () => {
      const server = await scripted({
        greeting: { auth_required: false },
        answers: async (request) => {
          await pour(request, `MSG ${request.reply} 1 ${100 * MIB}\r\n`, 100 * MIB, "\r\n");
          return undefined;
        },
      });
      const { outcome, grew } = await child("json", server.port);
      expect(outcome).toBe("The answer is larger than 32 MiB, the most one request may take.");
      expect(grew).toBeLessThan(100);
    },
    BOUND_MS,
  );

  test(
    "that holds a message of 32 MiB in base64 keeps the part a cell shows, about 1 MiB of the 43",
    async () => {
      const head = '{"message":{"subject":"a","seq":1,"data":"';
      const tail = '","time":"2026-12-01T00:00:00Z"}}';
      const base64 = Math.ceil((32 * MIB) / 3) * 4;
      const size = head.length + base64 + tail.length;
      const server = await scripted({
        greeting: { auth_required: false },
        answers: async (request) => {
          await pour(request, `MSG ${request.reply} 1 ${size}\r\n${head}`, base64 - 1, `=${tail}\r\n`);
          return undefined;
        },
      });
      const { outcome, grew } = await child("message", server.port);
      expect(outcome).toBe(`${32 * MIB} 262144 2026-12-01T00:00:00Z`);
      expect(grew).toBeLessThan(75);
    },
    BOUND_MS,
  );

  test(
    "counts among those of its call, which end at 256 MiB together, kept or not",
    async () => {
      const head = '{"message":{"subject":"a","seq":1,"data":"';
      const tail = '","time":"2026-12-01T00:00:00Z"}}';
      const base64 = 100 * MIB;
      const server = await scripted({
        greeting: { auth_required: false },
        answers: async (request) => {
          const size = head.length + base64 + tail.length;
          await pour(request, `MSG ${request.reply} 1 ${size}\r\n${head}`, base64, `${tail}\r\n`);
          return undefined;
        },
      });
      const { outcome } = await child("call", server.port);
      const each = 75 * MIB;
      expect(outcome).toBe(
        `${each} ${each} The answers to this call are larger than 256 MiB together. Lower the limit, or narrow what is read.`,
      );
    },
    BOUND_MS,
  );

  test(
    "of a batch ends where the server sends more than it was asked for",
    async () => {
      const server = await scripted({
        greeting: { auth_required: false },
        answers: async (request) => {
          for (let seq = 1; seq <= 400 && !request.socket.destroyed; seq += 1) {
            const header = `NATS/1.0\r\nNats-Stream: S\r\nNats-Subject: a\r\nNats-Sequence: ${seq}\r\nNats-Time-Stamp: t\r\n\r\n`;
            const line = `HMSG ${request.reply} 1 ${header.length} ${header.length + MIB}\r\n${header}`;
            // oxlint-disable-next-line no-await-in-loop -- the test holds one message at a time.
            await pour(request, line, MIB, "\r\n");
          }
          return undefined;
        },
      });
      const { outcome, grew } = await child("batch", server.port);
      expect(outcome).toBe("The answer is not one of NATS. Check Host and Port.");
      expect(grew).toBeLessThan(96);
    },
    BOUND_MS,
  );
});
