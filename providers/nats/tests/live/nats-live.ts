/**
 * The package against real servers: for each release it starts the servers of stack.ts, fills them (seed.ts), builds
 * the package, and runs the checks of checks.ts on the built bundle under Bun and under Node.js. It removes its
 * container at the end, also after a failure, and exits with 1 when a check failed.
 *
 * It needs Docker, openssl and `node` on the path, and takes about a minute for each release. Run it from the package:
 *   bun run live:nats                 every release of the manifest
 *   bun run live:nats -- 2.15.4       one of them, or 2.10.29, on which only what it refuses is checked
 * With `--capture` it also writes the fixtures the tests replay (captures.ts).
 */
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { build } from "esbuild";
import { buildPackage } from "../../build-steps.mjs";
import { capture } from "./captures";
import { seed } from "./seed";
import { startStack, stopStack, VERSIONS } from "./stack";

const asked = process.argv.slice(2).filter((argument) => !argument.startsWith("--"));
const scratch = mkdtempSync(join(tmpdir(), "nats-live-"));
let failed = false;
// An interrupted run leaves no server behind.
process.once("SIGINT", () => {
  stopStack();
  process.exit(130);
});
try {
  await buildPackage({ outdir: join(scratch, "out"), metafile: undefined });
  const bundle = join(scratch, "out", "dist", "index.mjs");
  // Node.js resolves no import of TypeScript without its extension, so the checks are one module for both runtimes.
  const checks = join(scratch, "checks.mjs");
  const entry = join(import.meta.dir, "checks.ts");
  await build({ entryPoints: [entry], bundle: true, platform: "node", format: "esm", outfile: checks });
  for (const version of asked.length === 0 ? VERSIONS : asked) {
    const dir = join(scratch, version);
    mkdirSync(dir);
    // oxlint-disable-next-line no-await-in-loop -- one release at a time.
    const stack = await startStack(version, dir);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    await seed(stack.ports.main, stack.ports.open);
    // oxlint-disable-next-line no-await-in-loop -- as above.
    if (process.argv.includes("--capture")) await capture(version, stack.ports.main);
    const input = join(scratch, `${version}.json`);
    writeFileSync(input, JSON.stringify({ bundle, ...stack }), { mode: 0o600 });
    for (const runtime of [process.execPath, "node"]) {
      const child = Bun.spawn([runtime, checks, input], {
        stdout: "inherit",
        stderr: "inherit",
        timeout: 180_000,
      });
      // oxlint-disable-next-line no-await-in-loop -- one runtime at a time, on one server.
      if ((await child.exited) !== 0) failed = true;
    }
    stopStack();
  }
} finally {
  stopStack();
  rmSync(scratch, { recursive: true, force: true });
}
process.exitCode = failed ? 1 : 0;
