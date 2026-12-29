/** Keys, tokens and credentials files made for one test run, in NATS's own form. */
import { generateKeyPairSync } from "node:crypto";
import { crc16, toBase32 } from "../../src/nkey";

const PREFIXES = { user: 20 << 3, account: 0, operator: 14 << 3, server: 13 << 3 } as const;

/** A seed of a key of `kind`, from a key made for this run. */
export function makeSeed(kind: keyof typeof PREFIXES = "user"): string {
  const der = generateKeyPairSync("ed25519").privateKey.export({ format: "der", type: "pkcs8" });
  return seedOf(der.subarray(-32), kind);
}

export function seedOf(secret: Uint8Array, kind: keyof typeof PREFIXES = "user"): string {
  const prefix = PREFIXES[kind];
  const body = Buffer.concat([Buffer.from([(18 << 3) | (prefix >> 5), (prefix & 31) << 3]), secret]);
  const checksum = Buffer.alloc(2);
  checksum.writeUInt16LE(crc16(body));
  return toBase32(Buffer.concat([body, checksum]));
}

const part = (value: unknown): string => Buffer.from(JSON.stringify(value)).toString("base64url");

/** A text shaped as a user's JWT, signed by nobody. */
export const makeJwt = (): string =>
  `${part({ typ: "JWT", alg: "ed25519-nkey" })}.${part({ name: "reader", nats: { type: "user" } })}.${Buffer.alloc(64, 7).toString("base64url")}`;

export const credsFile = (jwt: string, seed: string, end = "\n"): string =>
  [
    "-----BEGIN NATS USER JWT-----",
    jwt,
    "------END NATS USER JWT------",
    "",
    "************************* IMPORTANT *************************",
    "NKEY Seed printed below can be used to sign and prove identity.",
    "",
    "-----BEGIN USER NKEY SEED-----",
    seed,
    "------END USER NKEY SEED------",
    "",
  ].join(end);
