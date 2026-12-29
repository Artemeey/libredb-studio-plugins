/**
 * An operator, an account and users as the server's own tools write them: keys in their text form, and tokens signed
 * with them. All are made for one run.
 */
import { createPrivateKey, createPublicKey, randomBytes, sign } from "node:crypto";
import { crc16, toBase32 } from "../../src/nkey";
import { credsFile, seedOf } from "../helpers/keys";

const KINDS = { operator: 14 << 3, account: 0, user: 20 << 3 } as const;
const PKCS8 = Buffer.from("302e020100300506032b657004220420", "hex");
const NO_LIMITS = { subs: -1, data: -1, payload: -1 };
const HOUR = 3_600;

function publicKeyOf(kind: keyof typeof KINDS, key: Uint8Array): string {
  const body = Buffer.concat([Buffer.from([KINDS[kind]]), key]);
  const checksum = Buffer.alloc(2);
  checksum.writeUInt16LE(crc16(body));
  return toBase32(Buffer.concat([body, checksum]));
}

interface Key {
  readonly public: string;
  readonly seed: string;
  sign(claims: object): string;
}

function makeKey(kind: keyof typeof KINDS): Key {
  const secret = randomBytes(32);
  const key = createPrivateKey({ key: Buffer.concat([PKCS8, secret]), format: "der", type: "pkcs8" });
  const spki = createPublicKey(key).export({ format: "der", type: "spki" });
  const part = (value: object) => Buffer.from(JSON.stringify(value)).toString("base64url");
  return {
    public: publicKeyOf(kind, spki.subarray(-32)),
    seed: seedOf(secret, kind),
    sign(claims) {
      const text = `${part({ typ: "JWT", alg: "ed25519-nkey" })}.${part(claims)}`;
      return `${text}.${sign(null, Buffer.from(text), key).toString("base64url")}`;
    },
  };
}

export interface Operator {
  /** The part of the server's configuration that names the operator and its account. */
  readonly config: string;
  /** A user's public key for a server without an operator, and its seed. */
  readonly nkey: string;
  readonly nkeySeed: string;
  readonly creds: string;
  readonly expiredCreds: string;
}

export function makeOperator(): Operator {
  const [operator, account, user, single] = [makeKey("operator"), makeKey("account"), makeKey("user"), makeKey("user")];
  const now = Math.floor(Date.now() / 1_000);
  const claims = (by: Key, name: string, subject: string, nats: object, more = {}) =>
    by.sign({ jti: name, iat: now - HOUR, iss: by.public, name, sub: subject, ...more, nats: { ...nats, version: 2 } });
  const system = makeKey("account");
  const storage = { mem_storage: -1, disk_storage: -1, streams: -1, consumer: -1 };
  const limits = { ...NO_LIMITS, imports: -1, exports: -1, wildcards: true, conn: -1, leaf: -1 };
  const accountToken = ({ public: subject }: Key, more: object) =>
    claims(operator, "APP", subject, {
      type: "account",
      limits: { ...limits, ...more },
      default_permissions: { pub: {}, sub: {} },
    });
  const userToken = (more = {}) =>
    claims(account, "studio", user.public, { type: "user", pub: {}, sub: {}, ...NO_LIMITS }, more);
  return {
    config: `operator: ${claims(operator, "OP", operator.public, { type: "operator" })}
system_account: ${system.public}
resolver: MEMORY
resolver_preload: {
  ${account.public}: ${accountToken(account, storage)}
  ${system.public}: ${accountToken(system, {})}
}`,
    nkey: single.public,
    nkeySeed: single.seed,
    creds: credsFile(userToken(), user.seed),
    expiredCreds: credsFile(userToken({ exp: now - 60 }), user.seed),
  };
}
