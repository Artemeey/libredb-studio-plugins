/**
 * NATS's own form of an Ed25519 key: base32 of a prefix that names what the key is for, the 32 bytes of the key and a
 * CRC-16. The package reads a user's seed, and makes from it the public key and the signature of a server's nonce.
 */
import { createPrivateKey, createPublicKey, type KeyObject, sign } from "node:crypto";

const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
const SEED_PREFIX = 18 << 3;
const USER_PREFIX = 20 << 3;
/** A seed's bytes: two of prefix, the key's 32, and two of checksum. */
const SEED_BYTES = 36;
const SEED_CHARACTERS = Math.ceil((SEED_BYTES * 8) / 5);
/** The PKCS #8 bytes in front of an Ed25519 private key. */
const PKCS8_HEAD = Buffer.from("302e020100300506032b657004220420", "hex");

export function toBase32(bytes: Uint8Array): string {
  let bits = 0;
  let value = 0;
  let text = "";
  for (const byte of bytes) {
    value = (value << 8) | byte;
    for (bits += 8; bits >= 5; bits -= 5) text += ALPHABET[(value >>> (bits - 5)) & 31];
    value &= (1 << bits) - 1;
  }
  return bits === 0 ? text : text + ALPHABET[(value << (5 - bits)) & 31];
}

/** The bytes of `text`, or undefined where it is not how base32 writes any. */
function fromBase32(text: string): Buffer | undefined {
  let bits = 0;
  let value = 0;
  const bytes: number[] = [];
  for (const character of text) {
    const digit = ALPHABET.indexOf(character);
    if (digit === -1) return undefined;
    value = (value << 5) | digit;
    bits += 5;
    if (bits >= 8) {
      bits -= 8;
      bytes.push((value >>> bits) & 255);
    }
    value &= (1 << bits) - 1;
  }
  return value === 0 ? Buffer.from(bytes) : undefined;
}

/** CRC-16 with the polynomial 0x1021 from 0, the checksum of a key's text. */
export function crc16(bytes: Uint8Array): number {
  let crc = 0;
  for (const byte of bytes) {
    crc ^= byte << 8;
    for (let bit = 0; bit < 8; bit += 1) crc = crc & 0x8000 ? ((crc << 1) ^ 0x1021) & 0xffff : (crc << 1) & 0xffff;
  }
  return crc;
}

function privateKey(secret: Buffer): KeyObject {
  return createPrivateKey({ key: Buffer.concat([PKCS8_HEAD, secret]), format: "der", type: "pkcs8" });
}

/** The 32 secret bytes of a user's seed, or undefined where `seed` is not one. */
function secretOf(seed: string): Buffer | undefined {
  const bytes = seed.length === SEED_CHARACTERS ? fromBase32(seed) : undefined;
  if (bytes === undefined) return undefined;
  const body = bytes.subarray(0, -2);
  if (crc16(body) !== bytes.readUInt16LE(SEED_BYTES - 2)) return undefined;
  const [first = 0, second = 0] = body;
  const isUserSeed = (first & 0xf8) === SEED_PREFIX && (((first & 7) << 5) | (second >> 3)) === USER_PREFIX;
  return isUserSeed ? body.subarray(2) : undefined;
}

export const isUserSeed = (seed: string): boolean => secretOf(seed) !== undefined;

/** The public key of a seed `isUserSeed` took, as NATS writes it, and the signature of `nonce` with it. */
export function signNonce(seed: string, nonce: string): { readonly publicKey: string; readonly signature: string } {
  const secret = secretOf(seed);
  if (secret === undefined) throw new TypeError("Not a user's seed");
  const key = privateKey(secret);
  const raw = createPublicKey(key).export({ format: "der", type: "spki" }).subarray(-32);
  const body = Buffer.concat([Buffer.from([USER_PREFIX]), raw]);
  const checksum = Buffer.alloc(2);
  checksum.writeUInt16LE(crc16(body));
  return {
    publicKey: toBase32(Buffer.concat([body, checksum])),
    signature: sign(null, Buffer.from(nonce, "utf8"), key).toString("base64url"),
  };
}
