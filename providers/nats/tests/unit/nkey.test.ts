import { describe, expect, test } from "bun:test";
import { createPublicKey, verify } from "node:crypto";
import { crc16, isUserSeed, signNonce, toBase32 } from "../../src/nkey";
import { makeSeed, seedOf } from "../helpers/keys";

const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

describe("a user's seed", () => {
  test("is read by its prefix and its checksum", () => {
    const seed = makeSeed();
    expect(seed).toMatch(/^SU[A-Z2-7]{56}$/);
    expect(isUserSeed(seed)).toBe(true);
    for (const kind of ["account", "operator", "server"] as const) expect(isUserSeed(makeSeed(kind))).toBe(false);
  });

  test("is refused with any one character changed, one more or one less", () => {
    const seed = makeSeed();
    for (let at = 0; at < seed.length; at += 1) {
      const other = ALPHABET[(ALPHABET.indexOf(seed[at] as string) + 1) % 32];
      expect(isUserSeed(seed.slice(0, at) + other + seed.slice(at + 1))).toBe(false);
    }
    for (const wrong of [`${seed}A`, seed.slice(1), seed.toLowerCase(), "", " ", "SU", `${seed.slice(0, -1)}!`]) {
      expect(isUserSeed(wrong)).toBe(false);
    }
  });

  test("signs a nonce so that its public key verifies it", () => {
    const { publicKey, signature } = signNonce(makeSeed(), "a-nonce");
    expect(publicKey).toMatch(/^U[A-Z2-7]{55}$/);
    let bits = "";
    for (const character of publicKey) bits += ALPHABET.indexOf(character).toString(2).padStart(5, "0");
    const bytes = Buffer.from((bits.match(/.{8}/g) ?? []).map((each) => Number.parseInt(each, 2)));
    expect(crc16(bytes.subarray(0, 33))).toBe(bytes.readUInt16LE(33));
    const key = createPublicKey({
      key: Buffer.concat([Buffer.from("302a300506032b6570032100", "hex"), bytes.subarray(1, 33)]),
      format: "der",
      type: "spki",
    });
    expect(verify(null, Buffer.from("a-nonce"), key, Buffer.from(signature, "base64url"))).toBe(true);
  });

  test("makes the key and the signature RFC 8032 states for its first secret", () => {
    const secret = Buffer.from("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60", "hex");
    const known = Buffer.from("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a", "hex");
    const { publicKey, signature } = signNonce(seedOf(secret), "");
    expect(publicKey.slice(0, 50)).toBe(toBase32(Buffer.concat([Buffer.from([160]), known])).slice(0, 50));
    expect(Buffer.from(signature, "base64url").toString("hex")).toStartWith("e5564300c360ac729086e2cc806e828a");
  });

  test("is asked for by nothing else", () => {
    expect(() => signNonce("SUA", "n")).toThrow("Not a user's seed");
  });
});

test("base32 and the checksum are the ones NATS writes", () => {
  expect(toBase32(Buffer.from("foobar"))).toBe("MZXW6YTBOI");
  expect(toBase32(Buffer.alloc(0))).toBe("");
  expect(crc16(Buffer.from("123456789"))).toBe(0x31c3);
});
