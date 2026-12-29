import { describe, expect, test } from "bun:test";
import { readCredentials } from "../../src/credentials";
import { credsFile, makeJwt, makeSeed } from "../helpers/keys";

const NEITHER =
  "This is neither a .creds file with a user JWT and a seed, nor a user seed that starts with SU. Nothing was sent.";

describe("what is pasted under Credentials file or NKEY seed", () => {
  test("is a seed, with whatever space around it", () => {
    const seed = makeSeed();
    for (const text of [seed, `  ${seed}\n`, `\r\n${seed}\r\n\r\n`]) expect(readCredentials(text)).toEqual({ seed });
  });

  test("is a credentials file, with the line ends of either system", () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    for (const end of ["\n", "\r\n"]) {
      expect(readCredentials(credsFile(jwt, seed, end))).toEqual({ jwt, seed });
      expect(readCredentials(`\n\n${credsFile(jwt, seed, end)}   `)).toEqual({ jwt, seed });
    }
  });

  test("is refused without a word of it where it is anything else", () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    const broken = `${seed.slice(0, -1)}${seed.endsWith("A") ? "B" : "A"}`;
    const file = credsFile(jwt, seed);
    for (const text of [
      "a secret of another kind",
      "/home/me/user.creds",
      broken,
      jwt,
      credsFile(jwt, broken),
      credsFile("no.jwt", seed),
      credsFile(jwt, seed) + credsFile(jwt, seed),
      `${jwt}\n${seed}`,
      file.slice(0, file.indexOf("-----BEGIN USER NKEY SEED")),
      file.slice(0, file.indexOf(seed)),
      file.slice(file.indexOf("-----BEGIN USER NKEY SEED")),
    ]) {
      const refused = () => readCredentials(text);
      expect(refused).toThrow(NEITHER);
    }
  });

  test("names the seed of an account or an operator as one", () => {
    const sentence = "This is the seed of an account or an operator. Studio needs a user's. Nothing was sent.";
    expect(() => readCredentials(makeSeed("account"))).toThrow(sentence);
    expect(() => readCredentials(makeSeed("operator"))).toThrow(sentence);
    expect(() => readCredentials(credsFile(makeJwt(), makeSeed("account")))).toThrow(sentence);
  });

  test("is looked through up to 64 KiB and no further", () => {
    const file = credsFile(makeJwt(), makeSeed());
    const filled = file + "\n".repeat(65_536 - file.length);
    expect(readCredentials(filled).jwt).toBeString();
    expect(() => readCredentials(`${filled}\n`)).toThrow(
      "Credentials file or NKEY seed is longer than 64 KiB. Nothing was sent.",
    );
  });
});
