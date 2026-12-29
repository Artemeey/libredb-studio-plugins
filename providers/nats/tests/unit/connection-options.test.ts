import { describe, expect, test } from "bun:test";
import type { ConnectionFieldValues } from "@libredb/provider-sdk/calls";
import { type ConnectionInput, readConnectionOptions } from "../../src/connection-options";
import { NatsError } from "../../src/errors";
import { credsFile, makeJwt, makeSeed } from "../helpers/keys";
import { makeTlsMaterial } from "../helpers/tls-material";

const read = (connection: Record<string, unknown>, more: Omit<ConnectionInput, "connection"> = {}) =>
  readConnectionOptions({ connection: { host: "localhost", ...connection } as ConnectionFieldValues, ...more });

function refusal(work: () => unknown): string {
  try {
    work();
  } catch (error) {
    expect(error).toBeInstanceOf(NatsError);
    expect((error as NatsError).kind).toBe("config");
    return (error as Error).message;
  }
  throw new Error("expected a refusal");
}

const PASSWORD = "a-password-of-a-test";
const CLEAR =
  "The sign-in would cross the network without TLS to a host that is not this machine. Choose an SSL mode under SSL / TLS, use an SSH tunnel, or tick Sign in without TLS. Nothing was sent.";

describe("the address", () => {
  test("is Host and Port, 4222 where none is given", () => {
    expect(read({})).toMatchObject({ host: "localhost", port: 4222, display: "localhost:4222", tls: null });
    expect(read({ port: "4333" }).port).toBe(4333);
    expect(read({ host: "::1" })).toMatchObject({ host: "::1", display: "[::1]:4222" });
  });

  test("is refused where it is no host, a pasted address with a sign-in among them, without its words", () => {
    for (const host of ["nats://user:hunter22@host:4222", "tls://host", "", "a b", "host/path", undefined, 7]) {
      expect(refusal(() => read({ host }))).not.toMatch(/hunter22|user:/);
    }
    expect(refusal(() => read({ port: 0 }))).toBeString();
    expect(refusal(() => read({ port: 65_536 }))).toBeString();
  });
});

describe("the sign-in", () => {
  test("is a user and a password, a token, a seed or a credentials file", () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    expect(read({}).signIn).toBeUndefined();
    expect(read({ user: "u", password: PASSWORD }).signIn).toEqual({ user: "u", password: PASSWORD });
    expect(read({ password: PASSWORD }).signIn).toEqual({ token: PASSWORD });
    expect(read({ privateKey: seed }).signIn).toEqual({ seed });
    expect(read({ privateKey: credsFile(jwt, seed) }).signIn).toEqual({ seed, jwt });
  });

  test("is refused where it is half of one or two at once", () => {
    const seed = makeSeed();
    expect(refusal(() => read({ user: "u" }))).toBe("User needs a password. Nothing was sent.");
    for (const more of [{ user: "u" }, { password: PASSWORD }, { user: "u", password: PASSWORD }]) {
      expect(refusal(() => read({ privateKey: seed, ...more }))).toBe(
        "Fill in either a credentials file or a user and password. Nothing was sent.",
      );
    }
    const long = "x".repeat(1_025);
    for (const each of [{ user: long, password: "p" }, { user: "u", password: long }, { password: long }]) {
      expect(refusal(() => read(each))).toBe("User and Password take at most 1,024 characters each. Nothing was sent.");
    }
  });

  test("has every secret of it among the forms a server's text is searched for", () => {
    const [jwt, seed] = [makeJwt(), makeSeed()];
    expect(read({ user: "u", password: PASSWORD }).secretForms).toContain(PASSWORD);
    expect(read({ user: "u", password: PASSWORD }).secretForms).not.toContain("u");
    expect(read({ password: PASSWORD }).secretForms).toContain(PASSWORD);
    expect(read({ privateKey: credsFile(jwt, seed) }).secretForms).toEqual(expect.arrayContaining([jwt, seed]));
    expect(read({}).secretForms).toEqual([]);
  });

  test("leaves only for this machine, over TLS, through a tunnel or with the user's word", () => {
    const seed = makeSeed();
    const forms = [
      { user: "u", password: PASSWORD },
      { password: PASSWORD },
      { privateKey: seed },
      { privateKey: credsFile(makeJwt(), seed) },
    ];
    for (const form of forms) {
      const far = { host: "nats.example.com", ...form };
      expect(refusal(() => read(far))).toBe(CLEAR);
      expect(refusal(() => read(far, { tls: { mode: "disable" } as never }))).toBe(CLEAR);
      expect(refusal(() => read({ ...far, allowInsecureAuth: "true" }))).toBe(CLEAR);
      expect(read({ ...far, allowInsecureAuth: true }).signIn).toBeDefined();
      expect(read(far, { tls: { mode: "require" } as never }).signIn).toBeDefined();
      expect(
        read({ ...form, host: "127.0.0.1" }, { tunnelFarEnd: { host: "nats.example.com", port: 4222 } }).signIn,
      ).toBeDefined();
      for (const host of ["localhost", "127.0.0.1", "127.9.9.9", "::1"]) {
        expect(read({ ...form, host }).signIn).toBeDefined();
      }
      for (const host of ["localhost.example.com", "128.0.0.1", "10.0.0.1", "::2", "0.0.0.0"]) {
        expect(refusal(() => read({ ...form, host }))).toBe(CLEAR);
      }
    }
    expect(read({ host: "nats.example.com" }).signIn).toBeUndefined();
  });
});

describe("TLS", () => {
  test("is what the SSL mode says, and is checked against the host the connection is for", () => {
    const of = (mode: string, more = {}) => read({ host: "nats.example.com" }, { tls: { mode, ...more } as never }).tls;
    expect(of("disable")).toBeNull();
    expect(of("require")).toEqual({ rejectUnauthorized: false, identity: "nats.example.com" });
    for (const mode of ["verify-system", "verify-ca", "verify-full"]) {
      expect(of(mode)).toEqual({ rejectUnauthorized: true, identity: "nats.example.com" });
    }
    const { ca, server } = makeTlsMaterial();
    expect(of("verify-full", { caCert: ca, clientCert: server.cert, clientKey: server.key })).toEqual({
      rejectUnauthorized: true,
      identity: "nats.example.com",
      ca: Buffer.from(ca),
      cert: Buffer.from(server.cert),
      key: Buffer.from(server.key),
    });
    const far = { tunnelFarEnd: { host: "Far.example.com.", port: 4222 }, tls: { mode: "verify-full" } as never };
    expect(read({ host: "127.0.0.1" }, far).tls?.identity).toBe("far.example.com");
    expect(read({ host: "::1" }, { tls: { mode: "require" } as never }).tls?.identity).toBe("::1");
  });

  test("is refused in a mode there is not, or with half of a client certificate", () => {
    expect(refusal(() => read({}, { tls: { mode: "prefer" } as never }))).toContain("ssl.mode");
    expect(refusal(() => read({}, { tls: { mode: "require", clientCert: "C" } as never }))).toContain(
      "both or neither",
    );
    expect(refusal(() => read({}, { tls: { mode: "constructor" } as never }))).toContain("ssl.mode");
  });

  test("starts with the first byte where the user says so, and only with an SSL mode", () => {
    const tls = { mode: "require" } as never;
    expect(read({ tlsHandshake: "first" }, { tls }).tlsFirst).toBe(true);
    for (const tlsHandshake of ["after-greeting", "", undefined]) {
      expect(read({ tlsHandshake }, { tls }).tlsFirst).toBe(false);
    }
    expect(refusal(() => read({ tlsHandshake: "first" }))).toContain("no SSL mode is set");
    expect(refusal(() => read({ tlsHandshake: "later" }, { tls }))).toBe(
      "TLS handshake is after-greeting or first. Nothing was sent.",
    );
  });
});

describe("the prefixes of the subjects", () => {
  test("are the server's own, or a domain's and the user's", () => {
    expect(read({})).toMatchObject({ apiPrefix: "$JS.API", inboxPrefix: "_INBOX" });
    expect(read({ jetstreamDomain: "leaf-1", inboxPrefix: "_INBOX.studio" })).toMatchObject({
      apiPrefix: "$JS.leaf-1.API",
      inboxPrefix: "_INBOX.studio",
    });
  });

  test("cannot be another subject", () => {
    for (const jetstreamDomain of ["a.b", "*", ">", "a b", "a\r\nPUB x 0", "é", "a".repeat(65), "$JS"]) {
      expect(refusal(() => read({ jetstreamDomain }))).toContain("JetStream domain takes");
    }
    for (const inboxPrefix of ["a..b", ".a", "a.", "*", "a.>", "a b", "a\r\n", "a.b.c.d.e", "a".repeat(129)]) {
      expect(refusal(() => read({ inboxPrefix }))).toContain("Inbox prefix takes");
    }
  });
});
