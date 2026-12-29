/** TLS over real sockets, after the greeting and first, against certificates made for this run. */
import { beforeAll, describe, expect, test } from "bun:test";
import type { TlsSettings } from "@libredb/provider-sdk/calls";
import { loopbackEgress } from "../helpers/egress";
import type { Script } from "../helpers/nats-server";
import { callContext, openContext, refusalOf, served, SIGN_IN } from "../helpers/served";
import { scripted, until } from "../helpers/session";
import { makeTlsMaterial, type TlsMaterial } from "../helpers/tls-material";

let material: TlsMaterial;
beforeAll(() => {
  material = makeTlsMaterial();
});

const trusting = (more: Partial<TlsSettings> = {}): TlsSettings => ({
  mode: "verify-full",
  caCert: material.ca,
  ...more,
});

async function opening(script: Script, tls: TlsSettings, connection: Record<string, string> = {}) {
  const server = await scripted(script);
  const provider = served();
  const open = provider.open(
    openContext(server.port, { connection: { ...SIGN_IN, ...connection }, tls, egress: loopbackEgress() }),
  );
  return { server, provider, open };
}

describe.each(["after-greeting", "first"])("TLS %s", (tlsHandshake) => {
  const script = (more: Script = {}): Script => ({
    ...more,
    tls: { ...material.server, first: tlsHandshake === "first" },
  });

  test("carries the whole sign-in, and none of it goes in the clear", async () => {
    const { server, provider, open } = await opening(script(), trusting(), { tlsHandshake });
    const { handle } = await open;
    expect(server.signIns[0]).toMatchObject({ user: SIGN_IN.user, pass: SIGN_IN.password, tls_required: true });
    await provider.close(handle, callContext());
  });

  test("is refused by a certificate for another name or of an unknown authority, before the sign-in", async () => {
    for (const [tls, host] of [
      [trusting(), "nats.example.com"],
      [trusting({ caCert: material.otherCa }), "localhost"],
      [{ mode: "verify-system" }, "localhost"],
    ] as const) {
      // oxlint-disable-next-line no-await-in-loop -- each server is asked alone.
      const { server, open } = await opening(script(), tls, { tlsHandshake, host });
      // oxlint-disable-next-line no-await-in-loop -- as above.
      expect(await refusalOf(open)).toMatchObject({
        kind: "connection",
        message: `The certificate of ${host}:${server.port} could not be verified: check Host, and the CA certificate under SSL / TLS.`,
      });
      expect(server.signIns).toEqual([]);
    }
  });

  test("is encrypted and not checked where the mode is require", async () => {
    const { server, provider, open } = await opening(script(), { mode: "require" }, { tlsHandshake });
    await provider.close((await open).handle, callContext());
    expect(server.signIns).toHaveLength(1);
  });
});

test("a server that speaks no TLS after it offered it gets no sign-in", async () => {
  const { server, open } = await opening({ greeting: { tls_required: true } }, trusting());
  const refused = refusalOf(open);
  await until(() => server.received() !== "");
  server.send("+OK\r\nPING\r\n");
  expect(await refused).toMatchObject({
    kind: "connection",
    message: `The TLS handshake with 127.0.0.1:${server.port} failed: the server did not answer with TLS.`,
  });
  expect(server.signIns).toEqual([]);
  expect(server.received()).not.toContain(SIGN_IN.password);
});

test("a server that closes the connection in the handshake ends the open at once", async () => {
  const { server, open } = await opening({ greeting: { tls_required: true }, closesAtHello: true }, trusting());
  expect((await refusalOf(open)).message).toBe(
    `The TLS handshake with 127.0.0.1:${server.port} failed: the server closed it.`,
  );
});

test("a server that greets where TLS is expected first is told apart", async () => {
  const { server, open } = await opening({}, trusting(), { tlsHandshake: "first" });
  expect((await refusalOf(open)).message).toBe(
    "The server does not start with TLS. Set TLS handshake to after the greeting.",
  );
  expect(server.received()).not.toContain(SIGN_IN.password);
});

test("a second dial of the session is refused where the server offers TLS no more", async () => {
  let greets = 0;
  const greeting = {
    get tls_required() {
      greets += 1;
      return greets === 1;
    },
  };
  const { server, provider, open } = await opening({ greeting, tls: material.server }, trusting());
  const { handle } = await open;
  server.drop();
  await Bun.sleep(20);
  const refused = await refusalOf(provider.health?.(handle, callContext()));
  expect(refused.message).toBe("The server offers no TLS, and an SSL mode is set. Nothing of the sign-in was sent.");
  expect([server.connections, server.signIns.length]).toEqual([2, 1]);
  await provider.close(handle, callContext());
});
