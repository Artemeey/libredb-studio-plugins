/**
 * The connection's fields as the client dials them: the address, its TLS, the sign-in, and the two prefixes of the
 * subjects. Everything a connection is refused for is refused here, before a socket exists, and no refusal repeats a
 * value.
 *
 * Every rule about the host reads the address the connection is for: through an SSH tunnel the dialled host is this
 * machine, and the certificate is the far end's.
 */
import type { ConnectionFieldValues, TlsSettings, TunnelFarEnd } from "@libredb/provider-sdk/calls";
import { type TlsMaterial, validateHost, validatePort } from "@libredb/provider-sdk/net";
import { readCredentials } from "./credentials";
import { configError } from "./errors";
import { plaintextRefused } from "./plaintext";
import { secretForms } from "./server-text";

const DEFAULT_PORT = 4222;

export interface ConnectionInput {
  readonly connection: ConnectionFieldValues;
  readonly tls?: TlsSettings | undefined;
  readonly tunnelFarEnd?: TunnelFarEnd | undefined;
}

export type SignIn =
  | { readonly user: string; readonly password: string }
  | { readonly token: string }
  | { readonly seed: string; readonly jwt?: string };

export interface ConnectionOptions {
  /** The host a socket dials, an IPv6 literal without brackets. */
  readonly host: string;
  readonly port: number;
  /** "{host}:{port}", IPv6 in brackets. */
  readonly display: string;
  readonly tls: TlsMaterial | null;
  /** Whether TLS starts with the first byte, and not after the server's greeting. */
  readonly tlsFirst: boolean;
  readonly signIn: SignIn | undefined;
  /** What the subjects of the JetStream API start with. */
  readonly apiPrefix: string;
  /** What the subjects of the answers start with. */
  readonly inboxPrefix: string;
  /** Every form of the sign-in's secrets a server's text is searched for before it is quoted. */
  readonly secretForms: readonly string[];
}

const DOMAIN = /^[A-Za-z0-9_-]{1,64}$/;
const INBOX = /^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){0,3}$/;
const MAX_INBOX = 128;
const DEFAULT_INBOX = "_INBOX";
/** The longest user, password or token, so that the line that signs in stays within what a server reads. */
const MAX_SIGN_IN = 1_024;

const NOT_ALONE = "User needs a password. Nothing was sent.";
const ONE_SIGN_IN = "Fill in either a credentials file or a user and password. Nothing was sent.";
const TOO_LONG = "User and Password take at most 1,024 characters each. Nothing was sent.";
const DOMAIN_FORM = "JetStream domain takes 1 to 64 letters, digits, - and _. Nothing was sent.";
const INBOX_FORM =
  "Inbox prefix takes one to four parts of letters, digits, - and _ joined by dots, at most 128 characters. Nothing was sent.";
const HANDSHAKE_FORM = "TLS handshake is after-greeting or first. Nothing was sent.";
const FIRST_NEEDS_TLS =
  "TLS handshake is set to first, and no SSL mode is set. Choose one under SSL / TLS. Nothing was sent.";
const PLAINTEXT =
  "The sign-in would cross the network without TLS to a host that is not this machine. Choose an SSL mode under SSL / TLS, use an SSH tunnel, or tick Sign in without TLS. Nothing was sent.";
const INVALID_SSL_MODE = "Invalid ssl.mode: expected disable, require, verify-system, verify-ca or verify-full";
const CLIENT_PAIR = "Invalid ssl.clientCert and ssl.clientKey: give both or neither";

function text(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function signInOf(connection: ConnectionFieldValues): SignIn | undefined {
  const [user, password, pasted] = [connection.user, connection.password, connection.privateKey].map(text) as [
    string,
    string,
    string,
  ];
  if (pasted.trim() !== "") {
    if (user !== "" || password !== "") throw configError(ONE_SIGN_IN);
    return readCredentials(pasted);
  }
  if (user.length > MAX_SIGN_IN || password.length > MAX_SIGN_IN) throw configError(TOO_LONG);
  if (user === "") return password === "" ? undefined : { token: password };
  if (password === "") throw configError(NOT_ALONE);
  return { user, password };
}

function secretsOf(signIn: SignIn | undefined): readonly string[] {
  if (signIn === undefined) return [];
  if ("token" in signIn) return [signIn.token];
  if ("password" in signIn) return [signIn.password];
  return signIn.jwt === undefined ? [signIn.seed] : [signIn.seed, signIn.jwt];
}

function apiPrefixOf(value: unknown): string {
  const domain = text(value);
  if (domain === "") return "$JS.API";
  if (!DOMAIN.test(domain)) throw configError(DOMAIN_FORM);
  return `$JS.${domain}.API`;
}

function inboxPrefixOf(value: unknown): string {
  const prefix = text(value);
  if (prefix === "") return DEFAULT_INBOX;
  if (prefix.length > MAX_INBOX || !INBOX.test(prefix)) throw configError(INBOX_FORM);
  return prefix;
}

function tlsFirstOf(value: unknown): boolean {
  const word = text(value);
  if (word !== "" && word !== "after-greeting" && word !== "first") throw configError(HANDSHAKE_FORM);
  return word === "first";
}

/** Whether each SSL mode checks the server's certificate, null for no TLS: Studio's rule for a mode. */
const VERIFY_BY_MODE: Readonly<Record<string, boolean | null>> = Object.freeze({
  disable: null,
  require: false,
  "verify-system": true,
  "verify-ca": true,
  "verify-full": true,
});

/** A PEM field as bytes; an empty field is left out, because a cleared form field is no certificate. */
function pem(name: "ca" | "cert" | "key", value: string | undefined): Partial<TlsMaterial> {
  return value === undefined || value === "" ? {} : { [name]: Buffer.from(value, "utf8") };
}

/** The TLS an SSL mode yields, checked against `identity`, or null for none. */
function tlsMaterial(settings: TlsSettings | undefined, identity: string): TlsMaterial | null {
  if (settings === undefined) return null;
  const verify = Object.hasOwn(VERIFY_BY_MODE, settings.mode) ? VERIFY_BY_MODE[settings.mode] : undefined;
  if (verify === undefined) throw configError(INVALID_SSL_MODE);
  if (verify === null) return null;
  const pair = { ...pem("cert", settings.clientCert), ...pem("key", settings.clientKey) };
  if (Object.keys(pair).length === 1) throw configError(CLIENT_PAIR);
  return {
    rejectUnauthorized: settings.rejectUnauthorized ?? verify,
    ...pem("ca", settings.caCert),
    ...pair,
    identity,
  };
}

const unbracketed = (host: string): string => host.replace(/^\[(.*)\]$/, "$1");

export function readConnectionOptions(input: ConnectionInput): ConnectionOptions {
  const { connection, tls: settings, tunnelFarEnd } = input;
  const signIn = signInOf(connection);
  const host = validateHost(connection.host, configError);
  const port = validatePort(connection.port ?? DEFAULT_PORT, configError);
  // Without the root's dot, which names the same host and which a certificate does not write.
  const farEnd = (tunnelFarEnd === undefined ? host : validateHost(tunnelFarEnd.host, configError)).replace(/\.$/, "");
  const tls = tlsMaterial(settings, unbracketed(farEnd));
  const tlsFirst = tlsFirstOf(connection.tlsHandshake);
  if (tlsFirst && tls === null) throw configError(FIRST_NEEDS_TLS);
  const apiPrefix = apiPrefixOf(connection.jetstreamDomain);
  const inboxPrefix = inboxPrefixOf(connection.inboxPrefix);
  const tunnelled = tunnelFarEnd !== undefined;
  const consented = connection.allowInsecureAuth === true;
  if (signIn !== undefined && plaintextRefused({ host, tls: tls !== null, tunnelled, consented })) {
    throw configError(PLAINTEXT);
  }
  return {
    host: unbracketed(host),
    port,
    display: `${host}:${port}`,
    tls,
    tlsFirst,
    signIn,
    apiPrefix,
    inboxPrefix,
    secretForms: secretForms(secretsOf(signIn)),
  };
}
