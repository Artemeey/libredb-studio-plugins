/**
 * What ended a TLS connection, read from the runtime's code.
 */
import { isTlsFailureCode } from "@libredb/provider-sdk/net";
import type { ConnectionOptions } from "./connection-options";
import { connectionError, NatsError } from "./errors";

/** What a server that does not speak TLS yet answers a TLS hello with, as Node and Bun name it. */
const PLAIN_CODES: ReadonlySet<string> = new Set([
  "EPROTO",
  "ERR_SSL_WRONG_VERSION_NUMBER",
  "ERR_SSL_PACKET_LENGTH_TOO_LONG",
]);

/** The server's word that it wants a client certificate, whose code the runtimes write differently. */
const asksForCertificate = (code: string): boolean => code.endsWith("ALERT_CERTIFICATE_REQUIRED");

/**
 * The failure of a TLS connection that ended with `code`, or undefined where the code is none of TLS. A verification
 * result is OpenSSL's own name of it, without an ERR_ prefix, and the check of the name has a code of its own; any
 * other is the two sides not agreeing.
 */
export function tlsFailure(options: ConnectionOptions, code: string): NatsError | undefined {
  if (asksForCertificate(code)) {
    return new NatsError(
      "authentication",
      "The server asks for a client certificate. Give one under SSL / TLS, with its key.",
    );
  }
  if (PLAIN_CODES.has(code)) {
    return connectionError(
      options.tlsFirst
        ? "The server does not start with TLS. Set TLS handshake to after the greeting."
        : `The TLS handshake with ${options.display} failed: the server did not answer with TLS.`,
    );
  }
  if (!isTlsFailureCode(code)) return undefined;
  if (code === "ERR_TLS_CERT_ALTNAME_INVALID" || !code.startsWith("ERR_")) {
    return connectionError(
      `The certificate of ${options.display} could not be verified: check Host, and the CA certificate under SSL / TLS.`,
    );
  }
  return connectionError(
    options.tls?.cert === undefined
      ? `The TLS handshake with ${options.display} failed: the server refused it. It may ask for a client certificate.`
      : `The TLS handshake with ${options.display} failed: the server refused it. Check the client certificate and its key.`,
  );
}
