/**
 * The package's failures, each carrying the contract kind Studio answers it as, and the sentences more than one module
 * raises. No sentence repeats a text the user typed or the server sent unless the raising module says how it was
 * checked, since either may hold a secret or the value of a message.
 */
import { type ProviderErrorKind, providerError } from "@libredb/provider-sdk/errors";

/** The contract kinds the package raises. */
export type NatsErrorKind = Extract<
  ProviderErrorKind,
  | "database"
  | "config"
  | "connection"
  | "authentication"
  | "permission"
  | "query"
  | "offset-unsupported"
  | "refused-before-send"
  | "byte-budget-refusal"
  | "timeout"
  | "cancelled"
>;

/**
 * What a failure is about, where a caller words it for the name the user gave or tells it as a caution: a stream that
 * is not there, or JetStream not answering this account.
 */
export type NatsErrorAbout = "no-stream" | "off" | "not-enabled" | "not-ready";

/** A failure of this package. */
export class NatsError extends Error {
  constructor(
    readonly kind: NatsErrorKind,
    message: string,
    readonly about?: NatsErrorAbout,
  ) {
    super(message);
    this.name = "NatsError";
  }
}

export function configError(message: string): NatsError {
  return new NatsError("config", message);
}

export function connectionError(message: string): NatsError {
  return new NatsError("connection", message);
}

/** A request or a path refused before anything is sent; `sentence` says so itself. */
export function refusedBeforeSend(sentence: string): NatsError {
  return new NatsError("refused-before-send", sentence);
}

/** Bytes that are not the protocol's. The connection they came from is not used again. */
export function notNats(what = "The answer is not one of NATS. Check Host and Port."): NatsError {
  return connectionError(what);
}

/** Why `signal` stopped the work: the time of its call was over, or somebody stopped it. */
export function stopped(signal: AbortSignal): NatsError {
  const { name } = (signal.reason ?? {}) as { name?: unknown };
  return name === "TimeoutError"
    ? new NatsError("timeout", "The server did not answer within the time of the call.")
    : new NatsError("cancelled", "The run was stopped.");
}

export function noAnswerIn(timeoutMs: number): NatsError {
  const seconds = Math.max(1, Math.round(timeoutMs / 1_000));
  return new NatsError("timeout", `The server did not answer in ${seconds} second${seconds === 1 ? "" : "s"}.`);
}

export const NO_EGRESS_SERVICE =
  "This call carries no socket egress service, so the NATS provider dials nothing: Studio's host passes the service on every call.";

/** A text of the server's as a sentence another can follow. */
export function asSentence(text: string): string {
  return /[.!?)]$/.test(text) ? text : `${text}.`;
}

/** Whether `error` is the server's refusal of what the user may do. */
export function isPermissionRefusal(error: unknown): error is NatsError {
  return error instanceof NatsError && error.kind === "permission";
}

/** The refusals the open's egress service raised or handed a socket, which leave the package as the very object. */
const EGRESS_REFUSALS = new WeakSet<Error>();

export function recordEgressRefusal(error: Error): void {
  EGRESS_REFUSALS.add(error);
}

export function isEgressRefusal(error: unknown): error is Error {
  return error instanceof Error && EGRESS_REFUSALS.has(error);
}

/**
 * A failure as the record throws it: the package's own as the SDK's error of its kind, with the own failure as its
 * cause, and anything else as itself: a refusal of Studio's egress service, and a defect of the package.
 */
export function toThrown(error: unknown): unknown {
  if (!(error instanceof NatsError)) return error;
  const thrown = providerError(error.kind, {
    message: error.message,
    ...(error.kind === "refused-before-send" ? { outcome: "not-sent" as const } : {}),
  });
  Object.defineProperty(thrown, "cause", { value: error, writable: true, enumerable: false, configurable: true });
  return thrown;
}
