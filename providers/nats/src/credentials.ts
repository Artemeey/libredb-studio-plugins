/**
 * What the user pasted under Credentials file or NKEY seed: the text of a `.creds` file, which holds a user's JWT and
 * seed between lines of dashes, or the seed alone. No refusal repeats a part of it.
 */
import { configError } from "./errors";
import { isUserSeed } from "./nkey";

export interface Credentials {
  readonly seed: string;
  /** The user's JWT, which a seed alone has none of. */
  readonly jwt?: string;
}

/** The longest text looked through. */
const MAX_BYTES = 65_536;
const JWT_BLOCK = "BEGIN NATS USER JWT";
const SEED_BLOCK = "BEGIN USER NKEY SEED";
const JWT_FORM = /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/;
/** A seed of another kind than a user's: an account's, an operator's, or a server's or cluster's. */
const OTHER_SEED = /^S[ACNOX][A-Z2-7]{56}$/;

const NEITHER =
  "This is neither a .creds file with a user JWT and a seed, nor a user seed that starts with SU. Nothing was sent.";
const NOT_A_USER = "This is the seed of an account or an operator. Studio needs a user's. Nothing was sent.";
const TOO_LONG = "Credentials file or NKEY seed is longer than 64 KiB. Nothing was sent.";

/** The one line that follows the line of dashes naming `block`, or undefined for none or several. */
function valueOf(lines: readonly string[], block: string): string | undefined {
  const starts = lines.flatMap((line, at) => (line.startsWith("-----") && line.includes(block) ? [at] : []));
  const [start, ...others] = starts;
  return start === undefined || others.length > 0 ? undefined : lines[start + 1];
}

function checkedSeed(seed: string | undefined): string {
  if (seed !== undefined && OTHER_SEED.test(seed)) throw configError(NOT_A_USER);
  if (seed === undefined || !isUserSeed(seed)) throw configError(NEITHER);
  return seed;
}

export function readCredentials(text: string): Credentials {
  if (Buffer.byteLength(text, "utf8") > MAX_BYTES) throw configError(TOO_LONG);
  const lines = text
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line !== "");
  const [only, ...others] = lines;
  if (others.length === 0) return { seed: checkedSeed(only) };
  const jwt = valueOf(lines, JWT_BLOCK);
  if (jwt === undefined || !JWT_FORM.test(jwt)) throw configError(NEITHER);
  return { jwt, seed: checkedSeed(valueOf(lines, SEED_BLOCK)) };
}
