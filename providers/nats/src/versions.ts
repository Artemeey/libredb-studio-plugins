/** The server's version, as far as the package reads a stream differently by it. */

const VERSION = /^v?(\d{1,9})\.(\d{1,9})\.(\d{1,9})(?:[-+.].*)?$/;

/** The major and the minor number, or undefined where `text` is no version. */
export function versionOf(text: string): readonly [major: number, minor: number] | undefined {
  const [, major, minor] = VERSION.exec(text) ?? [];
  return major === undefined ? undefined : [Number(major), Number(minor)];
}

/** Whether the server reads batches and from a time, which it does from 2.11 on. A text that is no version may. */
export function readsBatches(text: string): boolean {
  const [major, minor] = versionOf(text) ?? [2, 11];
  return major > 2 || (major === 2 && minor >= 11);
}
