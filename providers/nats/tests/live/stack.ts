/**
 * The live check's server: one container of one release, pinned by digest, in which one nats-server process stands for
 * each form of sign-in, with ports that Docker chooses on this machine alone. Its keys, tokens and certificates are
 * made for the run. Everything it starts is removed by `stopStack`, also after a failed start.
 */
import { execFileSync } from "node:child_process";
import { chmodSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { makeOperator } from "./operator";

/** The releases of the manifest, and one below them whose refusals are checked. */
const DIGESTS: Readonly<Record<string, string>> = {
  "2.10.29": "sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927",
  "2.11.17": "sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00",
  "2.14.11": "sha256:072b45f71237871f0e79137aadfcf3bec7b43dec8419f8aa3318f54f9b78c055",
  "2.15.4": "sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523",
};
export const VERSIONS = ["2.15.4", "2.14.11", "2.11.17"];

/** Another prefix lets two runs share one machine. */
const NAME = `${process.env.LIBREDB_LIVE_NATS_PREFIX ?? "libredb-nats-live"}-server`;
const START_TIMEOUT_MS = 20_000;

const READS = ["INFO", "STREAM.LIST", "STREAM.INFO.*", "STREAM.MSG.GET.*", "DIRECT.GET.>", "CONSUMER.LIST.*"];
const allowed = (names: readonly string[], inbox = "_INBOX.>") =>
  `permissions { publish { allow: [${names.map((name) => `"$JS.API.${name}"`).join(", ")}] }, subscribe { allow: ["${inbox}"] } }`;
const user = (name: string, more = "") =>
  `{ user: ${name}, password: "live-${name}"${more === "" ? "" : `, ${more}`} }`;
const TLS = `cert_file: "/live/server.pem", key_file: "/live/server.key", ca_file: "/live/ca.pem", timeout: 5`;
const ADMIN = `authorization { user: admin, password: "live-admin" }`;

/** The configuration of each process, by its name, which is also its server's. */
const SERVERS = {
  main: (nkey: string) => `
accounts {
  APP { jetstream: enabled, users: [
    ${user("admin")}, { nkey: ${nkey} }
    ${user("reader", allowed(READS))}
    ${user("one", allowed(["STREAM.INFO.ORDERS", "DIRECT.GET.ORDERS", "STREAM.MSG.GET.ORDERS"]))}
    ${user("inbox", allowed(READS, "_INBOX_live.>"))}
  ] }
  SECOND { jetstream: enabled, users: [ ${user("second")} ] }
  WITHOUT { users: [ ${user("without")} ] }
}`,
  token: () => `authorization { token: "live-token" }`,
  open: () => "",
  guest: () => `accounts { APP { jetstream: enabled, users: [ ${user("admin")} ] } }\nno_auth_user: admin`,
  tls: () => `tls { ${TLS} }\n${ADMIN}`,
  first: () => `tls { ${TLS}, handshake_first: true }\n${ADMIN}`,
  mapped: () => `tls { ${TLS}, verify_and_map: true }\nauthorization { users: [ { user: "studio@example.test" } ] }`,
  off: () => ADMIN,
  operator: () => "",
} as const;
export type ServerName = keyof typeof SERVERS;
const NAMES = Object.keys(SERVERS) as readonly ServerName[];
const portOf = (name: ServerName): number => 4_222 + NAMES.indexOf(name);

export interface Stack {
  readonly version: string;
  readonly ports: Readonly<Record<ServerName, number>>;
  readonly ca: string;
  readonly otherCa: string;
  readonly clientCert: string;
  readonly clientKey: string;
  readonly nkeySeed: string;
  readonly creds: string;
  readonly expiredCreds: string;
}

const docker = (...args: string[]): string => execFileSync("docker", args, { encoding: "utf8" });

export function stopStack(): void {
  try {
    execFileSync("docker", ["rm", "--force", "--volumes", NAME], { stdio: "ignore" });
  } catch {
    // Removing what is not there is what a first start and a second stop do.
  }
}

/** Two authorities, and a certificate of the first for the server and for a client. */
function makeCertificates(dir: string): Pick<Stack, "ca" | "otherCa" | "clientCert" | "clientKey"> {
  const openssl = (...args: string[]) => execFileSync("openssl", args, { cwd: dir, encoding: "utf8", stdio: "pipe" });
  const key = (name: string) => ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-keyout", name];
  for (const name of ["ca", "other"]) {
    openssl("req", "-x509", ...key(`${name}.key`), "-out", `${name}.pem`, "-days", "2", "-subj", `/CN=live ${name}`);
  }
  const names = { server: "DNS:localhost,IP:127.0.0.1", client: "email:studio@example.test" };
  for (const [name, alternative] of Object.entries(names)) {
    openssl("req", ...key(`${name}.key`), "-out", `${name}.csr`, "-subj", `/CN=${name}`);
    writeFileSync(join(dir, "extension"), `subjectAltName=${alternative}\n`);
    const signed = ["-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days", "2", "-extfile", "extension"];
    openssl("x509", "-req", "-in", `${name}.csr`, ...signed, "-out", `${name}.pem`);
  }
  const read = (name: string) => openssl(name.endsWith("key") ? "pkey" : "x509", "-in", name);
  return {
    ca: read("ca.pem"),
    otherCa: read("other.pem"),
    clientCert: read("client.pem"),
    clientKey: read("client.key"),
  };
}

/** Starts the release `version`, with what it needs in `dir`. */
export async function startStack(version: string, dir: string): Promise<Stack> {
  const digest = DIGESTS[version];
  if (digest === undefined) throw new Error(`no image is pinned for NATS ${version}`);
  stopStack();
  const certificates = makeCertificates(dir);
  const operator = makeOperator();
  for (const name of NAMES) {
    const store =
      name === "off" ? "" : `jetstream { store_dir: "/data/${name}"${name === "open" ? ", domain: live" : ""} }`;
    const own = name === "operator" ? operator.config : SERVERS[name](operator.nkey);
    writeFileSync(join(dir, `${name}.conf`), `port: ${portOf(name)}\nserver_name: "${name}"\n${store}\n${own}\n`);
  }
  // The server may run as a user of its own.
  chmodSync(dir, 0o755);
  chmodSync(join(dir, "server.key"), 0o644);
  const starts = NAMES.map((name) => `nats-server -c /live/${name}.conf &`).join(" ");
  docker(
    ...["run", "--detach", "--name", NAME, "--cpus", "1.5", "--memory", "1g", "--tmpfs", "/data:size=512m"],
    ...NAMES.flatMap((name) => ["--publish", `127.0.0.1::${portOf(name)}`]),
    ...["--volume", `${dir}:/live:ro`, "--entrypoint", "sh", `nats@${digest}`, "-c", `${starts} wait`],
  );
  const end = Date.now() + START_TIMEOUT_MS;
  // Docker writes the servers' words to the error output of the command.
  const logged = () => execFileSync("sh", ["-c", `docker logs ${NAME} 2>&1`], { encoding: "utf8" });
  while (logged().split("Server is ready").length <= NAMES.length) {
    if (Date.now() > end)
      throw new Error(`the servers were not ready:\n${logged().replaceAll(/^\[.*\[INF\].*\n/gm, "")}`);
    // oxlint-disable-next-line no-await-in-loop -- asked again only after they were not ready.
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const ports = Object.fromEntries(
    NAMES.map((name) => [
      name,
      Number(
        docker("port", NAME, `${portOf(name)}/tcp`)
          .split("\n")[0]
          ?.split(":")
          .at(-1),
      ),
    ]),
  ) as Record<ServerName, number>;
  const { nkeySeed, creds, expiredCreds } = operator;
  return { version, ports, ...certificates, nkeySeed, creds, expiredCreds };
}
