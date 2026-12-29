/**
 * The package's entry: the manifest of NATS, the record that serves its calls, and the functions that write the
 * requests of the tree.
 */
import { defineProvider } from "@libredb/provider-sdk/calls";
import manifest from "../libredb-provider.json" with { type: "json" };
import { NATS_FUNCTIONS } from "./functions";
import { natsProviderImpl } from "./provider";

export default defineProvider(manifest, natsProviderImpl(), NATS_FUNCTIONS);
