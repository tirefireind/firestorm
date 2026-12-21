// Firestorm's quota sampler: the one extension a headless Pi loads to read subscription quotas.
// Firestorm runs `pi --mode json --no-session ... -e usage-sampler.ts /firestorm-usage-sample`;
// the command writes one custom entry, which JSON mode prints as an `entry_appended` event.
// No prompt reaches a model. Not part of the worker or director extension sets.
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { builtinProviders } from "../vendor/pi-usage/src/providers/index.ts";
import { SAMPLE_COMMAND, SAMPLE_ENTRY, sampleUsage } from "./usage-sample.ts";

export default function (pi: ExtensionAPI) {
	pi.registerCommand(SAMPLE_COMMAND, {
		description: "Read every subscription quota and balance Pi holds credentials for",
		handler: async (_args, ctx) => {
			const providers = await sampleUsage(ctx.modelRegistry, builtinProviders);
			pi.appendEntry(SAMPLE_ENTRY, { sampled_at: new Date().toISOString(), providers });
		},
	});
}
