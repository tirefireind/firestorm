// Only loaded on the first side of a first-write handoff. An RPC observer alone
// cannot fence the next turn: Pi may already be executing it by the time the
// host reads turn_end. Tool results are persisted before this hook, and the
// ordinary turn_end RPC event follows it.
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

export default function (pi: ExtensionAPI) {
	let armed = true;
	pi.on("agent_settled", () => { armed = false; });
	pi.on("turn_end", async (event, ctx) => {
		if (!armed || !event.toolResults.some(result =>
			["bash", "codemode"].includes(result.toolName) ||
			(["edit", "write"].includes(result.toolName) && !result.isError))) return;
		if (await ctx.ui.confirm("firestorm:phase-handoff", "Fence this turn?", { signal: ctx.signal })) {
			ctx.abort();
		}
	});
}
