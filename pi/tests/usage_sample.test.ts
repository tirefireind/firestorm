import test from "node:test";
import assert from "node:assert/strict";
import { sampleUsage, type Reader } from "../src/usage-sample.ts";
import { parseGoogleAiUltraUsage } from "../quota/vendor/pi-usage/src/providers/google-ai-ultra.ts";

function registry(...models: { provider: string; api?: string }[]) {
	return { getAvailable: () => models };
}

function reader(id: string, fetch: () => Promise<any>, account: () => Promise<string | null | undefined> = async () => `${id}-acct`): Reader & { calls: string[] } {
	const calls: string[] = [];
	return {
		id,
		calls,
		matches: (provider) => provider === id || provider.startsWith(`${id}-`),
		resolveAccountKey: account,
		async fetchUsage(ctx) { calls.push(ctx.model.provider); return await fetch(); },
	};
}

// Google's answer to getUsagePerUserQuota for a Google AI Ultra login, as read on 2026-12-20.
const ULTRA = {
	remainingPercentage: 85.2,
	resetTime: "2027-01-01T08:00:00Z",
	modelUsages: [{ modelId: "gemini-4-neon", usedPercentage: 100 }],
};

test("Google AI Ultra's pooled quota reads as a monthly window through the pinned pi-usage", async () => {
	const ultra = reader("google-ai-ultra", async () => parseGoogleAiUltraUsage(ULTRA));
	const [sample] = await sampleUsage(registry({ provider: "google-ai-ultra" }), [ultra]);
	assert.deepEqual(sample, {
		provider: "google-ai-ultra",
		family: "google-ai-ultra",
		account: "google-ai-ultra-acct",
		plan: "AI Ultra",
		error: null,
		windows: [{ id: "monthly", label: "Monthly limit", group: null, used_percent: 14.8, resets_at: "2027-01-01T08:00:00.000Z" }],
		balances: [],
		details: [{ label: "Usage share (gemini-4-neon)", value: "100%" }],
	});
});

test("each provider with credentials is read once, and providers no reader covers are skipped", async () => {
	const codex = reader("openai-codex", async () => ({ windows: [], balances: [{ label: "Credits", amount: 5, currency: "credits" }] }));
	const samples = await sampleUsage(
		registry(
			{ provider: "openai-codex" },
			{ provider: "openai-codex" },
			{ provider: "openai-codex-2" },
			{ provider: "aliases", api: "pi-virtual" },
			{ provider: "ollama" },
		),
		[codex],
	);
	assert.deepEqual(samples.map((sample) => [sample.provider, sample.family]), [["openai-codex", "openai-codex"], ["openai-codex-2", "openai-codex"]]);
	assert.deepEqual(codex.calls, ["openai-codex", "openai-codex-2"]);
	assert.deepEqual(samples[0].balances, [{ label: "Credits", amount: 5, currency: "credits" }]);
});

test("a failed or empty reading is reported with its error, not dropped", async () => {
	const samples = await sampleUsage(registry({ provider: "anthropic" }, { provider: "openrouter" }), [
		reader("anthropic", async () => { throw new Error("x".repeat(400)); }, async () => { throw new Error("expired"); }),
		reader("openrouter", async () => undefined),
	]);
	assert.equal(samples[0].error, "x".repeat(300));
	assert.equal(samples[0].account, null);
	assert.equal(samples[1].error, "no credentials or no usage data");
});
