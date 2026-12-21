// One reading of every subscription quota and balance Pi holds credentials for, taken with
// pi-usage's readers. Pure: the readers and the model registry are passed in, so tests need
// neither Pi nor the network. `usage-sampler.ts` binds it to Pi and the vendored readers.

/** The command a headless Pi runs to take a sample, and the custom entry the sample is written to. */
export const SAMPLE_COMMAND = "firestorm-usage-sample";
export const SAMPLE_ENTRY = "firestorm_usage_sample";

const ERROR_LIMIT = 300;

interface Model { provider: string; api?: string }

interface Registry { getAvailable(): Model[] }

interface Snapshot {
	windows: { id?: string; label: string; usedPercent: number; resetAt?: number; group?: string }[];
	balances: { label: string; amount: number; currency: string }[];
	details?: { label: string; value: string }[];
	plan?: string;
}

/** The part of a pi-usage `UsageProvider` a sample uses. */
export interface Reader {
	readonly id: string;
	matches(providerId: string): boolean;
	resolveAccountKey(ctx: { model: Model; modelRegistry: Registry }): Promise<string | null | undefined>;
	fetchUsage(ctx: { model: Model; modelRegistry: Registry }): Promise<Snapshot | undefined>;
}

/** One Pi provider's reading. `account` is pi-usage's SHA-256 fingerprint, never a credential. */
export interface ProviderSample {
	provider: string;
	family: string;
	account: string | null;
	plan: string | null;
	error: string | null;
	windows: { id: string | null; label: string; group: string | null; used_percent: number; resets_at: string | null }[];
	balances: { label: string; amount: number; currency: string }[];
	details: { label: string; value: string }[];
}

/**
 * Reads every Pi provider with credentials that a reader covers, all at once. A provider whose
 * reading fails is still reported, with its error, so a lapsed login shows up rather than a gap.
 */
export async function sampleUsage(registry: Registry, readers: readonly Reader[]): Promise<ProviderSample[]> {
	const models = new Map<string, Model>();
	for (const model of registry.getAvailable()) {
		// A virtual model (pi-model-aliases) stands for another provider's quota, not its own.
		if (model.api !== "pi-virtual" && !models.has(model.provider)) models.set(model.provider, model);
	}
	const work: Promise<ProviderSample>[] = [];
	for (const [provider, model] of [...models].sort(([a], [b]) => a.localeCompare(b))) {
		const reader = readers.find((candidate) => candidate.matches(provider));
		if (reader) work.push(read(provider, reader, { model, modelRegistry: registry }));
	}
	return await Promise.all(work);
}

async function read(provider: string, reader: Reader, ctx: { model: Model; modelRegistry: Registry }): Promise<ProviderSample> {
	const sample: ProviderSample = {
		provider, family: reader.id, account: null, plan: null, error: null, windows: [], balances: [], details: [],
	};
	try {
		sample.account = (await reader.resolveAccountKey(ctx).catch(() => undefined)) ?? null;
		const snapshot = await reader.fetchUsage(ctx);
		if (!snapshot) {
			sample.error = "no credentials or no usage data";
			return sample;
		}
		sample.plan = snapshot.plan ?? null;
		sample.windows = snapshot.windows.filter((window) => Number.isFinite(window.usedPercent)).map((window) => ({
			id: window.id ?? null,
			label: window.label,
			group: window.group ?? null,
			used_percent: window.usedPercent,
			resets_at: window.resetAt === undefined || !Number.isFinite(window.resetAt) ? null : new Date(window.resetAt).toISOString(),
		}));
		sample.balances = snapshot.balances.filter((balance) => Number.isFinite(balance.amount))
			.map(({ label, amount, currency }) => ({ label, amount, currency }));
		sample.details = (snapshot.details ?? []).map(({ label, value }) => ({ label, value }));
	} catch (error) {
		sample.error = (error instanceof Error ? error.message : String(error)).slice(0, ERROR_LIMIT) || "reading failed";
	}
	return sample;
}
