// Drive the worker extension's actual startup and provider hook with bundled actor settings.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import extension from "../src/index.ts";

type ModelParameters = Record<string, number>;
const payload = { model: "example-model" };

function providerRequest(parameters: ModelParameters) {
	process.env.FIRESTORM_MODEL_PARAMETERS = JSON.stringify(parameters);
	const hooks = new Map<string, (event: { payload: typeof payload }) => unknown>();
	extension({
		registerCommand() {},
		registerTool() {},
		on(name: string, fn: (event: { payload: typeof payload }) => unknown) { hooks.set(name, fn); },
	} as Parameters<typeof extension>[0]);
	return hooks.get("before_provider_request")?.({ payload }) ?? payload;
}

const profiles: Array<[string, ModelParameters]> = JSON.parse(readFileSync(0, "utf8"));
for (const [actor, parameters] of profiles) {
	assert.doesNotThrow(() => {
		assert.deepEqual(providerRequest(parameters), { ...payload, ...parameters });
	}, actor);
}

assert.throws(
	() => providerRequest({ max_output_tokens: 10000, max_prompt_chars: 24000 }),
	/Invalid Firestorm model parameters/,
);
