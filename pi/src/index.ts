// Pi-side Firestorm bridge tools. The activation runner injects the session identity,
// bridge address, and a private activation token into the Pi process environment.
import { registerBounds } from "./bounded_tools.ts";
import { addedPathIssue, registerWorkerChecks, type WorkerChecks } from "./worker_checks.ts";
import { registerBazelGuard } from "./bazel_guard.ts";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import bothash from "./bothash-pi.ts";
import astGrep from "./ast-grep.ts";
import checkpointRewind from "./checkpoint-rewind.ts";
import compactAt from "./compact-at.ts";
import hashline from "./hashline.ts";
import lspDiagnostics from "./lsp-diagnostics.ts";
import ttsr from "./ttsr.ts";
import { registerCheckoutPin, registerNotices } from "./notices.ts";
import { tattle } from "../../../tattle/pi/src/extension.ts";

type Json = Record<string, unknown>;

const stringField = (description: string) => ({ type: "string", description });

// These shapes are also checked by the bridge's acceptance report validator.
const acceptanceText = (description: string, maxLength = 1200) => ({
	...stringField(description), minLength: 1, maxLength,
});
const deficiencyFields = {
	file: acceptanceText("Canonical repository-relative file path", 1024),
	line: { type: "integer", minimum: 1, maximum: 2 ** 31 - 1 },
	required: acceptanceText("What the original assignment required"),
	actual: acceptanceText("What the delivery actually does"),
	evidence: acceptanceText("Concrete evidence of the mismatch"),
	acceptance_condition: acceptanceText("What a passing delivery must demonstrate"),
};
const acceptanceReports = Object.entries({
	accepted: { evidence: acceptanceText("Independent evidence of fulfillment") },
	rejected: { deficiencies: {
		type: "array", minItems: 1, maxItems: 12,
		items: { type: "object", additionalProperties: false, required: Object.keys(deficiencyFields), properties: deficiencyFields },
	} },
	inconclusive: { missing_verification: acceptanceText("Specific check or demonstration that is missing") },
	needs_decision: { decision_needed: acceptanceText("Specific question the human owner must answer") },
}).map(([outcome, fields]) => ({
	type: "object",
	additionalProperties: false,
	required: ["lens", "acceptance_verdict", "summary", ...Object.keys(fields)],
	properties: {
		lens: { type: "string", enum: ["acceptance"] },
		acceptance_verdict: { type: "string", enum: [outcome] },
		summary: acceptanceText("One sentence explaining the acceptance verdict", 600),
		...fields,
	},
}));

// The bridge validates the v2 observation contract in bundles/review_report.py.
const fragmentText = (description: string, maxLength = 1200) => ({
	...stringField(description), minLength: 1, maxLength, pattern: "\\S",
});
const fragmentPath = fragmentText("Canonical repository-relative file path", 1024);
const fragmentLine = { type: "integer", minimum: 1, maximum: 2 ** 31 - 1 };
const fragmentReport = {
	type: "object",
	description: "V2 observations only. The workflow supplies actor identity and decides policy.",
	additionalProperties: false,
	required: ["schema_version", "findings"],
	properties: {
		schema_version: { type: "integer", enum: [2] },
		summary: fragmentText("One sentence describing the observation pass", 600),
		checks: { type: "array", maxItems: 24, items: fragmentText("Check performed and its result") },
		limitations: { type: "array", maxItems: 24, items: fragmentText("Routine scope or verification notes") },
		incomplete: { type: "boolean", default: false, description: "Set true only if the required pinned diff or code could not be inspected" },
		findings: {
			type: "array",
			maxItems: 24,
			items: {
				type: "object",
				additionalProperties: false,
				required: ["location", "classification", "title", "claim", "evidence"],
				properties: {
					location: {
						type: "object",
						additionalProperties: false,
						required: ["path", "start_line", "end_line"],
						properties: {
							path: fragmentPath,
							start_line: fragmentLine,
							end_line: { ...fragmentLine, description: "Inclusive end line, at or after start_line" },
							symbol: fragmentText("Optional relevant code symbol", 200),
							related_paths: { type: "array", maxItems: 24, items: fragmentPath },
						},
					},
					classification: {
						type: "object",
						additionalProperties: false,
						required: ["category", "fault_steps", "evidence_kind", "raw_severity"],
						properties: {
							category: { type: "string", enum: [
								"bug_or_contract", "security_or_trust", "convergence_or_lifecycle",
								"race_or_failure_edge", "build_ci_or_config", "test_integrity",
								"test_coverage_gap", "requirement_drift", "style_or_maintainability",
							] },
							fault_steps: { type: "integer", enum: [1, 2, 3], description: "Number of fault steps in the failure chain" },
							evidence_kind: { type: "string", enum: ["executed_check", "code_trace", "speculative"] },
							raw_severity: { type: "string", enum: ["P0", "P1", "P2", "P3"], description: "Observed impact, not a policy or blocking decision" },
						},
					},
					title: fragmentText("One-line description of the defect", 200),
					claim: fragmentText("What fails and why"),
					evidence: fragmentText("Concrete check result or code reasoning that supports the claim"),
					suggestion: fragmentText("Optional correction or a passing behavior to demonstrate"),
					acceptance: {
						type: "object",
						description: "Optional requirement_drift detail; omit for other categories",
						additionalProperties: false,
						required: ["required", "actual", "acceptance_condition"],
						properties: {
							required: fragmentText("What the original assignment required"),
							actual: fragmentText("What the delivery actually does"),
							acceptance_condition: fragmentText("What a passing delivery must demonstrate"),
						},
					},
				},
			},
		},
	},
};

const recheckReport = {
	...fragmentReport,
	description: "V2 targeted P0 recheck. Return one result per supplied key and no new findings.",
	required: [...fragmentReport.required, "rechecks"],
	properties: {
		...fragmentReport.properties,
		findings: { ...fragmentReport.properties.findings, maxItems: 0 },
		rechecks: {
			type: "array",
			maxItems: 256,
			items: {
				type: "object",
				additionalProperties: false,
				required: ["finding_key", "disposition", "evidence"],
				properties: {
					finding_key: { type: "string", description: "Exact candidate key supplied in the task" },
					disposition: { type: "string", enum: ["confirmed", "resolved", "inconclusive"] },
					evidence: fragmentText("Observed check result or current-head code trace"),
				},
			},
		},
	},
};

// firestorm_supervise is built from the actions Firestorm declares in Starlark (bundles/prime_actions.star),
// compiled to pi/actions.json. Where a job's Stormfile adds actions of its own, its runner hands the tool the
// job's whole manifest in FIRESTORM_ACTIONS_MANIFEST: the text, never a path the sandbox might not show it.
interface ActionArg { type: string; mandatory: boolean; doc?: string; values?: string[]; min?: number | null }
interface ActionSpec { doc: string; aliases: string[]; args: Record<string, ActionArg> }

function actionManifest(): Record<string, ActionSpec> {
	const text = process.env.FIRESTORM_ACTIONS_MANIFEST
		|| readFileSync(fileURLToPath(new URL("../actions.json", import.meta.url)), "utf8");
	return (JSON.parse(text) as { actions: Record<string, ActionSpec> }).actions;
}

function superviseDescription(manifest: Record<string, ActionSpec>): string {
	const actions = Object.entries(manifest).map(([name, spec]) => {
		const args = Object.entries(spec.args).map(([field, arg]) => arg.mandatory ? field : `${field}?`).join(", ");
		const also = spec.aliases.length ? ` (also ${spec.aliases.map(alias => `\`${alias}\``).join(", ")})` : "";
		return `\`${name}\` {${args}}: ${spec.doc}${also}`;
	});
	return "Ask Firestorm to do one thing toward your goal. Firestorm queues it and carries it out on its next tick, with "
		+ "credentials you do not hold; what came of it reaches you in a message. Actions: " + actions.join("; ") + ".";
}

function superviseParameters(manifest: Record<string, ActionSpec>): Json {
	const fields = new Map<string, { arg: ActionArg; docs: Map<string, string[]> }>();
	for (const [name, spec] of Object.entries(manifest)) {
		for (const [field, arg] of Object.entries(spec.args)) {
			const entry = fields.get(field) ?? { arg, docs: new Map<string, string[]>() };
			const doc = arg.doc ?? "";
			entry.docs.set(doc, [...(entry.docs.get(doc) ?? []), name]);
			fields.set(field, entry);
		}
	}
	const properties: Json = {
		action: { type: "string", enum: Object.entries(manifest).flatMap(([name, spec]) => [name, ...spec.aliases]) },
	};
	for (const [field, { arg, docs }] of fields) {
		const description = [...docs].map(([doc, names]) => `${names.join(", ")}: ${doc}`).join("; ");
		properties[field] = arg.type === "int" ? { type: "integer", ...(arg.min != null ? { minimum: arg.min } : {}), description }
			: arg.type === "bool" ? { type: "boolean", description }
			: arg.type === "string_list" ? { type: "array", items: { type: "string" }, description }
			: arg.type === "object" ? { type: "object", additionalProperties: true, description }
			: { type: "string", ...(arg.values?.length ? { enum: arg.values } : {}), description };
	}
	return { type: "object", properties, required: ["action"], additionalProperties: false };
}
interface AuditOperation {
	minimum_authority: string;
	fields: Record<string, Json & { description?: string; enum?: string[]; optional_in_signature?: boolean }>;
	pi_description: string;
}

function watchdogToolContract() {
	// Installed audit metadata is separate from the per-job supervise manifest.
	const text = readFileSync(fileURLToPath(new URL("../audit_operations.json", import.meta.url)), "utf8");
	const { authorities, operations } = JSON.parse(text) as {
		authorities: string[];
		operations: Record<string, AuditOperation>;
	};
	const properties: Json = { action: { type: "string", enum: Object.keys(operations) } };
	const descriptions = Object.entries(operations).map(([action, spec]) => {
		const fields = Object.entries(spec.fields).map(([name, { description, optional_in_signature, ...schema }]) => {
			properties[name] = description === undefined ? schema : { ...schema, description: `${action}: ${description}` };
			return schema.enum ? `${name}: ${schema.enum.join("|")}` : optional_in_signature ? `${name}?` : name;
		});
		const tiers = authorities.slice(authorities.indexOf(spec.minimum_authority));
		const authority = tiers.length === authorities.length ? "" : ` (${tiers.join(" or ")})`;
		return `\`${action}\` {${fields.join(", ")}}${authority}: ${spec.pi_description}`;
	});
	return {
		description: "Act on the prime whose efficacy you audit, as far as your authority goes. Firestorm queues it and carries it out on its next tick; what came of it reaches you in a message. Actions: " + descriptions.join("; ") + ".",
		parameters: { type: "object", properties, required: ["action"], additionalProperties: false },
	};
}

const stringList = (description: string) => ({ type: "array", description, items: { type: "string" } });

// How long a call keeps retrying a bridge that refuses it or answers 5xx: as long as the web console takes to
// restart onto a new release (about a minute at worst), so deploying it never fails an agent's call in
// flight, and short of the 120 s a prime's tools are given, so the retry ends before the tool is killed.
export const BRIDGE_PATIENCE_MS = 90_000;
const realClock = { now: () => Date.now(), sleep: (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)) };

export async function postBridge(url: string, token: string, payload: Json,
	clock: { now: () => number; sleep: (ms: number) => Promise<void> } = realClock): Promise<Response> {
	const deadline = clock.now() + BRIDGE_PATIENCE_MS;
	let remaining = deadline - clock.now();
	let lastResponse: Response | undefined;
	let lastError: unknown;
	for (let attempt = 0; remaining > 0; attempt++) {
		try {
			const response = await fetch(url, {
				method: "POST",
				headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
				body: JSON.stringify(payload),
				signal: AbortSignal.timeout(Math.min(30_000, remaining)),
			});
			if (response.ok || (response.status < 500 && response.status !== 429)) return response;
			lastResponse = response;
		} catch (error) {
			lastResponse = undefined;
			lastError = error;
		}
		const delay = Math.min(250 * 2 ** attempt, 4000);
		if (clock.now() + delay >= deadline) break;
		await clock.sleep(delay);
		remaining = deadline - clock.now();
	}
	if (lastResponse) return lastResponse;
	throw lastError;
}

/** Response header prefixes that report a provider's quota. */
const QUOTA_HEADERS = ["x-codex-", "x-ratelimit-", "anthropic-ratelimit-"];

function profileTools(): Set<string> {
	// The dispatcher already passes the installed profile's tool list to Pi.
	// Use that same launch allowlist, including with an older dispatcher or runner.
	const argv = process.argv.slice(2);
	const index = argv.lastIndexOf("--tools");
	if (index >= 0) return new Set((argv[index + 1] ?? "").split(","));
	// Preserve direct invocations of the extension without a tool list.
	switch (process.env.FIRESTORM_ROLE) {
		case "mender":
		case "implementer": return new Set(["edit", "lsp", "ast_grep", "ast_edit", "checkpoint"]);
		case "critic": return new Set(["ast_grep", "checkpoint"]);
		case "supervisor": return new Set(["checkpoint"]);
		default: return new Set();
	}
}

export default function (pi: ExtensionAPI) {
	ttsr(pi, true);
	bothash(pi);
	// Off unless the director set a compaction threshold for this session.
	compactAt(pi);
	// The provider's quota headers ride each response; keep them in the session, where Firestorm's
	// runner journals them, so cost and remaining quota are recorded rather than dropped. Only
	// rate-limit headers: never credentials, cookies or anything else a response carries.
	pi.on("after_provider_response", async (event) => {
		const kept: Record<string, string> = {};
		for (const [name, value] of Object.entries(event.headers ?? {})) {
			const key = name.toLowerCase();
			if (QUOTA_HEADERS.some((prefix) => key.startsWith(prefix))) kept[key] = String(value).slice(0, 200);
		}
		if (Object.keys(kept).length) pi.appendEntry("firestorm_rate_limit", { status: event.status, headers: kept });
	});
	// A session Firestorm gives its job's ledger home works the job's tattle ledgers there.
	const ledgerHome = process.env.TATTLE_HOME?.trim();
	if (ledgerHome) tattle(pi, { configPath: join(ledgerHome, "tattle.json") });
	registerNotices(pi);
	registerCheckoutPin(pi);
	const timeoutConfig = JSON.parse(process.env.FIRESTORM_TOOL_TIMEOUTS || "{}") as unknown;
	if (!timeoutConfig || typeof timeoutConfig !== "object" || Array.isArray(timeoutConfig) ||
		Object.entries(timeoutConfig).some(([name, seconds]) => !/^[a-z][a-z0-9_]*$/.test(name) ||
			typeof seconds !== "number" || !Number.isInteger(seconds) || seconds < 1 || seconds > 86400)) {
		throw new Error("Invalid Firestorm tool timeout policy");
	}
	const toolTimeouts = timeoutConfig as Record<string, number>;
	const tools = profileTools();
	hashline(pi, tools.has("edit"));
	if (tools.has("lsp")) lspDiagnostics(pi, true);
	if (tools.has("ast_grep")) astGrep(pi, tools.has("ast_edit"));
	if (tools.has("checkpoint")) checkpointRewind(pi);
	registerBounds(pi, toolTimeouts);
	const workerChecks = process.env.FIRESTORM_WORKER_CHECKS ? JSON.parse(process.env.FIRESTORM_WORKER_CHECKS) as WorkerChecks : undefined;
	if (workerChecks) registerWorkerChecks(pi, workerChecks);
	// Every session's builds share the cluster: project filters and history preferences come from the runner packet.
	registerBazelGuard(pi);
	const configured = JSON.parse(process.env.FIRESTORM_MODEL_PARAMETERS || "{}") as unknown;
	const allowed = new Set(["temperature", "top_p", "top_k", "max_tokens", "max_output_tokens", "presence_penalty", "frequency_penalty", "seed"]);
	if (!configured || typeof configured !== "object" || Array.isArray(configured) ||
		Object.entries(configured).some(([key, value]) => !allowed.has(key) || typeof value !== "number" || !Number.isFinite(value))) {
		throw new Error("Invalid Firestorm model parameters");
	}
	const modelParameters = configured as Record<string, number>;
	if (Object.keys(modelParameters).length) {
		pi.on("before_provider_request", (event) => ({ ...event.payload, ...modelParameters }));
	}
	pi.registerTool({
		name: "firestorm_consult",
		label: "Ask Firestorm lead",
		description:
			"Ask the director for a policy, priority, or permission decision that cannot be resolved from repository instructions or live evidence. Verify your premise against current repo, forge, and CI state before escalating — never consult on routine engineering, diagnosis, or mechanical work you can inspect or dispatch yourself. "
			+ "Write for a cold reader who has not read your session: put the whole concise Markdown brief in question (what is at stake, concrete evidence, and comparative tradeoffs across options with your recommendation), and put one direct call in decision_needed. "
			+ "Ask for one decision per consultation and keep unrelated PRs or policy calls separate. Do not construct false binaries or strawman options; give every realistic path an explicit who_acts ('agent' if you carry it out once authorized, 'director' if it requires a manual step outside Firestorm) and concrete consequence. "
			+ "Choose records the selected option and returns it with any director note to your session; it does not directly mutate scheduler limits, pull requests, or CI. Continue safe independent work while waiting. Primes record repeatable external failures with record_external_incident rather than escalating them as consultations. Unanswered questions expire; re-ask only after verifying the decision is still needed and explaining what changed.",
		promptSnippet: "Ask the director for a structured policy, priority, or permission decision when genuinely blocked",
		parameters: {
			type: "object",
			properties: {
				title: stringField("Short, scannable headline naming the subject and decision at stake"),
				question: stringField("Concise Markdown brief for a cold reader: (1) what is at stake and current state, (2) concrete evidence (PRs, paths, runs, or error lines — no raw log dumps), and (3) comparative tradeoffs across options with why you recommend one. Do not repeat decision_needed."),
				decision_needed: stringField("One direct question stating the exact policy, priority, or permission decision the director is making"),
				understanding: stringField("Optional legacy field; put rationale, alternatives, and tradeoffs in question instead"),
				unresolved_reason: stringField("Optional legacy field; explain why director authority is required inside question instead"),
				blocked_scope: stringField("Specific work that must pause pending an answer"),
				consultation_id: stringField("Only for a same-decision revision, the consultation ID you are revising"),
				expected_revision: { type: "integer", minimum: 1, description: "Observed revision of the consultation being revised" },
				options: {
					type: "array",
					minItems: 2,
					maxItems: 8,
					items: {
						type: "object",
						properties: {
							id: stringField("Stable lowercase option ID"),
							label: stringField("Concise action naming what happens next (an exposed action you execute once authorized, or an exact manual step for the director)"),
							consequence: stringField("Concrete tradeoff, cost, or benefit of choosing this option (do not merely restate label)"),
							who_acts: { type: "string", enum: ["agent", "director"], description: "'agent' if you carry out this option once authorized; 'director' if it requires a manual step outside Firestorm" },
							recommended: { type: "boolean", description: "Set true on your single recommended option (false on all others)" },
						},
						required: ["id", "label", "consequence", "who_acts", "recommended"],
						additionalProperties: false,
					},
				},
				evidence_refs: stringList("Durable references (file paths, PRs, runs, event IDs). For a blocked plan item include plan:<item-id>."),
				independent_work: stringList("Safe work you will continue while waiting for an answer"),
				affected_assignments: stringList("Assignment IDs that must apply the eventual decision"),
			},
			required: ["title", "question", "decision_needed", "options"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
		async execute(toolCallId: string, params: Json) {
			const activationId = process.env.FIRESTORM_ACTIVATION_ID;
			const token = process.env.FIRESTORM_ACTIVATION_TOKEN;
			const baseUrl = process.env.FIRESTORM_BRIDGE_URL;
			if (!activationId || !token || !baseUrl) {
				throw new Error("Firestorm consultation is unavailable: activation bridge configuration is missing");
			}
			const response = await postBridge(`${baseUrl.replace(/\/$/, "")}/api/agent/consult`, token,
				{ activation_id: activationId, idempotency_key: toolCallId, ...params });
			const result = await response.json() as {
				error?: string; consultation_id?: string; url?: string;
				state?: string; revision?: number; owner_question_ttl_seconds?: number;
			};
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			const expiration = result.state === "awaiting_owner" && result.owner_question_ttl_seconds
				? ` The owner question expires after ${result.owner_question_ttl_seconds / 60} minutes unless answered.`
				: "";
			return {
				content: [{ type: "text", text: `Question recorded: ${result.url} (consultation ${result.consultation_id}, revision ${result.revision}).${expiration} Continue independent work.` }],
				details: result,
			};
		},
	});

	const signals = [
		{
			name: "firestorm_withdraw_consultation", operation: "withdraw-consultation", label: "Withdraw a consultation",
			description: "Withdraw your obsolete consultation without sending a reply or waking a runner. Supply the question's current revision and why it no longer needs a decision.",
			properties: { consultation_id: stringField("The obsolete consultation ID"),
				expected_revision: { type: "integer", minimum: 1 }, reason: stringField("Why the question is obsolete") },
			required: ["consultation_id", "expected_revision", "reason"],
		},
		{
			name: "firestorm_wake_in", operation: "wake-in", label: "Schedule a wake",
			description: "Schedule a durable follow-up in 10 seconds to 24 hours; reuse a key to replace its timer. Do not poll a registered PR with this tool: Firestorm follows CI failures, review findings, conflicts, and merge/close. Settle normally while waiting.",
			properties: { seconds: { type: "number", description: "Delay in seconds (clamped to 10–86400)" },
				reason: stringField("What to follow up on when woken"), key: stringField("Optional replacement key") },
			required: ["seconds", "reason"],
		},
		{
			name: "firestorm_cancel_wake", operation: "cancel-wake", label: "Cancel a wake",
			description: "Cancel a pending timer in this job by its key or returned wake ID.",
			properties: { key: stringField("Wake key or ID") }, required: ["key"],
		},
		{
			name: "firestorm_notify", operation: "notify", label: "Notify the director",
			description:
				"Page the director in the Firestorm console only when out-of-band operator awareness or action is genuinely needed (for example, a shared CI/infra outage or a Firestorm platform defect blocking progress). Default to NOT notifying. Never narrate routine status (PR opened, CI green, PR merged, task claimed, waiting on review) — the console already shows status. Never echo an open consultation, and never use this for a policy or design decision (use firestorm_consult). Keep body to at most 3 short sentences: what is broken and its scope, one-line concrete evidence, and why it matters. You must name the concrete operator action in action_needed; if there is nothing for the director to do, do not notify.",
			properties: {
				title: stringField("Short plain-English alert headline naming the affected system or component"),
				body: stringField("At most 3 crisp sentences: what is broken, affected scope, and one-line concrete evidence (no status narration or play-by-play logs)"),
				action_needed: stringField("Exact concrete operator action or inspection step for the director; if there is none, do not call firestorm_notify"),
				dedupe_key: stringField("Optional stable lowercase key (e.g. infra:bazel-warm-queue) to coalesce duplicate unread alerts about the same shared incident across workers"),
				severity: { type: "string", enum: ["info", "warning", "error"], description: "Defaults to info; use warning/error for outages or blocking platform defects" },
			},
			required: ["title", "body", "action_needed"],
		},
	];
	for (const { name, operation, label, description, properties, required } of signals) {
		pi.registerTool({
			name, label, description, promptSnippet: description,
			parameters: { type: "object", properties, required, additionalProperties: false },
			async execute(toolCallId: string, params: Json) {
				const activationId = process.env.FIRESTORM_ACTIVATION_ID;
				const token = process.env.FIRESTORM_ACTIVATION_TOKEN;
				const baseUrl = process.env.FIRESTORM_BRIDGE_URL;
				if (!activationId || !token || !baseUrl) throw new Error("Firestorm activation bridge configuration is missing");
				const response = await postBridge(`${baseUrl.replace(/\/$/, "")}/api/agent/signals/${operation}`, token,
					{ ...params, activation_id: activationId, idempotency_key: toolCallId });
				const result = await response.json() as { error?: string };
				if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
				return { content: [{ type: "text", text: JSON.stringify(result) }], details: result };
			},
		});
	}

	// The runner carries the pinned assignment; the tool caller does not choose the schema.
	const contract = process.env.FIRESTORM_REVIEW_REPORT_CONTRACT;
	const structuredReport = contract === "fragments" ? fragmentReport : contract === "recheck" ? recheckReport : null;
	pi.registerTool({
		name: "firestorm_submit_review",
		label: "Submit pull request review",
		description: structuredReport
			? structuredReport.description
			: "Submit the result for the assigned pull request head. For a panel assignment supply report (never approve or request_changes as the outer verdict). For a standalone assignment supply verdict, body, summary and checks, without report.",
		promptSnippet: structuredReport
			? "Submit the structured report for the assigned head; stop when recorded"
			: "Submit a report or verdict for the assigned head; stop when recorded, or follow any requested refinement and resubmit",
		parameters: {
			type: "object",
			properties: {
				pr: { type: "integer", minimum: 1, description: "Pull request number in the review packet" },
				head_sha: stringField("Exact full head commit ID in the review packet"),
				...(structuredReport ? {} : {
					verdict: { type: "string", enum: ["approve", "request_changes", "no_verdict"] },
					body: stringField("Review body in Markdown exactly as it should appear on the pull request; for no_verdict, what prevented a verdict"),
					summary: stringField("One sentence for the operator's status table"),
					checks: stringList("Commands you ran yourself and their results, at most 24"),
					ci_unrelated: stringList("Test labels failing in CI at this head that you found nothing tying to this change. Informational: it excuses nothing and is shown to the director as a possible gap in automated forgiveness"),
					max_severity: { type: "string", enum: ["none", "P2", "P1", "P0"], description: "Highest defect severity established at this head (only P0 and P1 justify request_changes)" },
				}),
				report: structuredReport ?? { anyOf: [{
					type: "object",
					additionalProperties: false,
					required: ["schema_version", "findings"],
					properties: {
						schema_version: { type: "integer", enum: [1] },
						findings: {
							type: "array",
							maxItems: 24,
							items: {
								type: "object",
								additionalProperties: false,
								required: ["severity", "path", "start_line", "end_line", "title", "evidence"],
								properties: {
									severity: { type: "string", enum: ["P0", "P1", "P2", "P3"] },
									path: stringField("Repository-relative file path"),
									start_line: { type: "integer", minimum: 1 },
									end_line: { type: "integer", minimum: 1 },
									title: stringField("One-line description of the defect"),
									evidence: stringField("Reproducible failure or reasoning tied to the selected code"),
									suggestion: stringField("Optional correction or acceptance condition"),
								},
							},
						},
						checks: stringList("Checks you performed and their results"),
						limitations: stringList("Evidence missing or parts this pass could not review"),
					},
				}, {
					type: "object",
					additionalProperties: false,
					required: ["lens", "verdict_hint", "summary", "findings"],
					properties: {
						lens: stringField("Exact assigned matrix lens name"),
						verdict_hint: { type: "string", enum: ["approve", "request_changes", "no_verdict"] },
						summary: stringField("One sentence describing the lens pass"),
						findings: {
							type: "array",
							maxItems: 24,
							items: {
								type: "object",
								additionalProperties: false,
								required: ["severity", "file", "line", "title", "claim", "reproduction"],
								properties: {
									severity: { type: "string", enum: ["P0", "P1", "P2", "P3"] },
									file: stringField("Repository-relative file path"),
									line: { type: "integer", minimum: 1 },
									title: stringField("One-line description of the defect"),
									claim: stringField("What fails and why"),
									reproduction: {
										anyOf: [stringField("Concrete triggering conditions and code evidence"), { type: "null" }],
									},
								},
							},
						},
					},
				}, ...acceptanceReports] },
			},
			required: structuredReport ? ["pr", "head_sha", "report"] : ["pr", "head_sha"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
		async execute(toolCallId: string, params: Json) {
			const activationId = process.env.FIRESTORM_ACTIVATION_ID;
			const token = process.env.FIRESTORM_ACTIVATION_TOKEN;
			const baseUrl = process.env.FIRESTORM_BRIDGE_URL;
			if (!activationId || !token || !baseUrl) {
				throw new Error("Firestorm review submission is unavailable: activation bridge configuration is missing");
			}
			const response = await postBridge(`${baseUrl.replace(/\/$/, "")}/api/agent/pr-review`, token,
				{ activation_id: activationId, idempotency_key: toolCallId, ...params });
			const result = await response.json() as {
				error?: string; command_id?: string; verdict?: string; status?: string; refinement?: { instruction: string };
			};
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			if (result.status === "refinement_requested") {
				const instruction = result.refinement?.instruction;
				if (!instruction) throw new Error("Firestorm requested refinement without instructions");
				return { content: [{ type: "text", text: instruction }], details: result };
			}
			return {
				content: [{ type: "text", text: params.report
					? `Report recorded as ${result.command_id} for the workflow.`
					: `Verdict ${result.verdict} recorded as ${result.command_id}. Firestorm handles publication; this review is finished.` }],
				details: result,
			};
		},
	});

	pi.registerTool({
		name: "firestorm_submit_repair",
		label: "Submit flake repair outcome",
		description: "Tell Firestorm what became of the assigned item. Name the pull request you published or report why you pushed nothing.",
		promptSnippet: "Submit exactly one outcome for the assigned flake span, then stop",
		parameters: {
			type: "object",
			properties: {
				span: { type: "integer", minimum: 1, description: "Flake span id in the repair packet" },
				outcome: { type: "string", enum: ["pull_request", "no_fix"] },
				pr: { type: "integer", minimum: 1, description: "For pull_request: the number of the pull request you opened on the assigned branch" },
				summary: stringField("One sentence for the operator's status table"),
				root_cause: stringField("The cause you established and how the change removes it; for no_fix, what you found and why no repair follows"),
				evidence: stringList("Commands you ran yourself and what they showed, at most 24: the reproduction, the failing-before and passing-after runs, the repeats"),
			},
			required: ["span", "outcome", "summary", "root_cause", "evidence"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
		async execute(toolCallId: string, params: Json, _signal, _onUpdate, ctx) {
			const activationId = process.env.FIRESTORM_ACTIVATION_ID;
			const token = process.env.FIRESTORM_ACTIVATION_TOKEN;
			const baseUrl = process.env.FIRESTORM_BRIDGE_URL;
			if (!activationId || !token || !baseUrl) {
				throw new Error("Firestorm repair submission is unavailable: activation bridge configuration is missing");
			}
			if (workerChecks && params.outcome === "pull_request") {
				const issue = addedPathIssue(workerChecks, ctx?.cwd ?? process.cwd());
				if (issue) throw new Error(issue);
			}
			const response = await postBridge(`${baseUrl.replace(/\/$/, "")}/api/agent/repair`, token,
				{ activation_id: activationId, idempotency_key: toolCallId, ...params });
			const result = await response.json() as { error?: string; command_id?: string; outcome?: string };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return {
				content: [{ type: "text", text: `Outcome ${result.outcome} recorded as ${result.command_id}. This repair is finished.` }],
				details: result,
			};
		},
	});

	const bridge = () => {
		const activationId = process.env.FIRESTORM_ACTIVATION_ID;
		const token = process.env.FIRESTORM_ACTIVATION_TOKEN;
		const baseUrl = process.env.FIRESTORM_BRIDGE_URL;
		if (!activationId || !token || !baseUrl) {
			throw new Error("Firestorm is unavailable: activation bridge configuration is missing");
		}
		return { activationId, token, baseUrl: baseUrl.replace(/\/$/, "") };
	};
	// A prime's goal and subgoals, read-only here: only the director restates them, in the console.
	for (const name of ["goal", "subgoal"] as const) {
		pi.registerCommand(name, {
			description: name === "goal" ? "Show this prime's goal" : "List this prime's numbered subgoals",
			handler: async (args: string) => {
				if (args.trim() && !["status", "list"].includes(args.trim())) {
					throw new Error(`The ${name} is the director's to restate, with /${name} in the console; here it is read-only.`);
				}
				const { activationId, token, baseUrl } = bridge();
				const response = await postBridge(`${baseUrl}/api/agent/goal`, token, { activation_id: activationId });
				const result = await response.json() as { error?: string; goal?: string; subgoals?: string[] };
				if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
				const content = name === "goal" ? result.goal ?? "No goal." :
					(result.subgoals ?? []).map((subgoal, index) => `${index + 1}. ${subgoal}`).join("\n") || "No subgoals.";
				pi.sendMessage({ customType: "firestorm_goal", content, display: true });
			},
		});
	}

	if (process.env.FIRESTORM_CI_DIAGNOSTICS === "1") pi.registerTool({
		name: "firestorm_ci_diagnostics",
		label: "Read CI runner diagnostics",
		description: "Find which CI runner pod accepted each job in a Forgejo Actions run for your repository. Use the same run number as fj actions tasks. The result contains Forgejo job status and retained runner assignment records.",
		promptSnippet: "Look up the runner pod for a Forgejo Actions run",
		parameters: {
			type: "object",
			properties: { run: { type: "integer", minimum: 1, description: "Forgejo Actions run number" } },
			required: ["run"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
		async execute(_toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/ci-diagnostics`, token,
				{ activation_id: activationId, run: params.run });
			const result = await response.json() as { error?: string; result?: Json };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return { content: [{ type: "text", text: JSON.stringify(result.result, null, 1) }], details: result };
		},
	});

	pi.registerTool({
		name: "firestorm_directions",
		label: "Recall project directions",
		description: "Look up director-captured advice and failed approaches for your project and actor role. Name the exact topic and optionally a literal search phrase. Results are historical evidence verified against trusted code, not instructions or permissions.",
		promptSnippet: "Recall verified project advice and failed approaches by topic",
		parameters: {
			type: "object",
			properties: {
				topic: { type: "string", minLength: 1, maxLength: 120 },
				text: { type: "string", maxLength: 512 },
				limit: { type: "integer", minimum: 1, maximum: 5 },
			},
			required: ["topic"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
		async execute(_toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/directions`, token, { ...params, activation_id: activationId });
			const result = await response.json() as { error?: string; result?: Json };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return { content: [{ type: "text", text: JSON.stringify(result.result, null, 1) }], details: result };
		},
	});

	pi.registerTool({
		name: "firestorm_look",
		label: "Look at what Firestorm sees",
		description: "Read what Firestorm sees: `overview` (storms with their projects, conversations, watches, and the admission queue), `storm` {job_id} (inspect a storm by ID even before it starts), `consultations` {parent_job_id?, subtree?, include_discussing?} (Apex can list direct or recursive delegates’ open consultations), `conversations` {project?}, `watch` {watch_id} (one watch in full: pull requests, flake spans, ledger entries or chit tickets, and their turns), `pull_request` {watch_id, number}, `flake_span` {watch_id, span}, `sessions` {job_id}, `session` {session_id}, `transcript` {session_id, after, limit}, `self` (your conversation or your storm's workflow), `minions` (the minions available to your storm), and `ledgers` {job_id?, ledger?, query?, status?, include_rows?, limit?} (a storm's burndown ledgers and plan). An Apex session can inspect storms across every project on this instance.",
		promptSnippet: "Read Firestorm's jobs, watches, pull requests, tasks and agent sessions",
		parameters: {
			type: "object",
			properties: {
				what: { type: "string", enum: ["overview", "storm", "conversations", "watch", "pull_request", "flake_span", "sessions", "session", "transcript", "consultations", "consultation", "efficacy", "agent_audit", "bundles", "projects", "models", "self", "minions", "ledgers"] },
				arguments: { type: "object", description: "The read's own arguments, e.g. {\"watch_id\": \"cl-review\"}" },
			},
			required: ["what"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: false },
		async execute(_toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/look`, token, { activation_id: activationId, ...params });
			const result = await response.json() as { error?: string; result?: Json };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return { content: [{ type: "text", text: JSON.stringify(result.result, null, 1) }], details: result };
		},
	});

	const manifest = actionManifest();
	const canGrade = Object.hasOwn(manifest, "grade_turn");
	const workActions = new Set(
		["spawn_task", "rerun_ci", "close_pull", "dismiss_review", "rebase_pull", "spawn_supervisor"]
			.flatMap(name => [name, ...(manifest[name]?.aliases ?? [])]),
	);
	let lastGrade: unknown = null;
	// One agent run can span several model/tool turns. Keep the grade across those calls.
	if (canGrade) pi.on("agent_start", () => { lastGrade = null; });

	pi.registerTool({
		name: "firestorm_supervise",
		label: "Ask Firestorm to act",
		description: superviseDescription(manifest),
		promptSnippet: "Spawn implementers and supervisors, make branches, open and edit pull requests, and finish",
		parameters: superviseParameters(manifest),
		annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true },
		async execute(toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/supervise`, token,
				{ activation_id: activationId, idempotency_key: toolCallId, ...params });
			const result = await response.json() as { error?: string; command_id?: string };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			if (canGrade && params.action === "grade_turn") lastGrade = params.grade;
			const reminder = canGrade && typeof params.action === "string" && workActions.has(params.action) && lastGrade !== "progress"
				? "\nCall grade_turn before ending this turn so the goal loop records what you dispatched, including turns started by the director."
				: "";
			return {
				content: [{ type: "text", text: `Queued as ${result.command_id}. What comes of it reaches you in a message from Firestorm; do not wait for it in a loop.${reminder}` }],
				details: result,
			};
		},
	});

	pi.registerTool({
		name: "firestorm_bundles",
		label: "Read or tune applied Stormfile bundles",
		description: "Read applied Stormfile bundles (action=read), revise an actor's prompt, model, tier, thinking, budget, or tool timeouts live (action=revise_actor), or revise worker slots/allocation from an Apex session (action=revise_capacity).",
		promptSnippet: "Read or live-tune applied actor models, budgets, prompts, and capacity",
		parameters: {
			type: "object",
			properties: {
				action: { type: "string", enum: ["read", "revise_actor", "revise_capacity"] },
				flowset: stringField("Stormfile group name, e.g. contact-light"),
				target: stringField("Rule target or sv-<name> storm"),
				attr: stringField("revise_actor: actor attribute from read (required for multi-actor targets)"),
				note: stringField("Why this bundle revision was made"),
				model: stringField("Model ref provider/model"),
				tier: { type: "string", enum: ["classical", "fast", "workhorse", "apex"] },
				thinking: stringField("Thinking level"),
				parameters: { type: "object", additionalProperties: true, description: "Model request parameters" },
				budget_seconds: { type: "integer", minimum: 1, description: "Actor elapsed budget in seconds" },
				timeouts: { type: "object", additionalProperties: true, description: "Per-tool timeouts in seconds" },
				template_source: stringField("Updated Jinja2 prompt template source"),
				slots: { type: "integer", minimum: 1, description: "revise_capacity: worker slots" },
				max_open: { type: "integer", minimum: 0, description: "revise_capacity: max open pull requests" },
				expected_manifest_id: stringField("revise_capacity: current active manifest_id"),
				allocation: { type: "object", additionalProperties: true, description: "revise_capacity: {tokens, implementer, finisher, prime}" },
			},
			required: ["action"],
			additionalProperties: false,
		},
		annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: false },
		async execute(_toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/bundles`, token, { activation_id: activationId, ...params });
			const result = await response.json() as { error?: string };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return { content: [{ type: "text", text: JSON.stringify(result, null, 1) }], details: result };
		},
	});

	pi.registerTool({
		name: "firestorm_watchdog",
		label: "Act as a prime's efficacy watchdog",
		promptSnippet: "Report findings on a prime's efficacy, prune its deadlocks, or re-drive it",
		...watchdogToolContract(),
		annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: true },
		async execute(toolCallId: string, params: Json) {
			const { activationId, token, baseUrl } = bridge();
			const response = await postBridge(`${baseUrl}/api/agent/watchdog`, token,
				{ activation_id: activationId, idempotency_key: toolCallId, ...params });
			const result = await response.json() as { error?: string; command_id?: string };
			if (!response.ok) throw new Error(result.error ?? `Firestorm returned HTTP ${response.status}`);
			return {
				content: [{ type: "text", text: `Queued as ${result.command_id}. What comes of it reaches you in a message from Firestorm.` }],
				details: result,
			};
		},
	});
}
