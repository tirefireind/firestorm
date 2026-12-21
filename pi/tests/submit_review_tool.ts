// Drive the registered production tool and capture its request for the Python bridge test.
import { readFileSync } from "node:fs";
import extension from "../src/index.ts";

const { activationId, params, reportContract, toolCallId = "review-call" } = JSON.parse(readFileSync(0, "utf8"));
if (reportContract !== undefined) process.env.FIRESTORM_REVIEW_REPORT_CONTRACT = reportContract;
process.env.FIRESTORM_ACTIVATION_ID = activationId;
process.env.FIRESTORM_ACTIVATION_TOKEN = "test-token";
process.env.FIRESTORM_BRIDGE_URL = "http://bridge.invalid";

const tools = new Map();
extension({ registerCommand() {}, registerTool(tool) { tools.set(tool.name, tool); }, on() {}, appendEntry() {} } as any);
const tool = tools.get("firestorm_submit_review");

globalThis.fetch = async (url, init) => {
	console.log(JSON.stringify({ schema: tool.parameters, url, method: init.method, headers: init.headers, body: JSON.parse(init.body) }));
	return new Response(JSON.stringify({ ok: true, command_id: "review-call" }));
};
await tool.execute(toolCallId, params);
