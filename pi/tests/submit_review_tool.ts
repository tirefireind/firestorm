// Drive the registered production tool and capture its request for the Python bridge test.
import { readFileSync } from "node:fs";
import extension from "../src/index.ts";

const { activationId, params, reportVersion } = JSON.parse(readFileSync(0, "utf8"));
if (reportVersion === undefined) delete process.env.FIRESTORM_REVIEW_REPORT_VERSION;
else process.env.FIRESTORM_REVIEW_REPORT_VERSION = String(reportVersion);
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
await tool.execute("review-call", params);
