// Drive the same headless Chromium as firestorm-shot when a render needs interaction.
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const [profile, url, output, width, height, setup, hover] = process.argv.slice(2);
let port;
for (let attempt = 0; attempt < 100 && !port; attempt++) {
  const active = await readFile(join(profile, "DevToolsActivePort"), "utf8").catch(() => "");
  port = active.split("\n")[0];
  if (!port) await delay(50);
}
if (!port) throw new Error("Chromium did not start its DevTools server");
const pages = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
const page = pages.find(target => target.type === "page");
const socket = new WebSocket(page.webSocketDebuggerUrl);
await new Promise((resolve, reject) => {
  socket.addEventListener("open", resolve, { once: true });
  socket.addEventListener("error", reject, { once: true });
});

const replies = new Map();
let nextId = 0;
let resolveLoad;
socket.addEventListener("message", event => {
  const message = JSON.parse(event.data);
  if (message.method === "Page.loadEventFired") resolveLoad?.();
  const reply = replies.get(message.id);
  if (!reply) return;
  replies.delete(message.id);
  if (message.error) reply.reject(new Error(message.error.message));
  else reply.resolve(message.result);
});
function call(method, params = {}) {
  const id = ++nextId;
  return new Promise((resolve, reject) => {
    replies.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params }));
  });
}
async function evaluate(expression) {
  const { result, exceptionDetails } = await call("Runtime.evaluate", {
    expression, awaitPromise: true, returnByValue: true,
  });
  if (exceptionDetails) throw new Error(result.description || exceptionDetails.text);
  return result.value;
}

try {
  await call("Page.enable");
  await call("Emulation.setDeviceMetricsOverride", {
    width: Number(width), height: Number(height), deviceScaleFactor: 1, mobile: false,
  });
  const loaded = new Promise(resolve => { resolveLoad = resolve; });
  const navigation = await call("Page.navigate", { url });
  if (navigation.errorText) throw new Error(navigation.errorText);
  await loaded;
  if (setup) await evaluate(`(async () => { ${await readFile(setup, "utf8")} })()`);
  if (hover) {
    const point = await evaluate(`(() => {
      const element = document.querySelector(${JSON.stringify(hover)});
      if (!element) throw new Error("Hover target is missing");
      const bounds = element.getBoundingClientRect();
      return { x: bounds.x + bounds.width / 2, y: bounds.y + bounds.height / 2 };
    })()`);
    await call("Input.dispatchMouseEvent", { type: "mouseMoved", ...point });
  }
  await evaluate("new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))");
  const { data } = await call("Page.captureScreenshot", { format: "png" });
  await writeFile(output, Buffer.from(data, "base64"));
} finally {
  socket.send(JSON.stringify({ id: ++nextId, method: "Browser.close" }));
  socket.close();
}
