// jsdom-driven UI smoke for the pprof workbench against a live server.
// Usage: node scripts/ui_smoke.mjs [baseUrl]
import { createRequire } from "node:module";

const require = createRequire("/workspace/testrun/jsdom/package.json");
const { JSDOM, VirtualConsole } = require("jsdom");

const BASE = process.argv[2] || "http://127.0.0.1:18081";
const errors = [];
const vc = new VirtualConsole();
vc.on("jsdomError", (e) => errors.push("jsdomError: " + (e.message || e)));

const html = await (await fetch(BASE + "/")).text();
const appJs = await (await fetch(BASE + "/app.js")).text();

const dom = new JSDOM(html, {
  url: BASE + "/",
  runScripts: "outside-only",
  virtualConsole: vc,
});
const { window } = dom;

// Bridge jsdom's fetch to Node's global fetch with absolute URLs.
window.fetch = (input, init) => {
  const url = typeof input === "string" ? input : input.url;
  return globalThis.fetch(new URL(url, BASE).toString(), init);
};
window.addEventListener("error", (e) => errors.push("window.error: " + e.message));
window.addEventListener("unhandledrejection", (e) =>
  errors.push("unhandledrejection: " + (e.reason && e.reason.message ? e.reason.message : e.reason)));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeout = 30000, label = "condition") {
  const t0 = Date.now();
  while (Date.now() - t0 < timeout) {
    try { if (fn()) return true; } catch { /* retry */ }
    await sleep(200);
  }
  console.error("TIMEOUT waiting for:", label);
  return false;
}

let failures = 0;
function check(cond, label, extra = "") {
  console.log(`  [${cond ? "PASS" : "FAIL"}] ${label}${cond ? "" : "  " + extra}`);
  if (!cond) failures++;
}

window.eval(appJs);

// 1) init creates/loads a session and renders the empty state.
const sidOk = await waitFor(
  () => !window.document.querySelector("#sidText").textContent.includes("—"),
  10000, "session id");
check(sidOk, "UI initialized with session id", window.document.querySelector("#sidText").textContent);
check(window.document.querySelector("#diffBody").textContent.includes("还没有差分数据"),
  "empty diff state rendered");

// 2) One-click demo scene: uploads pair + locks metric + assigns.
window.document.querySelector("#demoBtn").click();
const demoOk = await waitFor(
  () => window.document.querySelectorAll("#diffBody tr").length >= 5
    && window.document.querySelector("#diffBody").textContent.includes("parse"),
  30000, "demo diff rows");
check(demoOk, "one-click demo renders diff rows");
const bodyText = window.document.querySelector("#diffBody").textContent;
for (const name of ["parse", "main", "lex", "add", "handle"]) {
  check(bodyText.includes(name), `diff table contains function ${name}`);
}
check(window.document.querySelector("#metricTitle").textContent.includes("samples"),
  "metric lock shows samples / count",
  window.document.querySelector("#metricTitle").textContent);
check(window.document.querySelector("#exportBtn").getAttribute("href").includes("/export"),
  "export button points at streaming endpoint");
check(window.document.querySelector("#statsRow").textContent.includes("5"),
  "stats show 5 export stacks");
check(window.document.querySelectorAll("#baselineList .pkg-item").length === 1,
  "baseline group has 1 package");
check(window.document.querySelectorAll("#targetList .pkg-item").length === 1,
  "target group has 1 package");
check(window.document.querySelector("#inboxCount").textContent === "0",
  "inbox empty after demo assignment");

// 3) Search filters the table.
const search = window.document.querySelector("#searchInput");
search.value = "parse";
search.dispatchEvent(new window.Event("input", { bubbles: true }));
await sleep(300);
const rowsAfterSearch = window.document.querySelectorAll("#diffBody tr").length;
check(rowsAfterSearch === 1, "search 'parse' narrows to one row", `rows=${rowsAfterSearch}`);
search.value = "";
search.dispatchEvent(new window.Event("input", { bubbles: true }));
await sleep(300);

// 4) Sort control switches to flat ascending without error.
const sortSel = window.document.querySelector("#sortSelect");
sortSel.value = "flat_diff|asc";
sortSel.dispatchEvent(new window.Event("change", { bubbles: true }));
await sleep(300);
check(window.document.querySelectorAll("#diffBody tr").length >= 5, "sort change re-renders rows");

// 5) Run the built-in bad-fixture self-check panel (19 bad packages).
window.document.querySelector("#selftestDetails").open = true;
window.document.querySelector("#runBadBtn").click();
const badOk = await waitFor(
  () => window.document.querySelectorAll("#badResults .st-row").length === 19,
  90000, "bad self-test rows");
check(badOk, "bad-fixture self-check produced 19 results",
  `rows=${window.document.querySelectorAll("#badResults .st-row").length}`);
const failBadges = window.document.querySelectorAll("#badResults .st-badge.fail").length;
const passBadges = window.document.querySelectorAll("#badResults .st-badge.pass").length;
check(passBadges === 19 && failBadges === 0, "all 19 bad packages rejected with expected code",
  `pass=${passBadges} fail=${failBadges}`);
// Session still has exactly the two demo packages (+ no bad ones).
const stateText = window.document.querySelector("#inboxCount").textContent
  + "|" + window.document.querySelector("#baseCount").textContent
  + "|" + window.document.querySelector("#targetCount").textContent;
check(stateText === "0|1|1", "session groups unchanged after bad bulk test", stateText);

await sleep(500);
check(errors.length === 0, "no uncaught browser/jsdom errors", errors.slice(0, 5).join(" || "));

console.log(`\nUI SMOKE ${failures === 0 ? "PASSED" : "FAILED"} (${failures} failures)`);
process.exit(failures === 0 ? 0 : 1);
