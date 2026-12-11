// Segments on a cloud workspace (ADR-038, update 2026-12-10), walked on
// the deployed hosted UI as on an iPhone 16, signed in as the check user
// as a viewer of WS. Run via `make hosted-segment-cloud-check`.
//
// The check user is put in the Cognito group ws-WS for this run only and
// taken out again at the end, also on a failure; the groups it has after
// the run are printed.
//
// Steps, with a shot each in OUT:
//   01-all-visitors  /w/WS/segments?source=SOURCE: the page shows the
//                    source's visitors, not "no visitor data"
//   02-mobile        Add a step > Device or country > Device is DEVICE:
//                    the size changes and is under all visitors
// Then the page's own POST /segments/query is sent again with START and
// END (the range of the old dataset's check), with no condition and with
// the device, so the numbers can be set against the server API of the old
// dataset. Everything goes to OUT/counts.json.
//
// Env: WS (default web-traffic), SOURCE (default heineli), DEVICE (default
// mobile), START (default 2026-11-05), END (default 2026-12-04), OUT
// (default docs/reviews/2026-12-10-segment-cloud/), BASE_URL (default
// https://ui.clavesa.dev), PROFILE (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const WS = env("WS", "web-traffic");
const SOURCE = env("SOURCE", "heineli");
const DEVICE = env("DEVICE", "mobile");
const START = env("START", "2026-11-05");
const END = env("END", "2026-12-04");
const OUT = (env("OUT", `${REPO}docs/reviews/2026-12-10-segment-cloud/`) + "/").replace(/\/+$/, "/");
const BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
const PROFILE = env("PROFILE", "personal");
const WAIT_MS = Number(env("WAIT_MS", "60000"));
const REGION = "eu-north-1";
const GROUP = `ws-${WS}`;

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const intOf = (s) => Number((s.replace(/[\s,]/g, "").match(/\d+/) ?? ["NaN"])[0]);

// --- The check user in group ws-WS for this run only ---------------------
const awsEnv = { ...process.env, AWS_PROFILE: PROFILE, AWS_REGION: REGION, AWS_DEFAULT_REGION: REGION };
const aws = (args) => execFileSync("aws", args, { encoding: "utf8", env: awsEnv, stdio: ["ignore", "pipe", "pipe"] });
const pool = execFileSync("terraform", [`-chdir=${REPO}hosted/infra`, "output", "-raw", "user_pool_id"], { encoding: "utf8", env: awsEnv }).trim();
const username = JSON.parse(
  aws(["ssm", "get-parameter", "--name", "/clavesa-ui/check-user", "--with-decryption", "--query", "Parameter.Value", "--output", "text"]),
).username;
const groups = () =>
  aws(["cognito-idp", "admin-list-groups-for-user", "--user-pool-id", pool, "--username", username, "--query", "Groups[].GroupName", "--output", "text"])
    .trim()
    .split(/\s+/)
    .filter(Boolean);
const before = groups();
const added = !before.includes(GROUP);
console.log(`check user groups before: ${before.join(" ") || "(none)"}`);
if (added) aws(["cognito-idp", "admin-add-user-to-group", "--user-pool-id", pool, "--username", username, "--group-name", GROUP]);

function restoreGroups() {
  if (added) aws(["cognito-idp", "admin-remove-user-from-group", "--user-pool-id", pool, "--username", username, "--group-name", GROUP]);
  const after = groups();
  console.log(`check user groups after: ${after.join(" ") || "(none)"}`);
  if (added && after.includes(GROUP)) fail(`the check user is still in group ${GROUP}`);
}

// --- Browser -------------------------------------------------------------
mkdirSync(OUT, { recursive: true });
const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const counts = { workspace: WS, source: SOURCE, device: DEVICE, page: {}, api: {} };
let browser;
try {
  const tok = hostedSignIn({ repo: REPO, profile: PROFILE });
  console.log(`signed in as the check user on ${BASE} (tokens not printed)`);
  browser = await chromium.launch();
  const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  await plantSession(ctx, tok);
  const page = await ctx.newPage();
  page.on("console", (m) => {
    if (m.type() === "error") fail(`console error on ${new URL(page.url()).pathname}: ${m.text().slice(0, 300)}`);
  });
  page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
  let query = null; // the page's own POST /segments/query: url, headers, body
  let lastAnswer = null;
  page.on("response", async (r) => {
    if (!/\/api\//.test(r.url())) return;
    if (r.status() >= 400) fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()} ${(await r.text().catch(() => "")).slice(0, 200)}`);
    else if (/\/segments\/query$/.test(new URL(r.url()).pathname)) {
      try {
        const body = JSON.parse(r.request().postData() ?? "{}");
        const headers = Object.fromEntries(Object.entries(await r.request().allHeaders()).filter(([k]) => !k.startsWith(":")));
        query = { url: r.url(), headers, body };
        const res = await r.json();
        lastAnswer = { conds: body.segments?.[0]?.conditions?.length ?? 0, range: res.range, total: res.total, a: res.segments?.[0] };
      } catch {
        /* a page closing mid-answer */
      }
    }
  });

  async function shot(name) {
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(500);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    if (wide > 0) fail(`${name}: the page scrolls sideways by ${wide} px`);
    await page.screenshot({ path: `${OUT}${name}.png`, fullPage: false });
    console.log(`shot ${OUT}${name}.png`);
  }
  const num = async () => intOf(await page.getByTestId("segments-size-a-n").innerText());
  async function settled(conds) {
    const end = Date.now() + WAIT_MS;
    while (Date.now() < end) {
      await sleep(400);
      if (lastAnswer && lastAnswer.conds === conds) {
        const n = await num().catch(() => NaN);
        if (n === lastAnswer.a?.visitors) return n;
      }
    }
    return num();
  }

  // 01: the page with the source's visitors.
  await page.goto(`${BASE}/w/${WS}/segments?source=${encodeURIComponent(SOURCE)}`, { waitUntil: "domcontentloaded" });
  const size = page.getByTestId("segments-size-a");
  const empty = page.getByTestId("segments-empty");
  await Promise.race([size.waitFor({ timeout: WAIT_MS }), empty.waitFor({ timeout: WAIT_MS })]);
  if (await empty.isVisible()) throw new Error(`the page says: ${(await empty.innerText()).replace(/\s+/g, " ").trim()}`);
  await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
  const all = await settled(0);
  const sAll = (await size.innerText()).replace(/\s+/g, " ").trim();
  counts.page.all = { visitors: all, sessions: lastAnswer?.a?.sessions, range: lastAnswer?.range, summary: sAll };
  console.log(`all visitors: ${sAll} (${lastAnswer?.range?.start} to ${lastAnswer?.range?.end})`);
  if (!(all > 0)) fail(`all visitors: ${all}`);
  if (!new RegExp(SOURCE, "i").test(query?.body?.source ?? "")) fail(`the page asked for source ${query?.body?.source}, not ${SOURCE}`);
  await shot("01-all-visitors");

  // 02: Device is DEVICE.
  await page.getByTestId("segment-add-condition").click();
  const sheet = page.getByTestId("segment-add-sheet");
  await sheet.getByTestId("segment-kinds").getByRole("button", { name: "Device or country" }).click();
  const editor = page.getByTestId("segment-chip-editor");
  await editor.getByLabel("Device or country", { exact: true }).selectOption("device");
  await editor.getByLabel("Device", { exact: true }).selectOption(DEVICE);
  await editor.getByTestId("segment-chip-done").click();
  const nDev = await settled(1);
  const sDev = (await size.innerText()).replace(/\s+/g, " ").trim();
  counts.page.device = { visitors: nDev, sessions: lastAnswer?.a?.sessions, range: lastAnswer?.range, summary: sDev };
  console.log(`${DEVICE}: ${sDev}`);
  if (!(nDev > 0) || nDev >= all) fail(`${DEVICE}: ${nDev} of ${all}`);
  await shot("02-mobile");

  // The same server, the old dataset's range.
  if (!query) throw new Error("no POST /segments/query was seen");
  const ask = async (conditions) => {
    const body = { ...query.body, days: undefined, next: false, start: START, end: END, segments: [{ ...query.body.segments[0], conditions }] };
    const r = await page.request.post(query.url, { headers: query.headers, data: body });
    if (!r.ok()) throw new Error(`POST ${new URL(query.url).pathname} ${START}..${END}: ${r.status()} ${(await r.text()).slice(0, 200)}`);
    return r.json();
  };
  const cond = query.body.segments[0].conditions;
  const rAll = await ask([]);
  const rDev = await ask(cond);
  counts.api = {
    range: rAll.range,
    all: { visitors: rAll.segments[0].visitors, sessions: rAll.segments[0].sessions },
    device: { visitors: rDev.segments[0].visitors, sessions: rDev.segments[0].sessions },
  };
  console.log(`${START} to ${END}: all ${counts.api.all.visitors} visitors / ${counts.api.all.sessions} sessions; ${DEVICE} ${counts.api.device.visitors} / ${counts.api.device.sessions}`);
} catch (e) {
  fail(`stopped: ${String(e.message ?? e).split("\n")[0]}`);
} finally {
  await browser?.close();
  restoreGroups();
}

writeFileSync(`${OUT}counts.json`, JSON.stringify(counts, null, 2) + "\n");
console.log(`counts in ${OUT}counts.json`);
if (failures.length) {
  console.log(`${failures.length} failure(s)`);
  process.exit(1);
}
console.log(`all checks passed; shots in ${OUT}`);
