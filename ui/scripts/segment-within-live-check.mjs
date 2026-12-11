// The When chip of a segment (ADR-038, update 2026-12-08), walked on the
// deployed hosted UI as Vesa walks it on an iPhone 16, signed in as an
// admin. Run via `make hosted-segment-within-check`.
//
// The check user is put in the Cognito group "all" for this run only and
// taken out again at the end, also on a failure; the groups it has after
// the run are printed from admin-list-groups-for-user.
//
// Steps, with a shot each in OUT:
//   01-two-conditions  Read at least PAGES pages, and Did EVENT: the size
//   02-same-session    When > In the same session: the size changes and
//                      the summary says "in the same session"
//   03-within-7-days   When > Within 7 days of the first visit: the size
//                      changes again and the summary says so
//   04-saved-reloaded  Save as NAME, reload, open NAME: the When chip and
//                      the summary keep "within 7 days", the size is the same
// The saved segment is deleted at the end.
//
// The sizes of each step are written to OUT/counts.json with the range
// the server answered for, so they can be checked against a direct query
// on the extract (scripts/segment-within-reference.sql).
//
// Env: WS (default ecarbrowser-traffic), PAGES (default 3), EVENT
// (default url_interest), NAME, OUT (default
// docs/reviews/2026-12-08-segment-within/), BASE_URL (default
// https://ui.clavesa.dev), PROFILE (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const WS = env("WS", "ecarbrowser-traffic");
const PAGES = env("PAGES", "3");
const EVENT = env("EVENT", "url_interest");
const NAME = env("NAME", "Check: pages and event within 7 days");
const OUT = (env("OUT", `${REPO}docs/reviews/2026-12-08-segment-within/`) + "/").replace(/\/+$/, "/");
const BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
const PROFILE = env("PROFILE", "personal");
const WAIT_MS = Number(env("WAIT_MS", "60000"));
const REGION = "eu-north-1";
const GROUP = "all";

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- The check user in group "all" for this run only ---------------------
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

const counts = { workspace: WS, pages: Number(PAGES), event: EVENT, steps: {} };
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
  // The last answer of POST /segments/query: its range and sizes.
  let lastAnswer = null;
  page.on("response", async (r) => {
    if (!/\/api\//.test(r.url())) return;
    if (r.status() >= 400) fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`);
    else if (/\/segments\/query$/.test(new URL(r.url()).pathname)) {
      try {
        const body = JSON.parse(r.request().postData() ?? "{}");
        const res = await r.json();
        lastAnswer = { within: body.segments?.[0]?.within ?? "", range: res.range, total: res.total?.visitors, a: res.segments?.[0]?.visitors };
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
  const size = page.getByTestId("segments-size-a");
  const summary = async () => (await size.innerText()).replace(/\s+/g, " ").trim();
  const num = async () => {
    const m = (await page.getByTestId("segments-size-a-n").innerText()).replace(/[\s,]/g, "").match(/\d+/);
    return m ? Number(m[0]) : NaN;
  };
  // Waits until the summary text and the size settle after a change.
  async function settled(within, prev) {
    const end = Date.now() + WAIT_MS;
    while (Date.now() < end) {
      await sleep(400);
      if (lastAnswer && lastAnswer.within === within) {
        const n = await num().catch(() => NaN);
        if (n === lastAnswer.a && n !== prev) return n;
        if (n === lastAnswer.a && prev === undefined) return n;
      }
    }
    return num();
  }
  const a = page.getByTestId("segment-a");

  await page.goto(`${BASE}/w/${WS}/segments`, { waitUntil: "domcontentloaded" });
  await size.waitFor({ timeout: WAIT_MS });
  await a.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
  const all = await num();
  console.log(`all visitors: ${all}`);

  // Two conditions: Read at least PAGES pages, and Did EVENT.
  await a.getByTestId("segment-add-condition").click();
  await page.getByTestId("segment-kinds").getByRole("button", { name: "Read pages" }).click();
  await a.getByTestId("segment-chip-editor").getByLabel("Pages", { exact: true }).selectOption(PAGES);
  await a.getByTestId("segment-chip-done").click();
  await a.getByTestId("segment-add-condition").click();
  await page.getByTestId("segment-kinds").getByRole("button", { name: "Did an event" }).click();
  await a.getByTestId("segment-chip-editor").getByLabel("Event", { exact: true }).selectOption(EVENT);
  await a.getByTestId("segment-chip-done").click();
  const nAny = await settled("", all);
  const sAny = await summary();
  counts.steps.any = { visitors: nAny, summary: sAny, range: lastAnswer?.range, total: lastAnswer?.total };
  console.log(`any time: ${sAny}`);
  if (!(nAny > 0) || nAny === all) fail(`two conditions: the size is ${nAny} of ${all}`);
  if ((await a.getByTestId("segment-when").innerText()).trim() !== "Any time") fail("the When chip does not say Any time");
  await shot("01-two-conditions");

  // When > In the same session.
  await a.getByTestId("segment-when").click();
  await a.getByTestId("segment-when-session").click();
  const nSess = await settled("session", nAny);
  const sSess = await summary();
  counts.steps.session = { visitors: nSess, summary: sSess, range: lastAnswer?.range };
  console.log(`same session: ${sSess}`);
  if (nSess === nAny) fail(`same session: the size did not change (${nAny})`);
  if (nSess > nAny) fail(`same session: ${nSess} is more than any time ${nAny}`);
  if (!/in the same session/.test(sSess)) fail(`same session: the summary does not say it: ${sSess}`);
  if ((await a.getByTestId("segment-when").innerText()).trim() !== "Same session") fail("the When chip does not say Same session");
  await shot("02-same-session");

  // When > Within 7 days of the first visit.
  await a.getByTestId("segment-when").click();
  await a.getByTestId("segment-when-7d").click();
  const n7 = await settled("7d", nSess);
  const s7 = await summary();
  counts.steps.within7d = { visitors: n7, summary: s7, range: lastAnswer?.range };
  console.log(`within 7 days: ${s7}`);
  if (n7 === nSess) fail(`within 7 days: the size did not change (${nSess})`);
  if (n7 > nAny) fail(`within 7 days: ${n7} is more than any time ${nAny}`);
  if (!/within 7 days of the first visit/.test(s7)) fail(`within 7 days: the summary does not say it: ${s7}`);
  await shot("03-within-7-days");

  // Save, reload, open: the scope is kept.
  await page.getByTestId("segment-save").click();
  await page.getByTestId("segment-save-name").fill(NAME);
  await page.getByTestId("segment-save-ok").click();
  const saved = page.getByTestId("segments-saved-open").filter({ hasText: NAME });
  await saved.waitFor({ timeout: WAIT_MS });
  await page.reload({ waitUntil: "domcontentloaded" });
  await size.waitFor({ timeout: WAIT_MS });
  await saved.waitFor({ timeout: WAIT_MS });
  lastAnswer = null;
  await saved.click();
  const nBack = await settled("7d");
  const sBack = await summary();
  counts.steps.reloaded = { visitors: nBack, summary: sBack };
  console.log(`after reload, opened "${NAME}": ${sBack}`);
  if (nBack !== n7) fail(`after reload: ${nBack}, before ${n7}`);
  if (!/within 7 days of the first visit/.test(sBack)) fail(`after reload: the summary lost the scope: ${sBack}`);
  if ((await a.getByTestId("segment-when").innerText()).trim() !== "Within 7 days") fail("after reload: the When chip does not say Within 7 days");
  await shot("04-saved-reloaded");

  // Clean up: delete the saved segment.
  page.once("dialog", (d) => d.accept());
  await page.getByRole("button", { name: `Delete ${NAME}` }).click();
  await saved.waitFor({ state: "detached", timeout: WAIT_MS }).catch(() => fail(`the saved segment "${NAME}" was not deleted`));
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
