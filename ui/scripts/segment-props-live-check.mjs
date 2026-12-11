// Event-property "where" filters on Segments steps (ADR-038, mockups A
// and B), walked as Vesa walks it on an iPhone 16, signed in as an admin.
// Run via `make hosted-segment-props-check`.
//
// The check user is put in the Cognito group "all" for this run only and
// taken out again at the end, also on a failure; its groups after the run
// are printed.
//
// On WS, a shot each in OUT:
//   01-sheet        Add a step: "Did screen" with its count and a ›
//   02-drill        › on it: the values of name with counts (A)
//   03-step-1       tap signin: step 1 "Did screen where name is signin"
//   04-drill-3      step 3: › on screen again, the values among the segment
//   05-plain        three steps: screen where name is signin, signin,
//                   screen where name is map
//   06-ordered      In this order: the funnel of mockup B
//   07-where-form   step 3's where: the form, operator starts with
//   08-starts-with  step 3 where name starts with "map"
//   09-reloaded     Save as NAME, reload, open NAME: the same funnel
//                   (not on a local server, which is read-only)
//   10-split        step 2 split by SPLIT (mockup C): a bar per value,
//                   each with how many reach step 3
// The saved NAME is deleted at the end. Every count the page showed, with
// the definition sent and the range, goes to OUT/counts.json for
// scripts/segment-props-reference.py to count on the published extract.
//
// Env: WS (default omatienoo-traffic), EVENT (screen), KEY (name), FIRST
// (signin), MIDDLE (signin, the event of step 2), LAST (map), NAME, OUT
// (default docs/reviews/2026-12-09-event-props/), BASE_URL, PROFILE
// (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => (process.env[k] === undefined ? d : process.env[k]);
const WS = env("WS", "omatienoo-traffic");
const EVENT = env("EVENT", "screen");
const KEY = env("KEY", "name");
const FIRST = env("FIRST", "signin");
const MIDDLE = env("MIDDLE", "signin");
const LAST = env("LAST", "map");
const SPLIT = env("SPLIT", "method");
const NAME = env("NAME", "Check: where filters");
const OUT = (env("OUT", `${REPO}docs/reviews/2026-12-09-event-props/`) + "/").replace(/\/+$/, "/");
const BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
const LOCAL = /^http:\/\/(127\.0\.0\.1|localhost)/.test(BASE);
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
let restoreGroups = () => {};
if (!LOCAL) {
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
  restoreGroups = () => {
    if (added) aws(["cognito-idp", "admin-remove-user-from-group", "--user-pool-id", pool, "--username", username, "--group-name", GROUP]);
    const after = groups();
    console.log(`check user groups after: ${after.join(" ") || "(none)"}`);
    if (added && after.includes(GROUP)) fail(`the check user is still in group ${GROUP}`);
  };
}

mkdirSync(OUT, { recursive: true });
const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const counts = { base: BASE, workspaces: {} };
let browser;
try {
  browser = await chromium.launch();
  const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  if (!LOCAL) {
    const tok = hostedSignIn({ repo: REPO, profile: PROFILE });
    console.log(`signed in as the check user on ${BASE} (tokens not printed)`);
    await plantSession(ctx, tok);
  }
  const page = await ctx.newPage();
  page.on("console", (m) => {
    if (m.type() === "error") fail(`console error on ${new URL(page.url()).pathname}: ${m.text().slice(0, 300)}`);
  });
  page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
  // Every answer of POST /segments/query, in order, with the body sent.
  const answers = [];
  page.on("response", async (r) => {
    if (!/\/api\//.test(r.url())) return;
    if (r.status() >= 400) fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`);
    else if (/\/segments\/query$/.test(new URL(r.url()).pathname)) {
      try {
        answers.push({ body: JSON.parse(r.request().postData() ?? "{}"), res: await r.json() });
      } catch {
        /* a page closing mid-answer */
      }
    }
  });

  async function shot(name) {
    await sleep(400);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    if (wide > 0) fail(`${name}: the page scrolls sideways by ${wide} px`);
    await page.screenshot({ path: `${OUT}${name}.png`, fullPage: false });
    console.log(`shot ${OUT}${name}.png`);
  }
  const intOf = (t) => {
    const m = String(t).replace(/[\s,]/g, "").match(/\d+/);
    return m ? Number(m[0]) : NaN;
  };
  // Waits for the answer to the segment the page now shows, and for the
  // column to show its numbers; returns the answer.
  async function settle(test, what) {
    const end = Date.now() + WAIT_MS;
    while (Date.now() < end) {
      await sleep(300);
      const a = [...answers].reverse().find((x) => test(x.body.segments?.[0]));
      if (!a) continue;
      const want = (a.res.segments?.[0]?.steps ?? []).map((s) => s.visitors);
      const shown = (await page.getByTestId("segment-step-n").allInnerTexts()).map(intOf);
      if (shown.length === want.length && shown.every((n, i) => n === want[i])) return a;
    }
    throw new Error(`${what}: the column did not show the answer in ${WAIT_MS} ms`);
  }
  const column = async () => {
    const labels = await page.getByTestId("segment-step-label").allInnerTexts();
    const ns = (await page.getByTestId("segment-step-n").allInnerTexts()).map(intOf);
    const subs = await page.getByTestId("segment-step").evaluateAll((els) =>
      els.map((e) => e.querySelector('[data-testid="segment-step-sub"]')?.textContent ?? ""),
    );
    return labels.map((l, i) => ({ label: l.trim(), visitors: ns[i], sub: subs[i] }));
  };

  // Opens the sheet; returns its candidates as shown, before any tap.
  async function openSheet() {
    await page.getByTestId("segment-add-condition").click();
    const sheet = page.getByTestId("segment-add-sheet");
    await sheet.waitFor({ timeout: WAIT_MS });
    await sheet.getByTestId("segment-candidate").first().waitFor({ timeout: WAIT_MS });
    await sleep(300);
    const labels = await sheet.getByTestId("segment-candidate-label").allInnerTexts();
    const ns = (await sheet.getByTestId("segment-candidate-n").allInnerTexts()).map(intOf);
    const list = labels.map((l, i) => ({ label: l.trim(), visitors: ns[i] }));
    if (list.length === 0) fail("the sheet lists no candidates");
    if (list.some((c) => Number.isNaN(c.visitors))) fail("a candidate shows no count");
    for (let i = 1; i < list.length; i++) {
      if (list[i].visitors > list[i - 1].visitors) fail(`the sheet is not largest first at ${list[i].label}`);
    }
    return { sheet, list };
  }
  async function pick(sheet, list, n, want) {
    let c = want ? list.find((x) => x.label === want) : undefined;
    if (want && !c) throw new Error(`no candidate "${want}" among: ${list.map((x) => x.label).join("; ")}`);
    if (!c) c = list.find((x) => /^(Read a page on |Did )/.test(x.label) && x.visitors > 0);
    if (!c) throw new Error(`no page or event candidate for step ${n}`);
    await sheet.getByTestId("segment-candidate").filter({ hasText: c.label }).first().click();
    await sheet.waitFor({ state: "detached", timeout: WAIT_MS });
    return c;
  }

  // The sheet's candidate row of "Did <event>" (no filter).
  const esc = (t) => t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const label = (ev) => page.locator('[data-testid="segment-candidate-label"]', { hasText: new RegExp(`^Did ${esc(ev)}$`) });
  const candidate = (sheet, ev) => sheet.getByTestId("segment-candidate").filter({ has: label(ev) });
  const candRow = (sheet, ev) => sheet.getByTestId("segment-candidates").locator("li").filter({ has: label(ev) });

  // In the open sheet: › on "Did <ev>", wait for the values of KEY; returns them as shown.
  async function drill(sheet, ev) {
    const row = candRow(sheet, ev).first();
    await row.waitFor({ timeout: WAIT_MS });
    await row.getByTestId("segment-candidate-drill").click();
    const d = sheet.getByTestId("segment-drill");
    await d.waitFor({ timeout: WAIT_MS });
    await d.getByTestId("segment-drill-value").first().waitFor({ timeout: WAIT_MS });
    const tabs = await d.getByTestId("segment-drill-tab").allInnerTexts();
    if (tabs.length && !tabs.map((t) => t.trim()).includes(KEY)) fail(`${ev}: no ${KEY} tab among ${tabs}`);
    if (tabs.length) await d.getByTestId("segment-drill-tab").filter({ hasText: KEY }).first().click();
    await sleep(300);
    const vals = await d.getByTestId("segment-drill-value").evaluateAll((els) => els.map((e) => ({ value: e.dataset.value, visitors: Number(e.dataset.visitors) })));
    const any = Number(await d.getByTestId("segment-drill-any").getAttribute("data-visitors"));
    for (let i = 1; i < vals.length; i++) if (vals[i].visitors > vals[i - 1].visitors) fail(`${ev}: drill values not largest first at ${vals[i].value}`);
    for (const v of vals) if (v.visitors > any) fail(`${ev}: value ${v.value} (${v.visitors}) is more than Any ${ev} (${any})`);
    return { d, vals, any };
  }

  async function walk(ws) {
    const rec = { event: EVENT, key: KEY };
    counts.workspaces[ws] = rec;
    answers.length = 0;
    await page.goto(`${BASE}/w/${ws}/segments`, { waitUntil: "domcontentloaded" });
    await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
    await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
    const all = intOf(await page.getByTestId("segment-step-all-n").innerText());
    rec.all = all;
    console.log(`${ws}: all visitors ${all}`);

    // Step 1: Add a step > Did screen > › > signin.
    let { sheet, list } = await openSheet();
    const plainEvent = list.find((c) => c.label === `Did ${EVENT}`);
    if (!plainEvent) throw new Error(`no "Did ${EVENT}" in the sheet: ${list.map((c) => c.label).join("; ")}`);
    if ((await candRow(sheet, EVENT).getByTestId("segment-candidate-drill").count()) === 0) fail(`"Did ${EVENT}" has no ›`);
    await candRow(sheet, EVENT).first().scrollIntoViewIfNeeded();
    await shot(`${ws}-01-sheet`);
    let dr = await drill(sheet, EVENT);
    rec.drill_1 = { any: dr.any, values: dr.vals };
    console.log(`${ws}: drill 1: Any ${EVENT} ${dr.any}; ${dr.vals.map((v) => `${v.value} ${v.visitors}`).join(", ")}`);
    if (dr.any !== plainEvent.visitors) fail(`Any ${EVENT} ${dr.any} differs from the sheet's Did ${EVENT} ${plainEvent.visitors}`);
    await shot(`${ws}-02-drill`);
    let want = dr.vals.find((v) => v.value === FIRST);
    if (!want) throw new Error(`no value ${FIRST} in the drill`);
    await dr.d.getByTestId("segment-drill-value").and(page.locator(`[data-value="${FIRST}"]`)).click();
    await sheet.waitFor({ state: "detached", timeout: WAIT_MS });
    let a = await settle((s) => s?.conditions?.length === 1 && s.conditions[0].props?.[0]?.values?.[0] === FIRST, "step 1");
    if (a.res.segments[0].visitors !== want.visitors) fail(`${FIRST}: ${want.visitors} before the tap, the segment has ${a.res.segments[0].visitors}`);
    const label1 = (await page.getByTestId("segment-step-label").first().innerText()).trim();
    if (label1 !== `Did ${EVENT} where ${KEY} is ${FIRST}`) fail(`step 1 reads "${label1}"`);
    await shot(`${ws}-03-step-1`);

    // Step 2: Did signin, from the list.
    ({ sheet, list } = await openSheet());
    const mid = list.find((c) => c.label === `Did ${MIDDLE}`);
    if (!mid) throw new Error(`no "Did ${MIDDLE}" in the sheet`);
    await candidate(sheet, MIDDLE).first().click();
    await sheet.waitFor({ state: "detached", timeout: WAIT_MS });
    a = await settle((s) => s?.conditions?.length === 2, "step 2");
    if (a.res.segments[0].visitors !== mid.visitors) fail(`Did ${MIDDLE}: ${mid.visitors} before the tap, ${a.res.segments[0].visitors} after`);

    // Step 3: Did screen > › > map, counted among the segment.
    ({ sheet, list } = await openSheet());
    dr = await drill(sheet, EVENT);
    rec.drill_3 = { any: dr.any, values: dr.vals, def: a.body.segments[0], range: a.res.range };
    console.log(`${ws}: drill 3: Any ${EVENT} ${dr.any}; ${dr.vals.map((v) => `${v.value} ${v.visitors}`).join(", ")}`);
    await shot(`${ws}-04-drill-3`);
    want = dr.vals.find((v) => v.value === LAST);
    if (!want) throw new Error(`no value ${LAST} in the drill of step 3`);
    await dr.d.getByTestId("segment-drill-value").and(page.locator(`[data-value="${LAST}"]`)).click();
    await sheet.waitFor({ state: "detached", timeout: WAIT_MS });
    a = await settle((s) => s?.conditions?.length === 3, "step 3");
    if (a.res.segments[0].visitors !== want.visitors) fail(`${LAST}: ${want.visitors} before the tap, ${a.res.segments[0].visitors} after`);
    const plain = await column();
    rec.plain = { column: plain, def: a.body.segments[0], range: a.res.range, total: a.res.total.visitors };
    console.log(`${ws}: plain: ${plain.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
    await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
    await shot(`${ws}-05-plain`);

    // In this order: the funnel of mockup B.
    await page.getByTestId("segment-ordered").check();
    a = await settle((s) => s?.conditions?.some((c) => c.kind === "sequence"), "in order");
    const ord = await column();
    rec.ordered = { column: ord, def: a.body.segments[0], range: a.res.range, total: a.res.total.visitors };
    console.log(`${ws}: ordered: ${ord.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
    const seqDef = a.body.segments[0].conditions.find((c) => c.kind === "sequence");
    if (seqDef.steps[0].props?.[0]?.values?.[0] !== FIRST || seqDef.steps[2].props?.[0]?.values?.[0] !== LAST) fail(`the sequence lost its where filters: ${JSON.stringify(seqDef)}`);
    await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
    await shot(`${ws}-06-ordered`);

    // B: step 3's where filter, edited: starts with LAST.
    await page.getByTestId("segment-step").nth(2).click();
    const ed = page.getByTestId("segment-chip-editor");
    await ed.waitFor({ timeout: WAIT_MS });
    await ed.getByTestId("segment-where-chip").first().click();
    const form = ed.getByTestId("segment-where-form");
    await form.waitFor({ timeout: WAIT_MS });
    const ops = await form.getByTestId("segment-where-op").locator("option").allInnerTexts();
    rec.operators = ops;
    const wantOps = ["is one of", "is not one of", "contains", "does not contain", "starts with", "matches regex", "is set", "is not set"];
    if (JSON.stringify(ops) !== JSON.stringify(wantOps)) fail(`operators: ${ops.join(", ")}`);
    await form.getByTestId("segment-where-op").selectOption("starts_with");
    await form.getByTestId("segment-where-text").fill(LAST);
    await form.scrollIntoViewIfNeeded();
    await shot(`${ws}-07-where-form`);
    await form.getByTestId("segment-where-save").click();
    a = await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && c.steps?.[2]?.props?.[0]?.op === "starts_with"), "starts with");
    await page.getByTestId("segment-chip-done").click();
    const sw = await column();
    rec.starts_with = { column: sw, def: a.body.segments[0], range: a.res.range, total: a.res.total.visitors };
    console.log(`${ws}: step 3 starts with ${LAST}: ${sw.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
    if (sw[2].visitors < ord[2].visitors) fail(`starts with ${LAST} (${sw[2].visitors}) is fewer than is ${LAST} (${ord[2].visitors})`);
    await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
    await shot(`${ws}-08-starts-with`);

    // Save, reload, open: the same funnel (a local server is read-only).
    if (!LOCAL) {
      await page.getByTestId("segment-save").click();
      await page.getByTestId("segment-save-name").fill(NAME);
      await page.getByTestId("segment-save-ok").click();
      const saved = page.getByTestId("segments-saved-open").filter({ hasText: NAME });
      await saved.waitFor({ timeout: WAIT_MS });
      await page.reload({ waitUntil: "domcontentloaded" });
      await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
      await saved.waitFor({ timeout: WAIT_MS });
      answers.length = 0;
      await saved.click();
      await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && c.steps?.[2]?.props?.[0]?.op === "starts_with"), "reopened");
      const back = await column();
      rec.reloaded = back;
      if (JSON.stringify(back.map((r) => [r.label, r.visitors])) !== JSON.stringify(sw.map((r) => [r.label, r.visitors]))) {
        fail(`after reload ${JSON.stringify(back)}, before ${JSON.stringify(sw)}`);
      }
      await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
      await shot(`${ws}-09-reloaded`);
    }

    // C: step 2 split by SPLIT.
    await page.getByTestId("segment-step").nth(1).click();
    const ed2 = page.getByTestId("segment-chip-editor");
    await ed2.waitFor({ timeout: WAIT_MS });
    await ed2.getByTestId("segment-split").selectOption(SPLIT);
    a = await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && c.steps?.[1]?.split === SPLIT), "split");
    await page.getByTestId("segment-chip-done").click();
    const splitRows = await page
      .getByTestId("segment-split-row")
      .evaluateAll((els) => els.map((e) => ({ value: e.dataset.value, visitors: Number(e.dataset.visitors), last: Number(e.dataset.last) })));
    const sc = await column();
    rec.split = { key: SPLIT, step: 2, rows: splitRows, column: sc, def: a.body.segments[0], range: a.res.range };
    console.log(`${ws}: step 2 split by ${SPLIT}: ${splitRows.map((r) => `${r.value} ${r.visitors} -> ${r.last}`).join(", ")}`);
    if (splitRows.length === 0) fail(`step 2 split by ${SPLIT} shows no rows`);
    const want2 = a.res.segments[0].steps[1].split ?? [];
    if (JSON.stringify(want2) !== JSON.stringify(splitRows)) fail(`split rows ${JSON.stringify(splitRows)}, answer ${JSON.stringify(want2)}`);
    if (JSON.stringify(sc.map((r) => r.visitors)) !== JSON.stringify(sw.map((r) => r.visitors))) fail(`a split changed the funnel: ${sc.map((r) => r.visitors)}`);
    for (const r of splitRows) if (r.visitors > sc[1].visitors || r.last > r.visitors) fail(`split row ${r.value} out of bounds`);
    await page.getByTestId("segment-split-rows").evaluate((e) => e.scrollIntoView({ block: "center" }));
    await shot(`${ws}-10-split`);

    if (!LOCAL) {
      page.once("dialog", (d) => d.accept());
      await page.getByRole("button", { name: `Delete ${NAME}` }).click();
      await page
        .getByTestId("segments-saved-open")
        .filter({ hasText: NAME })
        .waitFor({ state: "detached", timeout: WAIT_MS })
        .catch(() => fail(`the saved segment "${NAME}" was not deleted`));
    }
  }

  try {
    await walk(WS);
  } catch (e) {
    fail(`${WS}: stopped: ${String(e.message ?? e).split("\n")[0]}`);
    console.log(String(e.stack ?? "").split("\n").filter((l) => l.includes("segment-props-live-check")).slice(0, 3).join("\n"));
  }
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
