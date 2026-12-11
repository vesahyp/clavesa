// Narrowing steps and steps in order on the Segments page (ADR-038 slice
// 4), walked as Vesa walks it on an iPhone 16, signed in as an admin. Run
// via `make hosted-segment-steps-check`.
//
// On the deployed site the check user is put in the Cognito group "all"
// for this run only and taken out again at the end, also on a failure; its
// groups after the run are printed. With BASE_URL on 127.0.0.1 (make
// hosted-local) there is no sign-in.
//
// WS, with a shot each in OUT:
//   <ws>-01-sheet        Add a step: the sheet ranks what could come next,
//                        each with its count, before any tap
//   <ws>-02-sheet-2      the sheet again after step 1: counts of the segment
//   <ws>-03-three-steps  three steps as plain conditions (AND)
//   <ws>-04-ordered      In this order: the column is a funnel
//   <ws>-05-ordered-7d   When > Within 7 days of step 1
//   <ws>-06-reloaded     Save as NAME, reload, open NAME: the same funnel
//   <ws>-07-older        OLDER (a segment saved before this change) opens
// The saved NAME is deleted at the end. OTHERS (space separated) get
// steps 01, 03, 04 and 05 only, and OLDER when they have one.
//
// The steps are picked from the sheet: STEPS="label|label|label" by their
// text, else the first page or event candidates. Every ordered funnel is
// written to OUT/counts.json with the range and the definition sent, for
// scripts/segment-steps-reference.py to count independently.
//
// Env: WS (default omatienoo-traffic), OTHERS (default "ecarbrowser-traffic
// site-traffic"), STEPS, NAME, OLDER (default: the first saved segment
// that is not NAME), OUT (default docs/reviews/2026-12-09-segment-steps/),
// BASE_URL (default https://ui.clavesa.dev), PROFILE (default personal),
// WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => (process.env[k] === undefined ? d : process.env[k]);
const WS = env("WS", "omatienoo-traffic");
const OTHERS = env("OTHERS", "ecarbrowser-traffic site-traffic").split(/\s+/).filter(Boolean);
const STEPS = env("STEPS", "").split("|").filter(Boolean);
const NAME = env("NAME", "Check: three steps in order");
const OLDER = env("OLDER", "");
const OUT = (env("OUT", `${REPO}docs/reviews/2026-12-09-segment-steps/`) + "/").replace(/\/+$/, "/");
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

  async function walk(ws, full) {
    const tag = ws;
    const rec = { steps_picked: [] };
    counts.workspaces[ws] = rec;
    answers.length = 0;
    await page.goto(`${BASE}/w/${ws}/segments`, { waitUntil: "domcontentloaded" });
    await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
    await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
    const all = intOf(await page.getByTestId("segment-step-all-n").innerText());
    console.log(`${ws}: all visitors ${all}`);

    // Three steps from the sheet, the counts seen before each tap.
    for (let k = 1; k <= 3; k++) {
      const { sheet, list } = await openSheet();
      console.log(`${ws}: sheet ${k}: ${list.slice(0, 5).map((c) => `${c.label} ${c.visitors}`).join("; ")}`);
      if (k === 1) await shot(`${tag}-01-sheet`);
      if (k === 2 && full) await shot(`${tag}-02-sheet-2`);
      const c = await pick(sheet, list, k, STEPS[k - 1]);
      rec.steps_picked.push(c);
      const a = await settle((s) => s?.conditions?.length === k, `step ${k}`);
      const size = a.res.segments[0].visitors;
      if (c.visitors !== size) fail(`${ws}: "${c.label}" showed ${c.visitors} before the tap, the segment has ${size} after`);
    }
    const plain = await column();
    rec.plain = plain;
    console.log(`${ws}: plain: ${plain.map((r) => `${r.label} ${r.visitors} (${r.sub})`).join(" | ")}`);
    for (let i = 1; i < plain.length; i++) if (plain[i].visitors > plain[i - 1].visitors) fail(`${ws}: plain step ${i + 1} grows`);
    await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
    await shot(`${tag}-03-three-steps`);

    // In this order.
    await page.getByTestId("segment-ordered").check();
    let a = await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && !c.window), "in order");
    const ord = await column();
    rec.ordered = { column: ord, def: a.body.segments[0], range: a.res.range, total: a.res.total.visitors };
    console.log(`${ws}: ordered: ${ord.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
    for (let i = 0; i < ord.length; i++) {
      if (ord[i].visitors > plain[i].visitors) fail(`${ws}: ordered step ${i + 1} (${ord[i].visitors}) is more than plain (${plain[i].visitors})`);
    }
    await page.getByTestId("segment-ordered").scrollIntoViewIfNeeded();
    await shot(`${tag}-04-ordered`);

    // When > Within 7 days of step 1.
    await page.getByTestId("segment-when").click();
    await page.getByTestId("segment-when-7d").click();
    a = await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && c.window === "7d"), "within 7 days");
    const o7 = await column();
    rec.ordered_7d = { column: o7, def: a.body.segments[0], range: a.res.range, total: a.res.total.visitors };
    console.log(`${ws}: ordered within 7 days: ${o7.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
    if ((await page.getByTestId("segment-when").innerText()).trim() !== "Within 7 days") fail(`${ws}: the When chip does not say Within 7 days`);
    const summary = (await page.getByTestId("segments-size-a").innerText()).replace(/\s+/g, " ").trim();
    rec.summary = summary;
    if (!/then/.test(summary) || !/within 7 days/.test(summary)) fail(`${ws}: the summary does not say the order and window: ${summary}`);
    await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
    await shot(`${tag}-05-ordered-7d`);

    if (full) {
      // Save, reload, open: the same funnel.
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
      await settle((s) => s?.conditions?.some((c) => c.kind === "sequence" && c.window === "7d"), "reopened");
      const back = await column();
      rec.reloaded = back;
      if (JSON.stringify(back.map((r) => r.visitors)) !== JSON.stringify(o7.map((r) => r.visitors))) {
        fail(`${ws}: after reload ${back.map((r) => r.visitors)} , before ${o7.map((r) => r.visitors)}`);
      }
      if (!(await page.getByTestId("segment-ordered").isChecked())) fail(`${ws}: after reload In this order is off`);
      await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
      await shot(`${tag}-06-reloaded`);
    }

    // An older saved segment still opens.
    const names = (await page.getByTestId("segments-saved-open").allInnerTexts()).map((t) => t.trim());
    const older = OLDER && names.includes(OLDER) ? OLDER : names.find((n) => n !== NAME);
    if (older) {
      answers.length = 0;
      await page.getByTestId("segments-saved-open").filter({ hasText: older }).first().click();
      const a2 = await settle((s) => s && !s.conditions?.some((c) => c.kind === "sequence"), `older "${older}"`);
      const col = await column();
      rec.older = { name: older, column: col, def: a2.body.segments[0] };
      console.log(`${ws}: older "${older}": ${col.map((r) => `${r.label} ${r.visitors}`).join(" | ")}`);
      if (col.length === 0 || col.some((r) => Number.isNaN(r.visitors))) fail(`${ws}: older "${older}" shows no counts`);
      await page.getByTestId("segment-steps").scrollIntoViewIfNeeded();
      await shot(`${tag}-07-older`);
    } else {
      console.log(`${ws}: no older saved segment`);
      rec.older = null;
    }

    if (full) {
      page.once("dialog", (d) => d.accept());
      await page.getByRole("button", { name: `Delete ${NAME}` }).click();
      await page
        .getByTestId("segments-saved-open")
        .filter({ hasText: NAME })
        .waitFor({ state: "detached", timeout: WAIT_MS })
        .catch(() => fail(`the saved segment "${NAME}" was not deleted`));
    }
  }

  for (const [ws, full] of [[WS, true], ...OTHERS.map((o) => [o, false])]) {
    try {
      await walk(ws, full);
    } catch (e) {
      fail(`${ws}: stopped: ${String(e.message ?? e).split("\n")[0]}`);
    }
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
