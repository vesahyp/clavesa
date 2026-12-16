// make segment-members-check: the member list of a segment (ADR-042) on
// a real workspace. In the people scope, under Plan is <PLAN>, the page
// lists the known users of that plan: the API's members, all of them
// with that plan, the ones with a visit first and the accounts with no
// visit in the range apart; the counts agree with the segment's size and
// its no-visit line; a column sorts; Download CSV gives the same rows.
//
// Starts `bin/clavesa ui --workspace <WS_DIR> --read-only` (or uses
// BASE_URL, a server of that one workspace), opens
// /segments?source=<SOURCE> on an iPhone 16 and on a desktop for the last
// 30 days, and writes OUT/members.json, OUT/members.csv and screenshots.
//
// HOSTED=1 checks the deployed hosted UI (BASE_URL, default
// https://ui.clavesa.dev): /w/<WS>/segments as the check user from SSM,
// put in the Cognito group "all" for the run only (PROFILE, default
// personal). The tokens are never printed.
//
// The screenshots black out the email cells (MASK_COLS, default email).
//
// SHOTS_ONLY=1 takes the same screenshots and checks nothing about the
// list: the "before" shots of a build without it.
//
// Env: WS_DIR (default ~/Repositories/omatienoo/analytics/clavesa), WS
// (hosted, default omatienoo-traffic), SOURCE (default map-events), PLAN
// (default paid), OUT (default .shots/segment-members/, with HOSTED=1
// .shots/segment-members-hosted/), CLAVESA_BIN, BASE_URL, WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";
import { freePort } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const BIN = process.env.CLAVESA_BIN || `${REPO}bin/clavesa`;
const WS_DIR = process.env.WS_DIR || `${homedir()}/Repositories/omatienoo/analytics/clavesa`;
const SOURCE = process.env.SOURCE || "map-events";
const DAYS = 30;
const PLAN = process.env.PLAN || "paid";
const HOSTED = process.env.HOSTED === "1";
const SHOTS_ONLY = process.env.SHOTS_ONLY === "1";
const WS = process.env.WS || "omatienoo-traffic";
const PROFILE = process.env.PROFILE || "personal";
const OUT = (process.env.OUT || `${REPO}.shots/segment-members${HOSTED ? "-hosted" : ""}/`).replace(/\/?$/, "/");
const WAIT_MS = Number(process.env.WAIT_MS || "180000");
// Columns blacked out in the screenshots, which go into docs/reviews:
// real customers' emails stay out of git. MASK_COLS= masks nothing.
const MASK_COLS = (process.env.MASK_COLS ?? "email").split(",").filter(Boolean);
const shot = (page, path) => page.screenshot({ path, mask: MASK_COLS.map((c) => page.locator(`td[data-col="${c}"]`)) });

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const num = (t) => Number(String(t).replace(/[^\d]/g, ""));

async function singleUI() {
  const given = process.env.BASE_URL?.replace(/\/$/, "");
  if (given) return { base: given, stop() {} };
  const port = await freePort();
  const proc = spawn(BIN, ["ui", "--no-browser", "--workspace", WS_DIR, "--read-only"], {
    cwd: WS_DIR,
    env: { ...process.env, CLAVESA_ADDR: `127.0.0.1:${port}` },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  proc.stdout.on("data", (d) => (log += d));
  proc.stderr.on("data", (d) => (log += d));
  process.on("exit", () => proc.kill());
  const base = `http://127.0.0.1:${port}`;
  for (let i = 0; i < 120; i++) {
    try {
      if ((await fetch(`${base}/api/segments/sources`)).ok) {
        console.log(`clavesa ui --workspace ${WS_DIR} --read-only on ${base}`);
        return { base, stop: () => proc.kill() };
      }
    } catch {}
    await sleep(500);
  }
  proc.kill();
  throw new Error(`clavesa ui did not start on :${port}\n${log.slice(-4000)}`);
}

// Hosted: the check user in group "all" for this run only, as the other
// live checks do.
function groupForRun() {
  const REGION = "eu-north-1";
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
  const added = !groups().includes("all");
  if (added) aws(["cognito-idp", "admin-add-user-to-group", "--user-pool-id", pool, "--username", username, "--group-name", "all"]);
  return () => {
    if (added) aws(["cognito-idp", "admin-remove-user-from-group", "--user-pool-id", pool, "--username", username, "--group-name", "all"]);
    if (added && groups().includes("all")) fail("the check user is still in group all");
  };
}

mkdirSync(OUT, { recursive: true });
let restore = () => {};
let ui, tok;
let prefix = "";
const auth = {};
if (HOSTED) {
  restore = groupForRun();
  tok = hostedSignIn({ repo: REPO, profile: PROFILE });
  auth.Authorization = `Bearer ${tok.idToken}`;
  ui = { base: (process.env.BASE_URL || "https://ui.clavesa.dev").replace(/\/$/, ""), stop() {} };
  prefix = `/w/${WS}`;
  console.log(`signed in as the check user on ${ui.base} (tokens not printed)`);
} else {
  ui = await singleUI();
}
const base = ui.base;
const browser = await chromium.launch();
const out = { ws: HOSTED ? `${base}${prefix}` : WS_DIR, source: SOURCE, days: DAYS, plan: PLAN };
const planSeg = { match: "all", conditions: [{ kind: "attr", field: "plan", values: [PLAN] }] };

const query = async (seg, members) => {
  const r = await fetch(`${base}${prefix}/api/segments/query`, {
    method: "POST",
    headers: { "content-type": "application/json", ...auth },
    body: JSON.stringify({ v: 2, source: SOURCE, days: DAYS, scope: "people", ...(members ? { members: true } : {}), segments: [seg] }),
  });
  if (!r.ok) throw new Error(`API: ${r.status} ${(await r.text()).slice(0, 300)}`);
  return r.json();
};

// Open the page in people scope and build Plan is <PLAN>.
async function openPlanSegment(ctx) {
  const page = await ctx.newPage();
  page.on("console", (m) => m.type() === "error" && fail(`console error: ${m.text().slice(0, 300)}`));
  page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
  page.on("response", (r) => /\/api\//.test(r.url()) && r.status() >= 400 && !SHOTS_ONLY && fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`));
  await page.goto(`${base}${prefix}/segments?source=${SOURCE}`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
  await page.getByTestId("segments-scope-people").click();
  await page.getByTestId("segment-a").getByTestId("segment-add-condition").click();
  await page.getByTestId("segment-kinds").last().getByRole("button", { name: "Device, country, language or plan" }).click();
  await page.getByLabel("Device, country, language or plan").last().selectOption("plan");
  await page.getByLabel("Plan", { exact: true }).last().selectOption(PLAN);
  for (const id of ["segment-chip-done", "segment-step-done"]) {
    const d = page.getByTestId(id);
    if ((await d.count()) > 0 && (await d.last().isVisible())) await d.last().click();
  }
  return page;
}

// One view for every screenshot, before and after: the page from its
// top, unscrolled, in a tall viewport (SHOT_H), once the size and the
// breakdown have loaded. A page without the list is shorter and ends
// earlier in the same frame.
async function showList(page, size) {
  await waitText(page.getByTestId("segments-size-a-n"), size);
  await page.getByTestId("segments-top-languages").waitFor({ timeout: WAIT_MS });
  await page.evaluate(() => window.scrollTo(0, 0));
  await sleep(400);
}

async function waitText(loc, want) {
  const end = Date.now() + WAIT_MS;
  let n = NaN;
  while (Date.now() < end) {
    n = num(await loc.first().innerText().catch(() => ""));
    if (n === want) return n;
    await sleep(300);
  }
  return n;
}

try {
  const plain = await query(planSeg, false);
  // A server from before ADR-042 refuses the members field.
  const api = SHOTS_ONLY ? plain : await query(planSeg, true);
  const seg = api.segments[0];
  const m = seg.members;
  if (!SHOTS_ONLY) {
    if (!m) throw new Error("the API answered with no members: is the server older than ADR-042?");
    const visited = m.rows.filter((r) => !r.no_visit);
    const idle = m.rows.filter((r) => r.no_visit);
    out.api = { range: api.range, size: seg.visitors, no_visit: seg.no_visit ?? 0, columns: m.columns, members: visited.length, no_visit_members: idle.length };
    console.log(`API ${api.range.start}..${api.range.end}, plan is ${PLAN}: ${visited.length} members with a visit, ${idle.length} with no visit; columns ${m.columns.join(", ") || "(none)"}`);
    if (visited.length !== seg.visitors) fail(`API: ${visited.length} members with a visit, the size is ${seg.visitors}`);
    if (idle.length !== (seg.no_visit ?? 0)) fail(`API: ${idle.length} no-visit members, no_visit is ${seg.no_visit ?? 0}`);
    if (seg.visitors !== plain.segments[0].visitors) fail(`API: members: true changed the size (${seg.visitors} vs ${plain.segments[0].visitors})`);
    if (m.rows.length === 0) fail(`API: no member with plan ${PLAN}`);
    const pi = m.columns.indexOf("plan");
    if (pi < 0) fail(`API: no plan column among ${m.columns.join(", ")}`);
    else if (m.rows.some((r) => r.fields[pi] !== PLAN)) fail(`API: a member whose plan is not ${PLAN}`);
    if (m.rows.some((r) => !/^[0-9a-f]{20}$/.test(r.id))) fail("API: a member id that is not a keyed id");
    const firstIdle = m.rows.findIndex((r) => r.no_visit);
    if (firstIdle >= 0 && m.rows.slice(firstIdle).some((r) => !r.no_visit)) fail("API: a member with a visit after the no-visit accounts");
    if (visited.some((r) => !r.last_visit || r.visits < 1)) fail("API: a member with a visit has no last visit or no visits");
    // The visitors scope has no member list.
    const vr = await fetch(`${base}${prefix}/api/segments/query`, {
      method: "POST",
      headers: { "content-type": "application/json", ...auth },
      body: JSON.stringify({ v: 2, source: SOURCE, days: DAYS, members: true, segments: [planSeg] }),
    });
    if (vr.status !== 400) fail(`API: members in scope visitors answered ${vr.status}, want 400`);
  }

  // iPhone 16.
  const phone = await browser.newContext({ ...iphone, viewport: { width: iphone.viewport.width, height: 2400 }, colorScheme: "dark", reducedMotion: "reduce", acceptDownloads: true });
  if (tok) await plantSession(phone, tok);
  const page = await openPlanSegment(phone);
  if (!SHOTS_ONLY) {
    const list = page.getByTestId("segments-members");
    await list.waitFor({ timeout: WAIT_MS });
    const visitedN = await waitText(page.getByTestId("segments-members-n"), seg.visitors);
    const idleN = (seg.no_visit ?? 0) > 0 ? await waitText(page.getByTestId("segments-members-idle-n"), seg.no_visit) : 0;
    out.page = { members: visitedN, no_visit_members: idleN };
    console.log(`page: ${visitedN} members with a visit, ${idleN} with no visit`);
    if (visitedN !== seg.visitors) fail(`page: ${visitedN} members, the API says ${seg.visitors}`);
    if (idleN !== (seg.no_visit ?? 0)) fail(`page: ${idleN} no-visit members, the API says ${seg.no_visit ?? 0}`);
    const more = page.getByTestId("segments-members-more");
    if (await more.count()) await more.click();
    const rows = await page.getByTestId("segments-members-row").count();
    const idleRows = await page.getByTestId("segments-members-idle-row").count();
    if (rows !== seg.visitors || idleRows !== (seg.no_visit ?? 0)) fail(`page: ${rows} + ${idleRows} rows, want ${seg.visitors} + ${seg.no_visit ?? 0}`);
    const plans = await page.locator('[data-testid="segments-members-table"] td[data-col="plan"]').allInnerTexts();
    if (plans.some((p) => p.trim() !== PLAN)) fail(`page: a row whose plan is not ${PLAN}`);
    await showList(page, seg.visitors);
    await shot(page, `${OUT}1-phone-members.png`);

    // Sort: a second column of the store (plan_since on omatienoo), up then down.
    const sortCol = m.columns.find((c) => c !== "plan") ?? "last_visit";
    const idx = m.columns.indexOf(sortCol);
    const cell = (r) => (idx >= 0 ? r.fields[idx] : r.last_visit);
    const idleVals = m.rows.filter((r) => r.no_visit).map(cell).filter((v) => v !== "");
    await page.getByTestId(`segments-members-sort-${sortCol}`).click();
    const shown = async () =>
      (await page.locator(`[data-testid="segments-members-idle-row"] td[data-col="${sortCol}"]`).allInnerTexts()).map((t) => t.trim()).filter((t) => t && t !== "–");
    const asc = await shown();
    const want = [...idleVals].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
    if (JSON.stringify(asc) !== JSON.stringify(want)) fail(`page: sort by ${sortCol} ascending is not in order`);
    await page.getByTestId(`segments-members-sort-${sortCol}`).click();
    const desc = await shown();
    if (JSON.stringify(desc) !== JSON.stringify([...want].reverse())) fail(`page: sort by ${sortCol} descending is not in order`);
    out.sort = { column: sortCol, checked: want.length };

    // Download CSV.
    const [dl] = await Promise.all([page.waitForEvent("download"), page.getByTestId("segments-members-csv").click()]);
    const csvPath = `${OUT}members.csv`;
    await dl.saveAs(csvPath);
    const lines = readFileSync(csvPath, "utf8").trim().split(/\r?\n/);
    const head = lines[0].split(",");
    const wantHead = [...m.columns, "last_visit", "visits", "no_visit", "id"];
    out.csv = { file: dl.suggestedFilename(), rows: lines.length - 1, header: head };
    console.log(`CSV ${dl.suggestedFilename()}: ${lines.length - 1} rows, header ${head.join(",")}`);
    if (JSON.stringify(head) !== JSON.stringify(wantHead)) fail(`CSV header ${head.join(",")}, want ${wantHead.join(",")}`);
    if (lines.length - 1 !== m.rows.length) fail(`CSV: ${lines.length - 1} rows, the API has ${m.rows.length}`);
    const ids = new Set(m.rows.map((r) => r.id));
    if (lines.slice(1).some((l) => !ids.has(l.split(",").at(-1)))) fail("CSV: a row that is not a member");
  } else {
    await showList(page, seg.visitors);
    await shot(page, `${OUT}1-phone-members.png`);
  }

  // Desktop, the whole list in view.
  const desk = await browser.newContext({ viewport: { width: 1280, height: 2600 }, colorScheme: "light", reducedMotion: "reduce" });
  if (tok) await plantSession(desk, tok);
  const dp = await openPlanSegment(desk);
  if (!SHOTS_ONLY) {
    await waitText(dp.getByTestId("segments-members-n"), seg.visitors);
  }
  await showList(dp, seg.visitors);
  await shot(dp, `${OUT}2-desktop-members.png`);
} catch (e) {
  fail(String(e.message).split("\n")[0]);
} finally {
  await browser.close();
  ui.stop();
  restore();
}
out.failures = failures;
writeFileSync(`${OUT}members.json`, JSON.stringify(out, null, 2) + "\n");
console.log(failures.length ? `${failures.length} failure(s); ${OUT}members.json` : `PASS: the member list of plan is ${PLAN}; ${OUT}members.json`);
process.exit(failures.length ? 1 : 0);
