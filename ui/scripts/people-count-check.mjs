// make segment-people-check: on a real workspace, the Segments page's
// People count is the known users with a visit (ADR-041, amended
// 2026-12-14 and 2026-12-15). A person is a signed-in user on all of
// their browsers; a browser that never signed in is no person. Two
// counting bugs it guards against, both seen on omatienoo:
//   - People above Visitors: 207 visitors and 290 people, the 84
//     accounts with no visit in the range counted as people. Only a
//     browser shared by two or more accounts can make people more than
//     visitors; on a site with many of those this part can fail with
//     correct counts.
//   - Anonymous browsers as people: 218 visitors and 217 people with 2
//     signed-in accounts. People above MAX_PEOPLE (default 10, for
//     omatienoo's handful of accounts that visit) fails.
//
// Starts `bin/clavesa ui --workspace <WS_DIR> --read-only` (or uses
// BASE_URL, a server of that one workspace), opens
// /segments?source=<SOURCE> on an iPhone 16 for
// the last 30 days (the page's default range), reads the size with Visitors, switches to People,
// reads the size and the "Not counted: N accounts with no visit" line,
// then builds Plan is <PLAN> and Not signed in and reads its size and
// its "Not counted: N matching accounts" line, and checks the API answers
// the same. Writes OUT/counts.json and three screenshots.
//
// HOSTED=1 checks the deployed hosted UI instead (BASE_URL, default
// https://ui.clavesa.dev): /w/<WS>/segments as the check user from SSM,
// put in the Cognito group "all" for the run only (PROFILE, default
// personal). The tokens are never printed.
//
// Env: WS_DIR (default ~/Repositories/omatienoo/analytics/clavesa, the
// workspace omatienoo-traffic), WS (hosted, default omatienoo-traffic),
// SOURCE (default map-events), OUT (default .shots/people-count/, with
// HOSTED=1 .shots/people-count-hosted/), CLAVESA_BIN (default
// bin/clavesa), PLAN (default paid), MAX_PEOPLE (default 10), BASE_URL,
// WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";
import { freePort } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const BIN = process.env.CLAVESA_BIN || `${REPO}bin/clavesa`;
const WS_DIR = process.env.WS_DIR || `${homedir()}/Repositories/omatienoo/analytics/clavesa`;
const SOURCE = process.env.SOURCE || "map-events";
const DAYS = 30;
const PLAN = process.env.PLAN || "paid";
const MAX_PEOPLE = Number(process.env.MAX_PEOPLE || 10);
const HOSTED = process.env.HOSTED === "1";
const WS = process.env.WS || "omatienoo-traffic";
const PROFILE = process.env.PROFILE || "personal";
const OUT = (process.env.OUT || `${REPO}.shots/people-count${HOSTED ? "-hosted" : ""}/`).replace(/\/?$/, "/");
const WAIT_MS = Number(process.env.WAIT_MS || "180000");

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const num = (t) => Number(String(t).replace(/[^\d]/g, ""));
// The count of a "Not counted: N ... accounts ..." line: its first number,
// since the line can carry a day ("not seen signed in since 2026-12-13").
const firstNum = (t) => Number((String(t).match(/\d[\d,]*/) ?? [""])[0].replace(/,/g, "") || NaN);

// One workspace's server: its API at /api, its pages at the root.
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
const counts = { ws: HOSTED ? `${base}${prefix}` : WS_DIR, source: SOURCE, days: DAYS };
try {
  const api = async (scope) => {
    const r = await fetch(`${base}${prefix}/api/segments/query`, {
      method: "POST",
      headers: { "content-type": "application/json", ...auth },
      body: JSON.stringify({ v: 2, source: SOURCE, days: DAYS, ...(scope ? { scope } : {}), segments: [{ match: "all", conditions: [] }] }),
    });
    if (!r.ok) throw new Error(`API ${scope || "visitors"}: ${r.status} ${(await r.text()).slice(0, 300)}`);
    return r.json();
  };
  const av = await api("");
  const ap = await api("people");
  counts.api = { visitors: av.total.visitors, people: ap.total.visitors, no_visit: ap.total.no_visit ?? 0, range: ap.range };
  console.log(`API ${ap.range.start}..${ap.range.end}: ${av.total.visitors} visitors, ${ap.total.visitors} people, ${ap.total.no_visit ?? 0} accounts with no visit`);
  if (ap.total.visitors > av.total.visitors) fail(`API: ${ap.total.visitors} people > ${av.total.visitors} visitors`);
  if (ap.total.visitors > MAX_PEOPLE) fail(`API: ${ap.total.visitors} people > MAX_PEOPLE ${MAX_PEOPLE}: are anonymous browsers counted as people?`);

  const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  if (tok) await plantSession(ctx, tok);
  const page = await ctx.newPage();
  page.on("console", (m) => m.type() === "error" && fail(`console error: ${m.text().slice(0, 300)}`));
  page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
  page.on("response", (r) => /\/api\//.test(r.url()) && r.status() >= 400 && fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`));
  const readSize = async (want) => {
    const end = Date.now() + WAIT_MS;
    let n = NaN;
    while (Date.now() < end) {
      n = num(await page.getByTestId("segments-size-a-n").first().innerText().catch(() => ""));
      if (n === want) return n;
      await sleep(300);
    }
    return n;
  };
  await page.goto(`${base}${prefix}/segments?source=${SOURCE}`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
  const visitors = await readSize(av.total.visitors);
  await page.screenshot({ path: `${OUT}1-visitors.png` });
  await page.getByTestId("segments-scope-people").click();
  const people = await readSize(ap.total.visitors);
  const idle = page.getByTestId("segments-size-a-no-visit").first();
  const idleText = (await idle.count()) ? await idle.innerText() : "";
  await page.screenshot({ path: `${OUT}2-people.png` });
  counts.page = { visitors, people, no_visit_line: idleText };
  console.log(`page: ${visitors} visitors, ${people} people, "${idleText}"`);
  if (visitors !== av.total.visitors) fail(`page: ${visitors} visitors, the API says ${av.total.visitors}`);
  if (people !== ap.total.visitors) fail(`page: ${people} people, the API says ${ap.total.visitors}`);
  if (!(people <= visitors)) fail(`page: ${people} people > ${visitors} visitors`);
  const wantIdle = ap.total.no_visit ?? 0;
  if (wantIdle > 0 && firstNum(idleText) !== wantIdle) fail(`page: no-visit line "${idleText}", want ${wantIdle} accounts`);
  if (wantIdle === 0 && idleText) fail(`page: no-visit line "${idleText}" with no account to show`);

  // The segment ADR-041 is for: Plan is paid, Not signed in. Its people
  // with a visit are the size; its accounts with no visit are the
  // "matching" line, so the line says that they are in the segment.
  const plans = (ap.choices?.plans ?? []).map((c) => c.value);
  if (plans.includes(PLAN)) {
    const quiet = { match: "all", conditions: [{ kind: "attr", field: "plan", values: [PLAN] }, { kind: "signed_in", n: 1, not: true }] };
    const r = await fetch(`${base}${prefix}/api/segments/query`, {
      method: "POST",
      headers: { "content-type": "application/json", ...auth },
      body: JSON.stringify({ v: 2, source: SOURCE, days: DAYS, scope: "people", segments: [quiet] }),
    });
    if (!r.ok) throw new Error(`API quiet: ${r.status}`);
    const aq = (await r.json()).segments[0];
    const sheetKind = async (label) => {
      await page.getByTestId("segment-a").getByTestId("segment-add-condition").click();
      await page.getByTestId("segment-kinds").last().getByRole("button", { name: label }).click();
    };
    const closeEditor = async () => {
      for (const id of ["segment-chip-done", "segment-step-done"]) {
        const d = page.getByTestId(id);
        if ((await d.count()) > 0 && (await d.last().isVisible())) await d.last().click();
      }
    };
    await sheetKind("Device, country, language or plan");
    await page.getByLabel("Device, country, language or plan").last().selectOption("plan");
    await page.getByLabel("Plan", { exact: true }).last().selectOption(PLAN);
    await closeEditor();
    await sheetKind("Signed in");
    await page.getByTestId("signed-in-not").last().click();
    await closeEditor();
    const n = await readSize(aq.visitors);
    const qText = (await idle.count()) ? await idle.innerText() : "";
    await page.screenshot({ path: `${OUT}3-paid-not-signed-in.png` });
    counts.quiet = { plan: PLAN, api: { people: aq.visitors, no_visit: aq.no_visit ?? 0 }, page: { people: n, no_visit_line: qText } };
    console.log(`page, plan is ${PLAN} and not signed in: ${n} people, "${qText}"`);
    if (n !== aq.visitors) fail(`page quiet: ${n} people, the API says ${aq.visitors}`);
    const want = aq.no_visit ?? 0;
    if (want > 0 && !(firstNum(qText) === want && /matching/.test(qText))) fail(`page quiet: no-visit line "${qText}", want "Not counted: ${want} matching ..."`);
    if (want === 0 && qText) fail(`page quiet: no-visit line "${qText}" with no account to show`);
  } else {
    console.log(`plan ${PLAN} is no choice here: the segment part is skipped`);
  }
} catch (e) {
  fail(String(e.message).split("\n")[0]);
} finally {
  await browser.close();
  ui.stop();
  restore();
}
counts.failures = failures;
writeFileSync(`${OUT}counts.json`, JSON.stringify(counts, null, 2) + "\n");
console.log(failures.length ? `${failures.length} failure(s); ${OUT}counts.json` : `PASS: people <= visitors and <= ${MAX_PEOPLE}; ${OUT}counts.json`);
process.exit(failures.length ? 1 : 0);
