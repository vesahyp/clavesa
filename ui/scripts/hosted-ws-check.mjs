// One workspace on the deployed hosted UI, as an admin on an iPhone 16:
// is it listed, and do its pages show what the local `clavesa ui` shows
// (ADR-033). Run via `make hosted-ws-check WS=<name>`.
//
// The check user is put in the Cognito group "all" (admin of every
// workspace) for this run only and taken out again at the end, also on a
// failure. When it was in "all" before, it stays.
//
// Steps, a shot each (OUT/<n>-<page>.png, the screen in CSS pixels):
//   01 the workspace list: WS has a card (else the run stops: the
//      workspace is not in the registry, hosted/README.md)
//   02 overview, 03 pipelines, 04 the pipeline (PIPELINE, default the
//      first in the summary), 05 its newest run, 06 dashboards, 07 the
//      dashboard DASHBOARD (default the first) with every widget drawn
//   then every other page of the sidebar: catalog, sources, query,
//   notebooks, runner, credentials. Each must open with no console error
//   and say what it shows or what to do instead.
//
// Checks (exit 1, one line per failure): WS listed with a stored summary;
// no console error; no API answer of 500 or more; on 02 to 07 no API
// answer of 400 or more either; the page does not scroll sideways; the
// pipeline page names a run; the dashboard draws at least one chart and
// no widget says it failed.
//
// Env: WS (required), PIPELINE, DASHBOARD, OUT (default .shots/ws/<WS>/),
// BASE_URL (default https://ui.clavesa.dev), PROFILE (default personal),
// WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const WS = env("WS", "");
if (!WS) {
  console.error("usage: make hosted-ws-check WS=<workspace> [PIPELINE=<dir>] [DASHBOARD=<slug>]");
  process.exit(2);
}
const OUT = (env("OUT", `${REPO}.shots/ws/${WS}/`) + "/").replace(/\/+$/, "/");
const BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
const PROFILE = env("PROFILE", "personal");
const WAIT_MS = Number(env("WAIT_MS", "60000"));
const REGION = "eu-north-1";
const GROUP = "all";
const ws = encodeURIComponent(WS);

const failures = [];
const passes = [];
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

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

let browser;
try {
  const tok = hostedSignIn({ repo: REPO, profile: PROFILE });
  console.log(`signed in as the check user (group ${GROUP}) on ${BASE} (tokens not printed)`);
  const api = async (path) => {
    const r = await fetch(`${BASE}${path}`, { headers: { Authorization: `Bearer ${tok.idToken}` } });
    if (!r.ok) throw new Error(`GET ${path}: ${r.status}`);
    return r.json();
  };

  const wl = await api("/api/workspaces");
  const list = Array.isArray(wl) ? wl : (wl.workspaces ?? []);
  const entry = list.find((w) => (typeof w === "string" ? w : w.name) === WS);
  console.log(`workspaces listed: ${list.length}; ${WS}: ${entry ? "listed" : "NOT listed"}`);

  browser = await chromium.launch();
  const ctx = await browser.newContext({ ...devices["iPhone 16"], colorScheme: "dark", reducedMotion: "reduce" });
  await plantSession(ctx, tok);
  const page = await ctx.newPage();
  let where = "";
  let strict = true;
  page.on("console", (m) => {
    if (m.type() === "error") fail(`${where}: console error: ${m.text().slice(0, 300)}`);
  });
  page.on("pageerror", (e) => fail(`${where}: page error: ${e.message.slice(0, 300)}`));
  page.on("response", (res) => {
    if (!/\/api\//.test(res.url())) return;
    const s = res.status();
    if (s >= 500 || (strict && s >= 400)) fail(`${where}: ${res.request().method()} ${new URL(res.url()).pathname}: ${s}`);
  });

  async function shot(n, name, extra = () => []) {
    where = name;
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(800);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    const bad = wide > 0 ? [`page scrolls sideways by ${wide} px`] : [];
    bad.push(...(await extra()));
    for (const b of bad) fail(`${name}: ${b}`);
    const file = `${OUT}${n}-${name}.png`;
    await page.screenshot({ path: file, scale: "css" });
    const text = (await page.locator("main").first().innerText().catch(() => "")).replace(/\s+/g, " ").slice(0, 160);
    if (!bad.length) passes.push(`${name}: ${text}`);
    console.log(`${bad.length ? "FAIL" : "ok  "} ${name} | ${file.replace(REPO, "")} | ${text}`);
  }
  const go = (path) => page.goto(`${BASE}${path}`, { waitUntil: "domcontentloaded", timeout: WAIT_MS });

  await go("/");
  await page.locator('[data-testid="workspace-card"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await shot("01", "workspaces", async () => {
    const card = await page.locator(`a[data-testid="workspace-card-main"][data-slug="${ws}"]`).count();
    const bad = [];
    if (!entry) bad.push(`${WS} is not in GET /api/workspaces (not in the registry, hosted/infra/workspaces.tf)`);
    else if (!entry.summary) bad.push(`${WS} has no stored summary yet (no publish from the Mac: clavesa workspace summary --publish)`);
    if (!card) bad.push(`no workspace card for ${WS}`);
    return bad;
  });
  if (!entry?.summary) throw new Error(`${WS} cannot be checked further`);

  const s = await api(`/w/${ws}/api/workspace/summary`);
  const pls = s.pipelines ?? [];
  const p = env("PIPELINE", "") ? pls.find((x) => x.dir === env("PIPELINE", "") || x.name === env("PIPELINE", "")) : pls[0];
  if (!p) throw new Error(`${WS} has no pipeline in its summary`);
  const dir = p.dir ?? p.name;
  const runs = await api(`/w/${ws}/api/data/runs?pipeline=${encodeURIComponent(dir)}`).catch(() => null);
  const runId = (Array.isArray(runs) ? runs[0]?.run_id : undefined) ?? p.last_run?.run_id;
  const dl = await api(`/w/${ws}/api/dashboards`).catch(() => null);
  const slug = env("DASHBOARD", "") || (dl?.dashboards ?? [])[0]?.slug;
  console.log(`pipeline ${dir}, newest run ${runId ?? "(none)"}, dashboard ${slug ?? "(none)"}`);

  await go(`/w/${ws}/overview`);
  await shot("02", "overview");
  await go(`/w/${ws}/pipelines`);
  await shot("03", "pipelines");
  await go(`/w/${ws}/pipelines/dashboard?dir=${encodeURIComponent(dir)}`);
  await shot("04", "pipeline", async () => (runId ? [] : ["the pipeline has no run"]));
  if (runId) {
    await go(`/w/${ws}/pipelines/run?dir=${encodeURIComponent(dir)}&run=${encodeURIComponent(runId)}`);
    await shot("05", "run");
  } else fail("run: no run to open");
  await go(`/w/${ws}/dashboards`);
  await shot("06", "dashboards", async () => (slug ? [] : ["no dashboard listed"]));
  if (slug) {
    await go(`/w/${ws}/dashboards/${encodeURIComponent(slug)}`);
    await page.locator("svg.recharts-surface, canvas, [data-testid^='widget']").first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    await shot("07", "dashboard", async () => {
      const charts = await page.locator("svg.recharts-surface, canvas").count();
      // A widget whose query fails says "Query failed" (WidgetShell). A
      // dashboard may name errors itself (a widget titled "Errors per
      // day"), so the check reads the failure state, not every "error".
      const failed = await page.getByText(/query failed|failed to load/i).allInnerTexts();
      const bad = [];
      if (!charts) bad.push("no chart drawn");
      if (failed.length) bad.push(`${failed.length} widget(s) failed: ${failed.join(" | ").slice(0, 200)}`);
      return bad;
    });
  }

  // The rest of the sidebar: each opens and says what it shows or what
  // to do instead (ADR-033). A 4xx answer is allowed here.
  strict = false;
  const rest = ["catalog", "sources", "query", "notebooks", "runner", "credentials"];
  for (const [i, name] of rest.entries()) {
    await go(`/w/${ws}/${name}`);
    await shot(String(8 + i).padStart(2, "0"), name, async () => {
      const t = (await page.locator("main").first().innerText().catch(() => "")).trim();
      return t ? [] : ["the page is empty"];
    });
  }
} catch (e) {
  fail(`run: ${e.message}`);
} finally {
  if (browser) await browser.close();
  restoreGroups();
}

writeFileSync(`${OUT}result.txt`, [...passes.map((p) => `ok ${p}`), ...failures.map((f) => `FAIL ${f}`)].join("\n") + "\n");
console.log(`\n${passes.length} pages passed, ${failures.length} failures`);
process.exit(failures.length ? 1 : 0);
