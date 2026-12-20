// The hosted home page and its headlines (ADR-045) on an iPhone 16, as
// two people: the check user as an admin (in the Cognito group "all" for
// this run only), then as itself, a viewer of only the workspaces its own
// groups name (ADR-035). Run via `make hosted-home-check`.
//
// Steps, a shot each (OUT/<n>-<name>.png, the screen in CSS pixels):
//   01 admin: the home page, every registry workspace listed; each
//      workspace in HEADLINES draws at least one headline chart
//   02 admin: the first headline of the first HEADLINES workspace,
//      tapped: its dashboard opens with a chart
//   03 viewer: the home page (or the one workspace / sends to): only the
//      workspaces of its own groups, no other card, no other name on the
//      page
//   04 viewer: the overview of a workspace it may see, with its headlines
// Plus, as the viewer, by API: /api/workspaces lists only its groups'
// workspaces, and /w/<other>/api/dashboards/headlines of a workspace it
// may not see answers 404.
//
// Checks (exit 1, one line per failure): the above; no console error; no
// API answer of 500 or more; the page does not scroll sideways.
//
// Env: HEADLINES (space-separated workspaces that must show headlines,
// default "site-traffic"), OUT (default .shots/home/), BASE_URL (default
// https://ui.clavesa.dev), PROFILE (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const HEADLINES = env("HEADLINES", "site-traffic").split(/\s+/).filter(Boolean);
const OUT = (env("OUT", `${REPO}.shots/home/`) + "/").replace(/\/+$/, "/");
const BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
const PROFILE = env("PROFILE", "personal");
const WAIT_MS = Number(env("WAIT_MS", "60000"));
const REGION = "eu-north-1";
const GROUP = "all";

const failures = [];
const passes = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- The check user in group "all" for the admin half only ---------------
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
console.log(`check user groups before: ${before.join(" ") || "(none)"}`);
if (before.includes(GROUP)) {
  console.error(`the check user is in group ${GROUP} already; the viewer half needs it out of it`);
  process.exit(2);
}
const own = before.filter((g) => g.startsWith("ws-")).map((g) => g.slice(3));
let inAll = false;
const addAll = () => {
  aws(["cognito-idp", "admin-add-user-to-group", "--user-pool-id", pool, "--username", username, "--group-name", GROUP]);
  inAll = true;
};
const removeAll = () => {
  if (!inAll) return;
  aws(["cognito-idp", "admin-remove-user-from-group", "--user-pool-id", pool, "--username", username, "--group-name", GROUP]);
  inAll = false;
};

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

let browser;
async function session(label) {
  // A new sign-in, so the id token carries the groups as they are now.
  const tok = hostedSignIn({ repo: REPO, profile: PROFILE });
  console.log(`signed in as the check user (${label}) on ${BASE} (tokens not printed)`);
  const api = async (path) => {
    const r = await fetch(`${BASE}${path}`, { headers: { Authorization: `Bearer ${tok.idToken}` } });
    return { status: r.status, body: r.ok ? await r.json() : null };
  };
  const ctx = await browser.newContext({ ...devices["iPhone 16"], colorScheme: "dark", reducedMotion: "reduce" });
  await plantSession(ctx, tok);
  const page = await ctx.newPage();
  const state = { where: "" };
  page.on("console", (m) => {
    if (m.type() === "error") fail(`${state.where}: console error: ${m.text().slice(0, 300)}`);
  });
  page.on("pageerror", (e) => fail(`${state.where}: page error: ${e.message.slice(0, 300)}`));
  page.on("response", (res) => {
    if (/\/api\//.test(res.url()) && res.status() >= 500) fail(`${state.where}: ${res.request().method()} ${new URL(res.url()).pathname}: ${res.status()}`);
  });
  const shot = async (n, name, extra = async () => []) => {
    state.where = name;
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(1200);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    const bad = wide > 0 ? [`page scrolls sideways by ${wide} px`] : [];
    bad.push(...(await extra()));
    for (const b of bad) fail(`${name}: ${b}`);
    const file = `${OUT}${n}-${name}.png`;
    await page.screenshot({ path: file, scale: "css", fullPage: true });
    const text = (await page.locator("main").first().innerText().catch(() => "")).replace(/\s+/g, " ").slice(0, 160);
    if (!bad.length) passes.push(`${name}: ${text}`);
    console.log(`${bad.length ? "FAIL" : "ok  "} ${name} | ${file.replace(REPO, "")} | ${text}`);
  };
  const go = (path) => page.goto(`${BASE}${path}`, { waitUntil: "domcontentloaded", timeout: WAIT_MS });
  return { api, page, shot, go, ctx };
}

const headlineCharts = (page, ws) =>
  page.locator(`a[data-testid="workspace-card"][data-slug="${ws}"] [data-testid="workspace-headline"] svg.recharts-surface, [data-testid="workspace-card"][data-slug="${ws}"] [data-testid="workspace-headline"] svg.recharts-surface`);

try {
  browser = await chromium.launch();

  // --- Admin ---------------------------------------------------------------
  addAll();
  const a = await session(`group ${GROUP}`);
  const all = (await a.api("/api/workspaces")).body?.workspaces ?? [];
  console.log(`admin: ${all.length} workspaces listed`);
  await a.go("/");
  await a.page.locator('[data-testid="workspace-card"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await a.page.locator('[data-testid="workspace-headline"] svg.recharts-surface').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await a.shot("01", "admin-home", async () => {
    const bad = [];
    const cards = await a.page.locator('[data-testid="workspace-card"]').count();
    if (cards !== all.length) bad.push(`${cards} cards for ${all.length} listed workspaces`);
    for (const ws of HEADLINES) {
      const n = await headlineCharts(a.page, ws).count();
      if (!n) bad.push(`${ws}: no headline chart`);
      else console.log(`     ${ws}: ${n} headline chart(s)`);
    }
    return bad;
  });
  const first = a.page.locator(`[data-testid="workspace-card"][data-slug="${HEADLINES[0]}"] [data-testid="workspace-headline"] a, a[data-testid="workspace-headline"]`).first();
  const href = await first.getAttribute("href").catch(() => null);
  if (!href) fail(`admin: no link on the first headline of ${HEADLINES[0]}`);
  else {
    await a.go(href.startsWith("http") ? new URL(href).pathname : href);
    await a.page.locator("svg.recharts-surface").first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    await a.shot("02", "admin-headline-tap", async () => {
      const bad = [];
      if (!/\/dashboards\//.test(a.page.url())) bad.push(`the tap opened ${a.page.url()}, not a dashboard`);
      if (!(await a.page.locator("svg.recharts-surface").count())) bad.push("the dashboard draws no chart");
      return bad;
    });
  }
  await a.ctx.close();
  removeAll();

  // --- Viewer of its own groups only ---------------------------------------
  const v = await session(`groups ${own.map((w) => "ws-" + w).join(" ") || "(none)"}`);
  const mine = ((await v.api("/api/workspaces")).body?.workspaces ?? []).map((w) => w.name);
  console.log(`viewer: listed ${mine.join(" ") || "(none)"}`);
  const extra = mine.filter((w) => !own.includes(w));
  if (extra.length) fail(`viewer: /api/workspaces lists ${extra.join(" ")}, outside its groups`);
  const others = all.map((w) => w.name).filter((w) => !own.includes(w));
  for (const o of others) {
    const r = await v.api(`/w/${encodeURIComponent(o)}/api/dashboards/headlines`);
    if (r.status !== 404) fail(`viewer: /w/${o}/api/dashboards/headlines answers ${r.status}, not 404`);
  }
  console.log(`viewer: ${others.length} other workspaces checked for 404`);
  await v.go("/");
  await v.page.locator('[data-testid="workspace-card"], [data-testid="workspace-headlines"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await v.shot("03", "viewer-home", async () => {
    const bad = [];
    const slugs = await v.page.locator('[data-testid="workspace-card"]').evaluateAll((els) => els.map((e) => e.getAttribute("data-slug")));
    for (const s of slugs) if (!own.includes(s)) bad.push(`card for ${s}, outside its groups`);
    const text = await v.page.locator("body").innerText();
    for (const o of others) if (new RegExp(`\\b${o.replace(/[-]/g, "\\-")}\\b`).test(text)) bad.push(`the page names ${o}`);
    return bad;
  });
  const seen = own.find((w) => HEADLINES.includes(w)) ?? own[0];
  if (seen) {
    await v.go(`/w/${encodeURIComponent(seen)}/overview`);
    await v.page.locator('[data-testid="workspace-headline"] svg.recharts-surface').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    await v.shot("04", "viewer-overview", async () =>
      HEADLINES.includes(seen) && !(await v.page.locator('[data-testid="workspace-headline"] svg.recharts-surface').count()) ? [`${seen}: no headline chart on its overview`] : [],
    );
  }
} catch (e) {
  fail(`run: ${e.message}`);
} finally {
  if (browser) await browser.close();
  try {
    removeAll();
  } catch (e) {
    fail(`could not take the check user out of ${GROUP}: ${e.message}`);
  }
  const after = groups();
  console.log(`check user groups after: ${after.join(" ") || "(none)"}`);
  if (after.includes(GROUP)) fail(`the check user is still in group ${GROUP}`);
}

writeFileSync(`${OUT}result.txt`, [...passes.map((p) => `ok ${p}`), ...failures.map((f) => `FAIL ${f}`)].join("\n") + "\n");
console.log(`\n${passes.length} steps passed, ${failures.length} failures`);
process.exit(failures.length ? 1 : 0);
