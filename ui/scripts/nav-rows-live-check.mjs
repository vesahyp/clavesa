// The phone top bar on the deployed hosted UI, as an admin on an iPhone 16:
// row 1 is the back arrow and the workspace chip with the full workspace
// name, row 2 the full path in full words (docs/ideas/hosted-navigation.md).
// Run via `make hosted-nav-rows-check`.
//
// The check user is put in the Cognito group "all" (admin of every
// workspace) for this run only and taken out again at the end, also on a
// failure. When it was in "all" before, it stays.
//
// For every workspace whose name matches MATCH (default -traffic$), the
// pages overview, pipelines, catalog, a catalog table (tapped down from
// the catalog: catalog, schema, then the first table), dashboards and
// segments, a shot each: OUT/<ws>-<n>-<page>.png (the screen, CSS pixels).
//
// Checks (exit 1, one line per failure): the workspace chip shows the full
// name; row 2 is there and no crumb is cut off; below the top level the
// back arrow is there; row 2 sits under row 1; no console error; no API
// answer of 400 or more; the page does not scroll sideways.
//
// Env: MATCH, WANT (how many workspaces must match; default: any), OUT (default
// docs/reviews/2026-12-09-nav-rows/), BASE_URL (default
// https://ui.clavesa.dev), PROFILE (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const MATCH = new RegExp(env("MATCH", "-traffic$"));
const WANT = Number(env("WANT", "0"));
const OUT = (env("OUT", `${REPO}docs/reviews/2026-12-09-nav-rows/`) + "/").replace(/\/+$/, "/");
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

const iphone = devices["iPhone 16"];
let browser;
try {
  const tok = hostedSignIn({ repo: REPO, profile: PROFILE });
  console.log(`signed in as the check user on ${BASE} (tokens not printed)`);

  const r = await fetch(`${BASE}/api/workspaces`, { headers: { Authorization: `Bearer ${tok.idToken}` } });
  if (!r.ok) throw new Error(`GET /api/workspaces: ${r.status}`);
  const body = await r.json();
  const list = (Array.isArray(body) ? body : body.workspaces ?? []).map((w) => (typeof w === "string" ? w : w.name));
  const wss = list.filter((n) => MATCH.test(n)).sort();
  console.log(`workspaces matching ${MATCH}: ${wss.join(" ")}`);
  if (WANT && wss.length !== WANT) fail(`${wss.length} workspaces match ${MATCH}, want ${WANT}`);

  browser = await chromium.launch();
  const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  await plantSession(ctx, tok);
  const page = await ctx.newPage();
  let where = "";
  page.on("console", (m) => {
    if (m.type() === "error") fail(`${where}: console error: ${m.text().slice(0, 300)}`);
  });
  page.on("pageerror", (e) => fail(`${where}: page error: ${e.message.slice(0, 300)}`));
  page.on("response", (res) => {
    if (/\/api\//.test(res.url()) && res.status() >= 400) fail(`${where}: ${res.request().method()} ${new URL(res.url()).pathname}: ${res.status()}`);
  });

  async function check(ws, n, name) {
    where = `${ws} ${name}`;
    await page.getByTestId("ws-chip").waitFor({ timeout: WAIT_MS });
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(600);
    const m = await page.evaluate(() => {
      const vis = (el) => !!el && el.getBoundingClientRect().width > 0;
      const chip = document.querySelector('[data-testid="ws-chip"]');
      const name = chip?.querySelector("span.truncate");
      const path = document.querySelector('[data-testid="phone-path"]');
      const back = document.querySelector('[data-testid="phone-back"]');
      const crumbs = path ? [...path.querySelectorAll("a")] : [];
      const cut = crumbs.filter((a) => a.scrollWidth > a.clientWidth + 1 || a.getBoundingClientRect().right > innerWidth + 1).map((a) => a.textContent);
      return {
        chipText: name?.textContent ?? "",
        chipCut: !name || name.scrollWidth > name.clientWidth + 1,
        path: crumbs.map((a) => a.textContent),
        pathVisible: vis(path),
        cut,
        back: vis(back),
        under: path && chip ? path.getBoundingClientRect().top >= chip.getBoundingClientRect().bottom - 1 : false,
        wide: document.scrollingElement.scrollWidth - innerWidth,
      };
    });
    const bad = [];
    if (m.chipText !== ws || m.chipCut) bad.push(`workspace chip shows "${m.chipText}"${m.chipCut ? " cut off" : ""}`);
    if (!m.pathVisible || !m.path.length) bad.push("no path row");
    if (m.cut.length) bad.push(`crumbs cut off: ${m.cut.join(", ")}`);
    if (m.path.length > 1 && !m.back) bad.push("no back arrow");
    if (m.pathVisible && !m.under) bad.push("path row is not under the chip row");
    if (m.wide > 0) bad.push(`page scrolls sideways by ${m.wide} px`);
    for (const b of bad) fail(`${where}: ${b}`);
    const file = `${OUT}${ws}-${n}-${name}.png`;
    await page.screenshot({ path: file, scale: "css" });
    if (!bad.length) passes.push(`${where}: ${m.path.join(" > ")}`);
    console.log(`${bad.length ? "FAIL" : "ok  "} ${where}: ${m.path.join(" > ")} | ${file.replace(REPO, "")}`);
    return m;
  }

  async function go(ws, path) {
    await page.goto(`${BASE}/w/${ws}${path}`, { waitUntil: "domcontentloaded" });
  }

  for (const ws of wss) {
    await go(ws, "/");
    await check(ws, 1, "overview");
    await go(ws, "/pipelines");
    await check(ws, 2, "pipelines");
    await go(ws, "/catalog");
    await check(ws, 3, "catalog");
    // Tap down to the first table: catalog, schema, table.
    where = `${ws} table`;
    let reached = false;
    for (let i = 0; i < 4 && !reached; i++) {
      await page.waitForLoadState("networkidle").catch(() => {});
      await sleep(400);
      for (const id of ["catalog-table-row", "schema-row", "catalog-row"]) {
        const row = page.locator(`[data-testid="${id}"]`).first();
        if (await row.isVisible().catch(() => false)) {
          await row.click();
          if (id === "catalog-table-row") reached = true;
          break;
        }
      }
    }
    if (reached) {
      await page.waitForURL(/\/tables\//, { timeout: WAIT_MS }).catch(() => {});
      await check(ws, 4, "table");
    } else fail(`${ws} table: no table to tap in the catalog`);
    await go(ws, "/dashboards");
    await check(ws, 5, "dashboards");
    await go(ws, "/segments");
    await check(ws, 6, "segments");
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
