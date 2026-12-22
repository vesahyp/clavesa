// One workspace on an iPhone 16, as an admin: is it listed, and do its
// pages show what clavesa is (ADR-046): Overview, Inputs, Pipelines with
// their steps, Outputs with sizes and rows, Dashboards, and More. Run via
// `make hosted-ws-check WS=<name>`.
//
// Hosted (default): the deployed site; the check user is put in the
// Cognito group "all" (admin of every workspace) for this run only and
// taken out again at the end, also on a failure. When it was in "all"
// before, it stays.
// Local (LOCAL=1): `clavesa ui --workspaces WS_DIR --read-only` with the
// dev build (or BASE_URL of a running one), no sign-in. The same pages
// and checks: hosted is the local UI minus writes (ADR-033).
//
// Steps, a shot each (OUT/<n>-<page>.png, the screen in CSS pixels):
//   01 the workspace list: WS has a card (hosted: with a stored summary)
//   02 overview
//   03 inputs: the source registry, a row per source (or its empty text)
//   04 pipelines, 05 the pipeline (PIPELINE, default the first): the
//      Steps view lists the steps; 05b a transform tapped shows its code
//   06 its newest run
//   07 outputs: catalog, schema, then the tables with row counts;
//   08 a table (TABLE=<schema>/<table>, default the first) shows rows
//   09 dashboards, 10 the dashboard DASHBOARD (default the first) with
//      every widget drawn; with a select filter, another value is picked
//   11 the More sheet lists the other pages
//   then every More page: segments, notebooks, query, credentials,
//   runner, unity-catalog, bundles. Each must open with no console error
//   and say what it shows or what to do instead.
//
// Checks (exit 1, one line per failure): WS listed; no console error; no
// API answer of 500 or more; on 02 to 10 no API answer of 400 or more
// either; the page does not scroll sideways; the bottom bar is Overview,
// Inputs, Pipelines, Outputs, Dashboards and More on every workspace page;
// the pipeline page names a run; the dashboard draws at least one chart
// and no widget says it failed.
//
// Env: WS (required), PIPELINE, DASHBOARD, TABLE (<catalog>/<schema>/<table>), OUT (default
// .shots/ws/<WS>/ or .shots/ws-local/<WS>/), BASE_URL (default
// https://ui.clavesa.dev), LOCAL, WS_DIR, PROFILE (default personal),
// WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";
import { uiServer } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const WS = env("WS", "");
if (!WS) {
  console.error("usage: make hosted-ws-check WS=<workspace> [PIPELINE=<dir>] [DASHBOARD=<slug>] [TABLE=<catalog>/<schema>/<table>] [LOCAL=1 WS_DIR=<root>]");
  process.exit(2);
}
const LOCAL = env("LOCAL", "") === "1";
const OUT = (env("OUT", `${REPO}.shots/${LOCAL ? "ws-local" : "ws"}/${WS}/`) + "/").replace(/\/+$/, "/");
const PROFILE = env("PROFILE", "personal");
const WAIT_MS = Number(env("WAIT_MS", "60000"));
const REGION = "eu-north-1";
const GROUP = "all";
const ws = encodeURIComponent(WS);
const BAR = "Overview|Inputs|Pipelines|Outputs|Dashboards|More";

const failures = [];
const passes = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let BASE;
let server = { stop() {} };
if (LOCAL) {
  const dir = env("WS_DIR", "");
  if (!dir && !process.env.BASE_URL) {
    console.error("LOCAL=1 needs WS_DIR=<workspaces root> or BASE_URL=<a running clavesa ui --workspaces>");
    process.exit(2);
  }
  server = await uiServer(env("CLAVESA_BIN", `${REPO}bin/dev/clavesa`), dir);
  BASE = server.base;
} else {
  BASE = env("BASE_URL", "https://ui.clavesa.dev").replace(/\/$/, "");
}

// --- Hosted: the check user in group "all" for this run only ------------
const awsEnv = { ...process.env, AWS_PROFILE: PROFILE, AWS_REGION: REGION, AWS_DEFAULT_REGION: REGION };
const aws = (args) => execFileSync("aws", args, { encoding: "utf8", env: awsEnv, stdio: ["ignore", "pipe", "pipe"] });
let restoreGroups = () => {};
if (!LOCAL) {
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

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

let browser;
try {
  const tok = LOCAL ? null : hostedSignIn({ repo: REPO, profile: PROFILE });
  console.log(LOCAL ? `local server ${BASE}` : `signed in as the check user (group ${GROUP}) on ${BASE} (tokens not printed)`);
  const api = async (path) => {
    const r = await fetch(`${BASE}${path}`, { headers: tok ? { Authorization: `Bearer ${tok.idToken}` } : {} });
    if (!r.ok) throw new Error(`GET ${path}: ${r.status}`);
    return r.json();
  };

  const wl = await api("/api/workspaces");
  const list = Array.isArray(wl) ? wl : (wl.workspaces ?? []);
  const entry = list.find((w) => (typeof w === "string" ? w : w.name) === WS || w.slug === WS);
  console.log(`workspaces listed: ${list.length}; ${WS}: ${entry ? "listed" : "NOT listed"}`);

  browser = await chromium.launch();
  const ctx = await browser.newContext({ ...devices["iPhone 16"], colorScheme: "dark", reducedMotion: "reduce" });
  if (tok) await plantSession(ctx, tok);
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

  // The workspace bottom bar: the five sections and More, in order.
  const barProblems = async () => {
    const labels = await page
      .locator('[data-testid="phone-nav"] > a, [data-testid="phone-nav"] > button')
      .evaluateAll((els) => els.map((e) => e.textContent.trim()));
    return labels.join("|") === BAR ? [] : [`bottom bar ${labels.join(" | ") || "(none)"}, want ${BAR.replaceAll("|", " | ")}`];
  };

  async function shot(n, name, extra = () => [], { bar = true } = {}) {
    where = name;
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(800);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    const bad = wide > 0 ? [`page scrolls sideways by ${wide} px`] : [];
    bad.push(...(await extra()));
    if (bar) bad.push(...(await barProblems()));
    for (const b of bad) fail(`${name}: ${b}`);
    const file = `${OUT}${n}-${name}.png`;
    await page.screenshot({ path: file, scale: "css" });
    const text = (await page.locator("main").first().innerText().catch(() => "")).replace(/\s+/g, " ").slice(0, 160);
    if (!bad.length) passes.push(`${name}: ${text}`);
    console.log(`${bad.length ? "FAIL" : "ok  "} ${name} | ${file.replace(REPO, "")} | ${text}`);
  }
  const go = (path) => page.goto(`${BASE}${path}`, { waitUntil: "domcontentloaded", timeout: WAIT_MS });
  const tap = async (sel) => {
    await page.locator(sel).first().waitFor({ timeout: WAIT_MS });
    await page.locator(sel).first().click();
  };

  await go("/");
  await page.locator('[data-testid="workspace-card"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await shot(
    "01",
    "workspaces",
    async () => {
      const card = await page.locator(`[data-testid="workspace-card-main"][data-slug="${ws}"]`).count();
      const bad = [];
      if (!entry) bad.push(`${WS} is not in GET /api/workspaces${LOCAL ? "" : " (not in the registry, hosted/infra/workspaces.tf)"}`);
      else if (!LOCAL && !entry.summary) bad.push(`${WS} has no stored summary yet (no publish from the Mac: clavesa workspace summary --publish)`);
      if (!card) bad.push(`no workspace card for ${WS}`);
      return bad;
    },
    { bar: false },
  );
  if (!entry) throw new Error(`${WS} cannot be checked further`);

  const s = await api(`/w/${ws}/api/workspace/summary`);
  const pls = s.pipelines ?? [];
  const p = env("PIPELINE", "") ? pls.find((x) => x.dir === env("PIPELINE", "") || x.name === env("PIPELINE", "")) : pls[0];
  if (!p) throw new Error(`${WS} has no pipeline in its summary`);
  const dir = p.dir ?? p.name;
  const runs = await api(`/w/${ws}/api/data/runs?pipeline=${encodeURIComponent(dir)}`).catch(() => null);
  const runRows = Array.isArray(runs) ? runs : (runs?.rows ?? []);
  const runId = runRows[0]?.run_id ?? p.last_run?.run_id;
  const dl = await api(`/w/${ws}/api/dashboards`).catch(() => null);
  const slug = env("DASHBOARD", "") || (dl?.dashboards ?? [])[0]?.slug;
  console.log(`pipeline ${dir}, newest run ${runId ?? "(none)"}, dashboard ${slug ?? "(none)"}`);

  await go(`/w/${ws}/overview`);
  await shot("02", "overview");

  await go(`/w/${ws}/sources`);
  await shot("03", "inputs", async () => {
    const t = (await page.locator("main").first().innerText().catch(() => "")).trim();
    const rows = await page.locator('[data-testid="source-row"]').count();
    if (/on the Mac/i.test(t)) return ["Inputs says the data is on the Mac instead of the registry"];
    // Another workspace's table (ADR-046 point 7) names its producer.
    const producers = await page.locator('[data-testid="source-producer"]').allInnerTexts();
    console.log(`     ${rows} source row(s)${producers.length ? `; ${producers.join(" | ")}` : ""}`);
    return t ? [] : ["the page is empty"];
  });

  await go(`/w/${ws}/pipelines`);
  await shot("04", "pipelines");
  await go(`/w/${ws}/pipelines/dashboard?dir=${encodeURIComponent(dir)}`);
  await page.locator('[data-testid="pipeline-step"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await shot("05", "pipeline", async () => {
    const bad = [];
    if (!runId) bad.push("the pipeline has no run");
    const steps = await page.locator('[data-testid="pipeline-step"]').count();
    if (!steps) bad.push("the Steps view lists no step");
    else console.log(`     ${steps} step(s)`);
    return bad;
  });
  const transform = page.locator('[data-testid="pipeline-step"][data-type="transform"]').first();
  if (await transform.count()) {
    await transform.click();
    await page.locator('[data-testid="step-code"], [data-testid="step-code-unavailable"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    await shot("05b", "step-code", async () => {
      const code = (await page.locator('[data-testid="step-code"]').first().innerText().catch(() => "")).trim();
      return code ? [] : ["a tapped step shows no code"];
    });
    await page.keyboard.press("Escape");
  } else fail("pipeline: no transform step to tap");
  if (runId) {
    await go(`/w/${ws}/pipelines/run?dir=${encodeURIComponent(dir)}&run=${encodeURIComponent(runId)}`);
    await shot("06", "run");
  } else fail("run: no run to open");

  // Outputs: catalog, schema, tables (with row counts), one table.
  await go(`/w/${ws}/catalog`);
  await page.locator('[data-testid="catalog-row"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  const wantTable = env("TABLE", "");
  let tableHref = null;
  if (wantTable) tableHref = `/w/${ws}/tables/${wantTable}`;
  await tap('[data-testid="catalog-row"]').catch(() => fail("outputs: no catalog row"));
  await tap('[data-testid="schema-row"]').catch(() => fail("outputs: no schema row"));
  await page.locator('[data-testid="catalog-table-row"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
  await shot("07", "outputs", async () => {
    const tables = await page.locator('[data-testid="catalog-table-row"]').count();
    const counted = await page.locator('[data-testid="catalog-table-row"] [data-testid="table-row-count"]').count();
    console.log(`     ${tables} table(s), ${counted} with a row count`);
    if (!tables) return ["no table listed"];
    return entry.kind === "local" && !counted ? ["no table shows its row count"] : [];
  });
  if (!tableHref) tableHref = await page.locator('[data-testid="catalog-table-row"]').first().getAttribute("href").catch(() => null);
  if (tableHref) {
    await page.goto(new URL(tableHref, BASE).href, { waitUntil: "domcontentloaded", timeout: WAIT_MS });
    await page.locator('[data-testid="sample-rows"], [data-testid="table-sample-rows"]').first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    await shot("08", "table", async () => {
      // Hosted from the snapshot: a table of the first rows. Local on the
      // phone: the rows show as each column's examples.
      const rows = await page.locator('[data-testid="sample-rows"] tbody tr, [data-testid="table-sample-rows"] tbody tr').count();
      const t = await page.locator("main").first().innerText().catch(() => "");
      const examples = /examples from first \d+ rows/i.test(t);
      const readBy = await page.locator('[data-testid="table-read-by"]').allInnerTexts();
      console.log(`     ${rows} sample row(s)${examples ? ", column examples" : ""}${readBy.length ? `; ${readBy.join(" ")}` : ""}`);
      if (/stay on the Mac/i.test(t)) return ["the table page says its rows stay on the Mac"];
      return rows || examples ? [] : ["the table page shows no rows"];
    });
  } else fail("outputs: no table to open");

  await go(`/w/${ws}/dashboards`);
  await shot("09", "dashboards", async () => (slug ? [] : ["no dashboard listed"]));
  if (slug) {
    const spec = await api(`/w/${ws}/api/dashboards/${encodeURIComponent(slug)}`);
    const picker = (spec.controls ?? []).find((c) => c.type === "select" && c.sql);
    // The answers of the dashboard's queries, by filter value and SQL.
    const bodies = new Map();
    if (picker)
      page.on("response", async (res) => {
        if (!res.url().endsWith("/dashboards/query")) return;
        const q = JSON.parse(res.request().postData() || "{}");
        const { columns, rows } = await res.json().catch(() => ({}));
        bodies.set(`${q.params?.[picker.name]}|${q.sql}`, JSON.stringify([columns, rows]));
      });
    await go(`/w/${ws}/dashboards/${encodeURIComponent(slug)}`);
    await page.locator("svg.recharts-surface, canvas, [data-testid^='widget']").first().waitFor({ timeout: WAIT_MS }).catch(() => {});
    // A select filter lists its values, and another value than the shown
    // one brings its own results: every dataset that reads the filter
    // answers, and at least one differs.
    const pickAnother = async (c) => {
      const box = page.getByText(c.label || c.name, { exact: true }).locator("..").getByRole("combobox");
      const shown = (await box.innerText()).trim();
      await box.click();
      const options = (await page.getByRole("option").allInnerTexts()).map((t) => t.trim());
      const other = options.find((o) => o !== shown);
      console.log(`     filter ${c.name}: ${shown}, ${options.length} option(s)`);
      if (!other) return [`filter ${c.name} lists only ${options.join(", ") || "nothing"}`];
      const before = new Map(bodies);
      bodies.clear();
      await page.getByRole("option", { name: other, exact: true }).click();
      const deadline = Date.now() + WAIT_MS;
      const reads = (spec.datasets ?? []).filter((d) => d.sql.includes(`{{${c.name}}}`) && spec.widgets.some((w) => w.dataset === d.name));
      const waiting = () => reads.filter((d) => !bodies.has(`${other}|${d.sql}`));
      while (waiting().length && Date.now() < deadline) await sleep(200);
      await sleep(800);
      const changed = reads.filter((d) => {
        const [was, is] = [before.get(`${shown}|${d.sql}`), bodies.get(`${other}|${d.sql}`)];
        return was && is && was !== is;
      });
      console.log(`     picked ${other}: ${reads.length - waiting().length} of ${reads.length} dataset(s) answered, ${changed.length} differ from ${shown}`);
      const failed = await page.getByText(/query failed|failed to load/i).count();
      return [
        ...waiting().map((d) => `no answer for dataset ${d.name} with ${c.name} = ${other}`),
        ...(reads.length && !changed.length ? [`${c.name} = ${other} does not differ from ${shown} in any dataset`] : []),
        ...(failed ? [`${failed} widget(s) failed for ${c.name} = ${other}`] : []),
      ];
    };
    await shot("10", "dashboard", async () => {
      const charts = await page.locator("svg.recharts-surface, canvas").count();
      // A widget whose query fails says "Query failed" (WidgetShell). A
      // dashboard may name errors itself (a widget titled "Errors per
      // day"), so the check reads the failure state, not every "error".
      const failed = await page.getByText(/query failed|failed to load/i).allInnerTexts();
      const bad = [];
      if (!charts) bad.push("no chart drawn");
      if (failed.length) bad.push(`${failed.length} widget(s) failed: ${failed.join(" | ").slice(0, 200)}`);
      if (picker) bad.push(...(await pickAnother(picker)));
      return bad;
    });
  }

  // More: the sheet, then each of its pages. A 4xx answer is allowed
  // here: a page that cannot work hosted says what to do instead.
  await go(`/w/${ws}/overview`);
  await tap('[data-testid="phone-nav-more"]').catch(() => fail("no More button"));
  await page.locator('[data-testid="more-sheet"]').waitFor({ timeout: WAIT_MS }).catch(() => {});
  const more = await page.locator('[data-testid^="more-item-"]').evaluateAll((els) => els.map((e) => e.getAttribute("data-testid").slice(10)));
  await shot("11", "more", async () => (more.length ? [] : ["the More sheet lists nothing"]), { bar: false });
  await page.keyboard.press("Escape");
  strict = false;
  const rest = more.filter((k) => k !== "all-workspaces");
  for (const [i, name] of rest.entries()) {
    await go(`/w/${ws}/${name}`);
    await shot(String(12 + i).padStart(2, "0"), name, async () => {
      const t = (await page.locator("main").first().innerText().catch(() => "")).trim();
      return t ? [] : ["the page is empty"];
    });
  }
} catch (e) {
  fail(`run: ${e.message}`);
} finally {
  if (browser) await browser.close();
  server.stop();
  restoreGroups();
}

writeFileSync(`${OUT}result.txt`, [...passes.map((p) => `ok ${p}`), ...failures.map((f) => `FAIL ${f}`)].join("\n") + "\n");
console.log(`\n${passes.length} pages passed, ${failures.length} failures`);
process.exit(failures.length ? 1 : 0);
