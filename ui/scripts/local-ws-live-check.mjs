// A local-warehouse workspace on the deployed hosted UI (ADR-036,
// ADR-038), walked as Vesa walks it on an iPhone 16, signed in as an
// admin. Run via `make hosted-local-ws-check`.
//
// The check user is put in the Cognito group "all" (admin of every
// workspace) for this run only and taken out again at the end, also on a
// failure; the groups it has after the run are printed from
// admin-list-groups-for-user. When it was in "all" before, it stays.
//
// Steps, with a shot each in OUT:
//   <ws>-01-catalog   /w/<WS>/catalog: tap the catalog (when listed),
//                     the schema, then the table
//   <ws>-02-table     the table page: its columns, the row count and the
//                     commit timeline; never "The data of this workspace
//                     is on the Mac"
//   MAP=1             <ws>-05-mapping: Segments > Data: map TABLE with
//                     ROLES and keep the mapping (the Mac builds its
//                     extract on its next run)
//   AGG_TABLE         <ws>-06-aggregate-columns (default daily; empty:
//                     skip): the table can be chosen, every column is
//                     offered for every role, Save is on; nothing saved
//   SEGMENTS=1        <ws>-03-segments: the summary "All visitors: N" and
//                     the chart; <ws>-04-condition: Add a condition >
//                     Read pages (or Did an event), and the size changes
// Then the table page of each workspace in OTHERS (<ws>:<schema>/<table>).
//
// Checks (exit 1, one line per failure): the pages above; no console
// error; no API answer of 400 or more; no sideways scroll at 390 px.
//
// Env: WS (default omatienoo-traffic), TABLE (default traffic/events),
// OTHERS (default ecarbrowser-traffic:ecarbrowser_traffic/fact_events,
// keitos-traffic:traffic/events), MAP, ROLES (default
// visitor=uid,session=sid,time=event_ts,page=path,event=e), SEGMENTS,
// OUT (default .shots/local-ws/), BASE_URL (default
// https://ui.clavesa.dev), PROFILE (default personal), WAIT_MS.

import { chromium, devices } from "playwright";
import { execFileSync } from "node:child_process";
import { mkdirSync, rmSync } from "node:fs";

import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const WS = env("WS", "omatienoo-traffic");
const TABLE = env("TABLE", "traffic/events");
const OTHERS = (process.env.OTHERS ?? "ecarbrowser-traffic:ecarbrowser_traffic/fact_events,keitos-traffic:traffic/events")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);
const ROLES = Object.fromEntries(
  env("ROLES", "visitor=uid,session=sid,time=event_ts,page=path,event=e")
    .split(",")
    .map((kv) => kv.split("=").map((s) => s.trim())),
);
const MAP = process.env.MAP === "1";
const SEGMENTS = process.env.SEGMENTS === "1";
const AGG_TABLE = process.env.AGG_TABLE ?? "daily";
const OUT = (env("OUT", `${REPO}.shots/local-ws/`) + "/").replace(/\/+$/, "/");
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
rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

let browser;
try {
  // Signed in after the group change, so the id token carries "all".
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
  page.on("response", (r) => {
    if (/\/api\//.test(r.url()) && r.status() >= 400) fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`);
  });

  async function shot(name) {
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(500);
    const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
    if (wide > 0) fail(`${name}: the page scrolls sideways by ${wide} px`);
    await page.screenshot({ path: `${OUT}${name}.png`, fullPage: true });
    console.log(`shot ${OUT}${name}.png`);
  }

  // Catalog > (catalog) > schema > table, by taps, then the table page.
  async function walkTable(ws, schemaTable) {
    const [schema, table] = schemaTable.split("/");
    await page.goto(`${BASE}/w/${ws}/catalog`, { waitUntil: "domcontentloaded" });
    await page.getByTestId("catalog-levels").waitFor({ timeout: WAIT_MS });
    await page.waitForLoadState("networkidle").catch(() => {});
    if ((await page.getByTestId("not-hosted").count()) > 0) {
      fail(`${ws}: Catalog says ${await page.getByTestId("not-hosted-line").innerText()}`);
      return;
    }
    const tableRow = () => page.locator(`[data-testid="catalog-table-row"][data-table-schema="${schema}"][data-table-name="${table}"]`);
    const schemaRow = page.locator(`[data-testid="schema-row"][data-schema="${schema}"]`);
    if ((await tableRow().count()) === 0 && (await schemaRow.count()) === 0) {
      // The catalog level: the workspace's own catalog, not the system one.
      const cats = page.locator('[data-testid="catalog-row"]');
      await cats.first().waitFor({ timeout: WAIT_MS });
      const names = await cats.evaluateAll((els) => els.map((e) => e.dataset.catalog));
      const own = names.find((n) => !/_system$/.test(n)) ?? names[0];
      await page.locator(`[data-testid="catalog-row"][data-catalog="${own}"]`).click();
    }
    if ((await tableRow().count()) === 0) {
      await schemaRow.waitFor({ timeout: WAIT_MS });
      await schemaRow.click();
    }
    await tableRow().waitFor({ timeout: WAIT_MS });
    const meta = (await tableRow().innerText()).replace(/\s+/g, " ").trim();
    console.log(`${ws}: catalog row: ${meta}`);
    await shot(`${ws}-01-catalog`);
    await tableRow().click();
    await page.getByTestId("table-schema").waitFor({ timeout: WAIT_MS });
    await page.waitForLoadState("networkidle").catch(() => {});
    if ((await page.getByTestId("not-hosted").count()) > 0) {
      fail(`${ws}/${table}: the table page says ${await page.getByTestId("not-hosted-line").innerText()}`);
    }
    const cols = await page.getByTestId("table-column").count();
    if (cols === 0) fail(`${ws}/${table}: no columns on the table page`);
    const rows = page.getByTestId("table-row-count");
    await rows.waitFor({ timeout: WAIT_MS }).catch(() => {});
    const rowText = (await rows.count()) ? (await rows.innerText()).trim() : "";
    if (!/\d/.test(rowText)) fail(`${ws}/${table}: no row count on the table page`);
    const commits = await page.getByTestId("commit-timeline").locator("li").count();
    if (commits === 0) fail(`${ws}/${table}: no commits on the table page`);
    if ((await page.getByTestId("table-rows-on-mac").count()) === 0) fail(`${ws}/${table}: no line on where the rows are`);
    console.log(`${ws}/${table}: ${cols} columns, ${rowText}, ${commits} commits`);
    await shot(`${ws}-02-table`);
  }

  const num = async (id) => {
    const t = await page.getByTestId(id).first().innerText();
    const m = t.replace(/[\s,  ]/g, "").match(/\d+/);
    return m ? Number(m[0]) : NaN;
  };

  await walkTable(WS, TABLE);

  // Segments > Data (or Choose a table): the list of every table.
  async function openDataList() {
    await page.goto(`${BASE}/w/${WS}/segments`, { waitUntil: "domcontentloaded" });
    await page.waitForLoadState("networkidle").catch(() => {});
    const choose = page.getByTestId("segments-empty-choose");
    const data = page.getByTestId("segments-data");
    await choose.or(data).first().waitFor({ timeout: WAIT_MS });
    await ((await choose.count()) > 0 ? choose : data).click();
    const dl = page.getByTestId("segments-data-list");
    await dl.waitFor({ timeout: WAIT_MS });
    if ((await page.getByTestId("segments-data-unusable").count()) > 0) fail(`${WS}: the data choice folds tables away`);
    const rows = await dl.getByTestId("segments-data-table").evaluateAll((els) =>
      els.map((e) => `${e.querySelector("span span")?.textContent}:${e.dataset.status}${e.disabled ? ":disabled" : ""}`),
    );
    console.log(`${WS}: data choice: ${rows.join(", ")}`);
    return dl;
  }
  // The row of a table by its name, exactly (its text runs into the line
  // under it).
  const tableRowIn = (dl, name) => dl.getByTestId("segments-data-table").filter({ has: page.getByText(name, { exact: true }) });

  if (MAP) {
    const table = TABLE.split("/")[1];
    const dl = await openDataList();
    const row = tableRowIn(dl, table);
    if ((await row.count()) === 0) fail(`${WS}: no ${table} in the data choice`);
    else {
      console.log(`${WS}: ${table} in the data choice: ${await row.first().getAttribute("data-status")}`);
      await row.first().click();
      const form = page.getByTestId("segments-columns");
      await form.waitFor({ timeout: WAIT_MS });
      for (const r of ["visitor", "session", "time", "page", "referrer", "event"]) {
        await form.getByTestId(`segments-role-${r}`).selectOption(ROLES[r] ?? "");
      }
      await shot(`${WS}-05-mapping`);
      await form.getByTestId("segments-columns-save").click();
      await page.getByTestId("segments-columns-saved").waitFor({ timeout: WAIT_MS });
      console.log(`${WS}: mapped ${table}: ${JSON.stringify(ROLES)}`);
    }
  }

  // UNMAP=1: remove the mapping of TABLE (Columns > Remove), so a test
  // mapping leaves nothing behind. Its data goes at the Mac's next run.
  if (process.env.UNMAP === "1") {
    const table = TABLE.split("/")[1];
    const dl = await openDataList();
    // A built table is a source row with a Columns button; one the Mac
    // has not built yet is a table row.
    const source = dl.locator("li").filter({ has: page.getByTestId("segments-data-columns") }).filter({ hasText: table });
    const pending = tableRowIn(dl, table).and(page.locator('[data-status="mapped"]'));
    if ((await source.count()) > 0) await source.first().getByTestId("segments-data-columns").click();
    else if ((await pending.count()) > 0) await pending.first().click();
    else fail(`${WS}: ${table} has no mapping to remove`);
    const remove = page.getByTestId("segments-columns-remove");
    if ((await remove.count()) > 0) {
      page.once("dialog", (d) => d.accept());
      await remove.click();
      await page.getByTestId("segments-data-list").waitFor({ timeout: WAIT_MS });
      console.log(`${WS}: removed the mapping of ${table}`);
    } else if (!failures.length) fail(`${WS}: no Remove for ${table}`);
  }

  // An aggregate table (AGG_TABLE, default daily) can be chosen, and
  // every one of its columns is offered for every role. Nothing is saved.
  if (AGG_TABLE) {
    const dl = await openDataList();
    const row = tableRowIn(dl, AGG_TABLE);
    if ((await row.count()) === 0) fail(`${WS}: no ${AGG_TABLE} in the data choice`);
    else {
      const status = await row.first().getAttribute("data-status");
      const line = (await row.first().locator("span span").nth(1).innerText()).trim();
      console.log(`${WS}: ${AGG_TABLE}: ${status}, "${line}"`);
      if (status === "cannot" || (await row.first().isDisabled())) fail(`${WS}: ${AGG_TABLE} cannot be chosen`);
      else {
        await row.first().click();
        const form = page.getByTestId("segments-columns");
        await form.waitFor({ timeout: WAIT_MS });
        const offered = {};
        for (const r of ["visitor", "session", "time", "page", "referrer", "event"]) {
          offered[r] = (await form.getByTestId(`segments-role-${r}`).locator("option").evaluateAll((os) => os.map((o) => o.value))).filter(Boolean);
        }
        const all = offered.time;
        console.log(`${WS}: ${AGG_TABLE}: ${all.length} columns offered for each role`);
        for (const [r, cols] of Object.entries(offered)) {
          if (cols.join(",") !== all.join(",")) fail(`${WS}: ${AGG_TABLE}: ${r} offers ${cols.length} columns, time ${all.length}`);
        }
        if (all.length < 2) fail(`${WS}: ${AGG_TABLE}: only ${all.length} columns offered`);
        // A text column as the time: the guess never blocks a choice.
        await form.getByTestId("segments-role-time").selectOption(all[all.length - 1]);
        if (await form.getByTestId("segments-columns-save").isDisabled()) {
          await form.getByTestId("segments-role-visitor").selectOption(all[0]);
        }
        if (await form.getByTestId("segments-columns-save").isDisabled()) fail(`${WS}: ${AGG_TABLE}: Save columns stays off with a visitor and a time chosen`);
        await shot(`${WS}-06-aggregate-columns`);
        await form.getByTestId("segments-columns-back").click();
      }
    }
  }

  if (SEGMENTS) {
    await page.goto(`${BASE}/w/${WS}/segments`, { waitUntil: "domcontentloaded" });
    const size = page.getByTestId("segments-size-a");
    await size.waitFor({ timeout: WAIT_MS }).catch(() => fail(`${WS}: Segments shows no size (empty state?)`));
    if (await size.count()) {
      await page.getByTestId("segments-chart").waitFor({ timeout: WAIT_MS }).catch(() => fail(`${WS}: Segments shows no chart`));
      await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
      const all = await num("segments-size-a-n");
      console.log(`${WS}: segments source ${(await page.getByTestId("segments-source").innerText()).trim()}, summary: ${(await size.innerText()).replace(/\s+/g, " ").trim()}`);
      if (!(all > 0)) fail(`${WS}: All visitors is ${all}`);
      await shot(`${WS}-03-segments`);
      const a = page.getByTestId("segment-a");
      await a.getByTestId("segment-add-condition").click();
      // The kinds are in the Add a step sheet, a dialog outside the section.
      const kinds = page.getByTestId("segment-kinds");
      let kind = "";
      for (const k of ["Read pages", "Did an event"]) {
        if (!kind && (await kinds.getByRole("button", { name: k }).count()) > 0) kind = k;
      }
      if (!kind) throw new Error(`no Read pages or Did an event among: ${(await kinds.innerText()).replace(/\s+/g, " ")}`);
      await kinds.getByRole("button", { name: kind }).click();
      await a.getByTestId("segment-chip-editor").waitFor({ timeout: 10000 });
      const d = a.getByTestId("segment-chip-done");
      if ((await d.count()) > 0) await d.click();
      const end = Date.now() + WAIT_MS;
      let n = all;
      while (Date.now() < end && n === all) {
        await sleep(300);
        n = await num("segments-size-a-n").catch(() => all);
      }
      const text = (await size.innerText()).replace(/\s+/g, " ").trim();
      console.log(`${WS}: after ${kind}: ${text}`);
      if (n === all) fail(`${WS}: the size did not change after a condition (${all})`);
      await shot(`${WS}-04-condition`);
    }
  }

  for (const o of OTHERS) {
    const [ws, st] = o.split(":");
    await walkTable(ws, st);
  }
} catch (e) {
  fail(`stopped: ${String(e.message ?? e).split("\n")[0]}`);
} finally {
  await browser?.close();
  restoreGroups();
}

if (failures.length) {
  console.log(`${failures.length} failure(s)`);
  process.exit(1);
}
console.log(`all checks passed; shots in ${OUT}`);
