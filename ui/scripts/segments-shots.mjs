// The Segments page (ADR-038) on an iPhone 16: shots of the steps a
// first-time person takes, with checks. Run via `make ui-segments-shots`.
//
// With EMPTY_WS set it first opens /w/<EMPTY_WS>/segments, a workspace
// with no event source:
//   00-empty      the plain-words empty state and the buttons to the
//                 workspaces that have one (WS must be among them when
//                 the server serves both).
//   00b-choose    (admins) "Choose a table": the data choice opens with
//                 the workspace's tables. Viewers have no such button.
// Then it opens /w/<WS>/segments (SOURCE picks one when there are more):
//   01-start      the summary bar "All visitors: N", the chart, "Add
//                 condition"
//   02-came-from  Add condition > Came from (the top source): A narrows;
//                 the summary says "Visitors who came from ...: n of N"
//                 and the condition is a chip
//   03-pages      and Read pages (at least 3 on the top section)
//   04-event      and Did an event (the top event)
//   04a-with-all  "Compare with all visitors": the grey line of all
//                 visitors behind the segment; then off again
//   04b-day       drag on the chart: the readout names the day, its
//                 visitors, new and returning
//   04c-breakdown the bars under the chart (landing pages, sources,
//                 events), "Show more" where there are more than 5
//   05-compare    Compare on: B starts as A; B's last chip tapped and
//                 removed
// With LIVE=1 (or SAVE=1 on a server with a saved-segment store), Save:
//   06-save       Compare off, Save, a name, Save: the name is in Saved
//   07-reload     after a reload: no conditions, the name still in Saved
//   08-reopen     tap the name: A has its conditions and its size again
//   09-delete     the bin, OK: the name is gone, and stays gone on reload
// The data choice (ADR-038 point 1), with LIVE=1 or SAVE=1:
//   10-data       tap "Data: ...": the tables, the one in use marked
//   11-columns    tap a table to map (MAP_TABLE, default the first): the
//                 columns, clavesa's guesses filled in (admins only)
//   12-saved      Save columns: "Saved", the table marked as chosen;
//                 then Remove, so the check leaves nothing behind
//   13-note       (admins) Add a note on the newest day: its marker is
//                 on the chart, a tap shows the text; then Delete
// Each shot is the whole page (the viewport grows to its length), in
// .shots/segments/<WS>/ (gitignored, emptied first).
//
// Checks (exit 1, one line per failure): the empty state says no ADR or
// spec words; the size and the chart are on the first screen; a
// condition changes A's size; the summary names the segment in words
// and stays at the top of the screen on scroll; the chart shows all
// visitors only with "Compare with all visitors"; B differs from A
// after the change; no
// horizontal scroll at 390 px; no console error; no API answer of 400 or
// more.
//
// Where it runs:
//   default     bin/clavesa ui --workspaces <WS_DIR> --read-only on a free
//               port (the hosted UI's read-only paths, on the Mac)
//   BASE_URL    a server already running
//   LIVE=1      the deployed hosted UI (https://ui.clavesa.dev or
//               BASE_URL) as the check user from SSM (PROFILE, default
//               personal)
//
// Env: WS_DIR (default ~/Repositories/clavesa-dev/site/analytics), WS
// (default clavesa, the Mac's slug of site-traffic), SOURCE, EVENT (the
// event of step 04; default the top one), EMPTY_WS, WAIT_MS.

import { chromium, devices } from "playwright";
import { mkdirSync, rmSync } from "node:fs";
import { homedir } from "node:os";

import { uiServer } from "./lib/ui-server.mjs";
import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const env = (k, d) => process.env[k] || d;
const BIN = env("CLAVESA_BIN", `${REPO}bin/clavesa`);
const WS_DIR = env("WS_DIR", `${homedir()}/Repositories/clavesa-dev/site/analytics`);
const WS = env("WS", "clavesa");
const SOURCE = env("SOURCE", "");
const EVENT = env("EVENT", "");
const WAIT_MS = Number(env("WAIT_MS", "120000"));
const LIVE = process.env.LIVE === "1";
const EMPTY_WS = process.env.EMPTY_WS || "";
const SAVE = LIVE || process.env.SAVE === "1";
const OUT = `${REPO}.shots/segments/${WS.replace(/[^a-zA-Z0-9_-]/g, "")}/`;

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let base;
let stop = () => {};
if (LIVE) {
  base = (process.env.BASE_URL || "https://ui.clavesa.dev").replace(/\/$/, "");
} else {
  const s = await uiServer(BIN, WS_DIR);
  base = s.base;
  stop = s.stop;
}

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

const browser = await chromium.launch();
const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
if (LIVE) {
  const tok = hostedSignIn({ repo: REPO, profile: env("PROFILE", "personal") });
  await plantSession(ctx, tok);
}
const page = await ctx.newPage();
page.on("console", (m) => {
  if (m.type() === "error") fail(`console error: ${m.text().slice(0, 300)}`);
});
page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
page.on("response", (r) => {
  if (/\/api\//.test(r.url()) && r.status() >= 400) fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`);
});

async function fitHeight() {
  for (let i = 0; i < 3; i++) {
    const extra = await page.evaluate(() => {
      let max = document.scrollingElement.scrollHeight - innerHeight;
      for (const el of document.querySelectorAll("*")) {
        const oy = getComputedStyle(el).overflowY;
        if ((oy === "auto" || oy === "scroll") && el.clientHeight > 0) max = Math.max(max, el.scrollHeight - el.clientHeight);
      }
      return Math.max(0, Math.ceil(max));
    });
    if (extra <= 1) return;
    const vp = page.viewportSize();
    await page.setViewportSize({ width: vp.width, height: Math.min(vp.height + extra, 12000) });
    await sleep(300);
  }
}

async function shot(name) {
  await page.waitForLoadState("networkidle").catch(() => {});
  await sleep(400);
  const wide = await page.evaluate(() => document.scrollingElement.scrollWidth - innerWidth);
  if (wide > 0) fail(`${name}: the page scrolls sideways by ${wide} px`);
  const vp = page.viewportSize();
  await fitHeight();
  await page.screenshot({ path: `${OUT}${name}.png`, fullPage: false });
  await page.setViewportSize(vp);
  console.log(`shot ${OUT}${name}.png`);
}

const num = async (id) => {
  const t = await page.getByTestId(id).first().innerText();
  const m = t.replace(/[\s,  ]/g, "").match(/\d+/);
  return m ? Number(m[0]) : NaN;
};

// Wait until the number in testid differs from before (the debounced
// query answered).
async function waitChange(id, before) {
  const end = Date.now() + WAIT_MS;
  while (Date.now() < end) {
    const n = await num(id).catch(() => NaN);
    if (!Number.isNaN(n) && n !== before) return n;
    await sleep(300);
  }
  return before;
}

async function addCondition(seg, label) {
  await seg.getByTestId("segment-add-condition").click();
  // A: the kinds are in the Add a step sheet (a dialog); B: inline.
  const inline = seg.getByTestId("segment-kinds");
  await inline.or(page.getByTestId("segment-add-sheet").getByTestId("segment-kinds")).first().getByRole("button", { name: label }).click();
  await seg.getByTestId("segment-chip-editor").waitFor({ timeout: 10000 });
}

// Close the open condition: the chips alone stay.
async function done(seg) {
  const d = seg.getByTestId("segment-chip-done");
  if ((await d.count()) > 0) await d.click();
}

const summary = async () => (await page.getByTestId("segments-size-a").innerText()).replace(/\s+/g, " ").trim();

try {
  if (EMPTY_WS) {
    await page.goto(`${base}/w/${EMPTY_WS}/segments`, { waitUntil: "domcontentloaded" });
    const empty = page.getByTestId("segments-empty");
    await empty.waitFor({ timeout: WAIT_MS });
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(500);
    const text = await empty.innerText();
    if (/ADR|spec|block/i.test(text)) fail(`the empty state uses developer words: ${text.replace(/\s+/g, " ")}`);
    if ((await page.getByTestId("segments-empty-ws").count()) > 0) fail("the empty state lists other workspaces: the picker at the top switches");
    await shot("00-empty");
    const choose = page.getByTestId("segments-empty-choose");
    if ((await choose.count()) === 0) {
      console.log("empty state: no Choose a table (the user is no admin)");
    } else {
      await choose.click();
      const dl = page.getByTestId("segments-data-list");
      await dl.waitFor({ timeout: WAIT_MS });
      const rows = await dl.locator('[data-testid="segments-data-table"]:not([data-status="cannot"])').evaluateAll((els) => els.map((e) => `${e.querySelector("span span")?.textContent}:${e.dataset.status}`));
      console.log(`empty state, Choose a table: ${rows.join(", ") || "no tables"}`);
      const more = dl.getByTestId("segments-data-unusable");
      if ((await more.count()) > 0) {
        const line = (await more.locator("summary").innerText()).trim();
        if (!/^\d+ other tables? cannot be used$/.test(line)) fail(`unusable tables line: ${line}`);
        if (await more.getByTestId("segments-data-table").first().isVisible()) fail("unusable tables are open before a tap");
        await more.locator("summary").click();
        if (!(await more.getByTestId("segments-data-table").first().isVisible())) fail("unusable tables do not open");
        console.log(`empty state: ${line}`);
      }
      await shot("00b-choose");
      if (process.env.EMPTY_MAP === "1") {
        // Map the first table that can be mapped (MAP_TABLE: the one
        // whose name has it), check the columns form, then Remove so
        // nothing stays behind.
        const target = dl.getByTestId("segments-data-table").and(page.locator('[data-status="map"]')).filter({ hasText: process.env.MAP_TABLE || "" });
        if ((await target.count()) === 0) fail(`empty state: no table to map${process.env.MAP_TABLE ? ` named ${process.env.MAP_TABLE}` : ""}`);
        else {
          const name = (await target.first().locator("span span").first().innerText()).trim();
          await target.first().click();
          const form = page.getByTestId("segments-columns");
          await form.waitFor({ timeout: WAIT_MS });
          const guess = {};
          for (const r of ["visitor", "session", "time", "page", "referrer", "event"]) guess[r] = await form.getByTestId(`segments-role-${r}`).inputValue();
          console.log(`empty state, ${name} columns guessed: ${JSON.stringify(guess)}`);
          if (!guess.time || !(guess.visitor || guess.session)) fail(`${name}: no guess for time and visitor`);
          await shot("00c-columns");
          await form.getByTestId("segments-columns-save").click();
          await page.getByTestId("segments-columns-saved").waitFor({ timeout: WAIT_MS });
          await form.getByTestId("segments-columns-back").click();
          const mapped = dl.getByTestId("segments-data-table").and(page.locator('[data-status="mapped"]')).filter({ hasText: name });
          await mapped.first().waitFor({ timeout: WAIT_MS });
          await shot("00d-saved");
          await mapped.first().click();
          page.once("dialog", (d) => d.accept());
          await page.getByTestId("segments-columns-remove").click();
          await dl.getByTestId("segments-data-table").and(page.locator('[data-status="map"]')).filter({ hasText: name }).first().waitFor({ timeout: WAIT_MS });
          console.log(`empty state: mapped and removed ${name}`);
        }
      }
    }
    if (process.env.EMPTY_ONLY !== "1") {
      await page.goto(`${base}/w/${WS}/segments`, { waitUntil: "domcontentloaded" });
      await page.waitForURL(new RegExp(`/w/${WS}/segments`), { timeout: WAIT_MS });
    }
  }

  if (process.env.EMPTY_ONLY === "1") throw new Error("EMPTY_ONLY");
  await page.goto(`${base}/w/${WS}/segments${SOURCE ? `?source=${encodeURIComponent(SOURCE)}` : ""}`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
  await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
  await page.evaluate(() => window.scrollTo(0, 0));
  const all = await num("segments-size-a-n");
  if (!(all > 0)) fail(`no visitors in the default range (${all})`);
  const vh = page.viewportSize().height;
  const chartBox = await page.getByTestId("segments-chart").boundingBox();
  if (!chartBox || chartBox.y > vh) fail(`the chart is below the first screen (y ${Math.round(chartBox?.y ?? 9999)} > ${vh})`);
  if (chartBox && (chartBox.height < 200 || chartBox.width < 300)) fail(`the chart is ${Math.round(chartBox.width)}x${Math.round(chartBox.height)}, want full width and about 240 px tall`);
  console.log(`source: ${(await page.getByTestId("segments-source").innerText()).trim()}, all ${all} visitors`);
  if (!/^All visitors: [\d,]+$/.test(await summary())) fail(`the summary with no conditions: "${await summary()}"`);
  if ((await page.getByTestId("segments-compare-all").count()) > 0) fail("Compare with all visitors is offered with no conditions");
  await shot("01-start");

  const a = page.getByTestId("segment-a");
  await addCondition(a, "Came from");
  const one = await waitChange("segments-size-a-n", all);
  if (one === all) fail(`Came from: A's visitors did not change from ${all}`);
  const src = await a.getByLabel("Source").inputValue();
  console.log(`came from ${src}: ${one}`);
  await done(a);
  const s1 = await summary();
  if (!s1.startsWith(`Visitors who came from ${src}:`) || !/ of [\d,]+ \((<1|\d+)%\)$/.test(s1)) fail(`the summary after Came from: "${s1}"`);
  const chip1 = (await a.getByTestId("segment-chip").allInnerTexts()).map((t) => t.trim());
  if (chip1.length !== 1 || chip1[0] !== `From ${src}`) fail(`the chips after Came from: ${JSON.stringify(chip1)}`);
  console.log(`summary: ${s1}`);
  await shot("02-came-from");

  await addCondition(a, "Read pages");
  const two = await waitChange("segments-size-a-n", one);
  console.log(`and read pages: ${two}`);
  await done(a);
  await shot("03-pages");

  await addCondition(a, "Did an event");
  if (EVENT) {
    const pill = a.getByLabel("Event").last();
    const offered = await pill.locator("option").allInnerTexts();
    if (!offered.includes(EVENT)) throw new Error(`event ${EVENT} is not offered; the page offers ${offered.length}: ${offered.slice(0, 40).join(", ")}`);
    await pill.selectOption(EVENT);
  }
  const three = await waitChange("segments-size-a-n", two);
  console.log(`and did ${await a.getByLabel("Event").inputValue()}: ${three}`);
  await done(a);
  console.log(`summary: ${await summary()}`);
  if ((await a.getByTestId("segment-chip").count()) !== 3) fail(`A has ${await a.getByTestId("segment-chip").count()} chips, want 3`);
  await shot("04-event");

  // All visitors: hidden until asked for, a grey line when asked.
  if ((await page.getByTestId("segments-all-line").count()) > 0) fail("the all-visitors line shows before Compare with all visitors");
  await page.getByTestId("segments-compare-all").check();
  await page.getByTestId("segments-all-line").waitFor({ timeout: 10000 });
  await shot("04a-with-all");
  await page.getByTestId("segments-compare-all").uncheck();
  if ((await page.getByTestId("segments-all-line").count()) > 0) fail("the all-visitors line stays after Compare with all visitors is off");

  // Drag across the chart: the readout follows the finger.
  const chart = page.getByTestId("segments-chart");
  await chart.scrollIntoViewIfNeeded();
  const cb = await chart.boundingBox();
  await page.mouse.move(cb.x + cb.width * 0.3, cb.y + cb.height / 2);
  await page.mouse.down();
  await page.mouse.move(cb.x + cb.width * 0.8, cb.y + cb.height / 2, { steps: 5 });
  await page.mouse.up();
  const readout = (await page.getByTestId("segments-readout").innerText()).trim();
  if (!/\d+ visitors? · \d+ new, \d+ returning/.test(readout)) fail(`the readout after a drag: "${readout}"`);
  console.log(`readout: ${readout}`);
  await page.evaluate(() => window.scrollTo(0, 0));
  await shot("04b-day");

  const bd = page.getByTestId("segments-breakdown");
  await bd.waitFor({ timeout: WAIT_MS });
  for (const id of ["segments-top-landing", "segments-top-sources"]) {
    const rows = await bd.getByTestId(id).getByTestId("segments-top-row").count();
    if (rows < 1 || rows > 5) fail(`${id}: ${rows} bars, want 1 to 5`);
  }
  for (const id of ["segments-top-landing", "segments-top-sources", "segments-top-events"]) {
    const group = bd.getByTestId(id);
    const more = group.getByTestId("segments-top-more");
    if ((await group.count()) === 0 || (await more.count()) === 0) continue;
    await more.click();
    const after = await group.getByTestId("segments-top-row").count();
    if (after <= 5) fail(`${id}: Show more left ${after} bars`);
    console.log(`${id}: show more gives ${after} bars`);
    break;
  }
  await bd.scrollIntoViewIfNeeded();
  // The summary bar stays at the top while the page scrolls.
  const sb = await page.getByTestId("segments-summary").boundingBox();
  if (!sb || sb.y < -1 || sb.y > 80) fail(`the summary bar is not at the top after a scroll (y ${Math.round(sb?.y ?? -999)})`);
  await shot("04c-breakdown");

  await page.getByTestId("segments-compare").check();
  const b = page.getByTestId("segment-b");
  await b.waitFor({ timeout: 10000 });
  await page.getByTestId("segments-size-b").waitFor({ timeout: WAIT_MS });
  const bBefore = await num("segments-size-b-n");
  await b.getByTestId("segment-chip").last().click();
  await b.getByRole("button", { name: "Remove condition" }).click();
  const bAfter = await waitChange("segments-size-b-n", bBefore);
  if (bAfter === bBefore && bBefore !== all && three !== two) fail(`B did not change after its last condition went (${bBefore})`);
  console.log(`compare: A ${await num("segments-size-a-n")}, B ${bAfter}`);
  await shot("05-compare");

  if (SAVE) {
    await page.getByTestId("segments-compare").uncheck();
    const saved = await num("segments-size-a-n");
    const nConds = await a.getByTestId("segment-chip").count();
    const name = `Shots check ${new Date().toISOString().slice(0, 16).replace("T", " ")}`;
    await page.getByTestId("segment-save").click();
    await page.getByTestId("segment-save-name").fill(name);
    await page.getByTestId("segment-save-ok").click();
    const item = () => page.getByTestId("segments-saved-open").filter({ hasText: name });
    await item().waitFor({ timeout: WAIT_MS });
    console.log(`saved "${name}" (${nConds} conditions, ${saved} visitors)`);
    await shot("06-save");

    await page.reload({ waitUntil: "domcontentloaded" });
    await item().waitFor({ timeout: WAIT_MS });
    const after = await page.getByTestId("segment-a").getByTestId("segment-chip").count();
    if (after !== 0) fail(`after a reload A has ${after} conditions, want 0`);
    await page.evaluate(() => window.scrollTo(0, 0));
    await shot("07-reload");

    const allNow = await num("segments-size-a-n");
    await item().click();
    const back = await waitChange("segments-size-a-n", allNow);
    const reopened = await page.getByTestId("segment-a").getByTestId("segment-chip").count();
    if (reopened !== nConds) fail(`the reopened segment has ${reopened} conditions, want ${nConds}`);
    if (back !== saved) fail(`the reopened segment has ${back} visitors, want ${saved}`);
    console.log(`reopened: ${reopened} conditions, ${back} visitors`);
    await page.evaluate(() => window.scrollTo(0, 0));
    await shot("08-reopen");

    page.once("dialog", (d) => d.accept());
    await page.getByTestId("segments-saved-item").filter({ hasText: name }).getByTestId("segments-saved-delete").click();
    await item().waitFor({ state: "detached", timeout: WAIT_MS });
    await shot("09-delete");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
    await page.waitForLoadState("networkidle").catch(() => {});
    if ((await item().count()) > 0) fail(`"${name}" is back after a reload`);
    else console.log(`deleted "${name}"`);
  }

  if (SAVE) {
    await page.evaluate(() => window.scrollTo(0, 0));
    await page.getByTestId("segments-data").click();
    const dl = page.getByTestId("segments-data-list");
    await dl.waitFor({ timeout: WAIT_MS });
    const cur = await dl.locator('[aria-current="true"]').count();
    if (cur !== 1) fail(`the data list marks ${cur} sources as in use, want 1`);
    const rows = await dl.getByTestId("segments-data-table").evaluateAll((els) => els.map((e) => `${e.querySelector("span span")?.textContent}:${e.dataset.status}`));
    console.log(`data: ${rows.join(", ")}`);
    await shot("10-data");

    const mapTable = process.env.MAP_TABLE || "";
    const target = dl.getByTestId("segments-data-table").and(page.locator('[data-status="map"]')).filter({ hasText: mapTable });
    if ((await target.count()) === 0) {
      console.log("no table to map: skipping 11 and 12");
    } else if (!(await target.first().isEnabled())) {
      console.log("the check user is no admin: the tables to map are shown, not editable");
    } else {
      const name = (await target.first().locator("span span").first().innerText()).trim();
      await target.first().click();
      const form = page.getByTestId("segments-columns");
      await form.waitFor({ timeout: WAIT_MS });
      const guess = {};
      for (const r of ["visitor", "time", "page", "referrer", "event", "session"]) guess[r] = await form.getByTestId(`segments-role-${r}`).inputValue();
      console.log(`columns of ${name}: ${JSON.stringify(guess)}`);
      if (!guess.time || !(guess.visitor || guess.session)) fail(`${name}: no guess for time and visitor`);
      await shot("11-columns");
      await form.getByTestId("segments-columns-save").click();
      await page.getByTestId("segments-columns-saved").waitFor({ timeout: WAIT_MS });
      await form.getByTestId("segments-columns-back").click();
      const mapped = dl.getByTestId("segments-data-table").and(page.locator('[data-status="mapped"]')).filter({ hasText: name });
      await mapped.first().waitFor({ timeout: WAIT_MS });
      await shot("12-saved");
      await mapped.first().click();
      page.once("dialog", (d) => d.accept());
      await page.getByTestId("segments-columns-remove").click();
      await dl.getByTestId("segments-data-table").and(page.locator('[data-status="map"]')).filter({ hasText: name }).first().waitFor({ timeout: WAIT_MS });
      console.log(`mapped and removed ${name}`);
    }
    await page.getByTestId("segments-data").click();

    const addNote = page.getByTestId("segments-note-add");
    if ((await addNote.count()) === 0) {
      console.log("the check user is no admin: no Add a note");
    } else {
      const text = `Shots check note ${Date.now()}`;
      // A day tapped on the chart is the note's default day.
      const chartEl = page.getByTestId("segments-chart");
      await chartEl.scrollIntoViewIfNeeded();
      const nb = await chartEl.boundingBox();
      await page.mouse.click(nb.x + nb.width * 0.4, nb.y + nb.height / 2);
      const readDay = (await page.getByTestId("segments-readout").innerText()).split("·")[0].trim();
      await page.mouse.move(0, 0);
      await addNote.click();
      const dayIso = await page.getByTestId("segments-note-day").inputValue();
      const dayLong = new Date(`${dayIso}T12:00:00Z`).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
      if (dayLong !== readDay) fail(`Add a note defaults to ${dayLong}, the selected day is ${readDay}`);
      console.log(`Add a note defaults to the selected day: ${dayIso}`);
      await page.getByTestId("segments-note-text").fill(text);
      await page.getByTestId("segments-note-save").click();
      const anyMarker = page.locator(`[data-testid="segments-note-marker"][aria-label*="${text}"]`);
      await anyMarker.waitFor({ timeout: WAIT_MS });
      await anyMarker.locator("circle").click();
      const shown = (await page.getByTestId("segments-note").innerText()).trim();
      if (!shown.includes(text)) fail(`the tapped note shows "${shown}"`);
      await page.evaluate(() => window.scrollTo(0, 0));
      await shot("13-note");
      page.once("dialog", (d) => d.accept());
      await page.getByTestId("segments-note-delete").click();
      await anyMarker.waitFor({ state: "detached", timeout: WAIT_MS });
      console.log(`note added, read and deleted`);
    }
  }

  // The served summary never carries the event extract (ADR-038): open
  // the Overview and read the summary it loads.
  const sumResp = page.waitForResponse((r) => r.url().includes("/workspace/summary") && r.request().method() === "GET", { timeout: WAIT_MS });
  await page.goto(`${base}/w/${WS}`, { waitUntil: "domcontentloaded" });
  const served = await (await sumResp).json().catch(() => null);
  if (served?.drill?.snapshot?.events) fail("the served workspace summary carries drill.snapshot.events");
  else console.log(`served summary: no event extract${served?.drill?.snapshot ? "" : " (no snapshot in it)"}`);
} catch (e) {
  if (e.message !== "EMPTY_ONLY") {
    fail(`${e.message.split("\n")[0]}`);
    await page.screenshot({ path: `${OUT}error.png` }).catch(() => {});
  }
} finally {
  await browser.close();
  stop();
}

if (failures.length) {
  console.log(`${failures.length} failure(s)`);
  process.exit(1);
}
console.log(`ok: shots in ${OUT}`);
