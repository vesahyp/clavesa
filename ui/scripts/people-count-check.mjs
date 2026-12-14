// make segment-people-check: on a real workspace, the Segments page's
// People count is never more than its Visitors count (ADR-041, amended
// 2026-12-14). A person is one or more visitors linked by an account id,
// so a People count above Visitors is a counting bug: omatienoo showed
// 207 visitors and 290 people, the 84 accounts with no visit in the
// range counted as people.
//
// Starts `bin/clavesa ui --workspace <WS_DIR> --read-only` (or uses
// BASE_URL, a server of that one workspace), opens
// /segments?source=<SOURCE> on an iPhone 16 for
// the last 30 days (the page's default range), reads the size with Visitors, switches to People,
// reads the size and the "Not counted: N accounts with no visit" line,
// and checks the API answers the same. Writes OUT/counts.json and two
// screenshots.
//
// Env: WS_DIR (default ~/Repositories/omatienoo/analytics/clavesa, the
// workspace omatienoo-traffic), SOURCE (default map-events), OUT
// (default .shots/people-count/), CLAVESA_BIN (default bin/clavesa),
// BASE_URL, WAIT_MS.

import { chromium, devices } from "playwright";
import { spawn } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";

import { freePort } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const BIN = process.env.CLAVESA_BIN || `${REPO}bin/clavesa`;
const WS_DIR = process.env.WS_DIR || `${homedir()}/Repositories/omatienoo/analytics/clavesa`;
const SOURCE = process.env.SOURCE || "map-events";
const DAYS = 30;
const OUT = (process.env.OUT || `${REPO}.shots/people-count/`).replace(/\/?$/, "/");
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

mkdirSync(OUT, { recursive: true });
const ui = await singleUI();
const base = ui.base;
const browser = await chromium.launch();
const counts = { ws: WS_DIR, source: SOURCE, days: DAYS };
try {
  const api = async (scope) => {
    const r = await fetch(`${base}/api/segments/query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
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

  const ctx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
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
  await page.goto(`${base}/segments?source=${SOURCE}`, { waitUntil: "domcontentloaded" });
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
  if (wantIdle > 0 && num(idleText) !== wantIdle) fail(`page: no-visit line "${idleText}", want ${wantIdle} accounts`);
  if (wantIdle === 0 && idleText) fail(`page: no-visit line "${idleText}" with no account to show`);
} catch (e) {
  fail(String(e.message).split("\n")[0]);
} finally {
  await browser.close();
  ui.stop();
}
counts.failures = failures;
writeFileSync(`${OUT}counts.json`, JSON.stringify(counts, null, 2) + "\n");
console.log(failures.length ? `${failures.length} failure(s); ${OUT}counts.json` : `PASS: people <= visitors; ${OUT}counts.json`);
process.exit(failures.length ? 1 : 0);
