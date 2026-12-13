// End to end check of ADR-040 (the browser language as a visitor property).
// Run via `make segment-language-check`.
//
// 1. Tracker, real browser: web-tracker/tracker.js and a tiny page are served
//    from a local Node server (/t.gif answers 200 to GET and POST). Playwright
//    chromium opens it in separate contexts with the locales fi-FI (3
//    visitors), en-US (2) and sv-SE (1), each reading 2 pages. Every /t.gif
//    request is captured: each beacon must carry bl equal to the locale, and
//    each session_start must carry bls.
// 2. Pipeline: a fresh temp workspace. The captured query strings are served
//    as beacons.json by the same server and registered as an http source. One
//    pipeline has two PySpark transforms: fact_events (the language only in
//    props['bl']) and events_typed (the language in its bl column), the two
//    Ready tables the segment extract reads. `clavesa pipeline run` builds them.
// 3. Segments page: `clavesa ui --workspaces <parent> --read-only` on a free
//    port; the page on an iPhone 16 must list the Browser languages bars
//    (fi-FI 3, en-US 2, sv-SE 1), and a condition "Browser language is fi-FI"
//    must make the size 3. The API (POST /segments/query, v 2) must give the
//    same in choices.languages. Both tables are checked.
// 4. Everything started here is stopped, the temp workspace removed.
//
// Shots: .shots/segment-language/ (gitignored, emptied first).
// Env: CLAVESA_BIN (default bin/clavesa), WAIT_MS, KEEP=1 keeps the temp
// workspace for a look.

import { chromium, devices } from "playwright";
import { createServer } from "node:http";
import { execFile, execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, copyFileSync } from "node:fs";
import { tmpdir } from "node:os";

import { uiServer } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const BIN = process.env.CLAVESA_BIN || `${REPO}bin/clavesa`;
const WAIT_MS = Number(process.env.WAIT_MS || "120000");
const OUT = `${REPO}.shots/segment-language/`;
const UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36";
const VISITORS = [
  ["fi-FI", 3],
  ["en-US", 2],
  ["sv-SE", 1],
];
const PAGES = ["/a.html", "/b.html"];

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---- the local server: tracker.js, two pages, /t.gif, beacons.json --------

const beacons = []; // { q: query string, method }
const server = createServer((req, res) => {
  const u = new URL(req.url, "http://x");
  if (u.pathname === "/tracker.js") {
    res.writeHead(200, { "content-type": "text/javascript" });
    res.end(readFileSync(`${REPO}web-tracker/tracker.js`));
  } else if (u.pathname === "/t.gif") {
    beacons.push({ q: u.search.slice(1), method: req.method });
    res.writeHead(200, { "content-type": "image/gif", "cache-control": "no-store" });
    res.end(Buffer.from("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7", "base64"));
  } else if (PAGES.includes(u.pathname)) {
    res.writeHead(200, { "content-type": "text/html" });
    res.end(`<!doctype html><html><head><meta charset="utf-8"><title>${u.pathname}</title></head><body><h1>${u.pathname}</h1><a href="${u.pathname === "/a.html" ? "/b.html" : "/a.html"}">next</a><script src="/tracker.js"></script></body></html>`);
  } else if (u.pathname === "/beacons.json") {
    // One JSON line per captured beacon: what the pipeline reads.
    res.writeHead(200, { "content-type": "application/json" });
    res.end(beacons.map((b) => JSON.stringify({ q: b.q })).join("\n") + "\n");
  } else {
    res.writeHead(404);
    res.end();
  }
});
// On all interfaces: the runner container reaches the host as
// host.docker.internal, which Docker Desktop does not route to loopback.
// It serves a public tracker file and the captured test beacons, for the
// minutes the check runs.
await new Promise((r) => server.listen(0, "0.0.0.0", r));
const port = server.address().port;
console.log(`tracker server on http://127.0.0.1:${port}`);

let work = "";
let stopUI = () => {};
let browser;

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

function run(args, cwd, extra = {}) {
  return execFileSync(BIN, args, { cwd, encoding: "utf8", env: { ...process.env, ...extra }, stdio: ["ignore", "pipe", "pipe"], maxBuffer: 64 << 20, timeout: 15 * 60 * 1000 });
}

function runAsync(args, cwd, extra = {}) {
  return new Promise((resolve, reject) => {
    execFile(BIN, args, { cwd, encoding: "utf8", env: { ...process.env, ...extra }, maxBuffer: 64 << 20, timeout: 15 * 60 * 1000 }, (err, stdout, stderr) => {
      if (err) {
        err.stderr = stderr;
        reject(err);
      } else resolve(stdout);
    });
  });
}

try {
  // ---- 1. the tracker in a real browser ----------------------------------
  browser = await chromium.launch();
  let n = 0;
  for (const [locale, count] of VISITORS) {
    for (let i = 0; i < count; i++) {
      n++;
      const ctx = await browser.newContext({ locale, userAgent: UA, viewport: { width: 1280, height: 800 } });
      const page = await ctx.newPage();
      for (const p of PAGES) {
        await page.goto(`http://127.0.0.1:${port}${p}`, { waitUntil: "load" });
        await page.waitForLoadState("networkidle").catch(() => {});
        await sleep(400);
      }
      await ctx.close();
    }
  }
  await sleep(500);
  console.log(`visitors: ${n}, beacons captured: ${beacons.length}`);

  const parsed = beacons.map((b) => ({ ...b, p: new URLSearchParams(b.q) }));
  const perLocale = new Map(); // locale -> Set of uids
  for (const b of parsed) {
    const bl = b.p.get("bl");
    if (!bl) fail(`a ${b.p.get("e")} beacon has no bl: ${b.q}`);
    if (!b.p.get("uid")) fail(`a beacon has no uid: ${b.q}`);
    if (bl) {
      if (!perLocale.has(bl)) perLocale.set(bl, new Set());
      perLocale.get(bl).add(b.p.get("uid"));
    }
  }
  for (const [locale, count] of VISITORS) {
    const got = perLocale.get(locale)?.size ?? 0;
    if (got !== count) fail(`beacons with bl=${locale} come from ${got} visitors, want ${count}`);
  }
  // Every uid sends one language only.
  const uidLangs = new Map();
  for (const b of parsed) {
    const k = b.p.get("uid");
    if (!uidLangs.has(k)) uidLangs.set(k, new Set());
    uidLangs.get(k).add(b.p.get("bl"));
  }
  for (const [uid, set] of uidLangs) if (set.size !== 1) fail(`uid ${uid} sent ${[...set].join(", ")}`);
  const starts = parsed.filter((b) => b.p.get("e") === "session_start");
  if (starts.length !== n) fail(`${starts.length} session_start beacons, want ${n}`);
  for (const b of starts) {
    const bls = b.p.get("bls");
    const bl = b.p.get("bl");
    if (!bls) fail(`a session_start has no bls: ${b.q}`);
    else if (!bls.split(",").includes(bl)) fail(`session_start bls ${bls} lacks ${bl}`);
  }
  for (const b of parsed) if (b.p.get("e") !== "session_start" && b.p.get("bls")) fail(`a ${b.p.get("e")} beacon carries bls`);
  const methods = [...new Set(beacons.map((b) => b.method))].join(", ");
  console.log(`tracker: every beacon has bl, ${starts.length} session_start have bls (methods: ${methods})`);
  if (failures.length) throw new Error("the tracker check failed");

  // ---- 2. the pipeline ---------------------------------------------------
  work = mkdtempSync(`${tmpdir()}/segment-language-`);
  const wsName = "langcheck";
  const ws = `${work}/${wsName}`;
  const env = { CLAVESA_NO_PUBLISH: "1", XDG_STATE_HOME: `${work}/state` };
  console.log(`workspace ${ws}`);
  run(["workspace", "init", wsName], work, env);
  const cj = `${ws}/clavesa.json`;
  const manifest = JSON.parse(readFileSync(cj, "utf8"));
  manifest.segments = {};
  writeFileSync(cj, JSON.stringify(manifest, null, 2) + "\n");

  run(["pipeline", "create", "events", "--workspace", ws], ws, env);
  mkdirSync(`${ws}/events/transforms`, { recursive: true });
  for (const node of ["fact_events", "events_typed"]) {
    run(["node", "add", "events", "--type", "transform", "--name", node, "--workspace", ws], ws, env);
    copyFileSync(`${REPO}ui/scripts/segment-language-check/${node}.py`, `${ws}/events/transforms/${node}.py`);
    run(["node", "edit", "events", node, "--set", "language=python", "--set", `python=file(transforms/${node}.py)`, "--workspace", ws], ws, env);
  }
  // The runner is a container: it reaches this server as host.docker.internal.
  run(["source", "register", "beacons", "--from", `http://host.docker.internal:${port}/beacons.json`, "--format", "json", "--workspace", ws], ws, env);
  for (const node of ["fact_events", "events_typed"]) {
    run(["source", "attach", "events", "beacons", "--to", node, "--as", "beacons", "--workspace", ws], ws, env);
  }
  // Async: the server above must keep answering while the runner fetches beacons.json.
  const ran = await runAsync(["pipeline", "run", "events", "--workspace", ws], ws, env);
  console.log(ran.split("\n").slice(-12).join("\n"));

  // ---- 3. the Segments page ----------------------------------------------
  const ui = await uiServer(BIN, work);
  const base = ui.base;
  stopUI = ui.stop;
  const api = (p, body) =>
    fetch(`${base}/w/${wsName}/api${p}`, body ? { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) } : {});

  const sources = await (await api("/segments/sources")).json();
  // { sources: dashboard sources, events: event sources (ADR-038) }
  const list = (sources.events || []).map((s) => s.slug);
  console.log(`segment sources: ${list.join(", ") || "none"} ${list.length ? "" : JSON.stringify(sources)}`);

  const want = { "fi-FI": 3, "en-US": 2, "sv-SE": 1 };
  const pageCtx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  for (const table of ["fact_events", "events_typed"]) {
    const source = list.find((s) => String(s).replace(/_/g, "-").includes(table.replace(/_/g, "-")));
    if (!source) {
      fail(`no segment source for ${table} among: ${list.join(", ")}`);
      continue;
    }
    // The API: choices.languages, and the segment filtered on fi-FI.
    const q = await (
      await api("/segments/query", {
        v: 2,
        source,
        days: 30,
        segments: [{ match: "all", conditions: [{ kind: "attr", field: "language", values: ["fi-FI"] }] }],
      })
    ).json();
    const langs = Object.fromEntries((q.choices?.languages || []).map((c) => [c.value, c.visitors]));
    console.log(`${table} API: total ${q.total?.visitors}, choices.languages ${JSON.stringify(langs)}, fi-FI segment ${q.segments?.[0]?.visitors}`);
    for (const [k, v] of Object.entries(want)) if (langs[k] !== v) fail(`${table}: choices.languages ${k} is ${langs[k]}, want ${v}`);
    if (Object.keys(langs).length !== 3) fail(`${table}: choices.languages has ${Object.keys(langs).length} values, want 3`);
    if (q.total?.visitors !== 6) fail(`${table}: ${q.total?.visitors} visitors, want 6`);
    if (q.segments?.[0]?.visitors !== 3) fail(`${table}: the fi-FI segment has ${q.segments?.[0]?.visitors} visitors, want 3`);

    // The page.
    const page = await pageCtx.newPage();
    page.on("console", (m) => {
      if (m.type() === "error") fail(`${table}: console error: ${m.text().slice(0, 300)}`);
    });
    page.on("pageerror", (e) => fail(`${table}: page error: ${e.message.slice(0, 300)}`));
    page.on("response", (r) => {
      if (/\/api\//.test(r.url()) && r.status() >= 400) fail(`${table}: ${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`);
    });
    await page.goto(`${base}/w/${wsName}/segments?source=${encodeURIComponent(source)}`, { waitUntil: "domcontentloaded" });
    await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
    await page.getByTestId("segment-add-condition").and(page.locator(":enabled")).waitFor({ timeout: WAIT_MS });
    const bars = page.getByTestId("segments-top-languages");
    await bars.waitFor({ timeout: WAIT_MS });
    const rows = await bars.getByTestId("segments-top-row").evaluateAll((els) => els.map((e) => e.innerText.replace(/\s+/g, " ").trim()));
    console.log(`${table} page, Browser languages: ${rows.join(" | ")}`);
    for (const [k, v] of Object.entries(want)) if (!rows.includes(`${k} ${v}`)) fail(`${table}: the Browser languages bars lack "${k} ${v}": ${JSON.stringify(rows)}`);
    if (rows.length !== 3) fail(`${table}: ${rows.length} language bars, want 3`);
    await page.waitForLoadState("networkidle").catch(() => {});
    await shot(page, `${table}-1-start`);

    const a = page.getByTestId("segment-a");
    await a.getByTestId("segment-add-condition").click();
    const kinds = a.getByTestId("segment-kinds").or(page.getByTestId("segment-add-sheet").getByTestId("segment-kinds")).first();
    await kinds.getByRole("button", { name: "Device, country or language" }).click();
    await a.getByTestId("segment-chip-editor").waitFor({ timeout: 10000 });
    await a.getByLabel("Device, country or language").selectOption("language");
    await a.getByLabel("Browser language").selectOption("fi-FI");
    const end = Date.now() + WAIT_MS;
    let size = NaN;
    while (Date.now() < end) {
      const t = await page.getByTestId("segments-size-a-n").first().innerText();
      size = Number(t.replace(/[^\d]/g, ""));
      if (size === 3) break;
      await sleep(300);
    }
    console.log(`${table} page, Browser language is fi-FI: ${size} visitors`);
    if (size !== 3) fail(`${table}: Browser language is fi-FI gives ${size} visitors, want 3`);
    const d = a.getByTestId("segment-chip-done");
    if ((await d.count()) > 0) await d.click();
    await shot(page, `${table}-2-fi-FI`);
    await page.close();
  }
} catch (e) {
  fail(`${String(e.message).split("\n")[0]}`);
  if (e.stderr) console.log(String(e.stderr).slice(-3000));
} finally {
  await browser?.close();
  stopUI();
  server.close();
  if (work && process.env.KEEP !== "1") {
    // The only rm -rf: the mktemp dir made above.
    rmSync(work, { recursive: true, force: true });
  } else if (work) console.log(`kept ${work}`);
}

async function shot(page, name) {
  await page.waitForLoadState("networkidle").catch(() => {});
  await sleep(400);
  const vp = page.viewportSize();
  for (let i = 0; i < 3; i++) {
    const extra = await page.evaluate(() => Math.max(0, Math.ceil(document.scrollingElement.scrollHeight - innerHeight)));
    if (extra <= 1) break;
    await page.setViewportSize({ width: vp.width, height: Math.min(page.viewportSize().height + extra, 12000) });
    await sleep(300);
  }
  await page.screenshot({ path: `${OUT}${name}.png` });
  await page.setViewportSize(vp);
  console.log(`shot ${OUT}${name}.png`);
}

if (failures.length) {
  console.log(`${failures.length} failure(s)`);
  process.exit(1);
}
console.log(`ok: shots in ${OUT}`);
