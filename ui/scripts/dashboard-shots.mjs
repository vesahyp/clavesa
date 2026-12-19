// Screenshots of one dashboard, on a desktop window and an emulated
// iPhone 16, with checks: every widget draws a chart (no empty or failed
// widget) and no console error or uncaught exception.
//
// Run via `make dashboard-shots BASE_URL=http://127.0.0.1:<port> SLUG=<slug>`
// against a `clavesa ui` that is already running on the workspace (the
// script starts nothing). Shots go to .shots/dashboard/<slug>/desktop.png
// and phone.png (gitignored; the directory is emptied first), taken full
// length.
//
// Env:
//   BASE_URL  the running clavesa ui (required)
//   SLUG      the dashboard slug (required)
//   OUT_DIR   where the shots go (default .shots/dashboard/<slug>/)
//   WAIT_MS   how long to wait for the charts (default 180000: the first
//             query starts Spark)
//
// Exit status 1 when a check fails or the charts never appear.

import { chromium, devices } from "playwright";
import { mkdirSync, rmSync } from "node:fs";

const REPO = new URL("../../", import.meta.url).pathname;
const BASE_URL = process.env.BASE_URL;
const SLUG = process.env.SLUG;
if (!BASE_URL || !SLUG) {
  console.error("usage: BASE_URL=http://127.0.0.1:<port> SLUG=<dashboard> node ui/scripts/dashboard-shots.mjs");
  process.exit(2);
}
const OUT = process.env.OUT_DIR || `${REPO}.shots/dashboard/${SLUG}/`;
const WAIT_MS = Number(process.env.WAIT_MS || "180000");

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const targets = [
  { name: "desktop", context: { viewport: { width: 1440, height: 900 }, deviceScaleFactor: 2 } },
  { name: "phone", context: { ...iphone } },
];

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

const browser = await chromium.launch();
let failed = false;
for (const t of targets) {
  const ctx = await browser.newContext(t.context);
  const page = await ctx.newPage();
  const errors = [];
  page.on("console", (m) => { if (m.type() === "error") errors.push(m.text()); });
  page.on("pageerror", (e) => errors.push(String(e)));

  await page.goto(`${BASE_URL}/dashboards/${encodeURIComponent(SLUG)}`);
  // Every widget settles into a chart, an empty card or an error.
  try {
    await page.waitForFunction(() => {
      const ws = [...document.querySelectorAll('[data-testid="dashboard-widget"]')];
      return ws.length > 0 && ws.every((w) =>
        w.querySelector('[data-testid="widget-empty"], [role="alert"]') ||
        w.querySelector('[data-testid="widget-body"] svg, [data-testid="widget-body"] canvas, [data-testid="widget-chart"]'));
    }, null, { timeout: WAIT_MS });
  } catch {
    console.error(`${t.name}: the widgets did not finish within ${WAIT_MS} ms`);
    failed = true;
  }
  // Charts animate in; let them settle before the shot.
  await page.waitForTimeout(1500);

  const report = await page.evaluate(() => {
    const ws = [...document.querySelectorAll('[data-testid="dashboard-widget"]')];
    // A chart is any drawing in the widget body: the recharts types carry
    // widget-chart, the world map is an svg of its own.
    return ws.map((w) => ({
      title: `${w.dataset.widgetType}: ${w.dataset.widgetTitle || ""}`,
      chart: !!w.querySelector('[data-testid="widget-chart"], [data-testid="widget-body"] svg, [data-testid="widget-body"] canvas'),
      empty: !!w.querySelector('[data-testid="widget-empty"]'),
    }));
  });
  for (const w of report) {
    const state = w.chart ? "chart" : w.empty ? "EMPTY" : "FAILED";
    console.log(`${t.name}: ${state.padEnd(6)} ${w.title}`);
    if (!w.chart) failed = true;
  }
  if (errors.length) {
    failed = true;
    for (const e of errors) console.error(`${t.name}: console error: ${e}`);
  }

  // Full length: grow the viewport to the scroll content first.
  // The app scrolls inside its own container, so measure the widgets: the
  // lowest widget's bottom edge plus its scroll offset, and a margin.
  const height = await page.evaluate(() => {
    const ws = [...document.querySelectorAll('[data-testid="dashboard-widget"]')];
    let bottom = document.documentElement.scrollHeight;
    for (const w of ws) {
      let off = 0;
      for (let e = w.parentElement; e; e = e.parentElement) off += e.scrollTop || 0;
      bottom = Math.max(bottom, Math.ceil(w.getBoundingClientRect().bottom + off + 48));
    }
    return bottom;
  });
  const vp = page.viewportSize();
  await page.setViewportSize({ width: vp.width, height: Math.min(Math.max(height, vp.height), 8000) });
  await page.waitForTimeout(500);
  await page.screenshot({ path: `${OUT}${t.name}.png`, fullPage: true });
  console.log(`${t.name}: ${OUT}${t.name}.png (${report.length} widgets, ${errors.length} console errors)`);
  await ctx.close();
}
await browser.close();
process.exit(failed ? 1 : 0);
