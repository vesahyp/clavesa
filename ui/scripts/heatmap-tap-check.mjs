// Every heatmap of a dashboard on an emulated iPhone 16, by touch: a tap on
// a cell names that cell's column, row and value in the caption and marks
// it, and only it; a second tap keeps it; a tap on the gap beside a cell
// still picks one. Each cell is at least 24 by 28 px, and the page never
// scrolls sideways.
//
// Run via `make ui-heatmap-check BASE_URL=<a running clavesa ui or make
// hosted-local> SLUG=<dashboard>` (WS=<workspace> behind hosted-local). It
// starts nothing. Shots go to OUT_DIR (default .shots/heatmap/<slug>/).
//
// Exit status 1 when a check fails or the board has no heatmap.

import { chromium, devices } from "playwright";
import { mkdirSync } from "node:fs";

const REPO = new URL("../../", import.meta.url).pathname;
const { BASE_URL, SLUG, WS } = process.env;
if (!BASE_URL || !SLUG) {
  console.error("usage: BASE_URL=http://127.0.0.1:<port> SLUG=<dashboard> [WS=<workspace>] node ui/scripts/heatmap-tap-check.mjs");
  process.exit(2);
}
const OUT = process.env.OUT_DIR || `${REPO}.shots/heatmap/${SLUG}/`;
mkdirSync(OUT, { recursive: true });

let failures = 0;
const check = (ok, what) => {
  if (!ok) failures++;
  console.log(`${ok ? "ok  " : "FAIL"} ${what}`);
};

const browser = await chromium.launch();
const page = await (await browser.newContext({ ...devices["iPhone 16"], reducedMotion: "reduce" })).newPage();
page.on("pageerror", (e) => check(false, `uncaught: ${e}`));
await page.goto(`${BASE_URL}${WS ? `/w/${encodeURIComponent(WS)}` : ""}/dashboards/${encodeURIComponent(SLUG)}`);
await page.getByTestId("heatmap").first().waitFor({ timeout: Number(process.env.WAIT_MS || 60000) });
await page.waitForTimeout(1000);

const maps = await page.getByTestId("heatmap").all();
for (const [i, map] of maps.entries()) {
  const cells = map.getByTestId("heatmap-cell");
  const caption = map.getByTestId("heatmap-caption");
  const n = await cells.count();
  const cols = await cells.evaluateAll((els) => new Set(els.map((e) => Math.round(e.getBoundingClientRect().left))).size);
  const box = await cells.first().boundingBox();
  check(box.width >= 24 && box.height >= 28, `heatmap ${i + 1}: ${n} cells, ${cols} columns, each ${box.width.toFixed(1)} by ${box.height.toFixed(1)} px`);

  // The corners and three places between them.
  const picks = [...new Set([0, cols - 1, Math.floor(n / 3), Math.floor(n / 2), Math.floor((2 * n) / 3), n - cols, n - 1])];
  const tap = async (cell, dx) => {
    await cell.evaluate((el) => el.scrollIntoView({ block: "center", inline: "center" }));
    const b = await cell.boundingBox();
    await page.touchscreen.tap(b.x + dx(b.width), b.y + b.height / 2);
    await page.waitForTimeout(80);
  };
  // "row column: value" of the button against "row · column: value name".
  const named = async (cell) => {
    const [head, value] = (await cell.getAttribute("aria-label")).split(/: (?=[^:]*$)/);
    const said = await caption.innerText();
    const digits = (s) => s.replace(/[^\d]/g, "");
    const plain = (s) => s.replaceAll(" · ", " ");
    const shown = said.slice(said.lastIndexOf(": ") + 2);
    return {
      ok: plain(said).startsWith(`${plain(head)}: `) && (/^\d+$/.test(value) ? digits(shown).startsWith(value) : value !== "none" || shown === value),
      said,
    };
  };
  const markedCells = () => cells.evaluateAll((els) => els.flatMap((e, j) => (e.getAttribute("aria-pressed") === "true" ? [j] : [])));
  for (const k of picks) {
    const cell = cells.nth(k);
    await tap(cell, (w) => w / 2);
    const { ok, said } = await named(cell);
    const marked = await markedCells();
    check(ok && marked.length === 1 && marked[0] === k, `heatmap ${i + 1}: a tap on cell ${k} says "${said}", marked ${JSON.stringify(marked)}`);
  }
  // The start of the middle row, so it has a cell on its right.
  const m = Math.floor(n / cols / 2) * cols;
  await tap(cells.nth(m), (w) => w / 2);
  await tap(cells.nth(m), (w) => w / 2);
  check((await named(cells.nth(m))).ok, `heatmap ${i + 1}: a second tap keeps the cell`);
  await cells.nth(m + 2 * cols < n ? m + 2 * cols : 0).tap();
  await tap(cells.nth(m), (w) => w);
  const [edge] = await markedCells();
  check((edge === m || edge === m + 1) && (await named(cells.nth(edge))).ok, `heatmap ${i + 1}: a tap between two cells picks one of them`);
  await map.screenshot({ path: `${OUT}heatmap-${i + 1}.png` });
}
check(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), "the page does not scroll sideways");
await browser.close();
console.log(failures ? `${failures} failure(s)` : `OK, shots in ${OUT}`);
process.exit(failures ? 1 : 0);
