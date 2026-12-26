// A dashboard's select filter by touch on small screens: an iPhone 16
// upright and on its side, and a 320 by 568 px phone. The open list stays
// inside the screen, and the first, middle and last option can each be
// brought into view with a finger and picked.
//
// Run via `make ui-picker-check BASE_URL=<a running clavesa ui or make
// hosted-local> SLUG=<dashboard> LABEL=<the filter's label>`
// (WS=<workspace> behind hosted-local). It starts nothing.
//
// Exit status 1 when a check fails.

import { chromium, devices } from "playwright";

const { BASE_URL, SLUG, LABEL, WS } = process.env;
if (!BASE_URL || !SLUG || !LABEL) {
  console.error("usage: BASE_URL=http://127.0.0.1:<port> SLUG=<dashboard> LABEL=<filter label> [WS=<workspace>] node ui/scripts/picker-touch-check.mjs");
  process.exit(2);
}

let failures = 0;
const check = (ok, what) => {
  if (!ok) failures++;
  console.log(`${ok ? "ok  " : "FAIL"} ${what}`);
};

const SCREENS = {
  "iPhone 16": devices["iPhone 16"],
  "iPhone 16 on its side": devices["iPhone 16 landscape"],
  "320 by 568": { ...devices["iPhone SE"], viewport: { width: 320, height: 568 } },
};

const browser = await chromium.launch();
await Promise.all(Object.entries(SCREENS).map(async ([name, device]) => {
  const ctx = await browser.newContext({ ...device, reducedMotion: "reduce" });
  ctx.setDefaultTimeout(15000);
  const page = await ctx.newPage();
  const cdp = await ctx.newCDPSession(page);
  await page.goto(`${BASE_URL}${WS ? `/w/${encodeURIComponent(WS)}` : ""}/dashboards/${encodeURIComponent(SLUG)}`);
  const box = page.getByText(LABEL, { exact: true }).locator("..").getByRole("combobox");
  await box.waitFor();
  await page.waitForTimeout(1000);
  const height = page.viewportSize().height;
  const options = page.getByRole("option");
  const open = async () => {
    await box.evaluate((el) => el.scrollIntoView({ block: "center" }));
    const b = await box.boundingBox();
    await page.touchscreen.tap(b.x + b.width / 2, b.y + b.height / 2);
    await options.first().waitFor();
    await page.waitForTimeout(300);
  };
  await open();
  const n = await options.count();
  for (const k of [...new Set([n - 1, 0, Math.floor(n / 2)])]) {
    if (!(await options.count())) await open();
    const l = await page.getByRole("listbox").boundingBox();
    if (k === n - 1) {
      check(l.y >= 0 && l.y + l.height <= height, `${name}: the list of ${n} stands at ${Math.round(l.y)} to ${Math.round(l.y + l.height)} of ${height} px`);
    }
    const option = options.nth(k);
    const want = (await option.innerText()).trim();
    // A scroll arrow covers 24 px at an end of the list that has more, so
    // scroll until the option is clear of it or the list is at its end,
    // where the arrow goes away.
    const end = Math.min(l.y + l.height, height);
    const top = l.y + 40, bottom = end - 40;
    let at = await option.boundingBox();
    const mid = () => at.y + at.height / 2;
    const out = () => mid() < l.y || mid() > end;
    for (let i = 0; i < 60 && (mid() < top || mid() > bottom); i++) {
      const before = at.y;
      await cdp.send("Input.synthesizeScrollGesture", {
        x: l.x + l.width / 2, y: (top + bottom) / 2, gestureSourceType: "touch", speed: 2000,
        yDistance: (mid() > bottom ? -1 : 1) * Math.min(150, Math.max(20, (bottom - top) / 2)),
      });
      await page.waitForTimeout(150);
      at = await option.boundingBox();
      if (at.y === before) break;
    }
    if (out()) {
      check(false, `${name}: option ${k + 1} of ${n}, "${want}", cannot be brought into view`);
      await page.keyboard.press("Escape");
      await page.waitForTimeout(300);
      continue;
    }
    await page.touchscreen.tap(at.x + at.width / 2, mid());
    await page.waitForTimeout(400);
    const got = (await options.count()) ? "(the list is still open)" : (await box.innerText()).trim();
    check(got === want, `${name}: option ${k + 1} of ${n}, "${want}": the filter shows "${got}"`);
    if (await options.count()) await page.keyboard.press("Escape");
  }
  await ctx.close();
}));
await browser.close();
console.log(failures ? `${failures} failed` : "OK");
process.exit(failures ? 1 : 0);
