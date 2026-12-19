#!/usr/bin/env node
// gsc-web-check.mjs: compares the Search Console web page with the imported
// table (make gsc-web-check). It opens the Performance report of one property
// for a date range in the signed-in window of make gsc-google-setup
// (.google-setup/profile), one day at a time (a longer range shows rounded
// totals such as 7.46K), reads the total clicks and impressions, takes a
// screenshot, and prints them beside the site grain of the table.
//
// Env:
//   GSC_SITE       property (default sc-domain:tienoo.com)
//   GSC_DAYS       days to compare, YYYY-MM-DD, comma-separated
//                  (default 2026-12-01,2026-12-05,2026-12-10,2026-12-15)
//   GSC_WORKSPACE  workspace dir (default ~/clavesa-workspaces/gsc-tienoo)
//   GSC_TABLE      table (default clavesa_gsc_tienoo__search.search_console)
//   CLAVESA_BIN    clavesa binary (default bin/dev/clavesa of this tree)
// Exit 1 when the clicks or the impressions differ.
import { chromium } from 'playwright';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const stateDir = path.join(root, '.google-setup');
const site = process.env.GSC_SITE || 'sc-domain:tienoo.com';
const days = (process.env.GSC_DAYS || '2026-12-01,2026-12-05,2026-12-10,2026-12-15').split(',').map((d) => d.trim());
const ws = process.env.GSC_WORKSPACE || path.join(os.homedir(), 'clavesa-workspaces/gsc-tienoo');
const table = process.env.GSC_TABLE || 'clavesa_gsc_tienoo__search.search_console';
const bin = process.env.CLAVESA_BIN || path.join(root, 'bin/dev/clavesa');
const ymd = (d) => d.replaceAll('-', '');
for (const d of days) if (!/^\d{4}-\d{2}-\d{2}$/.test(d)) throw new Error(`bad date ${d}`);

const num = (s) => Number(String(s).replace(/[,\s ]/g, ''));

// The table: site grain, per day.
const out = execFileSync(bin, ['query',
  `SELECT date_format(date, 'yyyy-MM-dd') AS d, sum(clicks) AS c, sum(impressions) AS i FROM ${table} WHERE grain = 'site' AND date IN (${days.map((d) => `DATE '${d}'`).join(', ')}) GROUP BY date ORDER BY date`,
], { cwd: ws, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
const tableRows = {};
for (const line of out.split('\n')) {
  const f = line.trim().split(/\s+/);
  if (/^\d{4}-\d{2}-\d{2}$/.test(f[0])) tableRows[f[0]] = { clicks: num(f[1]), impressions: num(f[2]) };
}

// The web page.
const ctx = await chromium.launchPersistentContext(path.join(stateDir, 'profile'), {
  channel: 'chrome',
  headless: false,
  viewport: { width: 1280, height: 900 },
  ignoreDefaultArgs: ['--enable-automation'],
  args: ['--disable-blink-features=AutomationControlled', '--lang=en-US'],
});
const web = {};
try {
  const page = ctx.pages()[0] ?? (await ctx.newPage());
  for (const day of days) {
    const url = 'https://search.google.com/search-console/performance/search-analytics'
      + `?resource_id=${encodeURIComponent(site)}&start_date=${ymd(day)}&end_date=${ymd(day)}&hl=en`;
    await page.goto(url, { waitUntil: 'domcontentloaded' });
    await page.getByText(/Total clicks/).first().waitFor({ timeout: 60_000 });
    await page.waitForTimeout(3000);
    const text = await page.locator('body').innerText();
    const pick = (label) => {
      const m = text.match(new RegExp(`${label}\\s*\\n\\s*([\\d,.\\s\\u00a0]+[KM]?)`));
      if (!m) throw new Error(`no "${label}" on the page for ${day}`);
      if (/[KM]$/.test(m[1].trim())) throw new Error(`"${label}" is rounded (${m[1].trim()}) for ${day}`);
      return num(m[1]);
    };
    web[day] = { clicks: pick('Total clicks'), impressions: pick('Total impressions') };
    const shot = path.join(stateDir, 'shots', `web-check-${day}.png`);
    fs.mkdirSync(path.dirname(shot), { recursive: true });
    await page.screenshot({ path: shot });
  }
} finally {
  await ctx.close().catch(() => {});
}

console.log(`gsc-web-check: ${site}, screenshots in .google-setup/shots/web-check-<day>.png`);
let differ = 0;
for (const day of days) {
  const w = web[day];
  const t = tableRows[day] ?? { clicks: 0, impressions: 0 };
  const same = w.clicks === t.clicks && w.impressions === t.impressions;
  if (!same) differ++;
  console.log(`  ${day}  web page clicks ${w.clicks}, impressions ${w.impressions}  |  table clicks ${t.clicks}, impressions ${t.impressions}  ${same ? 'same' : 'DIFFERENT'}`);
}
console.log(differ ? `gsc-web-check: ${differ} of ${days.length} days DIFFERENT` : `gsc-web-check: all ${days.length} days SAME`);
process.exit(differ ? 1 : 0);
