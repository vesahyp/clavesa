// app-install-check.mjs: the UI as a home-screen app on an iPhone.
// Run via `make ui-app-check`.
//
// Checks, against a running UI:
//   1. index.html has the home-screen tags: the manifest link, the SVG and
//      PNG favicons, the apple-touch-icon, apple-mobile-web-app-capable,
//      mobile-web-app-capable, apple-mobile-web-app-title, the status-bar
//      style, theme-color, and a viewport with viewport-fit=cover that does
//      not lock zoom (no user-scalable=no, no maximum-scale=1).
//   2. The manifest and every icon it or the page names answer 200 with an
//      image or JSON type, fetched with no session (the browser fetches
//      them before sign-in), and every PNG has the size it claims.
//   3. On an emulated iPhone 16 with the safe areas of a home-screen app
//      (59 px top for the Dynamic Island, 34 px bottom for the home
//      indicator; Chromium's Emulation.setSafeAreaInsetsOverride), the top
//      bar's content starts below the top inset and the bottom bar's
//      content ends above the bottom inset, on the workspaces page and on
//      a workspace's home. No uncaught exception.
// Shots (gitignored; the directory is emptied first), the inset zones
// drawn as dashed lines:
//   .shots/app/<page>.png         the whole screen
//   .shots/app/<page>-top.png     the top 160 px
//   .shots/app/<page>-bottom.png  the bottom 160 px
//
// Where it runs:
//   default   starts bin/clavesa ui --workspaces $WS_DIR --read-only (the
//             local multi-workspace UI, the same build as the hosted one);
//             BASE_URL instead uses a server that is already running.
//   LIVE=1    the deployed hosted UI (BASE_URL, default
//             https://ui.clavesa.dev), signed in as the check user
//             (lib/hosted-session.mjs, PROFILE default personal).
// WS is the workspace for the second page (default smoke2).
//
// Exit status 1 when a check fails.

import { chromium, devices } from "playwright";
import { mkdirSync, rmSync } from "node:fs";
import { homedir } from "node:os";
import { hostedSignIn, plantSession } from "./lib/hosted-session.mjs";
import { uiServer } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const LIVE = process.env.LIVE === "1";
const WS = process.env.WS || "smoke2";
const OUT = `${REPO}.shots/app/`;
const INSETS = { top: 59, bottom: 34, left: 0, right: 0 };
const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (msg) => {
  failures.push(msg);
  console.log(`  FAIL ${msg}`);
};
const ok = (msg) => console.log(`  ok   ${msg}`);
const check = (cond, msg) => (cond ? ok(msg) : fail(msg));

let base;
let stop = () => {};
if (LIVE) {
  base = (process.env.BASE_URL || "https://ui.clavesa.dev").replace(/\/$/, "");
} else {
  const srv = await uiServer(process.env.CLAVESA_BIN || `${REPO}bin/clavesa`, process.env.WS_DIR || `${homedir()}/clavesa-workspaces`);
  base = srv.base;
  stop = srv.stop;
}
console.log(`checking ${base}`);

// ---- 1. the tags in index.html ----

const indexRes = await fetch(`${base}/`);
const html = await indexRes.text();
check(indexRes.status === 200, `GET / ${indexRes.status}`);
const head = html.slice(0, html.indexOf("</head>"));

function attrs(tag) {
  const out = {};
  for (const m of tag.matchAll(/([a-z-]+)="([^"]*)"/g)) out[m[1]] = m[2];
  return out;
}
const metas = [...head.matchAll(/<meta\s[^>]*>/g)].map((m) => attrs(m[0]));
const links = [...head.matchAll(/<link\s[^>]*>/g)].map((m) => attrs(m[0]));
const meta = (name) => metas.find((m) => m.name === name)?.content;
const link = (rel, type) => links.find((l) => l.rel === rel && (!type || l.type === type))?.href;

const viewport = meta("viewport") || "";
check(viewport.includes("viewport-fit=cover"), `viewport has viewport-fit=cover (${viewport})`);
check(!/user-scalable\s*=\s*(no|0)/.test(viewport) && !/maximum-scale\s*=\s*1(\.0)?\b/.test(viewport), "viewport does not lock zoom");
check(meta("apple-mobile-web-app-capable") === "yes", "apple-mobile-web-app-capable=yes");
check(meta("mobile-web-app-capable") === "yes", "mobile-web-app-capable=yes");
check(meta("apple-mobile-web-app-title") === "clavesa", `apple-mobile-web-app-title=${meta("apple-mobile-web-app-title")}`);
check(meta("apple-mobile-web-app-status-bar-style") === "black-translucent", `status-bar-style=${meta("apple-mobile-web-app-status-bar-style")}`);
check(/^#[0-9a-f]{6}$/i.test(meta("theme-color") || ""), `theme-color=${meta("theme-color")}`);
for (const [rel, type] of [["manifest"], ["icon", "image/svg+xml"], ["icon", "image/png"], ["apple-touch-icon"]]) {
  check(!!link(rel, type), `<link rel="${rel}"${type ? ` type="${type}"` : ""}> → ${link(rel, type)}`);
}

// ---- 2. the manifest and the icons, with no session ----

function pngSize(buf) {
  const b = Buffer.from(buf);
  if (b.length < 24 || b.toString("ascii", 1, 4) !== "PNG") return null;
  return `${b.readUInt32BE(16)}x${b.readUInt32BE(20)}`;
}

async function asset(path, kind, size) {
  const res = await fetch(new URL(path, `${base}/`), { redirect: "manual" });
  const type = res.headers.get("content-type") || "";
  const body = await res.arrayBuffer();
  const typeOk = kind === "json" ? /json/.test(type) : type.startsWith("image/");
  const got = type.includes("png") ? pngSize(body) : null;
  check(res.status === 200 && typeOk && (!size || got === size), `GET ${path} ${res.status} ${type}${got ? ` ${got}` : ""}`);
  return { res, body };
}

let manifest = {};
if (link("manifest")) {
  const { body } = await asset(link("manifest"), "json");
  try {
    manifest = JSON.parse(Buffer.from(body).toString("utf8"));
  } catch {
    fail("the manifest is not JSON");
  }
}
check(manifest.short_name === "clavesa", `manifest short_name=${manifest.short_name}`);
check(manifest.display === "standalone", `manifest display=${manifest.display}`);
check(!!manifest.start_url && !!manifest.theme_color && !!manifest.background_color, "manifest start_url, theme_color, background_color");
const icons = manifest.icons || [];
check(icons.some((i) => i.sizes === "192x192"), "manifest icon 192x192");
check(icons.some((i) => i.sizes === "512x512" && (i.purpose || "any").includes("any")), "manifest icon 512x512");
check(icons.some((i) => (i.purpose || "").includes("maskable")), "manifest maskable icon");
for (const i of icons) await asset(i.src, "image", i.type === "image/png" ? i.sizes : null);
await asset(link("apple-touch-icon") || "/apple-touch-icon.png", "image", "180x180");
await asset(link("icon", "image/svg+xml") || "/favicon.svg", "image");
await asset(link("icon", "image/png") || "/favicon.png", "image", "32x32");

// ---- 3. the bars clear the safe areas, and the shots ----

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

const browser = await chromium.launch();
const ctx = await browser.newContext({ ...iphone });
if (LIVE) await plantSession(ctx, hostedSignIn({ repo: REPO, profile: process.env.PROFILE || "personal" }));

// [name, path, has a bottom bar]. The workspaces page has its bottom bar
// (Workspaces, Site usage) only in the hosted UI.
const PAGES = [
  ["workspaces", "/", LIVE],
  ["workspace-home", `/w/${WS}/`, true],
];

for (const [name, path, hasNav] of PAGES) {
  console.log(`${name} ${path}`);
  const page = await ctx.newPage();
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  const cdp = await ctx.newCDPSession(page);
  await cdp.send("Emulation.setSafeAreaInsetsOverride", { insets: INSETS });
  await page.goto(`${base}${path}`, { waitUntil: "domcontentloaded" });
  const header = page.locator("header").first();
  const nav = page.locator('[data-testid="phone-nav"]').first();
  await header.waitFor({ timeout: 30000 }).catch(() => fail(`${name}: no top bar on the page`));
  if (hasNav) await nav.waitFor({ timeout: 30000 }).catch(() => fail(`${name}: no bottom bar on the page`));
  await page.waitForLoadState("networkidle", { timeout: 20000 }).catch(() => {});
  await page.waitForTimeout(800);

  const m = await page.evaluate(() => {
    const rect = (el) => el.getBoundingClientRect();
    const kids = (el) => [...el.querySelectorAll("a, button, span, svg")].filter((k) => rect(k).height > 0);
    const header = document.querySelector("header");
    const nav = document.querySelector('[data-testid="phone-nav"]');
    return {
      vh: window.innerHeight,
      vw: window.innerWidth,
      headerTop: header ? Math.min(...kids(header).map((k) => rect(k).top)) : null,
      navBottom: nav ? Math.max(...kids(nav).map((k) => rect(k).bottom)) : null,
      navEdge: nav ? rect(nav).bottom : null,
      scrollW: document.documentElement.scrollWidth,
    };
  });
  check(m.headerTop !== null && m.headerTop >= INSETS.top, `${name}: top bar content starts at ${m.headerTop?.toFixed(0)} px, below the ${INSETS.top} px inset`);
  if (hasNav) {
    check(m.navBottom !== null && m.navBottom <= m.vh - INSETS.bottom, `${name}: bottom bar content ends at ${m.navBottom?.toFixed(0)} px, above ${m.vh - INSETS.bottom} px`);
    check(m.navEdge !== null && Math.abs(m.navEdge - m.vh) < 1, `${name}: bottom bar reaches the screen edge`);
  }
  check(m.scrollW <= m.vw, `${name}: no sideways scroll (${m.scrollW} <= ${m.vw})`);
  check(errors.length === 0, `${name}: no uncaught exception${errors.length ? `: ${errors[0]}` : ""}`);

  // The inset zones, dashed, so a reader of the shot sees what they clear.
  await page.evaluate((ins) => {
    for (const [edge, h] of [["top", ins.top], ["bottom", ins.bottom]]) {
      const d = document.createElement("div");
      d.style.cssText = `position:fixed;left:0;right:0;${edge}:0;height:${h}px;z-index:2147483647;pointer-events:none;` +
        `border-${edge === "top" ? "bottom" : "top"}:1px dashed #f59e0b;background:rgba(245,158,11,0.08)`;
      document.body.appendChild(d);
    }
  }, INSETS);
  await page.screenshot({ path: `${OUT}${name}.png` });
  await page.screenshot({ path: `${OUT}${name}-top.png`, clip: { x: 0, y: 0, width: m.vw, height: 160 } });
  await page.screenshot({ path: `${OUT}${name}-bottom.png`, clip: { x: 0, y: m.vh - 160, width: m.vw, height: 160 } });
  await page.close();
}

await browser.close();
stop();
console.log(`shots: ${OUT}`);
if (failures.length) {
  console.log(`${failures.length} check(s) failed`);
  process.exit(1);
}
console.log("all checks passed");
