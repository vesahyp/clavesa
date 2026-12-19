// The tracker sends "scroll" and "click" only for a person's input. Run via
// `make tracker-scroll-check`.
//
// clavesa_bots counts "scroll" as an interaction, so a scroll event the
// browser fires by itself made a headless session look like a person: a
// link to https://podbay.tienoo.com/#setup jumps to the anchor on load and
// fires scroll. web-tracker/tracker.js and a tall page are served from a
// local Node server; Playwright chromium opens it in a new context per case
// and every /t.gif request is captured.
//
// 1. Opened on #bottom (the jump on load): no "scroll" beacon, and
//    session_end still reports the depth that was on screen (100).
// 2. A script scrolls the page (as a restored position does): no "scroll".
// 3. A script dispatches a wheel event, then scrolls: no "scroll".
// 4. A mouse wheel: "scroll" beacons at 25, 50, 75 and 100.
// 5. The End key: "scroll" beacons at 25, 50, 75 and 100.
// 6. A touch swipe on a phone (iPhone 16 viewport, hasTouch, a CDP touch
//    scroll gesture): "scroll" beacons at 25, 50, 75 and 100. Chromium
//    also fires a trusted pointerdown for the touch, so this case passes on
//    pointerdown alone.
// 6b. The same swipe where only touch events reach the tracker: an init
//    script stops pointerdown and mousedown before the tracker sees them,
//    as on a browser with no pointer events (Safari before iOS 13). It
//    passes only when touchstart opens scroll.
// 7. A script's el.click() on a [data-track] element: no "click" beacon;
//    a real mouse click on it: one.
// 8. Playwright sets navigator.webdriver, so without the test opt-in
//    (window.__TRACKER_TEST__) the tracker sends nothing at all. Cases 1
//    to 7 opt in. With the opt-in, every beacon carries wd=1; with
//    navigator.webdriver false (a person's browser) beacons go out and
//    none carries wd.
//
// Env: TRACKER (default web-tracker/tracker.js) runs the cases on another
// copy, for example the released one, to see the cases fail there.

import { chromium } from "playwright";
import { createServer } from "node:http";
import { readFileSync } from "node:fs";

const REPO = new URL("../../", import.meta.url).pathname;
const TRACKER = process.env.TRACKER || `${REPO}web-tracker/tracker.js`;

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const beacons = []; // URLSearchParams
const PAGE = `<!doctype html><html><head><meta charset="utf-8"><title>long</title></head>
<body style="margin:0"><h1>top</h1><button id="cta" data-track="cta">go</button><div style="height:5000px"></div>
<h2 id="bottom">bottom</h2><script src="/tracker.js"></script></body></html>`;
const server = createServer((req, res) => {
  const u = new URL(req.url, "http://x");
  if (u.pathname === "/tracker.js") {
    res.writeHead(200, { "content-type": "text/javascript" });
    res.end(readFileSync(TRACKER));
  } else if (u.pathname === "/t.gif") {
    beacons.push(new URLSearchParams(u.search));
    res.writeHead(200, { "content-type": "image/gif", "cache-control": "no-store" });
    res.end(Buffer.from("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7", "base64"));
  } else if (u.pathname === "/long.html") {
    res.writeHead(200, { "content-type": "text/html" });
    res.end(PAGE);
  } else {
    res.writeHead(404);
    res.end();
  }
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const BASE = `http://127.0.0.1:${server.address().port}`;

const browser = await chromium.launch();

// Runs one case in a fresh context and returns the beacons of its session.
// optIn sets window.__TRACKER_TEST__, without which an automated browser
// sends no beacon.
async function visit(path, act, opts = { viewport: { width: 1280, height: 800 } }, init = null, optIn = true) {
  const ctx = await browser.newContext(opts);
  if (optIn) await ctx.addInitScript(() => { window.__TRACKER_TEST__ = true; });
  const page = await ctx.newPage();
  if (init) await page.addInitScript(init);
  const from = beacons.length;
  await page.goto(`${BASE}${path}`);
  await page.waitForLoadState("load");
  await sleep(300);
  await act(page, ctx);
  await sleep(500);
  // pagehide sends session_end.
  await page.goto("about:blank");
  await sleep(300);
  await ctx.close();
  return beacons.slice(from);
}
const scrolls = (bs) => bs.filter((b) => b.get("e") === "scroll").map((b) => b.get("depth"));
const expectNone = (name, bs) => {
  const s = scrolls(bs);
  if (s.length) fail(`${name}: scroll beacons ${s.join(",")}, want none`);
  else console.log(`ok   ${name}: no scroll beacon`);
};
const expectAll = (name, bs) => {
  const s = scrolls(bs).join(",");
  if (s !== "25,50,75,100") fail(`${name}: scroll beacons "${s}", want 25,50,75,100`);
  else console.log(`ok   ${name}: scroll beacons ${s}`);
};

try {
  const jump = await visit("/long.html#bottom", async () => {});
  expectNone("anchor jump on load", jump);
  const end = jump.find((b) => b.get("e") === "session_end");
  if (!end) fail("anchor jump on load: no session_end beacon");
  else if (end.get("scroll") !== "100") fail(`anchor jump on load: session_end scroll=${end.get("scroll")}, want 100`);
  else console.log("ok   anchor jump on load: session_end scroll=100");

  expectNone("script scroll", await visit("/long.html", async (p) => {
    await p.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  }));

  expectNone("dispatched wheel, then script scroll", await visit("/long.html", async (p) => {
    await p.evaluate(() => {
      window.dispatchEvent(new WheelEvent("wheel", { deltaY: 100 }));
      window.scrollTo(0, document.documentElement.scrollHeight);
    });
  }));

  expectAll("mouse wheel", await visit("/long.html", async (p) => {
    await p.mouse.move(640, 400);
    for (let i = 0; i < 12; i++) {
      await p.mouse.wheel(0, 600);
      await sleep(100);
    }
  }));

  expectAll("End key", await visit("/long.html", async (p) => {
    await p.keyboard.press("End");
  }));

  // Chromium with the iPhone 16 screen and touch; the CDP gesture sends
  // trusted touchstart/touchmove events, as a finger does.
  const phone = { viewport: { width: 393, height: 659 }, hasTouch: true, isMobile: true, deviceScaleFactor: 3 };
  expectAll("touch swipe", await visit("/long.html", async (p, ctx) => {
    const cdp = await ctx.newCDPSession(p);
    for (let i = 0; i < 4; i++) {
      await cdp.send("Input.synthesizeScrollGesture", {
        x: 200, y: 500, yDistance: -1600, gestureSourceType: "touch", speed: 3000,
      });
      await sleep(150);
    }
  }, phone));

  // Registered before tracker.js, on window in the capture phase, so the
  // tracker's own listeners for these two never run.
  const touchOnly = () => {
    for (const t of ["pointerdown", "mousedown"]) {
      window.addEventListener(t, (e) => e.stopImmediatePropagation(), true);
    }
  };
  expectAll("touch swipe, touch events only", await visit("/long.html", async (p, ctx) => {
    const cdp = await ctx.newCDPSession(p);
    for (let i = 0; i < 4; i++) {
      await cdp.send("Input.synthesizeScrollGesture", {
        x: 200, y: 500, yDistance: -1600, gestureSourceType: "touch", speed: 3000,
      });
      await sleep(150);
    }
  }, phone, touchOnly));

  const clicks = (bs) => bs.filter((b) => b.get("e") === "click").length;
  const scripted = await visit("/long.html", async (p) => {
    await p.evaluate(() => document.getElementById("cta").click());
  });
  if (clicks(scripted)) fail(`script click: ${clicks(scripted)} click beacon(s), want none`);
  else console.log("ok   script click: no click beacon");
  const real = await visit("/long.html", async (p) => {
    await p.click("#cta");
  });
  if (clicks(real) !== 1) fail(`mouse click: ${clicks(real)} click beacon(s), want 1`);
  else console.log("ok   mouse click: one click beacon");

  // 8. navigator.webdriver: silent without the opt-in, wd=1 on every
  // beacon with it, no wd for a person's browser.
  const silent = await visit("/long.html", async (p) => { await p.click("#cta"); }, undefined, null, false);
  if (silent.length) fail(`webdriver, no opt-in: ${silent.length} beacon(s) (${silent.map((b) => b.get("e")).join(",")}), want none`);
  else console.log("ok   webdriver, no opt-in: no beacon");
  const driven = await visit("/long.html", async (p) => { await p.click("#cta"); });
  const unmarked = driven.filter((b) => b.get("wd") !== "1").map((b) => b.get("e"));
  if (!driven.some((b) => b.get("e") === "session_start")) fail("webdriver, opt-in: no session_start beacon");
  else if (unmarked.length) fail(`webdriver, opt-in: beacons without wd=1: ${unmarked.join(",")}`);
  else console.log(`ok   webdriver, opt-in: all ${driven.length} beacons carry wd=1`);
  const person = await visit("/long.html", async () => {}, undefined, () => {
    Object.defineProperty(Navigator.prototype, "webdriver", { get: () => false, configurable: true });
  }, false);
  if (!person.some((b) => b.get("e") === "session_start")) fail("no webdriver: no session_start beacon");
  else if (person.some((b) => b.has("wd"))) fail("no webdriver: a beacon carries wd, want none");
  else console.log("ok   no webdriver: beacons go out, none carries wd");
} finally {
  await browser.close();
  server.close();
}

if (failures.length) {
  console.log(`\n${failures.length} failure(s)`);
  process.exit(1);
}
console.log("\ntracker-scroll-check: all cases pass");
