// make-icons.mjs: the PNG icons in ui/public, drawn from the clavesa mark
// (ui/public/favicon.svg, the same glyph as site/favicon.svg). Run via
// `make ui-icons` after a change to the mark or the colours; the PNGs are
// committed, so a build needs no browser.
//
//   favicon.png             32x32, the mark on a clear ground (PNG fallback)
//   apple-touch-icon.png    180x180, the home-screen icon on iPhone
//   icon-192.png, icon-512.png       the manifest's "any" icons
//   icon-maskable-512.png   the mark inside the 80% safe zone (Android)
//
// The app icons are the mark on the UI's background colour (--background
// in ui/src/index.css, #0b131b), square: iOS and Android round the
// corners themselves.

import { chromium } from "playwright";
import { readFileSync } from "node:fs";

const PUBLIC = new URL("../public/", import.meta.url).pathname;
const BG = "#0b131b";
const mark = readFileSync(`${PUBLIC}favicon.svg`, "utf8");
if (!mark.includes("<svg")) throw new Error("ui/public/favicon.svg is not an SVG");

// The mark as an <img> data URL, so its own viewBox and stroke stay as drawn.
const src = `data:image/svg+xml;base64,${Buffer.from(mark).toString("base64")}`;

// [file, size, ground, the mark's share of the side]
const ICONS = [
  ["favicon.png", 32, "transparent", 1],
  ["apple-touch-icon.png", 180, BG, 0.62],
  ["icon-192.png", 192, BG, 0.62],
  ["icon-512.png", 512, BG, 0.62],
  ["icon-maskable-512.png", 512, BG, 0.5],
];

const browser = await chromium.launch();
try {
  for (const [file, size, ground, share] of ICONS) {
    const page = await browser.newPage({ viewport: { width: size, height: size }, deviceScaleFactor: 1 });
    const side = Math.round(size * share);
    await page.setContent(
      `<html><body style="margin:0;width:${size}px;height:${size}px;background:${ground};display:flex;align-items:center;justify-content:center">` +
        `<img src="${src}" width="${side}" height="${side}"></body></html>`,
    );
    await page.locator("img").evaluate((img) => img.decode());
    await page.screenshot({ path: `${PUBLIC}${file}`, omitBackground: ground === "transparent" });
    await page.close();
    console.log(`${file} ${size}x${size}`);
  }
} finally {
  await browser.close();
}
