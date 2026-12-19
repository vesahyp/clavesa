#!/usr/bin/env node
// google-setup.mjs: the Google side of the Search Console connector, done
// in a browser window by a script (make gsc-google-setup). It creates the
// Google Cloud project "clavesa", enables the Search Console API, sets up
// the consent screen (External, In production), creates the Desktop app
// OAuth client, downloads its JSON straight into the SSM parameter
// (scripts/gsc-client-to-ssm.sh), checks the loopback redirect, and runs
// `clavesa credential connect-google` with the consent page in the same
// window. docs/reviews/2026-12-16-search-console-google/README.md is the
// design.
//
// Two things stay with the person: the Google sign-in in the window, and
// the final Allow on the consent page. The script never types a password
// or a code, never prints the client secret (log lines are redacted), and
// masks it in screenshots.
//
// The window is real Chrome (channel "chrome") with a persistent profile
// in .google-setup/profile (git-ignored), so a second run is signed in.
// Each step first checks whether its work is done, so a rerun is safe.
//
// When a step fails, the window stays open and signed in: the script
// writes .google-setup/fail-<step>.txt (the visible buttons, links and
// fields, redacted) and a masked screenshot, then waits. Fix the step in
// ui/scripts/lib/google-setup-steps.mjs and `touch .google-setup/retry`:
// the steps module is loaded again and the run goes on. Ctrl-C ends it.
//
// Env:
//   GSC_WORKSPACE      workspace dir for the connect (default ~/clavesa-workspaces/gsc-tienoo)
//   GSC_CONNECT=0      stop after the client is in SSM
//   AWS_PROFILE, AWS_REGION   for SSM and Secrets Manager (the Make target
//                      defaults them to personal, eu-north-1)
import { chromium } from 'playwright';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const stateDir = path.join(root, '.google-setup');
fs.mkdirSync(path.join(stateDir, 'shots'), { recursive: true, mode: 0o700 });
fs.chmodSync(stateDir, 0o700);

const SECRET_RE = /GOCSPX-[A-Za-z0-9_-]+/g;
const log = (m) => console.log(`google-setup: ${String(m).replace(SECRET_RE, '[secret]')}`);

const ctx = await chromium.launchPersistentContext(path.join(stateDir, 'profile'), {
  channel: 'chrome',
  headless: false,
  viewport: null,
  acceptDownloads: true,
  // Google refuses sign-in in a browser that says it is automated.
  ignoreDefaultArgs: ['--enable-automation'],
  args: ['--disable-blink-features=AutomationControlled', '--window-size=1280,900'],
});
const page = ctx.pages()[0] ?? (await ctx.newPage());
let closing = false;
const close = async () => { closing = true; await ctx.close().catch(() => {}); };
process.on('SIGINT', async () => { await close(); process.exit(130); });

const stepsURL = pathToFileURL(path.join(root, 'ui/scripts/lib/google-setup-steps.mjs'));
const retryFile = path.join(stateDir, 'retry');
let rc = 0;
for (;;) {
  const steps = await import(`${stepsURL.href}?v=${Date.now()}`);
  try {
    await steps.run({ page, ctx, root, stateDir, log, SECRET_RE });
    break;
  } catch (err) {
    if (closing) break;
    const name = err.step ?? 'unknown';
    log(`step ${name} failed: ${err.message.split('\n')[0]}`);
    await steps.dump(page, stateDir, name, SECRET_RE).catch((e) => log(`dump failed: ${e.message}`));
    log(`window kept open. Fix the step, then: touch ${retryFile}`);
    fs.rmSync(retryFile, { force: true });
    while (!fs.existsSync(retryFile)) {
      if (page.isClosed()) { rc = 1; break; }
      await new Promise((r) => setTimeout(r, 2000));
    }
    if (rc) break;
    fs.rmSync(retryFile, { force: true });
    log('retry');
  }
}
await close();
process.exit(rc);
