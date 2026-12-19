// The steps of ui/scripts/google-setup.mjs (make gsc-google-setup). This
// module is loaded again after a failed step is fixed, so it keeps no
// state of its own: what a step did is in .google-setup/state.json, and
// each step first checks whether its work is done.
import { execFileSync, spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const CONSOLE = 'https://console.cloud.google.com';
const PARAM = process.env.GSC_CLIENT_PARAM || '/clavesa/google-search-console-client';
const CLIENT_NAME = 'clavesa Search Console';

export async function run({ page, root, stateDir, log, SECRET_RE }) {
  const stateFile = path.join(stateDir, 'state.json');
  const st = fs.existsSync(stateFile) ? JSON.parse(fs.readFileSync(stateFile, 'utf8')) : {};
  const save = () => fs.writeFileSync(stateFile, JSON.stringify(st, null, 2) + '\n', { mode: 0o600 });
  const c = { page, root, stateDir, log, SECRET_RE, st, save };

  await step('signin', () => signIn(c));
  await step('project', () => project(c));
  await step('api', () => enableAPI(c));
  await step('consent', () => consentScreen(c));
  await step('publish', () => publish(c));
  await step('client', () => client(c));
  await step('oauth-check', () => oauthCheck(c));
  if (process.env.GSC_CONNECT !== '0') await step('connect', () => connect(c));
  log('all steps done');
}

async function step(name, fn) {
  try {
    await fn();
  } catch (err) {
    err.step ??= name;
    throw err;
  }
}

// The first of the locators that becomes visible within ms, or -1.
async function firstVisible(locators, ms) {
  const end = Date.now() + ms;
  do {
    for (let i = 0; i < locators.length; i++) {
      if (await locators[i].first().isVisible().catch(() => false)) return i;
    }
    await new Promise((r) => setTimeout(r, 500));
  } while (Date.now() < end);
  return -1;
}

async function shot(c, name) {
  await c.page.screenshot({
    path: path.join(c.stateDir, 'shots', `${name}.png`),
    mask: [c.page.getByText(c.SECRET_RE)],
  }).catch(() => {});
}

// The visible buttons, links, fields and headings of every frame, as text,
// with no field values and the secret pattern redacted.
export async function dump(page, stateDir, name, SECRET_RE) {
  const lines = [`url: ${page.url()}`];
  for (const frame of page.frames()) {
    const items = await frame.evaluate(() => {
      const sel = 'button,a,[role=button],[role=link],[role=tab],[role=radio],[role=checkbox],[role=combobox],' +
        '[role=option],[role=menuitem],input,textarea,select,mat-select,label,h1,h2,h3,[role=heading],[role=alert],mat-error';
      const out = [];
      for (const e of document.querySelectorAll(sel)) {
        const r = e.getBoundingClientRect();
        if (!r.width || !r.height) continue;
        const role = e.getAttribute('role');
        const text = (e.getAttribute('aria-label') || e.innerText || e.getAttribute('placeholder') || '')
          .trim().replace(/\s+/g, ' ').slice(0, 100);
        out.push(`${e.tagName.toLowerCase()}${role ? `[${role}]` : ''}${e.type ? `(${e.type})` : ''}: ${text}`);
      }
      return out;
    }).catch(() => []);
    if (items.length) lines.push(`-- frame ${frame.url().slice(0, 120)}`, ...items);
  }
  fs.writeFileSync(path.join(stateDir, `fail-${name}.txt`), lines.join('\n').replace(SECRET_RE, '[secret]') + '\n', { mode: 0o600 });
  await page.screenshot({ path: path.join(stateDir, 'shots', `fail-${name}.png`), mask: [page.getByText(SECRET_RE)] });
}

async function signIn({ page, log }) {
  // A sign-in page already open (a retry) is left alone, so a sign-in in
  // progress is not reset.
  const signingIn = new URL(page.url()).hostname === 'accounts.google.com' && page.url().includes('continue=https://console.cloud.google.com');
  if (!signingIn) await page.goto(`${CONSOLE}/`);
  const onConsole = () => new URL(page.url()).hostname === 'console.cloud.google.com';
  if (!onConsole()) {
    log('waiting for the Google sign-in in the window (4 hours)');
    await page.waitForURL((u) => u.hostname === 'console.cloud.google.com', { timeout: 4 * 3600_000 });
  }
  log('signed in');
  // A first visit asks to accept the Google Cloud Terms of Service: that is
  // the person's to accept, so the script waits for it.
  const tos = page.getByRole('dialog').filter({ hasText: /Terms of Service/i });
  if ((await firstVisible([tos], 8000)) === 0) {
    log('Google Cloud asks to accept its Terms of Service: a hand step in the window; waiting');
    await tos.first().waitFor({ state: 'hidden', timeout: 30 * 60_000 });
  }
}

async function project(c) {
  const { page, st, save, log } = c;
  if (st.projectId) {
    log(`project ${st.projectId} (from state)`);
    return;
  }
  await page.goto(`${CONSOLE}/projectcreate`);
  const name = page.getByLabel(/Project name/i).first();
  await name.waitFor({ timeout: 60_000 });
  await name.fill('clavesa');
  // Google proposes a random ID; set one that starts with clavesa, which
  // gsc-client-to-ssm checks.
  const id = `clavesa-gsc-${String(Math.floor(100000 + Math.random() * 900000))}`;
  await page.getByRole('button', { name: /Edit the project ID/i }).first().click();
  const idField = page.getByLabel(/Project ID/i).and(page.locator('input')).first();
  await idField.waitFor({ timeout: 15_000 });
  await idField.fill(id);
  await page.waitForTimeout(2000);
  const idError = page.getByText(/already (in use|exists|taken)|not available|invalid/i);
  if (await idError.first().isVisible().catch(() => false)) {
    throw new Error(`Google refuses the project ID ${id}: ${(await idError.first().textContent()).trim()}`);
  }
  // Saved before Create, so a failed wait below never makes a second project.
  st.projectId = id;
  save();
  await page.getByRole('button', { name: /^\s*Create\s*$/ }).first().click();
  log(`creating project ${id}`);
  // Ready when its API library page answers.
  const until = Date.now() + 180_000;
  for (;;) {
    await page.waitForTimeout(5000);
    await page.goto(`${CONSOLE}/apis/library/searchconsole.googleapis.com?project=${id}`);
    const i = await firstVisible([page.getByRole('button', { name: /^\s*(Enable|Manage)( this API)?\s*$/i })], 15_000);
    if (i === 0) break;
    if (Date.now() > until) throw new Error(`project ${id} not ready after 3 minutes`);
  }
  st.projectId = id;
  save();
  log(`project ${id} created`);
  await shot(c, '1-project');
}

async function enableAPI(c) {
  const { page, st, log } = c;
  await page.goto(`${CONSOLE}/apis/library/searchconsole.googleapis.com?project=${st.projectId}`);
  const manage = page.getByRole('button', { name: /^\s*Manage( this API)?\s*$/i });
  const enable = page.getByRole('button', { name: /^\s*Enable( this API)?\s*$/i });
  const i = await firstVisible([manage, enable], 60_000);
  if (i === 0) {
    log('Search Console API already enabled');
    return;
  }
  if (i !== 1) throw new Error('no Enable or Manage button on the API page');
  await enable.first().click();
  await page.waitForURL(/\/apis\/api\/searchconsole\.googleapis\.com/, { timeout: 180_000 });
  log('Search Console API enabled');
  await shot(c, '2-api');
}

async function consentScreen(c) {
  const { page, st, log } = c;
  await page.goto(`${CONSOLE}/auth/overview?project=${st.projectId}`);
  // "Get started" is a link on the Overview page.
  const start = page.getByRole('link', { name: /Get started/i }).or(page.getByRole('button', { name: /Get started/i }));
  if ((await firstVisible([start], 30_000)) !== 0) {
    log('consent screen already set up');
    return;
  }
  await start.first().click();
  const next = () => page.getByRole('button', { name: /^\s*Next\s*$/i }).first().click();

  await page.getByLabel(/App name/i).first().fill('clavesa');
  await page.getByLabel(/User support email/i).first().click();
  const opt = page.getByRole('option').filter({ hasText: '@' }).first();
  const email = ((await opt.textContent()) || '').trim();
  if (!email.includes('@')) throw new Error('no address in the user support email list');
  await opt.click();
  await next();

  await page.getByRole('radio', { name: /External/i }).first().click();
  await next();

  const contact = page.getByRole('textbox', { name: /emails/i }).or(page.getByLabel(/Email addresses/i).and(page.locator('input'))).first();
  await contact.fill(email);
  await contact.press('Enter');
  await next();

  await page.getByRole('checkbox', { name: /agree/i }).first().click();
  const cont = page.getByRole('button', { name: /^\s*Continue\s*$/i });
  if (await cont.first().isVisible().catch(() => false)) await cont.first().click();
  await page.getByRole('button', { name: /^\s*Create\s*$/i }).first().click();
  await start.first().waitFor({ state: 'hidden', timeout: 120_000 });
  log('consent screen set up: clavesa, External, the signed-in address as support and contact');
  await shot(c, '3-consent');
}

async function publish(c) {
  const { page, st, log } = c;
  await page.goto(`${CONSOLE}/auth/audience?project=${st.projectId}`);
  const prod = page.getByText(/^\s*In production\s*$/i);
  const pub = page.getByRole('button', { name: /Publish app/i });
  const i = await firstVisible([prod, pub], 60_000);
  if (i === 0) {
    log('consent screen already In production');
    return;
  }
  if (i !== 1) throw new Error('no publishing status on the Audience page');
  if (await pub.first().isDisabled()) {
    // An External app publishes only with a home page and a privacy policy
    // link on an authorised domain (the Branding page).
    await branding(c);
    await page.goto(`${CONSOLE}/auth/audience?project=${st.projectId}`);
    await pub.first().waitFor({ timeout: 60_000 });
    if (await pub.first().isDisabled()) throw new Error('Publish app is still disabled after the Branding page was filled');
  }
  await pub.first().click();
  await page.getByRole('button', { name: /^\s*Confirm\s*$/i }).first().click();
  await prod.first().waitFor({ timeout: 60_000 });
  log('consent screen In production');
  await shot(c, '4-publish');
}

const HOME_PAGE = 'https://clavesa.dev/';
const PRIVACY_PAGE = 'https://clavesa.dev/privacy/';

async function branding(c) {
  const { page, st, log } = c;
  // The privacy link must answer with the real page, not the site's home.
  const res = await fetch(PRIVACY_PAGE);
  const html = res.ok ? await res.text() : '';
  if (!html.includes('Your data stays in your workspace')) {
    throw new Error(`${PRIVACY_PAGE} is not the privacy page yet (deploy site/ first: make -C site deploy)`);
  }
  await page.goto(`${CONSOLE}/auth/branding?project=${st.projectId}`);
  const home = page.getByLabel(/Application home page/i).first();
  await home.waitFor({ timeout: 60_000 });
  await home.fill(HOME_PAGE);
  await page.getByLabel(/Application privacy policy link/i).first().fill(PRIVACY_PAGE);
  const domains = page.getByLabel(/Authori[sz]ed domain/i).and(page.locator('input'));
  if (!(await domains.first().isVisible().catch(() => false))) {
    await page.getByRole('button', { name: /Add domain/i }).first().click();
  }
  await domains.last().fill('clavesa.dev');
  await page.getByRole('button', { name: /^\s*Save\s*$/i }).first().click();
  await page.waitForTimeout(5000);
  const err = page.getByRole('alert').or(page.locator('mat-error'));
  if (await err.first().isVisible().catch(() => false)) {
    throw new Error(`the Branding page refused the save: ${((await err.first().textContent()) || '').trim()}`);
  }
  log(`branding: home page ${HOME_PAGE}, privacy ${PRIVACY_PAGE}, authorised domain clavesa.dev`);
}

function aws(args, opts = {}) {
  return execFileSync('aws', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], ...opts });
}

function paramExists() {
  try {
    aws(['ssm', 'get-parameter', '--name', PARAM, '--query', 'Parameter.Name', '--output', 'text']);
    return true;
  } catch {
    return false;
  }
}

async function client(c) {
  const { page, st, save, log, stateDir, root } = c;
  if (st.clientId && paramExists()) {
    log(`client ${st.clientId} already in SSM ${PARAM}`);
    return;
  }
  if (st.clientPending) {
    log(`an earlier run created a client and lost its JSON; delete client "${CLIENT_NAME}" ${st.clientPending} later. Creating a new one.`);
  }
  await page.goto(`${CONSOLE}/auth/clients/create?project=${st.projectId}`);
  await page.getByLabel(/Application type/i).first().click();
  await page.getByRole('option', { name: /^\s*Desktop app\s*$/i }).first().click();
  await page.getByLabel(/^\s*Name/i).first().fill(CLIENT_NAME);
  st.clientPending = new Date().toISOString();
  save();
  await page.getByRole('button', { name: /^\s*Create\s*$/i }).first().click();

  const dlButton = page.getByRole('button', { name: /Download JSON/i }).first();
  await dlButton.waitFor({ timeout: 60_000 });
  const dir = fs.mkdtempSync(path.join(stateDir, 'dl-'));
  fs.chmodSync(dir, 0o700);
  const [download] = await Promise.all([page.waitForEvent('download'), dlButton.click()]);
  let fileName = download.suggestedFilename();
  if (!/^client_secret_.*\.json$/.test(fileName)) fileName = 'client_secret_download.json';
  const file = path.join(dir, fileName);
  await download.saveAs(file);
  fs.chmodSync(file, 0o600);
  const j = JSON.parse(fs.readFileSync(file, 'utf8'));
  st.clientId = j.installed?.client_id || '';
  delete st.clientPending;
  save();
  log(`client ${st.clientId} created (project ${j.installed?.project_id || j.web?.project_id || '?'})`);
  await page.getByRole('button', { name: /^\s*OK\s*$/i }).first().click().catch(() => {});

  // Into SSM: the script checks it is a Desktop client of the clavesa
  // project, stores it, compares the stored copy and deletes the file.
  const out = execFileSync(path.join(root, 'scripts/gsc-client-to-ssm.sh'), {
    env: { ...process.env, DOWNLOADS: dir }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  });
  log(out.trim());
  fs.rmSync(dir, { recursive: true, force: true });
  await shot(c, '5-client');
}

async function oauthCheck(c) {
  const { st, log, root } = c;
  // A new client can take some minutes before Google accepts it.
  const end = Date.now() + 10 * 60_000;
  for (;;) {
    try {
      const out = execFileSync(path.join(root, 'scripts/gsc-oauth-check.sh'), {
        env: { ...process.env, CLAVESA_GOOGLE_CLIENT_ID: st.clientId }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
      });
      log(out.trim());
      return;
    } catch (err) {
      if (Date.now() > end) throw new Error(`gsc-oauth-check: ${String(err.stdout || err.message).trim()}`);
      log('the loopback redirect is not accepted yet; trying again in 30 s');
      await new Promise((r) => setTimeout(r, 30_000));
    }
  }
}

async function connect(c) {
  const { page, log, root, SECRET_RE } = c;
  const ws = process.env.GSC_WORKSPACE || path.join(os.homedir(), 'clavesa-workspaces/gsc-tienoo');
  const bin = path.join(root, 'bin/dev/clavesa');
  if (!fs.existsSync(path.join(ws, 'clavesa.json'))) {
    log(`workspace init ${path.basename(ws)} in ${ws}`);
    execFileSync(bin, ['workspace', 'init', path.basename(ws), '--workspace', ws], { stdio: 'inherit' });
  }
  try {
    execFileSync(bin, ['credential', 'show', 'gsc'], { cwd: ws, stdio: 'ignore' });
    log('credential gsc already exists in the workspace');
    return;
  } catch { /* not yet */ }

  // The client from SSM into a 0600 file that only this user can read.
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'gsc-client-'));
  const clientFile = path.join(tmp, 'client.json');
  try {
    const value = aws(['ssm', 'get-parameter', '--name', PARAM, '--with-decryption', '--query', 'Parameter.Value', '--output', 'text']);
    fs.writeFileSync(clientFile, value, { mode: 0o600, flag: 'wx' });
    const child = spawn(bin, ['credential', 'connect-google', 'gsc', '--store', 'aws', '--client-file', clientFile, '--no-browser'], {
      cwd: ws, stdio: ['ignore', 'pipe', 'pipe'],
      // A person may not be at the window at once: wait an hour (GSC_CONNECT_WAIT).
      env: { ...process.env, CLAVESA_GOOGLE_CONNECT_TIMEOUT: process.env.GSC_CONNECT_WAIT || '60m' },
    });
    let opened = false;
    const onData = (buf) => {
      const text = buf.toString();
      for (const line of text.split('\n')) if (line.trim()) log(`connect: ${line.trim()}`);
      const m = text.match(/https:\/\/accounts\.google\.com\/\S+/);
      if (m && !opened) {
        opened = true;
        consent(page, m[0], log).catch((e) => log(`consent page: ${e.message.split('\n')[0]}`));
      }
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', (b) => log(`connect: ${b.toString().trim().replace(SECRET_RE, '[secret]')}`));
    const code = await new Promise((r) => child.on('exit', r));
    if (code !== 0) throw new Error(`connect-google exited ${code}`);
    log('connected: credential gsc, refresh token in Secrets Manager');
    await shot(c, '6-connected');
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// Opens the consent page in the signed-in window and goes past the
// account choice and the unverified-app warning. Allow stays with the
// person.
async function consent(page, url, log) {
  await page.goto(url);
  const account = page.getByRole('link', { name: /@/ });
  if ((await firstVisible([account], 10_000)) === 0) await account.first().click();
  const advanced = page.getByRole('button', { name: /^\s*Advanced\s*$/i }).or(page.getByText(/^\s*Advanced\s*$/));
  if ((await firstVisible([advanced], 15_000)) === 0) {
    await advanced.first().click();
    await page.getByText(/Go to clavesa/i).first().click();
  }
  log(`waiting for Allow in the window (the connect waits ${process.env.GSC_CONNECT_WAIT || '60m'})`);
}
