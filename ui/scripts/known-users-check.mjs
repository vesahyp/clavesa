// End to end check of ADR-041 (known users). Run via `make known-users-check`.
//
// 1. Test site and sign-in, real browsers: web-tracker/tracker.js, a home
//    page and an app page are served from a local Node server. The app page
//    signs in against a real Cognito user pool in the smoke-cloud account
//    (clavesa-known-users-check, made on first use: users user-a and
//    user-b, a fresh random password each run, never printed) and passes the
//    ID token's sub to __clvtracker.setAuthId on each authed load, null at
//    sign-out, as a site does. Playwright runs three browser contexts:
//      phone (iPhone 16)  visits as a guest, signs in as A, visits again
//      desktop            signs in as A
//      shared             signs in as A, signs out, signs in as B
// 2. The captured /t.gif hits are written as gzipped CloudFront standard
//    logs (the query double-encoded as CloudFront does) to
//    s3://$BUCKET/known-users-check/<run>/cloudfront/, beside users.jsonl
//    (A paid, B free, C paid; C has no Cognito account and no events).
// 3. A fresh temp workspace builds the cookbook recipe
//    cloudfront-web-analytics with its Known users section: parse_beacon.py
//    is taken from the recipe's markdown as written, then daily,
//    dim_identity, the users source and dim_user. `pipeline run`.
// 4. Asserts: A is one person on 3 browsers; the phone's guest hits are A's;
//    the shared browser's hits with no aid stay anonymous; dim_identity has
//    4 rows; people in 30 days are 2 (A, B: the shared browser's
//    anonymous hits are no person), and C, with no visit, is counted apart
//    (no_visit 1); "plan is paid and not signed in" is 0 people and C as
//    1 with no visit, by the CLI and by the API.
// 5. The Segments page on an iPhone 16: People, Plan is paid, Not signed in
//    gives 0 and "Not counted: 1 matching account with no visit"; screenshots in
//    .shots/known-users/.
// Everything made here is removed at the end (the S3 prefix of this run,
// the temp workspace); the pool and its two users stay for the next run.
//
// Env: CLAVESA_BIN (default bin/clavesa), AWS_PROFILE (default personal),
// AWS_REGION (default eu-north-1), BUCKET (default smoke2-clavesa, the smoke-cloud workspace's bucket), WAIT_MS,
// KEEP=1 keeps the temp workspace and the S3 prefix.

import { chromium, devices } from "playwright";
import { createServer } from "node:http";
import { execFile, execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { gzipSync } from "node:zlib";

import { uiServer } from "./lib/ui-server.mjs";

const REPO = new URL("../../", import.meta.url).pathname;
const BIN = process.env.CLAVESA_BIN || `${REPO}bin/clavesa`;
const WAIT_MS = Number(process.env.WAIT_MS || "120000");
const OUT = `${REPO}.shots/known-users/`;
const PROFILE = process.env.AWS_PROFILE || "personal";
const REGION = process.env.AWS_REGION || "eu-north-1";
const BUCKET = process.env.BUCKET || "smoke2-clavesa";
const POOL = "clavesa-known-users-check";
const RUN = new Date().toISOString().replace(/[-:]/g, "").replace(/\..*/, "").toLowerCase();
const PREFIX = `known-users-check/${RUN}`;
const AWS_ENV = { AWS_PROFILE: PROFILE, AWS_REGION: REGION };

const iphone = devices["iPhone 16"];
if (!iphone) throw new Error('playwright has no "iPhone 16" device descriptor');

const failures = [];
const fail = (m) => {
  failures.push(m);
  console.log(`FAIL ${m}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function aws(args, input) {
  return execFileSync("aws", args, { encoding: "utf8", env: { ...process.env, ...AWS_ENV }, input, stdio: [input ? "pipe" : "ignore", "pipe", "pipe"], maxBuffer: 64 << 20 });
}
const awsJSON = (args) => JSON.parse(aws([...args, "--output", "json"]) || "{}");

// ---- the Cognito test pool: made on first use, reused after --------------

function ensurePool() {
  const pools = awsJSON(["cognito-idp", "list-user-pools", "--max-results", "60"]).UserPools || [];
  let id = pools.find((p) => p.Name === POOL)?.Id;
  if (!id) {
    id = awsJSON(["cognito-idp", "create-user-pool", "--pool-name", POOL,
      "--policies", "PasswordPolicy={MinimumLength=12,RequireUppercase=false,RequireLowercase=false,RequireNumbers=false,RequireSymbols=false}",
      "--admin-create-user-config", "AllowAdminCreateUserOnly=true"]).UserPool.Id;
    console.log(`made the test pool ${POOL} (${id})`);
  }
  const clients = awsJSON(["cognito-idp", "list-user-pool-clients", "--user-pool-id", id, "--max-results", "10"]).UserPoolClients || [];
  let client = clients.find((c) => c.ClientName === "web")?.ClientId;
  if (!client) {
    client = awsJSON(["cognito-idp", "create-user-pool-client", "--user-pool-id", id, "--client-name", "web", "--no-generate-secret",
      "--explicit-auth-flows", "ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]).UserPoolClient.ClientId;
  }
  const users = {};
  for (const name of ["user-a", "user-b"]) {
    try {
      aws(["cognito-idp", "admin-get-user", "--user-pool-id", id, "--username", name]);
    } catch {
      aws(["cognito-idp", "admin-create-user", "--user-pool-id", id, "--username", name, "--message-action", "SUPPRESS"]);
    }
    // A fresh password per run: held in this process only, never printed.
    const password = randomBytes(18).toString("base64url");
    aws(["cognito-idp", "admin-set-user-password", "--user-pool-id", id, "--username", name, "--password", password, "--permanent"]);
    const attrs = awsJSON(["cognito-idp", "admin-get-user", "--user-pool-id", id, "--username", name]).UserAttributes || [];
    users[name] = { password, sub: attrs.find((a) => a.Name === "sub")?.Value };
  }
  return { client, users };
}

// ---- the test site --------------------------------------------------------

const beacons = []; // captured /t.gif query strings
let CLIENT = "";
const HOME = () => `<!doctype html><html><head><meta charset="utf-8"><title>Home</title></head><body>
<h1>Home</h1><a href="/app.html">App</a>
<script src="/tracker.js"></script>
<script>${AUTH_JS()}</script></body></html>`;
const APP = () => `<!doctype html><html><head><meta charset="utf-8"><title>App</title></head><body>
<h1>App</h1>
<form id="signin"><input name="u" autocomplete="username"><input name="p" type="password" autocomplete="current-password"><button>Sign in</button></form>
<button id="signout">Sign out</button><p id="who"></p>
<script src="/tracker.js"></script>
<script>${AUTH_JS()}
document.getElementById("signin").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const f = ev.target;
  const r = await fetch("https://cognito-idp.${REGION}.amazonaws.com/", {
    method: "POST",
    headers: { "content-type": "application/x-amz-json-1.1", "x-amz-target": "AWSCognitoIdentityProviderService.InitiateAuth" },
    body: JSON.stringify({ AuthFlow: "USER_PASSWORD_AUTH", ClientId: ${JSON.stringify(CLIENT)}, AuthParameters: { USERNAME: f.u.value, PASSWORD: f.p.value } }),
  });
  const j = await r.json();
  if (!j.AuthenticationResult) { document.getElementById("who").textContent = "sign-in failed"; return; }
  localStorage.setItem("idtoken", j.AuthenticationResult.IdToken);
  location.reload();
});
document.getElementById("signout").addEventListener("click", () => {
  window.__clvtracker && window.__clvtracker.setAuthId(null);
  localStorage.removeItem("idtoken");
  document.getElementById("who").textContent = "signed out";
});
</script></body></html>`;
// On each load: an authed app passes the ID token's sub (never the email).
const AUTH_JS = () => `(function () {
  var t = localStorage.getItem("idtoken");
  if (!t) return;
  var sub = JSON.parse(atob(t.split(".")[1].replace(/-/g, "+").replace(/_/g, "/"))).sub;
  window.__clvtracker && window.__clvtracker.setAuthId(sub);
  var w = document.getElementById("who"); if (w) w.textContent = "signed in";
})();`;

const server = createServer((req, res) => {
  const u = new URL(req.url, "http://x");
  if (u.pathname === "/tracker.js") {
    res.writeHead(200, { "content-type": "text/javascript" });
    res.end(readFileSync(`${REPO}web-tracker/tracker.js`));
  } else if (u.pathname === "/t.gif") {
    beacons.push(u.search.slice(1));
    res.writeHead(200, { "content-type": "image/gif", "cache-control": "no-store" });
    res.end(Buffer.from("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7", "base64"));
  } else if (u.pathname === "/" || u.pathname === "/app.html") {
    res.writeHead(200, { "content-type": "text/html" });
    res.end(u.pathname === "/" ? HOME() : APP());
  } else {
    res.writeHead(404);
    res.end();
  }
});

// CloudFront's layer of encoding over the tracker's (the recipe's double
// decode): every character but letters, digits, _.-~ and = & is escaped.
const cfQuery = (q) => q.replace(/[^A-Za-z0-9_.\-~=&]/g, (c) => encodeURIComponent(c));
function cfLog(queries) {
  const head = "#Version: 1.0\n#Fields: date time x-edge-location sc-bytes c-ip cs-method cs(Host) cs-uri-stem sc-status cs(Referer) cs(User-Agent) cs-uri-query\n";
  const now = new Date().toISOString();
  const lines = queries.map((q) => [now.slice(0, 10), now.slice(11, 19), "HEL50-C1", "35", "192.0.2.1", "GET", "example.test", "/t.gif", "200", "-", "Mozilla/5.0", cfQuery(q)].join("\t"));
  return gzipSync(head + lines.join("\n") + "\n");
}

// The recipe's parse_beacon.py, as the markdown has it.
function recipePython() {
  const md = readFileSync(`${REPO}docs/cookbook/cloudfront-web-analytics.md`, "utf8");
  const m = md.match(/```python\n("""\nparse_beacon[\s\S]*?)```/);
  if (!m) throw new Error("no parse_beacon.py block in the recipe");
  return m[1];
}

let work = "";
let stopUI = () => {};
let browser;
let uploaded = false;

rmSync(OUT, { recursive: true, force: true });
mkdirSync(OUT, { recursive: true });

function run(args, cwd, extra = {}) {
  return execFileSync(BIN, args, { cwd, encoding: "utf8", env: { ...process.env, ...AWS_ENV, ...extra }, stdio: ["ignore", "pipe", "pipe"], maxBuffer: 64 << 20, timeout: 20 * 60 * 1000 });
}
function runAsync(args, cwd, extra = {}) {
  return new Promise((resolve, reject) => {
    execFile(BIN, args, { cwd, encoding: "utf8", env: { ...process.env, ...AWS_ENV, ...extra }, maxBuffer: 64 << 20, timeout: 20 * 60 * 1000 }, (err, stdout, stderr) => {
      if (err) {
        err.stderr = stderr;
        reject(err);
      } else resolve(stdout);
    });
  });
}

try {
  const pool = ensurePool();
  CLIENT = pool.client;
  const A = pool.users["user-a"];
  const B = pool.users["user-b"];
  if (!A.sub || !B.sub) throw new Error("the test users have no sub");
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const site = `http://127.0.0.1:${server.address().port}`;
  console.log(`test site on ${site}`);

  // ---- 1. three browsers ----------------------------------------------------
  browser = await chromium.launch();
  const settle = async (page) => {
    await page.waitForLoadState("networkidle").catch(() => {});
    await sleep(500);
  };
  const signIn = async (page, who) => {
    await page.goto(`${site}/app.html`);
    await page.fill("input[name=u]", who === A ? "user-a" : "user-b");
    await page.fill("input[name=p]", who.password);
    await page.click("form button");
    await page.getByText("signed in", { exact: true }).waitFor({ timeout: 30000 });
    await settle(page);
  };
  const ctxs = {
    phone: await browser.newContext({ ...iphone }),
    desktop: await browser.newContext({ viewport: { width: 1280, height: 800 } }),
    shared: await browser.newContext({ viewport: { width: 1280, height: 800 } }),
  };
  // Playwright sets navigator.webdriver, and the tracker sends nothing for
  // an automated browser unless the test opts in (web-tracker/README.md,
  // "Automated browsers").
  for (const c of Object.values(ctxs)) await c.addInitScript(() => { window.__TRACKER_TEST__ = true; });
  const uids = {};
  {
    const p = await ctxs.phone.newPage();
    await p.goto(`${site}/`);
    await settle(p);
    await signIn(p, A);
    await p.goto(`${site}/`);
    await settle(p);
    uids.phone = await p.evaluate(() => localStorage.getItem("clv_uid"));
  }
  {
    const p = await ctxs.desktop.newPage();
    await signIn(p, A);
    uids.desktop = await p.evaluate(() => localStorage.getItem("clv_uid"));
  }
  {
    const p = await ctxs.shared.newPage();
    await p.goto(`${site}/`);
    await settle(p);
    await signIn(p, A);
    await p.click("#signout");
    await settle(p);
    await p.goto(`${site}/`);
    await settle(p);
    await signIn(p, B);
    uids.shared = await p.evaluate(() => localStorage.getItem("clv_uid"));
  }
  for (const c of Object.values(ctxs)) await c.close();
  const parsed = beacons.map((q) => new URLSearchParams(q));
  const auth = parsed.filter((p) => p.get("e") === "auth");
  console.log(`beacons: ${beacons.length}, auth: ${auth.length}, browsers ${JSON.stringify(Object.keys(uids))}`);
  if (Object.values(uids).some((u) => !u) || new Set(Object.values(uids)).size !== 3) fail(`browser ids: ${JSON.stringify(uids)}`);
  const aids = new Set(parsed.map((p) => p.get("aid")).filter(Boolean));
  if (aids.size !== 2 || !aids.has(A.sub) || !aids.has(B.sub)) fail(`the hits carry ${aids.size} user ids, want the subs of A and B`);
  if (auth.length < 4) fail(`${auth.length} auth events, want at least 4`);

  // ---- 2. CloudFront logs and users.jsonl to S3 ----------------------------
  const tmpLog = mkdtempSync(`${tmpdir()}/known-users-log-`);
  writeFileSync(`${tmpLog}/E.log.gz`, cfLog(beacons));
  const users = [
    { user_id: A.sub, plan: "paid", plan_since: "2026-11-02" },
    { user_id: B.sub, plan: "free", plan_since: null },
    { user_id: "user-c-no-account", plan: "paid", plan_since: "2026-09-15" },
  ];
  writeFileSync(`${tmpLog}/users.jsonl`, users.map((u) => JSON.stringify(u)).join("\n") + "\n");
  uploaded = true;
  aws(["s3", "cp", `${tmpLog}/E.log.gz`, `s3://${BUCKET}/${PREFIX}/cloudfront/E.${RUN}.gz`]);
  aws(["s3", "cp", `${tmpLog}/users.jsonl`, `s3://${BUCKET}/${PREFIX}/users/users.jsonl`]);
  rmSync(tmpLog, { recursive: true, force: true });
  console.log(`wrote s3://${BUCKET}/${PREFIX}/`);

  // ---- 3. the recipe in a fresh workspace ----------------------------------
  work = mkdtempSync(`${tmpdir()}/known-users-`);
  const wsName = "kucheck";
  const ws = `${work}/${wsName}`;
  const env = { CLAVESA_NO_PUBLISH: "1", XDG_STATE_HOME: `${work}/state` };
  run(["workspace", "init", wsName], work, env);
  const cj = `${ws}/clavesa.json`;
  const manifest = JSON.parse(readFileSync(cj, "utf8"));
  manifest.segments = {};
  writeFileSync(cj, JSON.stringify(manifest, null, 2) + "\n");
  const w = ["--workspace", ws];
  run(["source", "register", "cflogs", "--from", `s3://${BUCKET}/${PREFIX}/cloudfront/`, "--format", "tsv", "--read-option", "header=false", "--read-option", "comment=#", ...w], ws, env);
  run(["pipeline", "create", "analytics", ...w], ws, env);
  run(["node", "add", "analytics", "--type", "transform", "--name", "events", ...w], ws, env);
  mkdirSync(`${ws}/analytics/transforms`, { recursive: true });
  writeFileSync(`${ws}/analytics/transforms/parse_beacon.py`, recipePython());
  run(["node", "edit", "analytics", "events", "--set", "language=python", "--set", "python=file(transforms/parse_beacon.py)", ...w], ws, env);
  run(["source", "attach", "analytics", "cflogs", "--to", "events", "--as", "logs", ...w], ws, env);
  run(["node", "add", "analytics", "--type", "transform", "--name", "dim_identity", ...w], ws, env);
  run(["node", "edit", "analytics", "dim_identity", "--set", `sql=
  SELECT visitor_id AS uid, user_id,
         MIN(event_ts) AS first_seen, MAX(event_ts) AS last_seen
  FROM events
  WHERE user_id IS NOT NULL
  GROUP BY visitor_id, user_id`, ...w], ws, env);
  run(["node", "connect", "analytics", "--from", "events", "--to", "dim_identity", "--input", "events", ...w], ws, env);
  run(["source", "register", "users", "--from", `s3://${BUCKET}/${PREFIX}/users/`, "--format", "json", ...w], ws, env);
  run(["node", "add", "analytics", "--type", "transform", "--name", "dim_user", ...w], ws, env);
  run(["node", "edit", "analytics", "dim_user", "--set", `sql=
  SELECT CAST(user_id AS STRING) AS user_id, CAST(plan AS STRING) AS plan,
         CAST(plan_since AS DATE) AS plan_since
  FROM users`, ...w], ws, env);
  run(["source", "attach", "analytics", "users", "--to", "dim_user", "--as", "users", ...w], ws, env);
  const ran = await runAsync(["pipeline", "run", "analytics", ...w], ws, env);
  console.log(ran.split("\n").slice(-10).join("\n"));

  // ---- 4. the identity rule and the people scope ---------------------------
  const db = `clavesa_${wsName}__analytics`;
  const scalar = (sql) => JSON.parse(run(["query", sql, "--json", ...w], ws, env)).rows?.[0]?.[0];
  const check = (desc, sql, want) => {
    const got = Number(scalar(sql));
    console.log(`${desc}: ${got}`);
    if (got !== want) fail(`${desc}: ${got}, want ${want}`);
  };
  check("browsers of A", `SELECT COUNT(DISTINCT visitor_id) FROM ${db}.events WHERE person_id = '${A.sub}'`, 3);
  check("phone guest hits that are not A's", `SELECT COUNT(*) FROM ${db}.events WHERE visitor_id = '${uids.phone}' AND person_id <> '${A.sub}'`, 0);
  check("shared browser hits with no aid that are anyone's", `SELECT COUNT(*) FROM ${db}.events WHERE visitor_id = '${uids.shared}' AND user_id IS NULL AND person_id <> visitor_id`, 0);
  check("shared browser hits with no aid", `SELECT CASE WHEN COUNT(*) > 0 THEN 1 ELSE 0 END FROM ${db}.events WHERE visitor_id = '${uids.shared}' AND user_id IS NULL`, 1);
  check("dim_identity rows", `SELECT COUNT(*) FROM ${db}.dim_identity`, 4);
  check("dim_user paid", `SELECT COUNT(*) FROM ${db}.dim_user WHERE plan = 'paid'`, 2);

  run(["segments", "map", `${db}.events`, "--visitor", "visitor_id", "--session", "session_id", "--time", "event_ts", "--page", "path",
    "--event", "event", "--person", "person_id", "--users-table", `${db}.dim_user`, "--users-user", "user_id", "--users-plan", "plan", ...w], ws, env);
  const quiet = { conditions: [{ kind: "attr", field: "plan", values: ["paid"] }, { kind: "signed_in", not: true }] };
  const cli = JSON.parse(run(["segments", "count", "--source", "map-events", "--scope", "people", "--days", "30", "--segment", JSON.stringify(quiet), "--json", ...w], ws, env));
  console.log(`CLI: ${cli.total.visitors} people (${cli.total.no_visit ?? 0} with no visit), paid and not signed in ${cli.segments[0].visitors} (${cli.segments[0].no_visit ?? 0} with no visit)`);
  if (cli.total.visitors !== 2 || cli.total.no_visit !== 1) fail(`CLI: ${cli.total.visitors} people in 30 days, ${cli.total.no_visit} with no visit; want 2 (A, B) and 1 (C)`);
  if (cli.segments[0].visitors !== 0 || cli.segments[0].no_visit !== 1) fail(`CLI: paid and not signed in is ${cli.segments[0].visitors}, ${cli.segments[0].no_visit} with no visit; want 0 and 1 (C)`);
  const vis = JSON.parse(run(["segments", "count", "--source", "map-events", "--days", "30", "--json", ...w], ws, env));
  if (vis.total.visitors !== 3) fail(`CLI: ${vis.total.visitors} visitors, want 3 browsers`);

  // ---- 5. the Segments page --------------------------------------------------
  const ui = await uiServer(BIN, work);
  stopUI = ui.stop;
  const base = ui.base;
  const api = (p, body) => fetch(`${base}/w/${wsName}/api${p}`, body ? { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) } : {});
  const src = ((await (await api("/segments/sources")).json()).events || []).find((s) => s.slug === "map-events");
  if (!src?.people || !src?.plans) fail(`the source does not say people and plans: ${JSON.stringify(src)}`);
  const q = await (await api("/segments/query", { v: 2, source: "map-events", days: 30, scope: "people", segments: [{ match: "all", ...quiet }] })).json();
  if (q.total?.visitors !== 2 || q.segments?.[0]?.visitors !== 0 || q.segments?.[0]?.no_visit !== 1)
    fail(`API: ${q.total?.visitors} people, segment ${q.segments?.[0]?.visitors} (${q.segments?.[0]?.no_visit} with no visit); want 2, 0 and 1`);

  const pageCtx = await browser.newContext({ ...iphone, colorScheme: "dark", reducedMotion: "reduce" });
  const page = await pageCtx.newPage();
  page.on("console", (m) => m.type() === "error" && fail(`console error: ${m.text().slice(0, 300)}`));
  page.on("pageerror", (e) => fail(`page error: ${e.message.slice(0, 300)}`));
  page.on("response", (r) => /\/api\//.test(r.url()) && r.status() >= 400 && fail(`${r.request().method()} ${new URL(r.url()).pathname}: ${r.status()}`));
  await page.goto(`${base}/w/${wsName}/segments?source=map-events`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("segments-size-a").waitFor({ timeout: WAIT_MS });
  await page.getByTestId("segments-scope-people").click();
  await waitSize(page, 2, "all people");
  await shot(page, "1-people");

  const sheetKind = async (label) => {
    await page.getByTestId("segment-a").getByTestId("segment-add-condition").click();
    const kinds = page.getByTestId("segment-kinds").last();
    await kinds.getByRole("button", { name: label }).click();
  };
  await sheetKind("Device, country, language or plan");
  await page.getByLabel("Device, country, language or plan").last().selectOption("plan");
  await page.getByLabel("Plan", { exact: true }).last().selectOption("paid");
  await closeEditor(page);
  await waitSize(page, 1, "plan is paid");
  await sheetKind("Signed in");
  await page.getByTestId("signed-in-not").last().click();
  await closeEditor(page);
  await waitSize(page, 0, "plan is paid and not signed in");
  const text = await page.getByTestId("segments-size-a-text").first().innerText();
  const idle = await page.getByTestId("segments-size-a-no-visit").first().innerText();
  console.log(`page summary: ${text} / ${idle}`);
  // Its sign-ins are today, inside the range: "no visit" then means "not
  // seen signed in since" the first one (ADR-042, amended 2026-12-18).
  if (!/Not counted: 1 matching account (with no visit|not seen signed in since \d{4}-\d{2}-\d{2}, when sign-in tracking began)/.test(idle))
    fail(`page: no-visit line is "${idle}", want "Not counted: 1 matching account not seen signed in since <day>, when sign-in tracking began"`);
  await shot(page, "2-paid-not-signed-in");
  await page.close();
} catch (e) {
  fail(`${String(e.message).split("\n")[0]}`);
  if (e.stderr) console.log(String(e.stderr).slice(-3000));
} finally {
  await browser?.close();
  stopUI();
  server.close();
  if (process.env.KEEP === "1") {
    console.log(`kept ${work} and s3://${BUCKET}/${PREFIX}/`);
  } else {
    // Only what this run made: its mktemp dir and its own S3 prefix.
    if (work) rmSync(work, { recursive: true, force: true });
    if (uploaded && RUN) {
      try {
        aws(["s3", "rm", "--recursive", `s3://${BUCKET}/${PREFIX}/`]);
      } catch (e) {
        console.log(`could not remove s3://${BUCKET}/${PREFIX}/: ${String(e.message).split("\n")[0]}`);
      }
    }
  }
}

async function waitSize(page, want, what) {
  const end = Date.now() + WAIT_MS;
  let size = NaN;
  while (Date.now() < end) {
    const t = await page.getByTestId("segments-size-a-n").first().innerText().catch(() => "");
    size = Number(t.replace(/[^\d]/g, ""));
    if (size === want) break;
    await sleep(300);
  }
  console.log(`page, ${what}: ${size}`);
  if (size !== want) fail(`page, ${what}: ${size}, want ${want}`);
}

async function closeEditor(page) {
  for (const id of ["segment-chip-done", "segment-step-done"]) {
    const d = page.getByTestId(id);
    if ((await d.count()) > 0 && (await d.last().isVisible())) await d.last().click();
  }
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
