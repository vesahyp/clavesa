# Web analytics from CloudFront logs

> **When you have one:** a website behind CloudFront and a want for Google-Analytics-style traffic insight — sessions, pageviews, top pages, referrers — **without** a third-party tag, cookies, or shipping visitor data out of your own account. Everything here stays in your AWS region: a tracking pixel writes to CloudFront's access logs, and clavesa turns those logs into queryable Delta tables.

This is the ingestion core of the analytics that runs on clavesa.dev itself (see [Going further](#going-further) for the full build — geo, conversion funnels). It's cookieless and EU-friendly by construction: no data leaves the bucket your logs already land in.

## What you'll end up with

- An `events` Delta table — one typed row per beacon hit (event, session, visitor, signed-in user, person, path, referrer, timestamp), with crawlers, headless browsers and datacenter scanners flagged ([Bots and scanners](#bots-and-scanners)).
- A `daily` rollup table — the human sessions, visitors, events, and referred sessions per day.
- Optional, for a site with sign-in: `dim_identity` (which browser was seen with which user) and `dim_user` (your app's users and their plan), so a paying customer is one person on all devices and "paid, but not signed in for 30 days" is a segment ([Known users](#known-users)).
- Both readable from Athena, the Catalog, or `clavesa query`, refreshable on a schedule (see [scheduled-rollup](scheduled-rollup.md)).

## Collect the data

Two one-time bits of setup, both outside clavesa (infrastructure, not part of the pipeline):

**1. Add the tracker.** Drop the ready-made [`tracker.js`](../../web-tracker/tracker.js) on your pages — a small, dependency-free file (the same one that runs clavesa.dev, tested end to end). Host it yourself and add one script tag:

```html
<script src="/tracker.js" defer></script>
```

Then tag the links and buttons you want to measure with `data-track`:

```html
<a href="/signup" data-track="signup">Start free</a>
<a href="/docs"   data-track="docs">Read the docs</a>
```

The tracker keeps only a random id in `localStorage` (no cookies) and fires 1×1 pixel beacons to `/t.gif` — `session_start`, scroll depth, web vitals, and, for every `data-track` element, `view` / `displayed` / `click`. Those last three are what give you click-through rate and conversion funnels; each event rides in the query string, so CloudFront logs it and there's no backend to run. Serve any 1×1 object at `/t.gif` (a transparent GIF is traditional — the response body is irrelevant, the request just needs to be logged). See [`web-tracker/`](../../web-tracker/README.md) for the full event list and config.

**2. Standard logging on the distribution.** Turn on CloudFront **standard (legacy) access logs** to an S3 bucket — Console: *Distribution → Settings → Standard logging → S3 bucket*, or Terraform:

```hcl
resource "aws_cloudfront_distribution" "site" {
  # …
  logging_config {
    bucket = aws_s3_bucket.cf_logs.bucket_domain_name
    prefix = "cloudfront/"
  }
}
```

Logs arrive as **gzipped TSV**, each file beginning with two `#`-prefixed header lines (`#Version` and `#Fields`). That format is exactly what the source below reads.

## The recipe

```bash
# 1. Register the log bucket as a tsv source. CloudFront logs are
#    tab-separated with no column header and #-prefixed metadata lines,
#    so turn the header off and treat # as a comment (skips #Version/#Fields).
bin/clavesa source register cflogs \
  --from s3://your-cf-logs/cloudfront/ \
  --format tsv \
  --read-option header=false \
  --read-option comment=#

# 2. Create the pipeline and add the beacon-parsing transform.
bin/clavesa pipeline create analytics
bin/clavesa node add analytics --type transform --name events
```

The columns arrive unnamed (`_c0`, `_c1`, …) because CloudFront logs have no header row — a standard log has 30+ fields and we need only a handful by position. Parsing the double-encoded beacon query string is a job for Python, so save this as `<workspace>/analytics/transforms/parse_beacon.py`:

```python
"""
parse_beacon — turn CloudFront /t.gif beacon hits into typed event rows.

The runner hands this transform the raw CloudFront access logs as headerless,
tab-separated columns (_c0.._cN — a standard v1.0 log has 30+ fields; we read
only the few we need). We keep the /t.gif requests and pull the analytics
fields out of the query string.

That query string is DOUBLE URL-encoded: the tracker URL-encodes each value,
then CloudFront URL-encodes the whole query field again when it writes the log.
parse_qs peels CloudFront's layer; unquote peels the tracker's.

Positional columns we use (0-indexed) in a CloudFront standard log:
  _c4  c-ip           (only for the bot check; never kept)
  _c7  cs-uri-stem    (keep == /t.gif)
  _c10 cs(User-Agent)
  _c11 cs-uri-query   (the beacon params — includes the client timestamp t)

Bots are flagged, never dropped: clavesa_bots (in the runner image) adds
is_bot, bot_name and is_datacenter, and the human numbers filter on is_bot.
"""

from urllib.parse import parse_qs, unquote

from clavesa_bots import flag_bots
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import MapType, StringType


def _parse_qs(query):
    """cs-uri-query -> {beacon field: fully-decoded value}."""
    out = {}
    if not query or query == "-":
        return out
    for key, vals in parse_qs(query, keep_blank_values=True).items():
        if vals:
            out[key] = unquote(vals[0])   # unquote peels the tracker's layer
    return out


def transform(spark, inputs: dict[str, DataFrame]) -> dict[str, DataFrame]:
    parse_udf = F.udf(_parse_qs, MapType(StringType(), StringType()))

    beacons = (
        inputs["logs"]
        .where(F.col("_c7") == "/t.gif")
        .where(F.col("_c11").isNotNull() & (F.col("_c11") != "") & (F.col("_c11") != "-"))
        .withColumn("q", parse_udf(F.col("_c11")))
    )
    # Crawlers, headless browsers and datacenter scanners, from the user
    # agent, the client IP and the session's shape (a datacenter IP counts
    # only for a session of one page view with no click or scroll, or with
    # a headless driver's default window), and navigator.webdriver.
    beacons = flag_bots(
        # sid= with no value parses as "", which is no session (as for aid).
        beacons.withColumn("e", F.col("q")["e"]).withColumn("sid", F.expr("nullif(q['sid'], '')"))
        # The window, on session_start only: "1280x720".
        .withColumn("viewport", F.expr(
            "CASE WHEN q['e'] = 'session_start' AND nullif(q['vw'], '') IS NOT NULL "
            "AND nullif(q['vh'], '') IS NOT NULL THEN concat(q['vw'], 'x', q['vh']) END"))
        # wd=1: the browser reports navigator.webdriver (an opted-in test run).
        .withColumn("webdriver", F.expr("nullif(q['wd'], '')")),
        ua="_c10", ip="_c4", session="sid", event="e", viewport="viewport", webdriver="webdriver",
    ).drop("viewport", "webdriver")

    events = beacons.select(
        F.col("q")["e"].alias("event"),
        F.expr("nullif(q['sid'], '')").alias("session_id"),
        F.col("q")["uid"].alias("visitor_id"),
        # aid: the signed-in user's own id, set by the site with
        # __clvtracker.setAuthId(id) (an app user id such as the Cognito sub,
        # never an email). NULL on anonymous hits.
        F.expr("nullif(q['aid'], '')").alias("user_id"),
        F.col("q")["p"].alias("path"),
        F.col("q")["ref"].alias("referrer"),
        # The beacon carries its own millisecond timestamp (t); TRY_CAST so a
        # malformed value becomes NULL instead of failing the read.
        F.expr("timestamp_millis(TRY_CAST(q['t'] AS BIGINT))").alias("event_ts"),
        F.expr("to_date(timestamp_millis(TRY_CAST(q['t'] AS BIGINT)))").alias("day"),
        F.col("is_bot"),
        F.col("bot_name"),
        F.col("is_datacenter"),
    ).where(F.col("event").isNotNull() & (F.col("event") != ""))

    # person_id: one person per signed-in user on every browser. A hit with
    # a user_id is that user's. A hit with none belongs to the user of its
    # session when the session has exactly one, else to the user of its
    # browser when the browser has exactly one (in the past or the future).
    # A shared browser (two or more users) keeps its anonymous hits apart:
    # their person is the browser id, as for a visitor who never signs in.
    known = events.where(F.col("user_id").isNotNull())
    by_session = known.groupBy("session_id").agg(
        F.countDistinct("user_id").alias("_ns"), F.max("user_id").alias("_us"))
    by_browser = known.groupBy("visitor_id").agg(
        F.countDistinct("user_id").alias("_nb"), F.max("user_id").alias("_ub"))
    events = (
        events.join(by_session, "session_id", "left")
        .join(by_browser, "visitor_id", "left")
        .withColumn("person_id", F.coalesce(
            F.col("user_id"),
            F.when(F.col("_ns") == 1, F.col("_us")),
            F.when(F.col("_nb") == 1, F.col("_ub")),
            F.col("visitor_id"),
        ))
        .drop("_ns", "_us", "_nb", "_ub")
    )

    return {"default": events}
```

Wire that file in, then add a SQL rollup that reads the parsed events:

```bash
# 3. Point the transform at the Python file and feed it the logs source.
bin/clavesa node edit analytics events \
  --set "language=python" \
  --set "python=file(transforms/parse_beacon.py)"
bin/clavesa source attach analytics cflogs --to events --as logs

# 4. A daily rollup over the parsed events.
bin/clavesa node add analytics --type transform --name daily
bin/clavesa node edit analytics daily --set "sql=
  SELECT
    day,
    COUNT(DISTINCT session_id) AS sessions,
    COUNT(DISTINCT visitor_id) AS visitors,
    COUNT(*)                   AS events,
    COUNT(DISTINCT CASE WHEN referrer IS NOT NULL AND referrer <> ''
                        THEN session_id END) AS referred_sessions
  FROM events
  WHERE NOT is_bot
  GROUP BY day
  ORDER BY day"
bin/clavesa node connect analytics --from events --to daily --input events

# 5. Run it.
bin/clavesa pipeline run analytics
```

```
NODE    TYPE       STATUS  OUTPUT
events  transform  ok      clavesa_<workspace>__analytics.events
daily   transform  ok      clavesa_<workspace>__analytics.daily
```

## What you should see

- `pipeline run` reports both `events` and `daily` as `ok`.
- `/` (Catalog) shows the two tables under `clavesa_<workspace>__analytics`.
- Click `events`: one row per beacon hit, with `event` / `session_id` / `path` / `referrer` decoded out of the query string (no `%2F` noise — the double-decode worked).
- Ad-hoc queries answer the GA-style questions directly:

```bash
# Top pages
bin/clavesa query "SELECT path, COUNT(*) AS views
  FROM clavesa_<workspace>__analytics.events
  GROUP BY path ORDER BY views DESC LIMIT 10"

# Top referrers (external only)
bin/clavesa query "SELECT referrer, COUNT(*) AS hits
  FROM clavesa_<workspace>__analytics.events
  WHERE referrer IS NOT NULL AND referrer <> ''
  GROUP BY referrer ORDER BY hits DESC LIMIT 10"
```

Counts are your own traffic, so there are no fixed numbers to match here — the [verify gate](../../scripts/verify-cookbook.sh) asserts exact counts against a synthetic log fixture instead.

## Known users

A site with sign-in can link its signed-in users to their browsers. Then one user on a phone and a laptop counts as one person, and a segment can use the app's own facts about its users, such as the plan.

**1. Tell the tracker who signed in.** Pass your app's own user id (for example the Cognito `sub`), never an email address or a name. The id is kept in memory only, so call it on each authed app load as well as at sign-in, and clear it at sign-out:

```js
window.__clvtracker?.setAuthId(user.sub);   // signed in (each authed app load)
window.__clvtracker?.setAuthId(null);       // signed out, before the session is removed
```

Every beacon after that carries `aid`, and each call with an id sends one `auth` event: the Segments page's **Signed in**.

**2. The pipeline already keeps it.** `parse_beacon.py` above keeps `aid` as `user_id` and gives every row a `person_id`: the user where it is known, else the browser. A hit with no `aid` belongs to its session's user, else to its browser's user when the browser has only one user. A browser with two or more users (a shared computer) keeps its anonymous hits apart. Add the table of which browser was seen with which user:

```bash
bin/clavesa node add analytics --type transform --name dim_identity
bin/clavesa node edit analytics dim_identity --set "sql=
  SELECT visitor_id AS uid, user_id,
         MIN(event_ts) AS first_seen, MAX(event_ts) AS last_seen
  FROM events
  WHERE user_id IS NOT NULL
  GROUP BY visitor_id, user_id"
bin/clavesa node connect analytics --from events --to dim_identity --input events
```

**3. Your app's users.** Export one JSON line per user from your user store (`user_id`, `plan`, `plan_since`), for example nightly before the pipeline runs, to a prefix of your own bucket, and read it as an ordinary source:

```bash
# users.jsonl: {"user_id": "8f1c...", "plan": "paid", "plan_since": "2026-11-02"}
bin/clavesa source register users --from s3://your-bucket/users/ --format json

bin/clavesa node add analytics --type transform --name dim_user
bin/clavesa node edit analytics dim_user --set "sql=
  SELECT CAST(user_id AS STRING) AS user_id, CAST(plan AS STRING) AS plan,
         CAST(plan_since AS DATE) AS plan_since
  FROM users"
bin/clavesa source attach analytics users --to dim_user --as users
bin/clavesa pipeline run analytics
```

**4. Segments over people.** Turn segments on with `"segments": {}` in the workspace's `clavesa.json`, then map the events table with its person column and the user store (or do the same in **Segments > Choose a table**):

```bash
bin/clavesa segments map clavesa_<workspace>__analytics.events \
  --visitor visitor_id --session session_id --time event_ts \
  --page path --event event --person person_id \
  --users-table clavesa_<workspace>__analytics.dim_user \
  --users-user user_id --users-plan plan
```

On the Segments page (`bin/clavesa ui`, **Segments**) the switch **Visitors | People** now offers People. A person is a known user: a signed-in user on all of their browsers. A browser that never signed in is counted under Visitors only, never as a person. People counts the known users with a visit in the range. A user of `dim_user` with no visit in the range is not counted as a person, but a segment still finds it: **Plan is paid** and **Not signed in** over the last 30 days shows the paying customers who went quiet under "Not counted: N matching accounts with no visit in this range" (`no_visit` in the CLI's `--json`). From the CLI:

```bash
bin/clavesa segments count --source map-events --scope people --days 30 \
  --segment '{"conditions":[{"kind":"attr","field":"plan","values":["paid"]},{"kind":"signed_in","not":true}]}'
```

Logging out clears the id, so the visits after it are not linked; the visits before it stay linked.

## Bots and scanners

A new site's first visitors are mostly not people. On the launch day of one site built with this recipe, 22 of its 30 sessions came from cloud VMs: scanners with an ordinary browser agent, one page view each, several in the same minute. No user-agent rule sees them; their IP and the shape of their session do.

`parse_beacon.py` calls `flag_bots` from `clavesa_bots`, which ships in the runner image, so every pipeline has the same classifier and no site keeps its own copy. It adds three columns and drops no row:

- `bot_name`: empty for a person, else what the request is: a named crawler (`Googlebot`, `ClaudeBot`), `headless browser`, `old browser`, `no user agent`, `HTTP library`, `Scanner` (a scanner that names itself) or `datacenter`.
- `is_bot`: `bot_name` is not empty. The human numbers filter on it, as `daily` does; the bot rows stay for the crawler story.
- `is_datacenter`: the client IP is in a hosting or cloud range. The IP itself is read for the check and never kept.

The user-agent rules catch named crawlers, automation that names itself (headless, Playwright, Puppeteer, Selenium), Playwright's iPhone descriptors (a Safari version that no real iPhone sends with that iOS version), agents that name no browser engine, a forged old Edge (`Edge/<n>` beside Chrome newer than 70: EdgeHTML ended at Chrome/70), and a Chrome version with two parts (`Chrome/131.0`: every Chromium browser writes four). With `webdriver=`, a session whose browser reported `navigator.webdriver` (set by WebDriver, Playwright and Puppeteer) is a headless browser. The tracker sends nothing for such a browser unless a test opts in with `window.__TRACKER_TEST__ = true`, and then every beacon carries `wd=1`, so the opted-in run is still no visitor. These are bots from any IP. So is a session that loaded no page (`no page load`): no `session_start`, no `pageview` and only `session_end`, `lcp`, `cls`, `view` or `displayed`, the beacons a page sends by itself as it closes. An app resumed after its session timed out sends its own events and stays a person.

A datacenter IP alone is not a bot when the transform gives the session: consumer VPNs and corporate proxies leave from hosting ranges, and the people behind them are real. With `session=` and `event=` it needs a second signal: Chrome older than 100 on that hit, or a session that saw at most one page view and sent no `click`, `scroll` or `inp`, or, with `viewport=`, a session whose window is a headless driver's default (Puppeteer's 800x600, Playwright's 1280x720) whatever it did. That is why this recipe passes the session, event, viewport and webdriver columns. A person at home with a 1280x720 window stays a person: the size counts only from a datacenter IP. A site whose own events also mean a person was there passes them on:

```python
beacons = flag_bots(..., interaction_events=("filter", "day"))
```

Pass only events that need a person's input: a click, a key, a tap. An event that fires on load or on a timer with no input (a "the page was seen" event, a link check that runs by itself) is sent by a scanner too, so it lets the scanner through as a person.

The verdict is per session. When one hit of a session is a headless browser, every hit of that session is a headless browser, so a session is never counted both as a bot and as a person. Other user-agent verdicts (no user agent, an old Chrome from a datacenter IP) stay on their own hit. A row with no session (a page request, not a beacon) has no second signal, so a datacenter IP alone makes it a bot.

The IP ranges are a datacenter list (X4BNet, without Apple's iCloud Private Relay egress) refreshed with `make datacenter-ranges` in the clavesa repo and shipped in each release.

Your own test runs are the other half. A headless run of your site that does not test the beacons sets `window.__PRERENDER__` in an init script, and the tracker sends nothing ([web-tracker](../../web-tracker/README.md#enabled)). A run that does test the beacons tags its user agent with a token of its own, and the transform passes the token on:

```python
beacons = flag_bots(..., extra_tokens=("my-site-check",))
```

A pipeline with no client IP passes `ip=None`. One that leaves out `session=` and `event=` (they default to None) gets the simpler rule, every hit from a datacenter IP is a bot, and the run prints a warning line that says how to pass them; the user-agent rules always apply.

## Going further

This recipe stops at parsed events + a daily rollup. The clavesa.dev analytics build layers more on the same shape, each an add-on transform or reference-data lookup:

- **Geography** — an IP→country lookup (DB-IP ranges) for a per-country breakdown / world map, keeping only the 2-letter code so no raw IP is stored.
- **Conversion funnels + click-through rate** — the tracker already emits `view` / `displayed` / `click` for every `data-track` element, so this is pure aggregation: group by the `data-track` name for a per-element click-through rate, or roll up `sessions → saw a CTA → clicked` for a funnel. No extra instrumentation.

Geo needs external reference data (DB-IP); the funnel and CTR are just SQL over the events the tracker already sends. The [clavesa source](https://github.com/vesahyp/clavesa) has the full implementation if you want to grow into it.

## Troubleshooting

**Every row is `NULL` / the run reads zero events.** Check the `--read-option`s. CloudFront logs have **no header row** (`header=false`) and lead with `#Version` / `#Fields` lines that must be skipped (`comment=#`). Without `comment=#`, Spark treats the `#Fields` line as data and the column positions shift.

**`path` / `referrer` come out as `%2F` or `https%3A%2F%2F…`.** That's a single decode where two are needed. The values are double-encoded (tracker + CloudFront); `parse_qs` handles one layer and the `unquote` in `_parse_qs` handles the other — make sure both are present.

**`events` is empty but the logs clearly have `/t.gif` hits.** The stem filter is exact: `_c7 == "/t.gif"`. If you served the pixel at a different path, match it. Confirm the beacon requests actually reached CloudFront (a `/t.gif` served from browser cache never hits the edge, so add `Cache-Control: no-store` on the pixel).

**Column positions look wrong.** Field order is fixed by CloudFront's standard-log spec; this recipe reads `_c0` date, `_c1` time, `_c7` cs-uri-stem, `_c11` cs-uri-query. If your fields differ you're likely on **real-time** logs (a different, configurable schema) rather than **standard** logs.

## See also

- [python-transform](python-transform.md) — the `language = "python"` contract the parser uses.
- [s3-bulk-ingest](s3-bulk-ingest.md) — the `s3://` source mechanics under `source register`.
- [scheduled-rollup](scheduled-rollup.md) — run this `daily` rollup on a cron so the tables stay fresh.
- [main README quick-start](../../README.md#quick-start) — the on-ramp if you're new.
