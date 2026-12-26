# Changelog

User-visible changes only. Implementation rationale lives in commit messages
(`git log <hash>` for any line below). Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions track
`ModuleVersion` in `internal/service/version.go`, which is the `?ref=vX.Y.Z`
git tag workspace `.tf` pins against.

**Release rule:** every `ModuleVersion` bump needs a CHANGELOG entry, an
annotated tag pushed to origin, and green tests + `terraform validate`. See
`CLAUDE.md` "Releasing a new module version".

## [Unreleased]

## [v2.36.0] — 2026-12-26

### Changed

- `clavesa pipeline run` exits non-zero when the publish to the hosted UI at its end fails or is incomplete (a query failed, or time ran out), and names what is missing. The parts that finished are still published, and the run's own record and `--json` output keep the pipeline's result. `clavesa workspace summary --publish` and `--out` do the same, with the list in `published.incomplete`. Before, such a run printed one line or nothing and exited 0. What the 2 MB cap or the 50-value limit leaves out is still only a note.
- The hosted publish takes about half the time: it sends four queries at once, and the local query worker rebuilds a table's file list in 4 Spark tasks, not 50. A workspace with 127 queries went from 166 s to 80 s on a loaded Mac. Every query on a local warehouse gains from the second part.
- The time limit of the publish grows with its work: 180 s plus 10 s per query, not 180 s for all.
- On a phone, a heatmap's row labels stand above their cells, so each cell is at least 24 by 28 px; a heatmap with more columns than fit (24 hours) scrolls inside its card. A tap marks the cell with a white frame and shows its column and value beside the row's label as well as under the grid. A second tap keeps it. A cell with no row says "none", not 0.

### Fixed

- Two Search Console inputs with the same alias in one pipeline are refused by `source attach`, `pipeline orchestration sync` and `pipeline run`, with both inputs named. They shared one last imported day, so the second skipped its history without an error. The same holds for two S3 sources with partitions, for one of each, and for one such source read by two transforms under one alias. If a pipeline of yours has that setup, first run `clavesa source detach <pipeline> --to <transform> --as <alias>` for one of the inputs, then `source attach` it with another `--as`, and use that name in its code. The input then starts again from the source's `--start-from`, so with an `append` output the rows of an S3 source that are already loaded come in a second time: empty the output first, or set `--start-from` to the last partition that is loaded (reading starts after it). Search Console days are replaced, not added. When both inputs are the same S3 source, let the second transform read the first one's output instead (`node connect`): in the cloud each new file reaches only one transform, also under two aliases.
- A dashboard filter with a long list can be used on a small screen: the open list stays inside the screen and scrolls. Before, the last options could lie below the screen edge, out of reach.

## [v2.35.2] — 2026-12-22

### Fixed

- A dashboard's `select` filter works in the hosted UI of a local-warehouse workspace (ADR-036). `workspace summary --publish` and the publish after a local run now carry each filter's option list and every dataset's result per option value (the first 50 values, one filter varied at a time). Before, the option query answered 403, so the picker listed the default only, and a link with another value showed the default's numbers. A selection that is not published now says so. An own copy of the hosted UI needs `make hosted-plan`, `make hosted-apply` and `make hosted-deploy-spa`; until then its pickers stay as they were.
- A dashboard filter value may hold letters and digits of any script and a middle dot (`shop · app`, `Jyväskylä`), in every UI and with `--param`. Before, picking one answered 400. Quotes, backslashes, semicolons, `$` and braces are still refused.

## [v2.35.1] — 2026-12-21

### Fixed

- A table with a binary column shows its first rows on the local table page and in the hosted sample rows. v2.35.0 fixed the preview and `clavesa query --json`, but the warm query worker that serves the table page and the publish still failed with "'Column' object is not callable".

## [v2.35.0] — 2026-12-21

### Changed

- The Workspaces page shows each workspace's health only (status, last run, runs in 14 days, the run strip, cloud cost) and no widget of any workspace (ADR-046). A workspace's headline widgets stay on its own overview.
- One navigation in `clavesa ui`, `clavesa ui --workspaces` and the hosted UI, the same on a phone (ADR-046): Overview, Inputs, Pipelines, Outputs and Dashboards, then a More list (Segments, Notebooks, Query, Credentials, Runner, Unity Catalog, Bundles). The page titles say Inputs (the source registry) and Outputs (the catalog).
- The hosted UI shows a local-warehouse workspace's Inputs (the source registry, URLs without query strings or user info, never a credential), lineage, notebooks and runner requirements, and for each output table its size, row count and first 20 rows as the last publish read them (ADR-046 point 4). `workspace summary --publish` carries them; the cap drops notebooks first, then the rows.
- Outputs lists the size and row count of each local table.
- A phone Steps view of a pipeline (ADR-046 point 5): its steps in order, each with its inputs, its output and its rows; a tap opens the step's SQL or Python, read-only. In the local and the hosted UI.

- The hosted UI has no "Site usage" page and no `/api/stats` any more (ADR-046 point 6): clavesa shows no data of its own kind. The hosted UI's usage is the `hosted-ui` dashboard of the site-traffic workspace, at `/w/site-traffic/dashboards/hosted-ui`.

### Added

- Source kind `workspace` (ADR-046 point 7): an output table of another workspace, read in place. `clavesa source register <name> --workspace-name <producer> --table <schema>.<table>`, or "Another workspace's table" in the Inputs form. The producer is found in the workspaces root: `workspaces_root` in clavesa.json, `$CLAVESA_WORKSPACES_ROOT`, or the directory of `clavesa ui --workspaces`. A local run mounts the producer's table read-only; a cloud pipeline reads its Glue table, and the generated IAM grants that Glue table and only that table's own S3 location (GetObject under it, ListBucket with an `s3:prefix` condition), never the producer's whole bucket; the location is read from the Glue table at plan time, so the producer must have deployed and run first. Inputs shows when the producer last wrote the table, the producer's table page shows "Read by", and lineage names the producing workspace; `workspace summary --publish` carries both to the hosted UI. New `GET /read-by`. Cookbook: `docs/cookbook/read-another-workspace.md`.
- `clavesa workspace summary --out <file>` writes what `--publish` would upload to a file and uploads nothing; `make hosted-local` serves such files.

### Fixed

- An http source's download errors and its temporary file name show the URL without query string, fragment and user info. A failed fetch put the full URL, key and all, into the run's error, which the published summary and the run log carry.
- `workspace summary --publish` and the cloud tree copy leave `workspaces_root` out of the published `clavesa.json`, and the hosted UI answers "Read by" from the published `.clavesa/read-by.json` only. A published root, a path on the Mac, could point the hosted reader at the other opened workspaces.
- The hosted home page and a workspace's overview get each stored summary without its drill-down (`GET /api/workspaces`, `GET /api/workspace/summary`). The browser never read it; the drill pages are answered on the server. With step code, notebooks and sample rows in the drill, each card could have downloaded up to 2 MB.
- The hosted copy of a pipeline's `.tf` files carries every http(s) URL without its query string, fragment and user info. An attached http source wrote its full URL, key and all, into `orchestration.tf`, which `workspace summary --publish` and the cloud tree copy published as it was. The deployed pipeline keeps the full URL.
- A table with a binary column (a sketch such as an HLL) shows its rows: the table page sample, `clavesa query --json`, the notebook and the published sample rows give the bytes as base64. Before, the sample failed with 500 "Unsupported UTF-8 sequence length".
- `clavesa ui --workspaces <dir>` serves a workspace that is a symlink under `<dir>`, at its real path, so one root of links can gather workspaces from different repositories. A workspace reached through a symlink uses the same local metastore as its real path.

## [v2.34.8] — 2026-12-21

### Fixed

- `workspace summary --publish` now carries the `.clavesa/maps/*.geojson` files, so a `region_map` draws in the hosted UI. v2.34.7 left them out and the hosted map answered 404.

## [v2.34.7] — 2026-12-21

### Added

- Widget type `sparkline`, a stat tile with its trend. The number is the sum (or with `"aggregate": "last"` the last value) of `value_field`, drawn over `x_field`; optional `compare_field` shows the percent change against a column your SQL computes. Cookbook: `docs/cookbook/dashboards.md`.
- Widget type `heatmap`, a value per cell of two categories (`x_field` columns, `y_field` rows, `value_field`), in the order of the rows; whole-number axes fill their range. A tap names the cell. Cookbook: `docs/cookbook/dashboards.md`, with a weekday by hour query.
- Widget type `funnel`. A step per row in row order (`x_field`, `value_field`), or with two or more `series_fields` a funnel per row over those columns. Each step shows its count and its share of the first and of the previous step. Cookbook: `docs/cookbook/dashboards.md`.
- Widget type `region_map`, a choropleth over the workspace's own GeoJSON (`.clavesa/maps/<map>.geojson`), matched on a feature property (`region_key`, default `name`). New `GET /dashboards/maps/<map>`; the hosted summary carries the map files. Cookbook: `docs/cookbook/dashboards.md`.

## [v2.34.6] — 2026-12-20

### Added

- **Headlines** (ADR-045): a dashboard widget takes `"headline": true`. The Workspaces page (the hosted home page and `clavesa ui --workspaces`) and each workspace's overview draw a workspace's headline widgets, the first four, charts first; a tap opens the dashboard. New `GET /dashboards/headlines` and `clavesa dashboards headlines [--json]`. The slug `headlines` is no longer valid for a dashboard.
- Search Console recipe: "One domain property, several sites", each site's workspace reads the domain property and keeps its own host's rows in SQL.
- Hosted UI: `make hosted-ws-check WS=<name>` opens one workspace on the deployed site as an admin on an iPhone 16; `make hosted-home-check` checks the home page and its headlines as an admin and as a viewer of some workspaces only.

### Changed

- The hosted snapshot of a local workspace runs the datasets of headline widgets first, and its time budget is 180 s (was 60 s). A site workspace with three dashboards over two pipelines ran out at 60 s and left headline datasets out (ADR-036, update 2026-12-20).

### Fixed

- The hosted UI answers `GET /dashboards/headlines` of a local workspace that publishes no dashboard results with an empty list, not 403.
- Docs: the Search Console recipe has the two steps that put a local workspace on the hosted UI (the registry entry and `workspace hosted enable --snapshot`). Without them the hosted UI did not list the workspace.

## [v2.34.5] — 2026-12-19

### Added

- **Google Search Console source** (`--kind search-console`). Clicks, impressions, click-through rate and average position per day, by query, page, country and device. The first run imports the 16 months the API keeps, later runs only the new final days. One table with a `grain` column (`site`, `page`, `country`, `device`, `query`): Google drops the rare queries it anonymizes from rows grouped by query, and also from rows that combine page with country or device, so the site, page, country and device grains each keep the complete totals and the query grain shows the hidden share. Each run replaces the days it read in an append output (Delta `replaceWhere` on `date`), so `pipeline run --force` re-imports from `start_from` without doubling rows. When Google's load quota runs out during a long first import, the run keeps the complete days and the next run continues. Recipe: `docs/cookbook/search-console.md`, with a chart dashboard; `make gsc-web-check` compares a few days with the Search Console web page.
- **`google-oauth` credential and `clavesa credential connect-google <name>`**: one Google consent in the browser, the refresh token to a gitignored file or to Secrets Manager (`--store aws`). The Credentials page has the same Connect Google button.
- `clavesa source add` is an alias of `clavesa source register`, and `clavesa credential add` of `clavesa credential register`.
- `clavesa credential delete` (and the Credentials page) says when the credential's Secrets Manager secret stays in AWS, with the command that deletes it.
- **Horizontal bars** on dashboards: `"horizontal": true` on a `bar` widget puts the labels on the y axis, for ranked lists with long labels such as top queries and top pages. The widget editor has the same checkbox.
- `make dashboard-shots BASE_URL=… SLUG=…`: desktop and iPhone 16 screenshots of one dashboard, failing on an empty or failed widget or a console error.

### Fixed

- **`clavesa ui` refuses changes from other web pages.** A POST, PUT, PATCH or DELETE whose `Origin` is not the server's own page gets 403, so a page on another site can no longer change a workspace through the local server. Requests with no `Origin` (curl, scripts) still pass; `CLAVESA_UI_ALLOWED_ORIGINS` adds origins (`make dev` sets the Vite one).
- **`clavesa ui` listens on 127.0.0.1 by default**, also for `CLAVESA_ADDR=:<port>`; it listened on every interface. Only an explicit host (`0.0.0.0:8080`, a LAN address) listens elsewhere. Every request must name an allowed `Host` (localhost, 127.0.0.1, ::1, the hosts of the allowed origins), so a DNS rebinding page is refused, reads included.
- A source credential with an `env:` or `file:` secret can be attached in a workspace whose warehouse is local. It was refused at attach time because a transform with no `compute` counts as cloud. `pipeline deploy` and `clavesa deploy` still refuse it.
- A `file:` secret with a workspace-relative path is found inside the runner container. The runner looked for it relative to the container's working directory.

## [v2.34.4] — 2026-12-19

- **`flag_bots`: a session that loaded no page is `no page load`.** With `session=` and `event=`, a session with no `session_start`, no `pageview` and only `session_end`, `lcp`, `cls`, `view` or `displayed` (`NO_VISIT_EVENTS`) is a bot named `no page load`, from any IP. A Playwright check's unload beacons on kirja.tienoo.com and a tab closed the day after it was opened looked like that and counted as visitors. Any other event keeps the session a person, so an app resumed after its session timed out still counts. On the sites' data of 2026-12-19: clavesa.dev 1 session and no visitor-day, omatienoo 7 sessions and 4 visitor-days, kuuntele 1 session and 1 visitor-day; tennis-courts and podbay unchanged.
- **Datacenter ranges: hand extras beside the X4BNet list.** `scripts/datacenter-ranges.py` adds `EXTRA_CIDRS`, each with its whois source; the first is EGIHosting's 172.120.0.0/15. The list is refreshed from X4BNet in the same run.

- **Tracker: an automated browser sends nothing.** When `navigator.webdriver` is true (WebDriver, Playwright, Puppeteer), `tracker.js` is off as with `enabled: false`, on every site and with no site code, so a screenshot run or a check against the live site is never a visit. Playwright's `devices["iPhone 16"]` sends the same user agent as a real iPhone, so nothing else tells such a run apart. A test that must prove the tracker works sets `window.__TRACKER_TEST__ = true` in an init script; its beacons then each carry `wd=1` (v2.34.3 sent it on `session_start` only), and `flag_bots(..., webdriver=)` makes the whole session a `headless browser`, also when the run closes before `session_start` leaves. Sites pick it up when they deploy the new `tracker.js`; their pipelines need no change.

- **Segments, People: the accounts not seen are a count, and the member list is paged on the server.** Under the members with a visit, one line says how many more match, for example "75 more match but have not signed in since 2026-12-13, when sign-in tracking began". It opens to nothing: the page and the API no longer list those accounts (`clavesa segments members` still does). The members with a visit come 50 at a time, sorted by the server, with Previous and Next; a segment of millions sends 50 rows to the browser. In the API: `members_sort`, `members_page` and `members_limit` (at most 5,000) on a v2 query with `members: true`; the answer adds `offset` and `sort`. Download CSV holds up to 5,000 members with a visit, in the order on screen, and names the CLI command for all of them. Deploy the hosted Lambda before the SPA: an older Lambda ignores the page fields and sends every member.
- **Segments, People: the accounts with no visit are folded, and the line says what "no visit" means.** The member list shows the members with a visit; the rest are one line under it (a count only, see above). The answer carries `sign_in_start`, the day of the first sign-in in the data. When it is inside the range, the line reads "75 accounts not seen signed in since 2026-12-13, when sign-in tracking began" (such an account may have come before that day, anonymously); the size's "Not counted" line and `clavesa segments` / `segments members` use the same words.

## [v2.34.3] — 2026-12-17

- **Tracker: `scroll` needs a person's input.** `tracker.js` sends a `scroll` event only after the page got a wheel, touch, key or press (a trusted one, not a script's `dispatchEvent`). The browser's own scroll on load (a link to `https://example.com/#setup` jumps to the anchor) or a restored position sent `scroll` before, and `flag_bots` counts `scroll` as a person, so a headless datacenter session opened on an anchor passed as a visitor. `session_end` still reports the depth that was on screen. Sites pick it up when they deploy the new `tracker.js`.
- **`flag_bots`: a forged old Edge is a bot.** A user agent with EdgeHTML's `Edge/<n>` token beside Chrome newer than 70 is a `headless browser` from any IP: EdgeHTML ended at Chrome/70, so no real browser sends that pair (Puppeteer on clavesa.dev and tennis-courts did). Chromium Edge (`Edg/`) and Edge on iOS and Android are unchanged.
- **`flag_bots(..., viewport=)`: a headless driver's window from a datacenter is a bot.** An optional column with the window as `<vw>x<vh>` (the tracker's `vw` and `vh` on `session_start`). With `session=`, a datacenter session whose window is 800x600 (Puppeteer) or 1280x720 (Playwright) is a bot even when it clicks or scrolls. The same window from a home IP stays a person. The cloudfront-web-analytics recipe passes it. Needs `session=` and `event=`.
- **Tracker: `wd=1` on `session_start` when `navigator.webdriver` is true.** WebDriver, Playwright and Puppeteer set it. `flag_bots(..., webdriver=)` reads the column and makes the whole session a `headless browser`, from any IP. The recipe passes it.
- **`flag_bots`: a two-part Chrome version is a bot.** `Chrome/131.0` with no third part is a `headless browser` from any IP: Chrome and every Chromium browser write four parts.
- **Tracker: a script's click is no click.** `tracker.js` ignores a click event that is not trusted (`el.click()` or `dispatchEvent` from a script), as it does for the inputs that open `scroll`.
- **`email_click` is no longer an interaction event.** The tracker sends it at init when the URL has `?em=`, with no input, so a scanner that fetches a campaign link sends it too. `INTERACTION_EVENTS` is now `click`, `scroll` and `inp`; a datacenter session whose only sign of a person was `email_click` is a bot again.
- **Cookbook: `sid=` with no value is no session.** The cloudfront-web-analytics recipe reads the session with `nullif(q['sid'], '')`, as it does `aid`.
- **`flag_bots`: an empty session id is no session.** With `session=`, a row whose session is `""` (tennis parses `sid=` with `keep_blank_values`) gets the v2.34.0 rule, as a null session does. Before, all such rows of every day were one session.
- **`flag_bots`: only automation spreads to the whole session.** With `session=`, one `headless browser` hit makes every hit of its session a `headless browser`, so each session has one `bot_name`. A missing user agent or an old Chrome from a datacenter IP stays on its own hit and no longer makes a person's session a bot (v2.34.2 spread every bot user agent).

## [v2.34.2] — 2026-12-16

- **A session is one bot verdict** (ADR-043 update). With `flag_bots(..., session=, event=)`, when one hit of a session has a bot user agent (a Playwright run's unload beacons carry `HeadlessChrome`, for example), every hit of the session is that bot. On v2.34.1 such a session was counted as a bot and as a person.
- **A row with no session keeps the v2.34.0 rule.** With `session=`, a row whose session is null (a page request, not a beacon) has no second signal, so a datacenter IP alone makes it a bot again. On v2.34.1 such a row was never a datacenter bot (tennis-courts: 325 page fetches in 31 days).
- The cloudfront-web-analytics recipe says that `interaction_events` must not name events that fire on load or on a timer without input: a scanner sends those too.

## [v2.34.1] — 2026-12-16

- **A datacenter IP alone no longer makes a bot when the session is known** (ADR-043 update). Consumer VPNs and corporate proxies leave from hosting ranges, so `flag_bots(..., session=, event=)` needs a second signal: Chrome older than 100 on that hit, or a session with at most one page view and no `click`, `scroll`, `inp` or `email_click` (`interaction_events=` adds a site's own). Without `session=` and `event=` (the default) a datacenter IP alone stays a bot, as in v2.34.0, so no pipeline's counts move on upgrade, and the run prints a warning line that names the fix, in the run log and in the CLI output. Chrome older than 100 from a non-datacenter IP is no longer a bot. On tennis-courts' history every launch-day scanner stays a bot either way.
- **iCloud Private Relay users are no longer datacenter visitors.** About half of Apple's relay egress prefixes were in the datacenter list. `make datacenter-ranges` now cuts Apple's list out, and it refuses a list that covers more than 15% of IPv4.
- **Only `window.__PRERENDER__ === true` switches the tracker off**, so a page with an element `id="__PRERENDER__"` keeps its tracking.

## [v2.34.0] — 2026-12-16

- **One bot classifier for every web-analytics pipeline** (ADR-043). The runner image ships `clavesa_bots`: `flag_bots(df, ua="_c10", ip="_c4")` adds `bot_name`, `is_bot` and `is_datacenter` to a transform's CloudFront hits, from the user agent (named crawlers, headless and Playwright browsers, old Chrome, agents with no browser engine) and the client IP (datacenter and hosting ranges, refreshed with `make datacenter-ranges`). Bots are flagged, never dropped. The cloudfront-web-analytics recipe uses it, and its `daily` counts people only.
- **The tracker is off for a site's own headless runs.** `tracker.js` sends nothing when `window.__PRERENDER__` is set, whatever `TRACKER_CONFIG` says: a Playwright run sets the flag in an init script.

## [v2.33.1] — 2026-12-16

- **Segments: the member list's CSV never runs a formula.** A cell that starts with `=`, `+`, `-` or `@` is written with a `'` in front, on the page's Download CSV and in `clavesa segments members --csv` (ADR-042, amended).
- **Segments: a long member list is cut to fit the answer.** The page gets at most 5,000 members and at most 2.5 MB of them, so the hosted UI stays under its 6 MB response limit. A cut list says so, keeps the counts of the whole list in its heading, and gives the `clavesa segments members` command that lists every member. The CLI is never cut.

## [v2.33.0] — 2026-12-16

- **Segments: a people segment lists its members** (ADR-042). In scope People the Segments page shows a table of the known users who match the segment: the columns of the app's user store (every column but the user id, such as email and plan), the last visit and the visits in the range. The accounts with no visit in the range come last, under their own heading. Sort by any column, and Download CSV. The same list on the CLI: `clavesa segments members --source <slug> --segment <json> [--csv|--json]`, and in the API with `"members": true` on a v2 query in scope people. The hosted UI lists the same members, for the viewers of that workspace. Deploy the hosted Lambda before the SPA: an older Lambda answers 400 to `members`.

## [v2.32.3] — 2026-12-15

- **Segments: People are known users only.** In scope People a browser that never signed in counted as a person, so a site with 218 visitors and 2 signed-in accounts showed 217 people. A person is now a known user: a user id on the events (a signed-in user on all of their browsers) or a user of the app's user store. Anonymous browsers are counted under Visitors only. The users of the store with no visit stay apart, under "Not counted: N accounts with no visit in this range" (ADR-041, amended).

## [v2.32.2] — 2026-12-14

- **Segments: the no-visit line under a segment says the accounts match it.** Under a segment with conditions, such as "Plan is paid" and "Not signed in", the line is now "Not counted: N matching accounts with no visit in this range", so a size of 0 people no longer reads as an empty segment. The docs no longer say that people are never more than visitors: a browser shared by two or more accounts is one visitor and one person per account (ADR-041).

## [v2.32.1] — 2026-12-14

- **Segments: People is never more than Visitors.** In scope People every user of the app's user store was counted as a person, also one with no visit in the range, so a site with 207 visitors and 85 mostly idle accounts showed 290 people. People in a range are now the people with a visit in it, as visitors are. A user with no visit still matches a segment such as "Plan is paid" and "Not signed in", and the page shows it apart: "Not counted: N accounts with no visit in this range" (`no_visit` in `clavesa segments count --json`). The steps, the next-step counts and the plan choices count people with a visit only (ADR-041, amended).

## [v2.32.0] — 2026-12-13

- **Known users: a signed-in user is one person on every browser, and segments count people** (ADR-041). The `cloudfront-web-analytics` recipe keeps the tracker's `aid` (set by `setAuthId`) as `user_id`, gives every event a `person_id` (the user where known, else the browser; a shared browser keeps its anonymous hits apart), and adds `dim_identity` and a `dim_user` table from the app's own user store. A segment mapping takes a Person column and the user store (Choose a table, or `clavesa segments map --person --users-table`). The Segments page then has a Visitors / People switch: in People every user of the store counts, also one with no visits, so "Plan is paid" and "Not signed in" over the last 30 days finds the paying customers who went quiet. New: the Signed in condition, the Plan attribute, `clavesa segments event-sources` and `clavesa segments count --scope people`. User ids are keyed per workspace before they leave the Mac, as browser ids are.

## [v2.31.1] — 2026-12-13

- **Segments: a failed extract query is no longer run twice.** The build of a Ready table's extract tried again without the props or `bl` column on any error, so a timeout or a permission error ran the query a second time and could give an extract with no language. It now tries again only when Spark says the column does not exist, and the run log says that the table was built without it.
- **Tracker: `bls` is gone.** `tracker.js` no longer sends `navigator.languages` on `session_start`: it went through the site's sanitizer and nothing read it. `bl` on every beacon is unchanged.

## [v2.31.0] — 2026-12-13

- **Browser language as a built-in visitor property** (ADR-040). `web-tracker/tracker.js` puts `bl` (`navigator.language`, for example `fi-FI`) on every beacon, and `bls` (`navigator.languages`, at most five) on `session_start`. Segments read `bl` beside device and country, from a `bl` column or from the event's properties, so every site with the new tracker gets it with no code of its own: "Device, country or language" filters on it, the next steps offer each language, and a segment's breakdown has visitors per browser language. Only a value shaped like a language tag is kept. In the published summary the language is stored once per visitor, so the summary grows little.
- **Segments: every event property reaches the Segments page** (ADR-039). The extract no longer keeps only the keys in `clavesa.json` `segments.props_allow`: every key of an event's properties passes, on every workspace, so a step can be filtered and split by any property with no config change (omatienoo-traffic: `lang` where `v` is `fi`, split by `v`). A `props_allow` key left in `clavesa.json` is ignored. The visitor and session ids are still keyed per workspace. The properties `uid`, `sid`, `aid` (raw ids), `t`, `e` and `p` (the event's time, name and page again) are left out, as is a value equal to the row's raw visitor or session id; `ref` is cut to its host. A row keeps at most 30 property keys, and keys and values are cut to 200 characters.

## [v2.30.0] — 2026-12-11

- **Segments on cloud workspaces, through one fixed Athena query** (ADR-038). A cloud workspace with a Ready `fact_events` table now has visitor data on the Segments page, as a local workspace has. The hosted UI reads the last 90 days (at most 50,000 rows) with one fixed query: no value of a request reaches the SQL, and the filters run in memory on the rows. The query runs under a budget, an audit record and a lease, and Athena can reuse its result within a day. A page path that arrives encoded whole (`%2Fcontact%2F`) is decoded before the path is cut, on cloud and local workspaces.
- **Hosted UI as an iPhone home-screen app.** "Add to Home Screen" gives the clavesa icon, a full-screen window with no browser bars, and a dark status bar. The top bars, the drawers and the full-height sheets stay clear of the notch and the home indicator.
- **`workspace migrate-state` works on a workspace whose lock file has a newer aws provider than the pin.** The plan step after a migration ran a plain `terraform init`, which stops with "locked provider 6.74.0 does not match configured version constraint 6.73.0" since the exact pin of HCSEC-2026-64. It now runs `terraform init -upgrade`, as deploy does.
- **Segments: a heavy "matches regex" filter can no longer hold the server.** A request stops at its 20 s limit in every count, also in the values list, the next steps and the split, and says so. A request takes at most one "matches regex" filter, of at most 100 characters, compiled once per request.
- **Segments: split a step by a property.** In a step's editor, "Split by" picks a property of its event (for example `method` of `signin`). Under the step, each value gets a bar with its visitors at that step and how many of them reach the last step ("google 7 → map 2 (29%), code 2 → map 1 (50%)"). The value is the one on the event at that step; a visitor with two values counts under both, and the page says so. One step per segment can be split; the split does not change the segment. Saved segments keep it.
- **Segments: steps can filter on event properties ("where").** In Add a step, an event with properties has a ›: it lists the values of each property with the visitors the segment keeps with each ("screen: signin 61, map 9, paywall 5"), and a tap adds "Did screen where name is signin". Each event step or condition can carry where filters, all of which must hold: is one of, is not one of, contains, does not contain, starts with, matches regex, is set, is not set. "Is one of" picks values from a list with counts; the others take text. So a funnel can be "screen where name is signin, then signin, then screen where name is map". Segments saved with the older single property filter open as "is one of".
- **Segments: a mapped table can carry event properties.** Choose a table has a Properties column (a `map<string,string>`, a JSON string or a URL query string). The Mac's extract keeps only the keys in `clavesa.json` `segments.props_allow`; every other key is dropped before anything leaves the Mac. A map column is guessed from names such as `props`, `properties`, `params` or `q`.
- **Segments: the conditions are a column of narrowing steps, and steps can be in order.** Segment A starts from All visitors; each condition is a row with its bar, its count, its share of the row before, "Alone: N" and "removes N". "Add a step" opens a sheet that lists what could come next, largest first, each with how many of the segment it keeps, before the tap. "In this order" turns 2 or 3 page and event steps into a sequence: the column is then a funnel (step 1, then step 2, then step 3), and the When chip sets the time from step 1 to the last (same session, 1 hour, 1, 7 or 30 days). Saved segments keep the order; older saved segments open as before. Segment B keeps the chips.
- **Hosted UI on a phone: the top bar has two rows.** Row 1 is the back arrow and the workspace chip, with the full workspace name. Row 2 is the full path in full words, every part a link, wrapping when it is long. The "…" button and its sheet are gone: the path is always in view. Desktop is unchanged.
- **Modules: exact provider versions.** Every embedded module now requires `hashicorp/aws` 6.73.0 exactly (and `hashicorp/time` 0.14.2 in unity-catalog), because clavesa runs `terraform init -upgrade`, which ignores the lock file. This is a pin after HashiCorp security bulletin HCSEC-2026-64 (CI breach, 2026-12-05): no init fetches a HashiCorp release newer than these. The workspace, pipeline and maintenance roots that clavesa writes also require aws 6.73.0 exactly. Before every `terraform init` (deploy, plan, destroy), clavesa now re-extracts the workspace's modules when they differ from the binary's, so an existing workspace gets the pins without `workspace upgrade`. A workspace whose committed lock has an older aws version gets 6.73.0 on its next `pipeline deploy`.
- **Segments: a When chip scopes the conditions to the same session or a time window.** After the conditions, the When chip offers Any time (the default), In the same session, and Within 1, 7 or 30 days of the first visit. The chip and the summary say the scope: "Visitors who read at least 3 pages and did url_interest in the same session: 87 of 537". In the same session needs one session in which all the conditions hold together; a window tests the conditions on the visitor's events up to that long after its first event in the range. The size, the chart and the breakdown still count the visitor's whole activity. A table with no session column offers only the time windows. Saved segments keep the scope.
- **Segments: the segment is the subject of the page.** A summary bar at the top says the segment in plain words and its size ("Visitors who came from Google and read at least 3 pages: 2 of 19 (11%)") and stays in view while the page scrolls. The conditions are compact chips under it: tap a chip to edit it, "Add condition" to add one. The chart shows the segment; "Compare with all visitors" adds all visitors as a thin grey line behind it. With no conditions the chart shows all visitors.
- **Segments: an admin can choose a table on a workspace with no visitor data.** The empty state has "Choose a table": the same list of tables and column choice as on a workspace with data. Viewers see the message as before.
- **Segments: the column choice guesses a timestamp for the time before a date.** A table with both a `day` date and an `event_ts` timestamp now gets `event_ts`, so the events of a day keep their order.
- **Segments: every table can be chosen.** In Choose a table, every table of the workspace is in one list. The guess from the column names only pre-fills the columns; where it finds no visitor or time column, a note under the name says so ("no visitor column found, choose one"). An admin picks any column for each role; each select lists all columns of the table with their types. Tables and columns are still checked against the workspace's catalog, and names with characters other than letters, digits and `_` are still refused.
- **Segments: a mapped table that the Mac does not build says why.** A local workspace with no `"segments"` block in `clavesa.json` builds no event data, so the columns an admin chose on the hosted UI were never used, with no message. The published snapshot now carries a note: `N mapped table(s) not built: clavesa.json has no "segments" block`.
- **Hosted UI: a table of a local-warehouse workspace opens.** Catalog > a table of a workspace whose data is on the Mac showed "The data of this workspace is on the Mac" only. It now shows what the Mac's snapshot holds (ADR-036): the columns and their types, the row count and the commit timeline, with when the snapshot was taken. The rows stay on the Mac, and the page says so. The table page shows the row count at the top on every workspace, and no "Create dashboard" on a read-only UI.
- **Segments: Add a note starts on the day selected on the chart.** Tap or drag to a day, then Add a note: the form opens with that day. With no day selected it still starts on the last day.

### Added

- **Segments: check how many visitors and sessions a segment matches before you commit to it** (ADR-037). A dashboard spec can name a dataset that returns one row per session (`"segments": {"dataset": "<name>"}`; the columns are in the ADR). The new Segments page (in the workspace navigation, also on the hosted UI) builds a segment from conditions on source, referrer, landing page, page visited, country, device, browser, new or returning and visits, joined with all/any and one level of groups, and shows at once a chart of its sessions per day against all sessions, its visitors and sessions as a share of all, and its top landing pages, pages, sources and countries. Compare puts two segments side by side; saved segments list with their current size. The server runs only the deployed dataset and filters its rows in memory, so no condition becomes SQL; the rows are kept 10 minutes. A local workspace with `--snapshot` publishes the dataset's rows (up to 20,000) with its snapshot. CLI: `clavesa segments sources|query|list|save|delete`. `clavesa workspace hosted upload` uploads the tree copy of a cloud workspace without a deploy, for a change to dashboards only.

### Fixed

- **A local workspace's snapshot left most dashboards out.** The snapshot had 15 seconds, and on a local warehouse each dataset is a Spark query of a few seconds, so one dashboard at most made it; the rest were left out with a note. It now has 60 seconds. Only a workspace with `--snapshot` waits for it, at the end of a run.
- **A cloud query returned at most 999 rows.** The Athena read took only the first page of results, so a dashboard widget or the Query page over a larger result was cut at 999 rows without saying so. It now reads further pages up to the row cap. `clavesa query` with no cap still reads one page.

### Changed

- **`clavesa deploy` and `clavesa workspace deploy` delete the old runner images.** Every deploy pushes a runner image of about 1.7 GB, and nothing deleted the old ones, so ECR storage grew with each deploy (GH #114). After the push, the deploy now deletes every image in the workspace's runner repository that no Lambda function (or its published versions) and no ACTIVE ECS task definition in the region uses, and keeps the newest 3 as well. An image index is kept together with the images it lists. The images are not deleted by an ECR lifecycle policy, because a pipeline that is not redeployed keeps running on an older image after `:latest` moves, and a count rule would delete it. If the deploying identity cannot read or delete (it needs `ecr:DescribeImages`, `ecr:BatchGetImage`, `ecr:BatchDeleteImage`, `lambda:ListFunctions`, `lambda:GetFunction`, `lambda:ListVersionsByFunction`, `ecs:ListTaskDefinitions` and `ecs:DescribeTaskDefinition`), or any read fails, nothing is deleted and the deploy prints a warning; the deploy itself does not fail. A workspace whose Terraform pushes its own runner (`null_resource.push_runner`) is not changed.

## [v2.29.0] — 2026-11-28

### Added

- **Clavesa reads Databricks managed tables that have catalog commits.** A Unity Catalog managed table with the `catalogManaged` feature (all managed tables get it after 2027-08-19; a team can turn it on today) keeps its newest commits in the catalog, and Delta refuses to read it by path. Clavesa now reads such a table by name through the Unity Catalog Spark connector, signed in as the workspace's service principal: a `unity-catalog` source, a table a bundle task reads, and `clavesa bundle compare` (shadow mode) with such a table as the existing table. Other managed tables are read as before, with vended credentials. The service principal needs the same grants as for any managed input (`USE CATALOG`, `USE SCHEMA`, `EXTERNAL USE SCHEMA`, `SELECT`); the preflight's input check says which way a table is read. Clavesa still does not write managed tables. The connector has no read-only mode, so a table with catalog commits is read only when the service principal cannot write it (no `MODIFY` or `ALL PRIVILEGES` on it, direct or inherited, and not its owner): the runner refuses the read otherwise, and the preflight fails with the `REVOKE`. For the replaced table of shadow mode the preflight no longer asks for `MODIFY` when it has catalog commits. Tested against an open-source Unity Catalog server 0.6.0 with authorization off and a local S3 stand-in, not against Databricks: the reads by name, the refused path read, the bundle read and the comparison ran for real; the OAuth sign-in, the privilege answers and credential vending were stand-ins, and the history copy ran in Spark, not in Databricks. A warm runner keeps the connector's sign-in for the life of its Spark session: a read with another Databricks host or client ID is refused with the fix, and a rotated secret reaches it only in a new container ([getting-started](docs/databricks/getting-started.md) step 3 has the rotation).

### Changed

- **`clavesa bundle switch` warns about the jobs that come next.** After the switch clavesa writes the tables at its own time, so a job that starts on a fixed schedule, or after the Databricks job, can read old data with no error when a clavesa run is late or fails. The printed steps get a new step 5 with the ways to start such a job, best first: a `run_job_task` at the end of the clavesa job (it starts the next job only after a successful run), a table update trigger, or a fixed later schedule with a freshness check. It names the `run_job_task`s the job already has, and names `CAN_MANAGE_RUN` only for one that starts a Databricks job (a job of the same bundle runs as its clavesa pipeline). The old steps 5 and 6 are now 6 and 7. [move-a-databricks-job](docs/cookbook/move-a-databricks-job.md#the-jobs-that-come-next) has the same, with an example.
- **The runner uses Delta Lake 4.4.1 (was 4.0.0) and carries the Unity Catalog Spark connector 0.6.0.** Both are the Spark 4.0 builds, so Spark stays 4.0.2 and the Glue client and the Kinesis connector are not changed. A table created by the new runner has the same protocol as before (reader 1, writer 7, `appendOnly`, `changeDataFeed`, `invariants`), so Athena and older Databricks runtimes read it as before. The connector's own dependencies run at the versions Spark 4.0.2 ships, not the ones its pom names: hadoop-client-runtime 3.4.1 (it names 3.4.2) and Jackson 2.18.2 (it names 2.15.0 to 2.19.2). The runner suite and the Unity Catalog test pass on them; renewing vended credentials is not tested. Takes effect on the next `clavesa deploy` (the runner image is rebuilt).

### Fixed

- **A Unity Catalog schema with more than 200 tables is listed in full.** The table list read only the first page of 200. The pipeline's Unity Catalog page showed only some tables, and `clavesa pipeline destroy` on a `--create-catalog` workspace left the others registered. The list now follows the page tokens.

- **A hosted UI refresh that waits for a finished run stores what it has before it runs out of time.** After a run ends, the refresh computes the summary again, up to 5 times, until the run is in it. It did not check the time left: on 2026-11-25 two web-traffic attempts took 91 s of the 120 s Lambda timeout. It now stores the summary it has, and logs why, when the time left cannot hold another attempt.
- **The hosted UI's daily refresh no longer times out on a workspace with an older run-history table.** A `node_runs` table that no v2.28+ runner has written to has no heap columns. The cloud reader found each missing column with a failed Athena query, again for every pipeline, every time: the failed queries per daily refresh went from 2 to 29 (ucpub 15, web-traffic 9, ucguide 3, smoke2 2). The 05:00 UTC refresh of every workspace went from 70 to 75 s to past the 120 s Lambda timeout (2026-11-24 to 26). The reader now remembers a missing column per table for an hour. The refresh also runs the workspaces at the same time, and stops a workspace that is still running 5 s before the Lambda deadline, so its failure is logged with `REFRESH_FAILED` instead of a silent timeout.
- **The warm query server stops on its own when nothing uses it.** `clavesa query` (and `clavesa ui`) start a warm Spark container (`CLAVESA_QUERY_SERVER=1`) that had no idle limit. When the CLI that started it was killed or hung, the container ran on until another clavesa command removed it (657 MB for 6 hours on 2026-11-24). The server now exits after 30 minutes without a request. A request in flight keeps it up, and the `/healthz` poll does not count as use. Set `CLAVESA_QUERY_SERVER_IDLE_SECONDS` to change the limit (`0` turns it off). The next query, or the next notebook cell in `clavesa ui`, starts a new server without an error.
- **`make verify-cookbook` removes every container it started.** The cleanup removed only the metastore container. It now removes all containers labeled with the throwaway workspace, and never a container of another workspace.

## [v2.28.1] — 2026-11-24

### Fixed

- **The `spark-class` heap fallback follows the Terraform formula.** When no heap is passed (`CLAVESA_JVM_HEAP_MB` unset), the runner used 75% of the memory (2256 MB at 3008 MB). It now uses the memory minus 1472 MB, at most 1024 MB and at least 512 MB (1024 MB at 3008 MB), as the deployed Lambda does. The fallback runs only when nothing passes a heap: `docker info` fails or the Docker VM is too small, a container started with `--memory`, or a Lambda without the heap variable (no deployed Lambda is one). Normal local runs and `--compute local` runs already pass the heap and were not affected. Set `CLAVESA_JVM_HEAP_MB` to choose another heap.
- **A Fargate task smaller than about 5.9 GB gets a smaller heap.** Its heap is 75% of its memory, but at most its memory minus `runner_memory_overhead_mb` (1472 MB). At 4 GB the heap goes from 3072 to 2624 MB, at 2 GB from 1536 to 576 MB. The default of 32 GB is not changed. Takes effect on the next `clavesa deploy`.

## [v2.28.0] — 2026-11-24

### Upgrading

- **A workspace with no `"access"` block updates in place.** `clavesa deploy` changes the runner image, the Spark heap (1536 to 1024 MB on a 3008 MB Lambda), the new `runner_timeout_seconds` variable, the state machine, the statement IDs of the hosted reader role's policy and the environment of the runs writer. It replaces or deletes nothing.
- **Adding an `"access"` block changes who can read the workspace's Glue databases.** The deploy revokes `IAM_ALLOWED_PRINCIPALS` on them and empties their default permissions for new tables, so any other IAM reader of those databases (an Athena user, a BI tool, a job outside clavesa) loses access until Lake Formation grants it. The identity that runs `clavesa deploy` must be a Lake Formation admin.

### Added

- **`runner_timeout_seconds` sets how long a Lambda run may take.** A pipeline variable (`terraform.tfvars`), 900 seconds (15 minutes) by default, 1 to 900 checked by a Terraform validation: Step Functions invokes the runner synchronously, and a synchronous Lambda invoke keeps the 15-minute maximum. Set it lower to stop a stuck run sooner. It sets the runner Lambda timeout and the Step Functions task timeout together. The S3 trigger queues follow it, so a received message stays hidden for the whole run. Longer than 15 minutes needs `compute = "fargate"`.
- **The run history and `clavesa pipeline rightsize` show the Spark heap.** The node drawer shows the heap in use after GC against `-Xmx` per run, and the right-size advice uses it where runs record it: a heap of twice the p95 heap in use after GC (at least 512 MB; set it as `runner_heap_max_mb`) plus 1472 MB outside the heap. The CLI table gains `P95 HEAP` and `HEAP` columns. Runs from older runners keep the peak-RSS advice.
- **`node_runs` records the Spark heap at the end of each node**: `heap_old_after_gc_mb` (the old generation in use after the last GC, an upper bound of the long-lived data), `heap_committed_mb` and `heap_max_mb`. Lambda's "Max Memory Used" follows the heap ceiling, not the data; compare `heap_old_after_gc_mb` with `heap_max_mb` to see what a pipeline really needs. Older rows read as null.
- **Column tags.** In a workspace with an `"access"` block in `clavesa.json`, a transform output sets `table_tag` and `column_tags`, and `clavesa deploy` applies them as Lake Formation tags under the key `clavesa_<workspace>`. A table or column with no tag is `unreviewed`, which no viewer of the hosted UI reads. New commands: `clavesa workspace access show [--json]` lists every table and its tags; `clavesa workspace access sync` tags a table that a run made after the last deploy. A tag value that `clavesa.json` does not declare stops the deploy before the apply.

### Changed

- **Small runners use Serial GC.** `spark-class` starts the Spark JVM with `-XX:+UseSerialGC` when the heap is 2 GB or less (the default heap is 1024 MB); larger heaps keep G1. On the web-traffic gold step at 3008 MB it used 264 MB less memory and ran 12% faster; the longest GC pause grows to about 0.45 s. `CLAVESA_JVM_GC=g1` or `serial` overrides the choice; do not also set a collector in `JAVA_TOOL_OPTIONS`, since the JVM refuses two. Under Serial GC `node_runs.heap_max_mb` reads a few percent under `-Xmx` (one survivor space is not counted). Takes effect on the next `clavesa deploy`.
- **The runner writes its own rows without Python workers.** `node_runs`, `runs`, `tables` and `column_stats` rows go to Spark as an Arrow table, so a run whose transforms have no Python UDF starts no `pyspark.daemon`: about 96 MB less on the web-traffic gold step. The written rows are the same (`make test-runner`, `TestSystemRows_ArrowMatchesClassic`).
- **The runner image is 68 MB smaller.** Ten jars that the Spark Connect and Kafka resolution copied in a second time under another name (hadoop-client-runtime and -api, spark-connect, snappy, lz4 and five small ones) are no longer copied. The classpath is otherwise the same.
- **`node_runs.peak_rss_mb` counts the Spark JVM.** It was the Python driver's peak alone (about 170 MB on a run whose JVM held 2 GB), so peak-RSS right-size advice could recommend far too little memory. It is now the driver's peak plus the JVM's, an upper bound since the two peaks can come at different times.
- **The runner Lambda's Spark heap is capped at `runner_heap_max_mb`, 1024 MB by default** (it was the Lambda memory minus `runner_memory_overhead_mb`: 1536 MB at 3008 MB). The JVM grows its heap toward `-Xmx` whatever the data is, so a 1536 MB heap filled the Lambda on every run: the web-traffic gold bundle peaked at 2872 to 3008 of 3008 MB for 30 days, while the heap in use after GC stayed at or below 512 MB even for a full read of its history. Expect "Max Memory Used" to fall by about 500 MB at 3008 MB. A Databricks bundle job that states its size keeps memory minus overhead as its cap. Set `runner_heap_max_mb` in a pipeline's `terraform.tfvars` to change it; `runner_memory_overhead_mb` still keeps a small Lambda inside its memory. Takes effect on the next `clavesa deploy`.
- **The hosted reader of a workspace with column tags reads by tag.** Its role gets SELECT on what is tagged `open` in place of SELECT on every table, reads no table files, Delta logs or run logs, and keeps its Athena results under its own prefix. The hosted catalog takes columns from Glue there, the snapshots card is empty, and a run's log lines show as hidden. A workspace with no `"access"` block keeps today's reader.
- **A local workspace publishes notebook outputs and dashboard values with no filter.** With `personal_data` gone, `--snapshot` no longer strips notebook outputs or hides dashboards, so check what they show before you publish.
- **The Glue schema sync is required in a workspace with column tags**: a failed sync of an output table fails the node.

### Removed

- **`"personal_data"` in `clavesa.json` `"hosted"` and in the hosted registry**, with its rules: the raw-data Deny of the reader, the gold-only row reads, the notebook output strip and the hidden dashboards. Column tags replace them for a cloud workspace. A local workspace with `--snapshot` now publishes its dashboards' widget results; one that published none lists no dashboards on the hosted site. An old `clavesa.json` with the field still loads.

## [v2.27.15] — 2026-11-21

### Changed

- **The runner Lambda's Spark heap is its memory minus `runner_memory_overhead_mb`, 1472 MB by default.** Spark sizes a container as driver heap plus `memoryOverhead`; the runner Lambda now does the same, so a 3008 MB Lambda gets a 1536 MB heap (it was 75%, 2256 MB). The JVM grows its heap toward `-Xmx`, and about 1.1 GB sits outside it (metaspace, code cache, GC, threads, the Python driver and workers): a 12-node bundle at 3008 MB was killed with `Runtime.OutOfMemory` at heaps 2256 and 2148 and ran at 1536, in the same time. (Corrected: the 535 MB to spare was a local measurement; on Lambda the 1536 MB heap left 12 to 93 MB. The next release caps the heap.) Set `runner_memory_overhead_mb` in a pipeline's `terraform.tfvars` to change it; see `docs/cookbook/debugging-runs.md`. Takes effect on the next `clavesa deploy`.
- **The column stats pass reads the rows the write wrote** instead of computing the transform again (34% less stats time on the web-traffic gold bundle), and a node that read an incremental input's full snapshot (its first or a forced run) skips the pass with one log line; the next run computes it. A first run of a node over a long history no longer spends minutes on stats (702 s on one web-traffic run, which then hit the 15-minute Lambda timeout).

### Added

- **`clavesa pipeline plan|deploy` and `clavesa plan|deploy` warn when a merge output's MERGE scan bound cannot prune**: the bound columns (merge keys that are clustering columns, plus `bound_by`) are all ids such as `x_edge_request_id`, or there are none. Every run then reads the whole target table. The warning says to add `bound_by` with a date column. It never fails the command.

## [v2.27.14] — 2026-11-20

Published with `CLAVESA_SKIP_LOCAL_GATES=1`: the local gate stamps leave out untracked files, and four new files were untracked while all gates ran green; the release tree without those four files is exactly the stamped tree `6385f61`.

### Added

- **`CLAVESA_ATHENA_OUTPUT` sends Athena query results to a prefix of your choice.** Set `CLAVESA_ATHENA_OUTPUT=s3://<bucket>/<prefix>/` and every Athena query that `clavesa ui` and the CLI run (table pages, dashboards, the query editor, notebooks, backfill checks) writes its results there in place of `s3://<pipeline bucket>/athena-results/`. A role that may read only its own prefix then never reads other people's past results. The role needs `s3:PutObject`, `GetObject`, `ListBucket` and `GetBucketLocation` on the prefix. With `--workspaces` it applies to every workspace. A value that is not an `s3://<bucket>/` URI stops `clavesa ui` at start. A hosted tree copy keeps its workgroup's location, and its queries fail with a clear error while the setting is set.

### Fixed

- **Hosted UI: a workspace with visitor data keeps its dashboards on the Mac, with no failing widgets.** A local workspace the registry marks `personal_data` showed "Query failed" on every widget of every dashboard. Now the hosted site lists none of its dashboards, and a link to one shows one notice: "This dashboard holds visitor data and opens only in the local clavesa UI". `make hosted-live-check` checks both on the local workspace it walks.

- **Dashboard auto refresh shows newer data.** A refresh ran the same period again (an Athena scan with the same answer); now each refresh moves a relative period such as "Last 24 hours" to the new time, and the charts query that. `make ui-dashboard-shots` moves the clock 5 minutes on and fails if the same window is queried again.
- **A period default from the data reads only the time column.** A period control with no default took 7 days from a `current_date` filter and 24 hours from an `hour(ts)` breakdown or a table called `*_hourly`; now only an item of the outer SELECT list or GROUP BY counts (`event_hour`, `CAST(ts AS DATE)`, `date_trunc('month', ts)`), else 7 days.
- **A link with a period under an hour shows "Last 1 hour"** in the picker, the window it loads (it showed "Custom range" with `now-10m`).
- **Only charts on screen animate.** A chart off screen when its data or series change draws in its final state, and does not draw again when it is scrolled into view (all 35 charts of a long dashboard animated at once). `make ui-chart-motion` checks both.
- **With reduced motion, a widget waiting for new data dims without a fade.**

### Changed

- **Dashboard periods start at an hour, and the default fits the data.** The period picker offers the last 1 hour, 24 hours, 7, 30 and 90 days (no more 5, 15 or 30 minutes, 3 or 12 hours, or 3 days). A dashboard or link that names a period since removed opens on the nearest one left, and any window under an hour is read as an hour, with no error. A period control with no default takes one from the SQL that uses it: 24 hours for data by the hour or finer, 7 days for daily data, 90 days for weekly or monthly data, 7 days when the SQL does not say (it was 30 days). `clavesa dashboards render` uses the same rules (`make ui-time-range-check` and `TestPeriodFixture` check both against one fixture). In the editor, "From the data" is the default for a new period control. Auto refresh offers off, 5 min, 15 min and 1 hour; 30 s and 1 min are gone (each refresh runs every widget's query again) and a link that asks for them gets 5 min. `make ui-dashboard-shots` checks the period and refresh pickers.

- **Dashboard charts move.** A line or area draws in from the left in 1.5 s, bars grow from the axis in 0.4 s, and new values move the marks from where they were, with the CSS "ease" curve (the same Recharts timings as ecarbrowser's charts). A series turned off from the legend animates out and back in: a pie or donut slice shrinks away while the others widen into its room, stacked and bar + line bars shrink into the axis, a line fades out and draws in again from the left. A period or filter change keeps the old chart on screen, dimmed, while the new query runs, and then moves it to the new values (no skeleton in between). The cards rise one after another, 60 ms apart. With "reduce motion" set in the system nothing animates. `make ui-chart-motion` checks the motion frame by frame on an iPhone 16 and records a video to `.shots/motion/`; `make ui-dashboard-shots` takes its shots with reduced motion, so no shot catches a chart halfway.

### Fixed

- **The CLI's tests no longer write the developer's current workspace.** `workspace init` and `use` record the current workspace in `~/.config/clavesa/current-workspace`; parallel unit tests, the CLI integration suite, the UI new-pipeline check and the stream test each wrote the real file, which then pointed at a deleted temp directory, and a parallel test could write into another test's directory while it was being removed (an intermittent "directory not empty" failure). The parallel unit tests also shared one list of warm workers to stop, so one test could stop another's. `make test-go-race` runs the CLI package three times under the race detector.

- **Dashboard tables fit a phone.** Below 640 px, a table that does not fit its widget even with its text wrapped turns into a list: each row's first column is its title, on one line with an ellipsis when long (the full value on hover or long press), and the other columns sit under it as small name and value pairs. Nothing scrolls sideways (the smoke2 "Recent runs" table did). `make ui-dashboard-shots` fails on a table that scrolls sideways on a phone. Values that look like IDs (a run ID, a hash), judged from the value and not the column name, are set in a monospace font.

- **Dashboard x axes: no label cut off or drawn over another.** A timestamp on the x axis (`2026-11-19 10:25:11.727 UTC`) shows as `19.11 12:25` and in the hover card as `19.11.2026 12:25:11`, in the viewer's time zone when the value is UTC. One row per day at midnight shows as `19.11`, with no `00:00`. The last label of a line or bar chart is no longer cut at the right edge, and labels that would touch are dropped. `make ui-dashboard-shots` fails on a cut x label.
- **Dashboard series toggles hold up when the data changes.** When a new result leaves only series that were hidden, they show again, so a chart never goes blank. Pie and donut slices keep their colour, and stay hidden, when their values change order. Legend buttons are 44 px tall on any touch screen, an iPad included; only with a mouse or trackpad are they compact. `make ui-chart-logic-check` (part of `make test`) checks these rules.

## [v2.27.13] — 2026-11-19

### Added

- **Dashboard charts: turn a series off and on.** Every chart with more than one series (stacked bar, bar + line, pie, donut) has a legend of buttons under it. A tap hides that series (its dot goes hollow and its name is struck through), a second tap brings it back, and the last series left on cannot be hidden. The other series keep their colours. A pie or donut recomputes its shares and its total from the slices shown. On a phone each legend button is 44 px tall.

### Changed

- **Dashboard widgets redrawn.** Rounded cards with a hairline border, quieter titles, stat tiles with the value large at the foot of the tile, charts with dashed horizontal gridlines, rounded bar tops, a shaded area under a single line, 11 px tabular axis labels and a hover card that lists each series with its colour dot. Donuts show their total in the middle and pies list each slice's share. Number columns in tables are right-aligned. Loading placeholders take the shape of the widget (bars, a ring, rows or a number), and an empty widget says "No rows" with an icon. A new colour-blind-safe series palette for the dark theme, in a fixed order. `make ui-dashboard-shots` takes the shots on a phone and a desktop, `LABEL=before` / `LABEL=after` side by side, and checks the series toggles.

## [v2.27.12] — 2026-11-19

### Fixed

- **`pipeline run --compute local` on a cloud warehouse fails when a node fails.** The runner in the local docker container reports a failed node in its result instead of raising, and the CLI did not read it: the run printed `Status: SUCCEEDED`, exited 0 and wrote a SUCCEEDED run marker, while the failed node's Delta files could be in S3 with no Glue table and the nodes after it never ran. The run now exits non-zero with `pipeline failed at node "<node>": <error>`, and the run page shows it as failed at that node. The UI's cloud-local runs get the same fix.

### Changed

- **`pipeline reset` help: rebuild a large cloud pipeline with `pipeline run --compute local`**, which has no 15-minute Lambda limit.

## [v2.27.11] — 2026-11-18

### Fixed

- **A node that never consumed its upstream is no longer skipped because the upstream had nothing new.** After `pipeline reset` of downstream nodes (or a run that stopped before reaching them), the next run saw their upstream unchanged, skipped every reset node as "all upstreams skipped", and reported SUCCEEDED with their tables missing. A node now runs when one of its output tables does not exist or a change-feed input has no watermark, on local, `--compute local` and deployed runs; a doubt while checking also runs it.

## [v2.27.10] — 2026-11-18

### Fixed

- **Helper containers whose owner process died are removed.** Every metastore and warm worker carries the process that started it; when that process is gone (killed, timed out, out of memory) and nothing else of the workspace uses the container, the hourly orphan reap removes it, and so does the start of every CLI test run. A metastore kept warm on purpose (`--keep-metastore`, `CLAVESA_KEEP_METASTORE=1`) is never reaped this way.

- **A table's file count, size and row count are the whole table's, local and cloud.** In the cloud the runner wrote the last commit's numbers into the `tables` row, so a table appended to many times showed "1 file" and the last run's rows, and the small-files check judged that. The runner now records `DESCRIBE DETAIL` (numFiles, sizeInBytes) and the sum of the live files' `numRecords` (net of deletion vectors; empty when a file has no stats). The local catalog row counts rows the same way (it took the last commit's added rows). Rows a run wrote stay on the run (`node_runs.output_rows`). Older `tables` rows keep their old numbers until the table's next run.

### Changed

- **Dashboards on a phone: one widget per row, readable y axes.** Below 640 px every widget takes the full row, whatever the dashboard JSON layout says; stat tiles stay two per row. Y-axis ticks are integers when every value is an integer (a count never shows 0.5), use short units (1.2k, 3.4M) and at most two decimals, carry "%" when the widget title or field says percent, and the axis is as wide as its longest label. Stat tiles show "%" the same way and no "1 row" badge. Table text wraps, so a number column is no longer cut off at the edge. Legends never say "y": a series aliased y, x, value, line or bar is named from the expression behind it in the dataset SQL (`SUM(p.page_views) AS y` → "page views"). On a two-axis chart each axis is drawn in its series' colour. Lines are straight between points, and a line widget with fewer than 8 points draws as bars. `make ui-dashboard-shots` takes iPhone shots of every widget and checks these.
- **The Workspaces page groups the workspaces under Local and Cloud.** Each card says where it runs: `Local` and its folder (`clavesa ui --workspaces`; the hosted UI never sends a path, so its local cards have no such line), or `Cloud` and its AWS account and region. The group that holds the worst card comes first; inside a group, problems first as before.

### Security

- **Per-workspace viewers in the hosted UI (ADR-035).** A signed-in user sees only the workspaces they are a viewer of, by Cognito group (`all`, or `ws-<name>` per workspace); any other workspace answers 404 as if it did not exist, and a user in no group sees nothing. `make hosted-viewer EMAIL=<address> WS=<name>|all` sets it. Sign-in is unchanged (the SSM allowlist).

## [v2.27.9] — 2026-11-17

### Security

- **Notebooks, sources and the runner requirements in the hosted UI, read-only (parity slice 4).** The tree copy carries the source registry (URL query strings, fragments and user info removed), notebooks with their saved outputs (outputs removed in a `personal_data` workspace) and `runner-requirements.txt`. The read-only Notebook page shows cells and saved outputs with no run or edit controls, the Runner page shows the requirements without Save, and Sources has no preview (it reads the raw source, on the Mac).
- **The hosted Lambda strips notebook outputs for every workspace its registry marks `personal_data`**, when it copies the tree to its disk, whatever the workspace's own `clavesa.json` says. A notebook that does not parse is not kept.
- **The hosted UI refuses previews (`/preview/*`, `/sources/<name>/preview`) for every workspace**: they read raw sources, on the Mac.
- **Local-warehouse workspaces can show their Catalog and dashboards in the hosted UI (parity slice 5, ADR-036). Off until you turn it on per workspace:** `clavesa workspace hosted enable --url <url> --snapshot` (and `--no-snapshot`). Then the run-end publish carries the catalog listing (no paths on your machine), each table's newest snapshots and, only when `clavesa.json` says `"personal_data": false`, each dashboard dataset's result with its control defaults; capped at 2 MB, with its own 15-second budget so the run summary is always published. The Lambda answers those pages from it and runs no SQL; the pages say "As of <time>". Registry entries marked `personal_data` serve no widget result. Re-running `hosted enable` keeps `personal_data`.
- **Only a deploy writes the hosted tree copy.** Each pipeline's runs-writer role could write the whole pipeline bucket, including `_clavesa/tree/`, whose dashboard specs and translations choose the SQL the hosted reader runs. It now has an explicit Deny on `_clavesa/*`. Run `clavesa deploy` once.
- **The hosted Lambda runs a stored dashboard translation only if it is one SELECT or WITH statement** (no `;`, no UNLOAD, INSERT or DDL).
- **The hosted reader's Athena workgroup publishes its metrics**, and the hosted UI stack alarms (to `jeeves-push`) when a workspace's reads scan more than 2 GiB in an hour (workgroups in the hosted stack's own account and region).

### Added

- **Dashboards in the hosted UI for cloud workspaces (ADR-034).** The tree copy that a deploy uploads now holds the dashboard specs (`*.json` in `.clavesa/dashboards/` and `dashboards/`). The read-only server answers `POST /dashboards/query` (the one POST it allows), and runs only SQL that is exactly a dataset of a deployed spec; any other SQL is 403. `POST /data/query` stays refused. The deploy translates each dataset's SQL to Athena SQL on your machine and ships those translations in the tree copy, because the hosted Lambda cannot run the translator. A local-warehouse workspace's published summary does not carry its dashboards.

## [v2.27.8] — 2026-11-17

### Changed

- **The hosted UI has the local UI's navigation (ADR-033).** Every sidebar entry is there in read-only mode too. Query, Credentials and Runner open a page that says what to do instead (on the Mac) rather than sending you back to the workspace home. On a local-warehouse workspace, Catalog, tables, Dashboards, Notebooks, Sources, Bundles, Unity Catalog and Backfills say that the data is on the Mac instead of showing empty or failing pages.

### Fixed

- **The Catalog sends one request per table, at most six at a time.** Its cells asked for each table's snapshots twice and all at once; on a workspace with many tables in the cloud that overloaded the hosted API (503s).

- **Lake Formation grants no longer show as "must be replaced" in every plan.** The AWS provider reads a grant back with permissions its principal holds from elsewhere (the database's `IAM_ALLOWED_PRINCIPALS` ALL, an admin's own grants, ALL on a table the principal created), so plans of the hosted reader and of pipelines wanted to revoke and re-grant them. Every grant clavesa emits now ignores that read-back and is replaced only when its declared permissions change (a `terraform_data` beside it holds them). The first deploy after this adds those `terraform_data` resources and replaces nothing. Needs Terraform 1.4 or newer.

## [v2.27.7] — 2026-11-17

### Security

- **`clavesa ui` and the hosted UI read files only inside the workspace.** A `dir` or `path` request parameter could name any directory: `GET /pipeline/script?dir=/proc/self&path=environ` returned the process environment, which in the hosted Lambda holds its AWS keys. Every `dir` and `path` parameter is now resolved inside the workspace root (an absolute path outside it, `..` and symlinks that lead out answer 400), in each handler and once more for every route of the workspace API.
- **The hosted UI does not show raw rows of a workspace that holds personal data.** A registry entry with `personal_data = true` (web-traffic) answers 403 to raw file and source previews, and to table rows and column statistics of every database except gold. In the workspace, `"hosted": {"personal_data": true}` in `clavesa.json` adds an explicit Deny to the reader role on every pipeline whose schema is not gold: its objects in the pipeline bucket (tables and Delta logs) and its Glue tables. Run `clavesa workspace deploy` once.

### Fixed

- **A runner no longer puts an older schema back in Glue.** After an append with `mergeSchema`, the runner wrote the schema of the rows it had just written to the Glue table, not the table's own schema. When an older runner image ran after a newer one had added a column (node_runs `timing`), Glue lost that column and Athena refused the table with `INVALID_GLUE_SCHEMA`: the run history of the pipeline could not be read, in the CLI and in the hosted UI. The runner now syncs the table's schema after the write. Rebuild the runner image (`clavesa workspace deploy`) to get the fix; the next run of each pipeline repairs Glue.
- **The hosted reader role can read the pipelines' schedule and poller rules on every workspace.** Its `events:DescribeRule` grant named `rule/<state machine name>`, which matched only a workspace whose names share a `clavesa-<workspace>-*` prefix. It now names `<state machine>-schedule` and `<state machine>-poller`, so a paused schedule or poller shows as paused on workspaces with exact pipeline names too. Run `clavesa workspace deploy` once.

### Removed

- **The hosted reader role has no CloudTrail access.** `cloudtrail:LookupEvents` (added in v2.27.5 to say when a schedule was paused) is an account-wide read, more than one date is worth. A paused schedule now says "schedule paused" with no time, in `clavesa workspace summary` and the hosted UI, and the summary JSON has no `schedule_paused_since`. Run `clavesa workspace deploy` once to remove the grant.

- **A pipeline started by its source poller or by an upstream pipeline has an expected interval.** Before, only a `trigger_schedule` gave one, so a missed day of web-traffic (bronze polls once a day with `trigger_batch_window = "cron(10 6 * * ? *)"`, silver and gold run after it) showed nothing. Now `clavesa workspace summary` and the hosted UI expect a run per poller window when the window is an hour or longer (a one-minute poller runs only when data arrives, so it implies nothing), and in a cloud workspace a pipeline with no trigger of its own inherits the shortest interval of its upstream pipelines. The pipeline card says "Polls daily at 08:10" or "After bronze". A disabled poller rule counts as paused, and so do the pipelines after it. The summary JSON has new `trigger`, `batch_window` and `after` fields.

## [v2.27.6] — 2026-11-17

### Fixed

- **The UI and the CLI count the same days.** `clavesa workspace summary` counted runs per UTC day, and the UI per Helsinki day, so between midnight and 02:00 the 14 and 30 day run counts differed by a day. Both now use one time zone: `$CLAVESA_TIME_ZONE`, else the new `"time_zone"` key in `clavesa.json`, else the machine's local zone. `clavesa ui` shows days and times in that zone. The hosted UI takes it from `var.time_zone` in `hosted/infra` (default `Europe/Helsinki`), for both its Lambda and its pages.

## [v2.27.5] — 2026-11-16

### Fixed

- **A paused schedule says when it was paused.** The hosted card and `clavesa workspace summary` say "schedule paused since 9.11 09:21"; v2.27.4 found no time and said only "schedule paused". `clavesa workspace summary` also prints the notes (failed runs a later run fixed, paused schedules) under the status.

## [v2.27.4] — 2026-11-16

### Fixed

- **Workspace status shows each pipeline as it is now.** A failed run that a later run of the same pipeline fixed no longer makes the workspace "Needs attention": the workspace page shows it in grey ("2 failed runs in 14 days, last 12.11 13:10, later runs succeeded"). When the last finished run failed, the pipeline is "Failing" as before.
- **A paused schedule is not an overdue pipeline.** When a cloud pipeline's schedule rule is disabled, `clavesa workspace summary` and the hosted UI say "schedule paused since 9.11 09:21" in grey and give no "no run since" warning. The hosted reader role needs `events:DescribeRule` and `cloudtrail:LookupEvents` for this (run `clavesa workspace deploy` once); without them the hosted UI says what it said before.

## [v2.27.3] — 2026-11-16

### Fixed

- **`clavesa workspace deploy` no longer pushes its runner over a workspace that pins its own.** An older workspace still has `null_resource.push_runner` in its Terraform, which pushes the runner of its `runner_version` as `:latest`. The deploy then pushed the binary's own runner as `:latest` too, so the next pipeline deploy would have run a runner nobody chose. Now the deploy prints "Runner image: not pushed" for such a workspace. Workspaces of the current layout push as before.

## [v2.27.2] — 2026-11-16

### Fixed
- **Hosted UI times and counts.** Every time is Helsinki time and every date is day.month ("16.11"), the same as the CLI; chart times were UTC without a label and the Stats page wrote 11.16. Run counts and day charts are rebuilt against today, so a summary written yesterday no longer counts one day too many (kivikko showed 14 and 30 runs where `clavesa workspace summary` says 13 and 29) or labels yesterday "today". The pipeline page shows a loading bar instead of "Never run" while its runs load, and an unknown pipeline URL shows "No pipeline with this name" instead of the server's error text.
- **`clavesa workspace summary`: a failed run in the last 14 days is never OK.** The pipeline and its workspace say "warn" with "7 failed runs in 14 days, last 15.11 11:08", even when the newest run succeeded. "No run inside the expected interval" is now "no run since 9.11 07:16, expected daily" (or "never run, expected daily"). Times in reasons are Helsinki time on every machine. The hosted UI shows these verdicts and reasons from the summary, in amber or red.
- **Hosted UI workspace list.** A line at the top says "2 need attention · 8 healthy". Cards are compact (name, status, reasons, last run, runs in 14 days, cost for a cloud workspace, a 14-day strip), so ten fit in about two phone screens, and the whole card opens the workspace.
- **Hosted UI labels in plain words.** "$773.89/billion" is "$0.77 per million records", "rate(1 day)" is "Daily", a cron schedule is "Daily at 06:30" (Helsinki), no schedule is "Not scheduled by clavesa", chart tops say "max 1 run a day", "Module: v2.27.1" is "Built with clavesa v2.27.1" in read-only mode, and the phone run page is titled "Run 16.11 02:40, 31.6s" with the run ID small below.
- **Hosted UI tap targets.** Back links, breadcrumbs, sign-out, the 7d/30d/90d range, "All pipelines", the pipeline name and its arrow, and the Chart/Table toggle are at least 44 by 44 px on a phone.
- **Read-only UI on desktop** (hosted, `clavesa ui --read-only`): the sidebar has no Query, Credentials or Runner entry, and links to those pages open the workspace home.
- **Hosted UI: the Stats tab is "Site usage"**, so it is not taken for pipeline stats (it shows how the UI itself is used).

### Added
- **`make hosted-live-check`** (ADR-032 slice 9): an iPhone 16 run against the deployed hosted UI as the scripted check user (credentials from SSM at run time, tokens from the check client's admin password flow). It opens Workspaces, the Workspace, Pipeline and Run pages and `/stats`, fails on a console error, a failed API request or horizontal scroll, retries a 503 once, and saves shots to `.shots/live/`. It also asserts that the phone bottom bar is the same on all five pages (items, order, labels, links, place), that only the active item changes and shows its marker, and that pages below the top level show a back button at the top.

### Changed
- **Hosted UI on a phone: one bottom bar on every page.** Workspaces and Stats, in that order, also inside a workspace and on a run (the run page no longer covers the bar). The active item has a bar on its top edge. The Workspace, Pipeline and Run pages have a back button at the top instead of extra bottom buttons. The Pipelines page (filter, schema, compute, recent run bars) is reached through **All pipelines** beside the Pipelines heading on the workspace page.

## [v2.27.1] — 2026-11-16

### Fixed
- **`clavesa workspace hosted enable` recorded a local block for a deployed cloud workspace** when the developer's own warehouse setting was local, as it is in a fresh clone (`.clavesa/environment.json` is gitignored and defaults to local). The block now records `"kind": "cloud"` or `"kind": "local"`, and the kind no longer follows a developer's settings. `--kind cloud|local` (also `kind` in `PUT /api/workspace/hosted` and the Kind field of the Hosted UI dialog) sets it. Without it: cloud when `clavesa.json` names a remote Terraform backend or the workspace stack is deployed (`pipeline_bucket` readable from its state or `deployed.json`), else the warehouse setting. A block written before this keeps the old rule.
- **The hosted reader could not query on a Lake Formation account** ("Insufficient Lake Formation permission(s)"). The `hosted-reader` module now gives the reader role `lakeformation:GetDataAccess` and, for each database in its new `lf_databases` list, LF `DESCRIBE` on the database and `SELECT` + `DESCRIBE` on its tables. `hosted.tf` fills the list with the system database `<system_catalog>__pipelines` and the database of every deployed pipeline (read from its state), so only `hosted.tf` changes, never a pipeline's `orchestration.tf`. `clavesa deploy` applies the workspace stack once more after the pipelines when a pipeline deployed for the first time added a database. The deploying principal must be a Lake Formation data lake admin, as for a pipeline deploy; on an account that leaves the catalog to IAM the grants pass through.

## [v2.27.0] — 2026-11-16

### Added
- **Local-warehouse workspaces join the hosted UI** (ADR-032 slice 8). `clavesa workspace hosted enable --url <url>` on a local-warehouse workspace records the hosted UI's publisher role, data bucket and region (from `<url>/.well-known/clavesa.json`) and writes no `hosted.tf`: nothing is deployed. Every local `clavesa pipeline run` in such a workspace, failed or not, then ends by publishing the workspace summary through the publisher role. A failed publish is one stderr line and never changes the run's exit code or output; `--no-publish` or `CLAVESA_NO_PUBLISH=1` turns it off. The published summary carries a bounded drill-down (`drill`: the tree's `clavesa.json` and pipeline `.tf` files, the newest 50 runs, the node rows of the newest 10 runs, 20 run-timing records, the last 50 log lines of failed runs; no Mac paths), and the hosted Lambda serves a local workspace's Workspace, Pipeline and Run pages from it with the same handlers and JSON shapes as a live workspace. Routes the summary does not keep answer a JSON 404 and the pages skip them. Registry entries for local workspaces are `{name, kind: "local"}`. A local workspace's card turns amber and says "No summary from the Mac since <time>" when its summary is older than its expected interval plus a quarter. `make hosted-local SUMMARIES=<dir>` serves summary files the way the Lambda does, and `make ui-phone-shots BASE_URL=<url>` takes the phone shots against it.
- **Hosted UI tracking, error reports and a `/stats` page** (ADR-032 slice 7). The hosted index.html loads the canonical `web-tracker/tracker.js` unchanged (`spa: true`, and a `sanitize` in `hosted/static/tracker-config.js` that replaces run ids, execution ARNs, tokens and email addresses); the local `clavesa ui` loads no tracker and sends nothing. A top-level error boundary sends `error` with `type=boundary` and shows a reload screen. The distribution writes standard access logs under `ui/` (`logs_bucket_name`, `logs_prefix`). `GET /api/stats` serves the data bucket's `stats/ui.json`, drawn as charts on `/stats` (sessions, page views, top pages, devices, vitals, errors per day and the distinct errors). `make errors` prints the last 7 days of errors; `make hosted-tracking-check` proves an error beacon leaves the page.

### Fixed
- **`clavesa workspace hosted enable` on a workspace pinned to an older module version** wrote a `hosted.tf` that pointed at `.clavesa/modules/<pinned>/hosted-reader`, which does not exist before v2.26.0, so `terraform init` failed with "Unreadable module directory". `hosted.tf` now uses the hosted-reader module of the running clavesa, extracted to `.clavesa/modules/<version>/` when missing; the workspace keeps its pin, and `workspace upgrade` still re-syncs it.

## [v2.26.0] — 2026-11-15

### Added
- **Hosted read-only UI API** (ADR-032 slice 6): the `cmd/clavesa-hosted` Lambda serves the read API at https://ui.clavesa.dev behind a Cognito JWT authorizer, always read-only. It reads each cloud workspace through its reader role (15-minute credentials, the region and Athena workgroup from `deployed.json`) and keeps one summary per workspace in a private data bucket, refreshed by the workspace's run events and once a day. `GET /.well-known/clavesa.json` names the hosted UI's reader principal, event bus and publisher role.
- **`clavesa workspace hosted enable --url <url>`** reads the reader principal and event bus from `<url>/.well-known/clavesa.json`; `--reader-principal` adds extra principals.
- **`clavesa workspace summary --publish`** writes the summary to the hosted UI through its publisher role. `workspace summary` now reads fresh from Athena (no result reuse), so a run that just ended is in it.
- **`clavesa workspace summary [--json]`, `GET /api/workspace/summary` and a health card at the top of the Catalog page** (ADR-032 slice 1). One summary for a local or a cloud warehouse: a status that is the worst of a failed last run (fail), a table past its `freshness_sla` (warn) and no run inside the interval its `trigger_schedule` implies (warn); the last run and its node timings; the runs of the last 30 days with result, duration, records and compute cost; runs per day for 14 and 30 days; cost per day, 30-day total and cost per billion records; records per second; stale tables and the oldest age.
- **`clavesa ui --workspaces <dir>`: one local server for every workspace under a directory** (ADR-032 slice 2). `/` lists the workspaces (a directory with a `clavesa.json`), one card each with its health summary; `/w/<name>/` is that workspace's UI and `/w/<name>/api/` its API. `GET /api/workspaces` lists name, kind and region from the workspace files, with no AWS call. Each workspace's AWS clients use its own saved AWS profile.
- **`clavesa ui --read-only`**, in single and multi-workspace mode: the server answers 405 (`Allow: GET, HEAD`) to every method except GET and HEAD, and the UI hides the controls that change state (run, deploy, upgrade, edit, delete, create, the DAG editor, settings, backfill, reset and optimize). The SQL query editor and dashboard widget queries are POSTs and are refused too.
- **Phone layouts of the Workspaces, Workspace, Pipeline and Run pages** (ADR-032 slice 3). Below the `md` width the sidebar becomes a bottom navigation (Workspaces, this workspace, Pipelines) and every page is one column. Workspaces: one card per workspace, failing first, with its status, last run, a 14-day runs strip, freshness, a 30-day cost sparkline with the total, and when the summary was made; a workspace whose summary fails shows an error card. Workspace (`/w/<name>/`, and `/overview` in the local UI): runs per day and cost per day by pipeline for 30 days, then one card per pipeline with its last run, a duration sparkline and its stale tables. Inside a workspace of `clavesa ui --workspaces` the Catalog moves to `/catalog`; the local UI keeps it at `/`. Pipeline: duration per run coloured by result, cost per billion records per run, the phase breakdown and the recent runs. Run: the node timeline, rows in and out per node, and for a failed run the error and the last 50 log lines. The desktop layout is unchanged.
- **`make ui-phone-shots`**: iPhone 16 screenshots of the four pages, one per page (the app has one theme, dark), against `clavesa ui --workspaces ~/clavesa-workspaces --read-only` (`WS_DIR`, `WS_NAME`, `PIPELINE`, `RUN`), into `.shots/phone/`; fails on a console error or a horizontal scroll.
- **The workspace summary says what is wrong and what to do.** A pipeline whose run history cannot be read gets a `problem` (`code`, `cause`, `action`), with the raw error kept in `error`: the workspace is deployed in another region than the one it is read from (`Set AWS_REGION=…`), it is not deployed (`Run clavesa workspace deploy`), a permission is missing (named), the pipeline never ran, or the AWS credentials are missing or expired. Pipelines that share a problem are one line on the card ("5 pipelines: …"), listed in `problems`. Freshness is `freshness_state` per pipeline and workspace: `fresh` only when every table with a `freshness_sla` was read and is inside it, `stale`, `unknown` (with `freshness_reason`) when the history or table state could not be read, and `no_sla`; the cards say "All N tables fresh", "N stale", "Unknown" or "No freshness target set" to match, never "All tables fresh" with no data. A cloud summary also names the account and region from the Terraform state. Empty charts on the phone pages say "No runs in 14 days", "No runs in 30 days" or "No cost in 30 days" instead of drawing an empty axis.
- **`clavesa workspace hosted enable|disable|show` and `GET/PUT/DELETE /api/workspace/hosted`** (ADR-032 slice 4): a `hosted` block in `clavesa.json` (`url`, `reader_principals`, optional `event_bus_arn`) joins the workspace to a hosted read-only UI. Its deploy then creates, in the workspace's own account, the role `clavesa-ui-reader-<workspace>` (assumable only by the reader principals with ExternalId = the workspace name, 1 hour at most) that reads the pipeline bucket, the workspace's Glue databases, state machines and log groups and writes only Athena results under `athena-results/clavesa-ui/`, with an explicit deny on Terraform state; the Athena workgroup `clavesa-ui-<workspace>` with a 1 GB scan limit per query; and, with `event_bus_arn`, EventBridge rules that forward the workspace's Step Functions status changes and `_progress/*/_run.json` writes to that bus. New embedded module `hosted-reader/aws`; the workspace gets a clavesa-managed `hosted.tf`. Reading the reader principal from `<url>/.well-known/clavesa.json` is not built yet: pass `--reader-principal`.
- **`clavesa deploy`, `workspace deploy` and `pipeline deploy` upload a read-only tree copy of a hosted workspace** to `s3://<pipeline_bucket>/_clavesa/tree/`: `clavesa.json`, each pipeline's `.tf` files (not `backend.tf`) and `terraform.tfvars`, and a `deployed.json` with the outputs the read paths need (pipeline bucket, state machine ARNs, account, region, system catalog, reader workgroup). Never Terraform state or plans, `.terraform/`, `.env` files, credentials, the AWS profile, sources or dashboards. Objects the tree no longer has are removed. A workspace directory with a `deployed.json` (a tree copy synced from S3) reads its state from it, never from the state bucket, and runs its Athena queries in the reader workgroup; `workspace summary` then also shows the account.
- **`hosted/`: the hosted read-only UI that you deploy into your own AWS account** (ADR-032 slice 5). `hosted/infra/` (Terraform, every name a variable) creates a Cognito pool whose sign-in is a code mailed to you (`EMAIL_OTP`), with Google as an optional second way; a pre-signup Lambda that admits only the addresses in an SSM allowlist; an SES identity for your domain (DKIM, MAIL FROM, DMARC) that sends the codes from `no-reply@<domain>`; and S3 and CloudFront for the SPA at `https://<ui_domain>` with security headers and `noindex`. `make hosted-init`, `hosted-plan`, `hosted-apply`, `hosted-outputs`, `hosted-deploy-spa`, `hosted-add-user EMAIL=…`. In hosted mode the UI shows a sign-in screen (email, then code, no password field), sends `Authorization: Bearer <id token>` on every API call and has a Sign out button. See `hosted/README.md`. The first deploy is `https://ui.clavesa.dev`; until the hosted API exists, a signed-in user sees an empty Workspaces page.

### Fixed
- A `terraform.tfvars` value with a trailing comment (`trigger_schedule = "cron(30 4 * * ? *)"   # 04:30 UTC`) is read without the comment, so the summary reads the schedule's interval.
- **A cloud workspace records its AWS region and uses it everywhere** (GH #107). A workspace deployed in another region than the profile's default (us-east-2 with an eu-north-1 profile) was read and deployed in the profile's region: `workspace summary` and `clavesa ui --workspaces` failed with "The S3 location provided to save your query results is invalid", and a pipeline deploy looked for the runner image in the wrong region. `clavesa.json` now has a `region`: `workspace init --region <r>` (and the Advanced field of the UI's Create workspace form) sets it, `workspace deploy` records the region the workspace stack was applied in, and a workspace deployed before this release gets it once from its workspace stack's Terraform state (the stack's resources, never the state bucket's region; a hosted tree copy uses `deployed.json`). Every AWS client of the workspace (CLI, UI, the multi-workspace UI per workspace, the runner containers) and every Terraform run of the workspace and pipeline stacks (`AWS_REGION`/`AWS_DEFAULT_REGION`) use it. The recorded region wins over an exported `AWS_REGION`, and the CLI says so on stderr when they differ. The summary's region is the workspace's, no longer the state bucket's; its wrong-region problem now says `Set "region": "<r>" in clavesa.json.`

## [v2.25.3] — 2026-11-15

### Added
- **[docs/databricks/bundles.md](docs/databricks/bundles.md)**, the user guide for `clavesa bundle`: plan, deploy, run, compare, switch, destroy, mixed jobs, Unity Catalog shadow tables, lineage in Catalog Explorer (Databricks external lineage, Public Preview; the grants it needs) and table maintenance (`clavesa pipeline optimize --vacuum`, or OPTIMIZE and VACUUM in a `sql_task`), with the results of the end-to-end test.

### Fixed
- **`clavesa pipeline destroy` and `clavesa bundle destroy` delete the pipeline's lineage objects in Unity Catalog** ([GH #108](https://github.com/vesahyp/clavesa/issues/108)): the external metadata whose `clavesa.pipeline` property is the pipeline, and with it its lineage relationships, after `terraform destroy`. They stayed, and only clavesa's service principal could delete them: a workspace admin gets "does not have MANAGE". The calls run as the service principal, with the workspace connection's credential. `pipeline deploy`, `bundle deploy` and `deploy` delete the `clavesa transform` objects of nodes the pipeline no longer has (a task taken out of a job); a failure there is a warning.
- `clavesa bundle run --help` gave the generated pipeline's folder as `bundles/<bundle>_<job>/`. It is `<bundle>_<target>_<job>/`.

## [v2.25.2] — 2026-11-15

### Fixed
- **A bundle job's tables belong to the job, not to one target's pipeline** (ADR-031). With `catalog: unity`, the one-writer guard and the `clavesa.pipeline` mark on a table use `<bundle>_<job>` for a pipeline generated from a bundle. A job deployed by v2.25.0 (pipeline `<bundle>_<job>`) runs again after the v2.25.1 rename, where it failed with "already written by clavesa pipeline '<bundle>_<job>'", and two clavesa targets of one job (shadow and mixed) can both write its shadow tables.
- **`clavesa pipeline optimize` on a pipeline generated from a bundle** compacts (and with `--vacuum` vacuums) the tables the job's clavesa tasks write, from the job file, under their Spark names (`<catalog>__<schema>.<table>`, `_clavesa` in shadow mode). It found no tables and exited 0. Tables a Databricks task writes are left to Databricks; `--node` takes a task key.
- **`clavesa pipeline optimize --vacuum` on a local warehouse** failed on every table with "no parseable output": Delta's VACUUM prints on stdout before the runner's answer. The answer is now read from the last line.

## [v2.25.1] — 2026-11-14

### Fixed
- **Two clavesa targets of one Databricks bundle in one workspace are two pipelines** (ADR-031). A bundle job's pipeline is now `<bundle>_<target>_<job>` (the target with anything but letters, digits and `_` as `_`), so a shadow target and a mixed target of the same job no longer deploy over each other. A pipeline deployed by v2.25.0 (`<bundle>_<job>`) is left as it is; remove it with `clavesa pipeline destroy` when it is no longer wanted.

## [v2.25.0] — 2026-11-14

Databricks bundles on clavesa ([ADR-031](docs/decisions/031-dab-bundles-on-clavesa.md)): a job defined in a Databricks bundle deploys to Databricks or to clavesa, or both, from the same `databricks.yml`.

### Added
- **`clavesa bundle plan`: read a Databricks bundle and plan its jobs on clavesa** ([ADR-031](docs/decisions/031-dab-bundles-on-clavesa.md), slice 1). A clavesa target is an ordinary target of the team's `databricks.yml` that sets the complex bundle variable `clavesa`. `clavesa bundle plan -t <target> [--bundle dir] [--var k=v] [--json]` resolves the bundle the way the Databricks CLI does, with no Databricks login (includes, variables, `BUNDLE_VAR_*`, target overrides merged by task key, presets), and prints every task of every job: its type, where it runs (clavesa, or Databricks for a Lakeflow pipeline in a target with a host), and ok, warn or refuse with the reason. A refuse exits 1. The `clavesa` variable is checked fully: an unknown key or task name is a refuse. A conformance test compares the resolver with `databricks bundle validate -o json` for the bundles in `testdata/bundles/`.
- **`clavesa bundle plan` reads the code the tasks run** (ADR-031 slice 2). It refuses, with the file, the line and the rewrite: Databricks-only SQL (`ai_*`, `read_files`, `secret()`, streaming tables, materialized views, `APPLY CHANGES`, `COPY INTO`, `GRANT`, and the rest of the list in `internal/bundle/databricks_only.txt`), notebook magics (`%pip` says which package to move to `libraries`; `%sh`, `%scala`, `%r`), `import dlt`, Auto Loader, `dbutils.notebook.run`, `dbfs:` paths, Databricks Connect, `{{...}}` references clavesa does not resolve, jar and maven libraries, and two different pins of one package. It warns on Photon, `spark.databricks.*` conf and a Databricks runtime whose Spark version differs from clavesa's. It lists the tables each task reads and writes (from SQL files, `%sql` cells and literal table names in Python; a name built at run time must be listed in `clavesa.tables`), refuses a table written by two jobs, sizes each job's compute from its clusters (Fargate, rounded to a valid size; above 16 vCPU it says EMR Serverless), and lists the libraries and the secrets with their Secrets Manager names.
- **`clavesa bundle run`: run a bundle job on the local warehouse** (ADR-031 slice 3). `clavesa bundle run -t <target> --job <job> [--param k=v] --compute local` plans the target, generates the job's clavesa pipeline into the workspace (`<bundle>_<job>/`, one *task* node per task, read-only: `node edit` names the bundle file to change instead) and runs it in the docker runner. `spark_python_task` files run as `__main__` with their parameters; `sql_task` files run statement by statement with `:name` parameters (and the legacy `{{name}}` text form); `dbutils` (widgets, secrets, task values, `notebook.exit`, `fs`) and `from databricks.sdk.runtime import spark, dbutils` work; `{{job.parameters.*}}` and the other run-time references resolve. With `catalog: glue`, `catalog.schema.table` names (also after `USE CATALOG` / `USE SCHEMA`) go to Glue database `<catalog>__<schema>`, and a write to a table the plan does not know is refused. `${workspace.file_path}` is the folder of the bundle's files. Secrets for a local run come from `CLAVESA_DBX_SECRET__<scope>__<key>` in the shell.
- **Notebook tasks** (ADR-031 slice 4). `bundle run` translates each notebook task into one Python script when it generates the pipeline, so a run never parses a notebook: `.py` source notebooks (`# COMMAND ----------`, `# MAGIC`), `.sql` notebooks and `.ipynb`. Python cells run as they are; `%sql` cells run statement by statement with widget values as `:name` parameters (`${name}` and `{{name}}` replaced as text); `%run ./other` is inlined; `%fs` becomes `dbutils.fs`; `%md` is dropped. `display(df)` logs the first 20 rows. Job parameters and `base_parameters` are the widget values.
- **Job control flow, as Databricks runs it** (ADR-031 slice 5). The runner runs a bundle job's tasks with `run_if` (all six values), `depends_on` `outcome`, `condition_task` (EQUAL_TO / NOT_EQUAL compare text, the ordering operators compare numbers, as the Databricks docs say), `for_each_task` (items one after the other), `max_retries` with `min_retry_interval_millis` (capped at 10; the plan warns), `timeout_seconds` (the task's Spark jobs are cancelled and its code interrupted; a time-out is retried only with `retry_on_timeout`) and task values between tasks. A failed task does not stop the run: later tasks with `run_if: ALL_DONE` and the like still run, and the run ends failed. The plan refuses a Python task with no cluster and no environment, as `databricks bundle validate` does.
- **Wheel tasks, libraries and one job starting another** (ADR-031 slice 6). `bundle run` builds the bundle's `artifacts` (type `whl`; `build`, or `pip wheel` by default) in its copy of the bundle, and a `python_wheel_task` installs its wheels into the run and calls the entry point (the distribution's entry point of that name, else `<package>.<entry_point>`) with `parameters`, or `named_parameters` as `--key=value`. `pypi` libraries, `requirements` files and environment dependencies go into the workspace's runner requirements (a different pin already there is an error). A `run_job_task` on a job of the same bundle runs that job in the same runner on a local run. The example bundle in `testdata/bundles/daily_sales` now runs whole on `aws-local` (notebook, SQL, wheel, condition, notebook, run_job) and its tables equal `expected/tables-aws-local.txt`.
- **`clavesa bundle deploy`: a bundle target's jobs on AWS** (ADR-031 slice 7). One clavesa pipeline per job, deployed with Terraform the way `pipeline deploy` does (`--plan-only`, `--yes`, and `--emit-only` to write the Terraform and run none). The job file and the bundle's files go to S3 and the runner reads them at run time; the compute is Lambda, or Fargate sized from the job's clusters (`bundle.auto.tfvars`); the Quartz `schedule` becomes an EventBridge Scheduler schedule with the job's `timezone_id` (disabled when paused); `trigger.periodic` a rate schedule; `trigger.file_arrival` on `s3://` an EventBridge rule on Object Created under the prefix; `email_notifications` one SNS topic per kind with email subscriptions and a rule on the state machine's status; a `RUN_DURATION_SECONDS` health rule a CloudWatch alarm; and the runner role gets the job's Glue databases (`<catalog>__<schema>`, tables under `_bundle_warehouse/` in the workspace bucket), the external buckets the job names, and its secrets under `clavesa/<workspace>/dbx/`. The plan refuses a schedule AWS cannot express (seconds other than 0), `table_update` triggers and volume `file_arrival` URLs (not built).
- **`catalog: unity`, shadow mode, `bundle compare` and `bundle switch`** (ADR-031 slice 8). In a target with `catalog: unity` (a workspace connected to Databricks), each task's written tables are prepared and published with the ADR-027 machinery: a new table is registered as an external table after the task, an existing external table is written in place, a managed one is refused; lineage is pushed with the task as its own box; tables the job does not write are read from Unity Catalog (a managed table with vended credentials). In shadow mode (`shadow: true`, the default for `catalog: unity`) every table the job writes is `<table>_clavesa`, also when a later task reads it. `clavesa bundle compare -t <target> --job <job> [--days N]` compares each written table with its shadow table (partition and sums from `clavesa.compare`) on the deployed pipeline, no DBUs, and prints PASS or FAIL for the job (exit 1 on FAIL). `clavesa bundle switch -t <target> --job <job> [--databricks-target prod]` prints the switch in order with the exact SQL (history copy, pause, name swap, grants, then `shadow: false` and `replaces_job: <job id>` in the bundle) and runs nothing. `clavesa bundle run -t <target> --job <job> [--wait]` on a cloud workspace starts the deployed job, with `--param` values as the run's parameters.
- **Mixed jobs: some tasks on Databricks, clavesa orchestrates** (ADR-031 slice 9). A task clavesa does not run (a Lakeflow pipeline, and the other out-of-scope types) or one `clavesa.place` puts on Databricks stays there; the job splits into segments. `bundle deploy` finds the job `databricks bundle deploy -t <target>` deployed (with `databricks bundle summary` and your Databricks login) and builds a state machine that runs each clavesa segment in the runner Lambda and each Databricks segment with run-now on that job with `only` its tasks, then a Wait and `runs/get` loop (waiting costs nothing). Task states travel between segments, so `run_if` and outcomes work across the boundary; task values cannot cross (the plan refuses). A local run (`--compute local`) runs the Databricks segments in the runner with `DATABRICKS_HOST` and `DATABRICKS_TOKEN`. A mixed job's clavesa segments run on Lambda (the plan warns when the clusters asked for more).
- **Bundles in the UI** (ADR-031 section 11). A read-only `/bundles` page (sidebar: Bundles): give a bundle folder and a target and it shows the same plan report as `clavesa bundle plan` (each task, where it runs, ok / warn / refuse with the file, line and reason, the tables, Ready or not), and lists the pipelines generated from bundle jobs, each linking to its pipeline page. `clavesa bundle list [--json]` is the CLI side of that list.
- **Recipe: [move-a-databricks-job](docs/cookbook/move-a-databricks-job.md)** (ADR-031 slice 10): the example bundle from plan to a local run, with the fix the plan asks for, the tables to check, and the AWS and Databricks side. Walked by `make verify-cookbook`. `bundle run` and `bundle deploy` now refuse a folder that is not a clavesa workspace, with the command to make one (a run there failed in docker with an empty image name). `make setup` creates `.venv-tools`, the Python tools `verify-cookbook` needs.
- **`{{name}}` in a SQL file is a quoted string, as in Databricks**, and **`clavesa bundle destroy`**. Databricks fills the legacy `{{name}}` parameters of a `sql_task` file in as quoted string literals (`'value'`), so a name goes in `IDENTIFIER({{name}})`; clavesa now does the same (it inserted the bare text), and reads `IDENTIFIER('catalog.schema.table')` and `USE CATALOG IDENTIFIER(...)` when it resolves table names, at plan and at run time. `clavesa bundle destroy -t <target> [--job k] [--yes]` destroys the jobs' pipelines on AWS the way `pipeline destroy` does and lists the shadow tables it keeps in Unity Catalog.
- **`read_files(...)` in a batch SQL statement runs on clavesa** (it was a plan refuse): the runner reads the files with `spark.read` (`format` and the other options passed through) into a temporary view the statement reads. `STREAM read_files` is still refused. A job whose tasks all say `clavesa.compute: { kind: lambda }` runs on a Lambda with the default 3008 MB (or `memory_gb`), and the plan shows it in MB.
- **The end-to-end proof: one Databricks bundle, both ways** (ADR-031 slice 11). `make e2e-bundle` deploys Databricks' own default-sql example (fetched at a pinned commit, four documented edits) as a Databricks job and as a clavesa job, runs both, compares the tables with `clavesa bundle compare` (PASS) and runs a mixed job (run-now with `only` on Databricks). Recipe: [bundle-both-ways](docs/cookbook/bundle-both-ways.md). Fixed by the live run: generating a bundle pipeline extracts the clavesa modules (a workspace extracted before the task module existed failed at `terraform init`); a `catalog: unity` job's runner gets its Glue databases; a failed bundle task logs its whole traceback and the Lambda error names the failed task, not the last one; a mixed job's segment returns its states instead of failing the Lambda; `workspace deploy` pushes the runner image to the region of the workspace's ECR repository, not the AWS profile's default region.

## [v2.24.0] — 2026-11-09

### Added
- **Kinesis streams as a pipeline input** ([ADR-028](docs/decisions/028-kinesis-stream-source.md)). `clavesa source register <name> --kind kinesis --stream <stream>` (or `--from kinesis://<stream>`, and on `/sources` in the UI) registers an Amazon Kinesis Data Stream. A transform that reads it drains the stream in each pipeline run, on Lambda or Fargate: a Spark Structured Streaming query (the AWS open-source Kinesis connector) reads from a checkpoint in the clavesa bucket to the end of the stream, runs the node's SQL on each micro-batch, and appends to the output Delta table. No staging copy, and exactly once: a run stopped part-way writes nothing twice, and the next run continues. The output is published to Unity Catalog with lineage, and the next Databricks jobs start, like any clavesa step. Recipe: [kinesis-to-unity-catalog](docs/cookbook/kinesis-to-unity-catalog.md). Proven on a real stream by `make smoke-kinesis`: Fargate, then Lambda on the same checkpoint, a run stopped mid-drain while events arrived (2,900 of 3,500 rows committed, the next run brought it to exactly 3,500), counts, sums and sample rows checked in Databricks.
- **Stream nodes, local** (ADR-028). `clavesa stream run <name>` runs a Spark Structured Streaming query that reads a Kinesis stream (`--kind kinesis`) or a Kafka topic (`--kind kafka`) into the Delta table `<catalog>__<schema>.<name>` in the local warehouse. `--drain` stops once the stream is caught up, `--record-key` drops events the producer sent twice, and `--recover` rebuilds after a lost checkpoint without duplicates. `make test-stream` proves it against LocalStack and Kafka.

## [v2.23.0] — 2026-11-09

This release also carries v2.22.0 (per-phase run timings), which was not published on its own.

### Added
- **[Getting started with Databricks](docs/databricks/getting-started.md)**: a guide for a team on Databricks with Unity Catalog, from install to the switch and the roll-back.
- **Feed Databricks jobs from clavesa (ADR-027, first end-to-end version).** Clavesa can replace steps of existing Databricks pipelines: its outputs are written into Unity Catalog under `<catalog>.<schema>.<table>`, and the Databricks jobs that come next start when a clavesa run succeeds. Recipe: [feed-a-databricks-job](docs/cookbook/feed-a-databricks-job.md).
  - New credential kind `databricks-oauth` (a service principal: `--client-id` and a secret reference). `clavesa workspace connect databricks --host … --catalog … --credential …` checks every step a Databricks admin must do first and prints the exact fix; it records the connection only when none fails. By default the catalog is an existing one and clavesa creates no catalog or schema; `--create-catalog` (for a workspace with no real catalog) has the next deploy create the catalog, its storage on the workspace bucket and the pipelines' schemas. `workspace databricks [--check] [--json]`, `workspace databricks tables`, `workspace disconnect databricks`.
  - After each write the runner registers a new output as an external Delta table, or writes an existing external table **in place** (owner, grants, table ID and history stay); a managed table is refused with the switch-over steps. A column change on a taken-over table prints the `REPAIR TABLE … SYNC METADATA` an admin runs to refresh Catalog Explorer.
  - Lineage: input (table, S3 or HTTP source) → the clavesa step → the output table, with the column mapping. `--push-lineage=false` / `--publish-tables=false` turn either Public Preview API off.
  - `clavesa pipeline databricks-jobs <p> --set <id>,…` names the jobs started once after every successful run, cloud or `--compute local`. `pipeline run --wait` and `pipeline databricks-run <p> <run>` print the tables written and the Databricks run links.
  - UI: `/unity-catalog` (connect form and checks, each pipeline's tables with **Published to Unity Catalog** and **Open in Catalog Explorer**, the job list), the Credentials page registers the new kind, and the run page has a **Databricks** card.
  - Generated Terraform only (ADR-001): a clavesa-owned `unity_catalog.tf` calling the embedded `unity-catalog/aws` module; the service principal's secret reaches Terraform only as `DATABRICKS_CLIENT_SECRET` and the runner only through Secrets Manager.
  - `make smoke-databricks` (live gate) and `make screenshots-unity-catalog`.
- **Replacing a Databricks step for real (ADR-027 follow-up).**
  - Outputs: `mode = "replace_partitions"` (only the partitions in the run's output are replaced, the write a daily step does) and `partition_by`; `unity_catalog_table` names the Unity Catalog table an output writes (full or short name); `unity_catalog_location` puts a new one in the team's bucket; `replaces_databricks_job = <id>` makes every run check first that the job the step ran in is paused and idle, and write nothing if not. `node edit --output-partition-by / --output-unity-catalog-table / --output-unity-catalog-location / --output-replaces-databricks-job`, and the same fields in the node panel. Mode `replace` on a partitioned table clavesa did not create is refused (it would delete every other day).
  - The runner role gets read/write on the team's storage it needs: `pipeline deploy` looks each output and input table up in Unity Catalog and writes `databricks_access.auto.tfvars` (folders and the buckets' KMS keys) for the generated IAM.
  - Source kind `unity-catalog` (`clavesa source register orders --from uc://main.sales.orders`): an external table is read from its folder, a managed one with credentials Unity Catalog vends.
  - `clavesa pipeline databricks-compare <p> --existing … --shadow … --partition … --sum …`: rows and exact key sums per partition of the Databricks step's table against clavesa's shadow table, pass or fail (exit status 1), no DBUs; the same on the Unity Catalog page.
  - `workspace connect databricks --reader <principal>`: SQL warehouse users get SELECT on every table clavesa registers, and with `--create-catalog` USE CATALOG / USE SCHEMA / SELECT on the catalog.
  - Recipe [replace-a-databricks-step](docs/cookbook/replace-a-databricks-step.md): preflight, shadow mode, the daily comparison (`make shadow-compare`), the history copy, the switch and the roll-back, each rehearsed on a live workspace. `make smoke-databricks-shadow` is its gate (no DBUs).
  - `clavesa workspace databricks preflight --host … --profile <your login> --principal <service principal> --table … [--shadow-location … --job … --input … --reader …]`: read-only, needs no workspace; checks every Databricks right and setting (external access, lineage, the table and its Delta features, grants on it and its parents, the external location, the job, readers) and the AWS side (deploy rights by IAM simulation, Lake Formation admin, the buckets, their KMS keys and policies), then prints the exact GRANT statements and steps an admin must do. Exit 1 when anything is missing. The same form on `/unity-catalog`.
  - New workspaces name their pipeline AWS resources `clavesa-<workspace>-<pipeline>-…`, so two workspaces in one account can each have a pipeline of the same name (`"aws_names": "workspace"` in clavesa.json; older workspaces keep their names).
- **`compute = "fargate"`.** A pipeline with any transform on `fargate` runs each run as one ECS Fargate task (the same runner and Spark session as the Lambda, no 15 minute cap). Size per pipeline with `fargate_cpu` (default 16 vCPU) and `fargate_memory_gb` (default 32) in `terraform.tfvars`; network with `fargate_subnets` (default: the default VPC), `fargate_security_groups`, `fargate_assign_public_ip`. The task logs into the runner Lambda's log group, records `compute = fargate` and its memory in `node_runs` (cost per billion records), and prints its peak memory. `emr-serverless` is refused at deploy until it is built. The preflight checks a Fargate deploy's extra rights, its network and the Fargate vCPU quota (`--compute`, `--fargate-cpu`, `--subnet`).
- `clavesa source register|edit … --no-trigger` (kind=s3): new files no longer start a run; the pipeline runs on its schedule and drains the queue then. For a daily step that replaces whole days.

### Fixed
- HTTP sources send a `clavesa/<version>` User-Agent, and a fetch that answers anything but 200, or an empty body, fails the run with the URL and status. Python's default User-Agent got `202` and an empty body from the NYC TLC trip-data CDN, which then failed as "not a Parquet file".
- `workspace databricks tables` and the Unity Catalog page show the tables an output names with `unity_catalog_table` (a shadow table, or the team's table after the switch), not only the tables in the pipeline's schema, and count them as written by that pipeline.
- `source register --help` showed `--table` with a command as its value type.
- A `replace_partitions` output fed by a notification-drained source replaced a day with only the files that had arrived since the last run: a day landing in several batches lost all but the last batch. The run now re-reads every day the new files belong to.
- `pipeline destroy` with `--create-catalog` failed with "Schema … is not empty"; the pipeline's Unity Catalog tables are now unregistered first (only in a schema clavesa owns).
- Partitioned S3 sources read JSON, CSV and TSV, not only parquet; and a run that read several JSON or CSV files at once (two days, or a notification drain of more than one file) failed with `PARSE_SYNTAX_ERROR`.
- A clavesa table Databricks had written to (a history copy) lost clavesa's ownership marker in Unity Catalog, and with it the one-pipeline-per-table guard. The marker is now kept in the Delta table's own properties too, and the guard reads it there.
- The cloud run page showed a finished run as RUNNING with no per-node rows (it looked the run up by its short ID, not its execution ARN), and the dashboard pill stayed on "Running" after a run that wrote to Unity Catalog.
- `workspace disconnect databricks` after `--create-catalog` left a workspace that could not deploy (Terraform tried to drop a catalog that holds tables, with its provider gone). Disconnect now takes the catalog, schemas, storage credential, external location and IAM role out of clavesa's state: they stay, unmanaged, and the command lists them.
- Cloud pipelines deployed from an Apple Silicon Mac now run: the Lambdas take the architecture of the runner image `workspace deploy` pushed (recorded in a clavesa-owned `runner_architecture.tf`). Before, an arm64 image on the always-x86_64 Lambda failed every run with `Runtime.InvalidEntrypoint`.
- `pipeline deploy` works again with Docker 23 and later (seen on Docker Desktop 29). The runner image is built with `--provenance=false --sbom=false`, so ECR gets a plain image manifest; before, BuildKit's provenance attestation made it an OCI image index, and Lambda refused it with "The image manifest, config or layer media type ... is not supported".

## [v2.22.0] — 2026-10-06

### Added
- **Per-phase run timings.** Every local `pipeline run` now records where the time went: on the Go side, process startup, preparation, the run lock, the metastore container, the runner image check, source mirroring, the container start, the runner boot and the `runs`-row write; inside the runner, per node, the Spark session build, the first catalog round trip, each input read, the transform, each output write, the Glue schema sync, column stats, the table-state read and the system-table writes, each Spark-capable phase with its stage summary (stages, tasks, input and shuffle bytes, spill, executor time) from the event log. The run ends with a `Time` line and a per-node table. The record is `<workspace>/.clavesa/warehouse/_progress/<run>/_timing.json`, with a copy in the run history dir (`$CLAVESA_RUN_HISTORY_DIR`, else `$XDG_STATE_HOME/clavesa/runs`, else `~/.local/state/clavesa/runs`) so runs of every workspace on a machine can be compared. `node_runs` gains a `timing` column with the per-node part, local and cloud alike (ADR-014).
- `clavesa pipeline timings [dir]` lists the run history as one row per run (startup, metastore, Spark session, reads, transform, writes, stats, other), `--json` prints the records, `--since 7d` and `--runs N` bound it, and `--all` covers every workspace on the machine from the history dir. The pipeline dashboard shows the same data as a stacked bar per run in the new **Where the time goes** card, and the run detail's per-node breakdown shows each node's phases as a bar.
- `pipeline run` labels a run with `$CLAVESA_TRIGGER` (default `manual`), so a scheduled run can be told from one started by hand in the run history and the `runs` table.

## [v2.21.1] — 2026-09-28

### Fixed
- A workspace's `.gitignore` now ignores Terraform state: `terraform.tfstate`, `.backup`, and `terraform.tfstate.pre-migrate`, the full copy `workspace migrate-state` keeps after moving a stack to S3. `workspace init` writes the lines for a new workspace, and `migrate-state` adds them to an existing one before it moves anything. Before this, a fresh workspace's root state was not ignored, and a migrated workspace's `.pre-migrate` files showed up as untracked, ready to be committed (ADR-025).
- One-shot CLI commands (`pipeline run`, `backfill`, `query`, `node preview`, and the rest) now remove the workspace's shared metastore container on exit when the command started it and nothing else is using it. Before this the container stayed running until a `clavesa ui` session or the orphan reaper took it down. `clavesa ui` keeps owning its own container as before. Pass `--keep-metastore` or set `CLAVESA_KEEP_METASTORE=1` to leave the container warm for the next command (#99).

## [v2.21.0] — 2026-09-24

### Added
- **Remote Terraform state in S3** (ADR-025, #55). `clavesa workspace set-backend --backend s3 --state-bucket <b> --state-region <r>` records a state bucket in `clavesa.json`, and `clavesa workspace migrate-state` moves the workspace and every pipeline, `_maintenance` included, onto it with `use_lockfile` locking, then plans each stack to confirm nothing changed. A failed run rolls the stack back and can be run again. `workspace init --backend s3 ...` starts a new workspace on S3, and `clavesa workspace backend` shows the current one. The UI header has the same controls under **Terraform state**. Once a backend is set, `deploy` refuses a stack that still has local state. Needs Terraform 1.10 or newer. See [docs/remote-state.md](docs/remote-state.md).

### Fixed
- Helper containers (metastore, warm worker, transpile sidecar) started for a Go test temp-dir workspace are now removed by the orphan reaper once they are 24 hours old, even if a killed test left the directory behind (#93).

### Changed
- "Not deployed" errors from the cloud warehouse check and from running a pipeline in the UI now say "no workspace state found" in place of naming a local `terraform.tfstate` file, since state can also live in S3 (ADR-025, #55).

## [v2.20.0] — 2026-08-05

### Added
- **`clavesa pipeline runs`** lists a pipeline's recent runs (id, status, trigger, start time, duration, failed step, error summary) with `--json`, `--limit`, and `--status` filtering. Works local and cloud (#94).
- **`clavesa pipeline logs`** prints the captured log for a run (latest by default, `--run` to pick one; `--tail` caps lines). Local reads the run's bundle log; cloud reads CloudWatch via `--node` (#94).
- `pipeline status` now prints the run id and overall status, plus the error message for failed nodes (#94).
- Successful local `pipeline run` output now includes the run id, so `pipeline logs --run <id>` is addressable (#94).
- Cookbook recipe **debugging-runs**: finding which scheduled run failed, which node broke, and the full Spark stack trace from the terminal.
- **CLI reference docs** under `docs/reference/cli/`, one page per `clavesa` command with its flags and usage, plus an index. Generated from the command tree with `make docs-cli`; a Go unit test fails the build if the committed reference drifts from the CLI, so it stays in sync automatically. This is the [Diátaxis](https://diataxis.fr) *reference* quadrant — the first consolidated place to look up every command and flag.

### Fixed
- Failed local runs now record the failed node and the runner's concise error in the run marker, so `pipeline runs` and the dashboard's run detail show "failed at <node>" with the real Spark error instead of a generic message with a stderr tail (#94).
- CLI help text and module docs no longer describe output tables as "Iceberg" — the table format is Delta (ADR-018). Affected `workspace tables`, `pipeline backfill stage`, `node rename`, `node edit --incremental-input`, the destroy commands, and the transform/source/destination/workspace module READMEs and variable descriptions (which also cited the superseded ADR-013) (#92).

## [v2.19.0] — 2026-08-02

### Added
- Local-warehouse `pipeline run` now mirrors non-partitioned s3 sources into `<workspace>/.clavesa/cache/sources/<name>/` and reads the mirror — one S3 listing plus the new files per run instead of re-downloading the full prefix on every Spark scan (ADR-026, #91). The run log shows what each sync did; `CLAVESA_SOURCE_MIRROR=off` restores direct-S3 reads. Partitioned and credentialed sources are unchanged.

### Fixed
- Helper containers (metastore, warm query worker, transpile sidecar) now carry a `clavesa.workspace` label, and orphans belonging to deleted workspaces are removed automatically at startup, at most once an hour (#59).

## [v2.18.0] — 2026-07-25

### Added
- `web-tracker/` — a ready-made, dependency-free, cookieless web-analytics tracker (the same one that runs clavesa.dev, tested end to end), with a README. Drop it on a site, tag elements with `data-track`, and pair it with the cloudfront-web-analytics recipe for sessions, funnels, and click-through rate.

### Changed
- Cookbook recipe **cloudfront-web-analytics** now uses the ready-made `web-tracker/tracker.js` instead of a hand-rolled beacon snippet.

### Fixed
- csv/tsv sources no longer let schema inference rewrite date/time-like text — a time-only column (e.g. CloudFront's `07:36:42`) was inferred as a timestamp anchored to the run date; date/time-looking columns now arrive as strings (cast explicitly in transforms). Append-mode tables with a previously inferred date/timestamp column need a one-time rebuild.

## [v2.17.1] — 2026-07-11

### Added
- Cookbook recipe **cloudfront-web-analytics** — cookieless web analytics from CloudFront access logs (tracking pixel → gzipped-TSV logs → a clavesa pipeline → daily rollups), with a deterministic `verify-cookbook` gate.

## [v2.17.0] — 2026-07-08

### Added

- File sources can read delimited text via `format = "tsv"` plus a `read_options` map (`delimiter`, `comment`, `header`, `columns`); gzip is transparent. Lets a source read CloudFront legacy standard access logs (gzipped TSV with `#`-prefixed `#Version`/`#Fields` header lines) directly — `clavesa source register logs --kind s3 --bucket b --prefix cloudfront/ --format tsv --read-option comment=# --read-option header=false` (GH #88). Preview of tsv sources isn't wired yet (GH #89); read them with `pipeline run`.
- A transform can write its output as a **single JSON file** to an S3 (or local) path instead of a Delta table, via `output_definitions = { default = { format = "json", path = "s3://…/x.json", content_type = "application/json", cache_control = "…" } }`. The runner collects the (small, rollup-sized) frame and writes one JSON array of row objects with the given content-type/cache-control — a web-servable artifact, not a Parquet part-file directory (GH #57). Works in local `pipeline run` and cloud.

### Fixed

- Local `pipeline run` now forwards host AWS credentials to the runner when a node **writes** to S3 (e.g. a `format = "json"` output), not only when it reads an S3 source — previously such a write failed with `NoCredentialsError`.

## [v2.16.0] — 2026-07-06

### Fixed

- Catalog row counts for MERGE/append tables with long histories are now exact: derived from Delta snapshot state (checkpoint stats + commit replay) instead of summing per-commit deltas over a 200-commit window; when stats are unavailable the fallback estimate is marked with `~`, and the commit count reports the table's lifetime total (GH #66).
- The Logs drawer for local runs shows the run's captured runner output again (the per-run bundle log, with per-line timestamps) instead of always coming up empty (GH #64).
- Cloud-local runs (`--compute local` on a cloud warehouse) now appear in the pipeline dashboard's Recent executions list, and opening their run detail reads the run's failure context instead of erroring (GH #65).
- Local execution references use one encoding across `/pipeline/status` and the execution detail/states/logs endpoints, so a ref from the status listing is accepted everywhere (the old `<dir>:<runID>` form still decodes) (GH #78).
- Local-warehouse backfill `list` and `diff` work again: the staging-table scan, on-disk path resolution, and schema reads now follow the current Delta (`_delta_log`) and ADR-019 nested warehouse layout instead of the retired Iceberg/flat layout, so `pipeline backfill list`/`diff` no longer come up empty or fail with "malformed staging table id" (GH #68).
- Partitioned S3 sources work against a custom S3 endpoint (moto/MinIO/LocalStack) in local runs: the runner's boto3 clients now honor `CLAVESA_S3_ENDPOINT` (previously only Spark's S3A did, so partition discovery hit real AWS and failed). No effect in cloud, where the endpoint override is unset (GH #87).
- `clavesa query` (and the UI's ad-hoc query panel) against a nonexistent table now errors instead of silently returning zero rows with a success exit — so it's safe as a script check. `dashboards render` likewise exits non-zero when a widget's query fails. Dashboard-live views and catalog surfaces over a not-yet-materialized table still render empty rather than erroring.

## [v2.15.0] — 2026-07-04

### Fixed

- CLI `pipeline optimize` (and every other command) now runs against the shared local Derby metastore instead of the embedded fallback, matching `pipeline run` and the UI's optimize route — no more "Another instance of Derby may have already booted" when a warm worker is live (GH #76).

### Changed

- The dashboard widget editor's query route (`POST /api/dashboards/query`) now runs through the same query seam as `/data/query` and `clavesa query`: the ADR-023 Trino-portability gate applies on a local warehouse (non-portable SparkSQL is rejected at edit time with the dialect error, instead of succeeding locally and failing at dashboard save), and querying a cloud warehouse that isn't deployed returns the actionable "run `clavesa workspace deploy`" error instead of an empty result.
- Dialog overlays no longer blur the background (perf parity with sheets); native selects share one styled primitive, so a few pickers gained the standard focus ring.

## [v2.14.0] — 2026-07-03

### Fixed

- Deleting a node upstream of a multi-input (join) transform no longer wipes the transform's whole `inputs` map — surviving edges from other producers, registry references, and external table refs are preserved; edge edits also keep authored non-default output references (`outputs["<key>"]`) instead of rewriting them to `default` (GH #69).
- `make dev` starts the backend again (single-dash long flags rejected by the CLI).
- MERGE scan-bound literals now escape backslashes, and a bound column whose values can't all be rendered is skipped entirely (including NaN/Inf floats and decimals), so a backslash- or NaN-bearing merge key can no longer make the GH #62 bound exclude a matching target row and silently duplicate it on merge (GH #70).
- Local runner failures now end with a `full runner log: <path>` line pointing at the complete Spark output on disk, alongside the inline stderr tail. The bundle log survives even when the run dir can't be created (falls back to the workspace `.clavesa` dir, then the system temp dir), and single-node/backfill failures write their buffered output to the run-log dir instead of discarding it.
- Replace-mode outputs now follow the transform's schema: adding a column no longer fails the run with a Delta schema mismatch, and changing a column's type no longer requires a manual `DROP TABLE` (GH #39). Liquid clustering is re-asserted after an evolving overwrite.
- Merge-mode outputs now actually evolve additively: a newly-added column reaches the target (populated on rows the batch touches, NULL elsewhere) instead of being silently dropped — with plain merges and with `merge_update` (GH #61). Delta's `MERGE WITH SCHEMA EVOLUTION`, shipped as the fix in v2.11.0, never applied to the runner's SQL shape; the runner now adds missing columns to the target itself before the MERGE. Evolution is additive only — column removals and type changes on merge/append outputs remain unsupported.

### Changed

- Merge outputs persist the staging frame across bound computation, the `bound_by` tripwire, and the MERGE itself, eliminating up to ~6 full recomputations of the transform per merge output and closing a non-determinism window that could also cause silent duplicates. Tier-1 bound columns are capped at Delta's 4-column clustering limit; columns beyond it never pruned and only cost collect jobs.

## [v2.13.0] — 2026-07-01

### Added

- Per-table file count and average file size, surfaced local-and-cloud on both UI and CLI (GH #26): a "Files" column on the Catalog list, a "Storage layout" card on the table detail page, and `FILES` / `AVG SIZE` columns (plus `file_count` / `total_bytes` in `--json`) on `clavesa workspace tables`. A conservative "small files" badge flags tables whose file fan-out would inflate S3 read-request cost before it shows up on the bill.

## [v2.12.0] — 2026-06-30

### Added

- `bound_by` output-definition attribute (`node ... --output-bound-by`): for a merge output whose merge key is uncorrelated with the table's clustering (e.g. a random request-id key on a date-clustered fact), name the clustering column(s) that are functionally determined by the merge keys and the runner bounds the MERGE scan on them too (GH #62). On the web-traffic facts, `bound_by = ["event_date"]` cuts the nightly scan ~68× and holds flat as the fact grows. A per-batch tripwire fails the run if a merge key maps to more than one value of a `bound_by` column.

### Changed

- Merge-mode outputs now bound the MERGE target scan to the batch's key range when a merge key is also a clustering column, so an incremental merge reads only the touched files instead of full-scanning the whole table every run (GH #62). Automatic, no config, and provably semantics-preserving; the win grows with table size. Delta does no dynamic file pruning on the merge join condition itself, so `merge_keys` alone never bounded the scan before.

## [v2.11.1] — 2026-06-15

### Fixed

- Local runs no longer break once ~30 workspaces have been created (GH #42). The shared local metastore used a per-workspace docker network that was never reaped; each tempdir/throwaway workspace leaked one, and after they fully subnetted docker's address pool, `network create` failed, every local run silently fell back to embedded Derby, and the next run deadlocked on the Derby lock with an inscrutable `XSDB6` stack. All workspaces now share one `clavesa-net` network (per-workspace container names keep clients unambiguous), so nothing leaks. `clavesa ui` also reaps orphaned per-workspace networks from older versions on startup, so an already-affected machine self-heals.
- Local docker runs (`pipeline run`, `pipeline run --compute local`, backfill stage/promote/discard, and the `_maintenance` OPTIMIZE/VACUUM) no longer throttle Spark to a 1 GB JVM heap on multi-GB hosts (GH #58). The runner's heap auto-sizer only fired for memory-capped or Lambda containers, never for the uncapped local-docker path, so every local run silently used the 1 GB fallback regardless of host RAM. Clavesa now sizes the heap from the Docker VM's available memory, which is exactly the big-backfill / cost-per-billion path where a 1 GB heap hurts most. The `--compute local` dispatcher (no co-resident metastore) gets a generous heap; local-warehouse runs reserve more, since under `clavesa ui` they share the VM with the metastore and a warm query-worker JVM. `CLAVESA_JVM_HEAP_MB` still overrides.

## [v2.11.0] — 2026-06-14

### Added

- `workspace init` now scaffolds an opt-in `_maintenance` pipeline (GH #53): a single PySpark transform that OPTIMIZEs and VACUUMs the workspace system bookkeeping tables (`node_runs`, `runs`, `tables`, `column_stats`) on a daily schedule so their Delta `_delta_log` and small-file count stay bounded — the active half of the #53 fix, as a scheduled, observable pipeline rather than work hidden on the per-node write path. It is written to disk but not deployed; enable it with `clavesa pipeline deploy _maintenance`, change the schedule via `trigger_schedule`, or delete the directory to opt out. Touches only the workspace-owned system catalog, so it needs no IAM beyond the standard per-pipeline runner grant. Also backfills the #53 retention properties onto system tables created before they shipped.
- `pipeline run --compute local` (ADR-024): on a cloud warehouse, run the whole pipeline in a local docker container against the cloud data instead of dispatching Step Functions — laptop compute against real cloud tables, the cost-per-billion win. The local run drains the same SQS source cursors and advances the same watermarks as a deployed run, and lands output + `node_runs` (with `compute_target=local`) in the same cloud warehouse; `--wait` and the dashboard read live progress identically. The dashboard surfaces it as a dedicated **Run locally** button next to **Run on cloud** (placement is visible before you click, not hidden in a menu), dispatched asynchronously so the browser navigates straight to live run progress. Needs the local principal to have source-S3 read, warehouse-S3 read/write, Glue read/write, and SQS consume.
- `pipeline backfill promote --compute local` and `pipeline backfill discard --compute local` (ADR-024): the MERGE / staging-table cleanup runs in a local docker container against the cloud warehouse, like `stage --compute local`. Exposed as one shared cloud-warehouse-only toggle above the promote/discard buttons in the backfill detail view.
- `pipeline backfill stage --compute local` (ADR-024): on a cloud warehouse, run the heavy Spark staging job in a local docker container against the cloud data instead of the deployed Lambda — the workaround for Lambda's 15-minute cap on large historical windows (GH #43). Output still lands in the cloud warehouse; `node_runs` records `compute_target=local` and the run is tagged so the backfill list and the "computed locally" UI chip show where it ran. The UI exposes it as a cloud-warehouse-only checkbox in the stage dialog. Needs the local principal to have source-S3 read, warehouse-S3 read/write, and Glue read/write; `CLAVESA_JVM_HEAP_MB` overrides the container heap for big windows.

- Engine badges (ADR-024): every SQL-running surface — /query, the dashboard widget editor, notebook cells, editor preview, and the table sample-rows card — shows which engine and warehouse will run the SQL (e.g. "Spark · local docker · cloud warehouse", "Athena (transpiled) · cloud warehouse"). The badge is shown up front — predicted from the warehouse + surface kind before you run, dimmed, then confirmed (and gaining "(transpiled)") from each response's `served` metadata, which the executing code stamps. `clavesa query` prints the same line and carries `served` in `--json`. Raw S3 source previews carry no badge (no engine runs).

### Changed

- Ad-hoc `/query` and `clavesa query` now validate SparkSQL for Trino/Athena portability on every warehouse, not just cloud. Non-portable SparkSQL is rejected up front on a local warehouse too (it still executes on local Spark once the check passes), so a query that runs in `/query` is guaranteed to run as a cloud dashboard widget instead of only failing after deploy. The `/query` page copy now states this.
- Deployed pipeline runs acquire the same warehouse run lock (ADR-024): the pipeline Lambda takes `s3://<bucket>/<pipeline>/_locks/run.json` before the first node and releases on terminal, so a scheduled run and any other compute serialize per pipeline; a held lock fails the SFN execution with the holder's identity, and `pipeline run` on a cloud warehouse pre-flights the lock for a fast CLI failure. Already-deployed pipelines enforce after their next `workspace upgrade` + deploy.
- Local pipeline runs are serialized by a per-pipeline lease lock in the warehouse (ADR-024): a second `pipeline run` — another process, the CLI racing the UI, or a second machine on a shared warehouse — is rejected with the holder's identity ("run lock held by run <id> (compute=local, host=…, acquired 8s ago)") instead of risking concurrent Spark drivers corrupting a Delta log. The lock releases the moment a run is observably terminal, fixing the spurious 409 when re-running right after completion (GH #48).
- /query dialect rejections (SparkSQL that can't transpile to Athena) now return 400 with the transpiler's message, matching the dashboards editor, instead of a generic 500.
- Notebooks, editor preview, and the warm query worker now follow the workspace warehouse (ADR-024): on a cloud-warehouse workspace they run local Spark against the deployed Glue catalog + S3 data instead of silently targeting the local on-disk warehouse. A cloud warehouse on an undeployed workspace is an actionable error (HTTP 409 / CLI exit 1), and SQL parse-checks degrade to a loud skip.
- `clavesa query` now dispatches by the workspace warehouse like the UI's /query page (was: always local, returning nothing on cloud workspaces): cloud routes to Athena with your SparkSQL transpiled (ADR-023), `--warehouse local|cloud` overrides per invocation. `--json` now emits the same wire shape as the UI (`columns`/`rows`/`row_count`/`truncated`, string-rendered values) on both warehouses.
- The workspace environment mode is now the **warehouse** (ADR-024): the header toggle, `workspace use --warehouse`, and `pipeline run --warehouse` set/override where all workspace state lives (local Hadoop catalog vs Glue + S3). `--env` remains as a deprecated alias; `.clavesa/environment.json` and `GET/PUT /workspace/environment` carry both the new `warehouse` key and the legacy `mode` key. Where heavy work executes (local docker vs Lambda) becomes a separate per-action compute choice in upcoming releases.
- `make release-gates` runs the three release gates (`test`, `smoke-cloud`, `verify-readme`) concurrently with per-gate logs; `make release-check` now also enforces tree-exact green stamps for the local gates.

### Fixed

- S3-event-driven sources now drain their SQS queue to empty per run instead of one batch per trigger (GH #52): the runner treated any `ReceiveMessage` returning fewer than 10 messages as "queue drained" and stopped, but SQS routinely returns short batches even with thousands of objects still queued, so ingestion was capped at roughly one batch per poller tick regardless of arrival rate (a 19-message backlog could not recover in a single run). The drain loop now continues until a genuinely empty receive (with a 20s long poll so that read is authoritative) or the existing per-run cap, and a backlog beyond the cap finishes on the next poller tick. The per-pipeline run lock keeps those executions serialized.
- The workspace bookkeeping tables (`node_runs`, `runs`, `tables`, `column_stats` under the system catalog) now bound their Delta `_delta_log` growth (GH #53): on first creation they get a 24-hour `logRetentionDuration` / `deletedFileRetentionDuration` and an explicit checkpoint interval, so checkpoint truncation reclaims old commit files instead of accumulating thousands of them (which had grown to ~77% of per-cycle S3 LIST cost). These are append-mostly operational logs and don't need Delta's 30-day default retention; active compaction/VACUUM is handled separately by the scaffolded `_maintenance` pipeline. Existing system tables get the properties set the next time the maintenance pipeline runs.
- The workspace bucket now expires noncurrent object versions and reaps delete markers (GH #54): with versioning on and Delta churning every MERGE/OPTIMIZE/VACUUM/`_delta_log` truncation, superseded objects previously accumulated forever. A new always-on lifecycle rule expires noncurrent versions after `noncurrent_version_retention_days` (default 7) and removes expired delete markers, decoupled from the Athena-results retention window. Already-deployed workspaces get it on the next `workspace upgrade` + deploy.
- Cloud-local runs (`pipeline run --compute local` on a cloud warehouse) now report correct live per-node progress and final status in the dashboard run-detail and the CLI; the run-detail DAG previously stuck on the first node while the run finished underneath. Run progress now follows the warehouse rather than the runtime — every compute (Lambda, local docker, Fargate, EMR) writes per-node progress to the warehouse `_progress` channel, read back uniformly.
- The Catalog's Rows and Commits columns now populate for the workspace system tables (`runs`, `node_runs`, `column_stats`, `tables`) on a cloud warehouse; they previously showed "—" because dir-less catalog reads routed to an Athena-only provider that couldn't read the Delta `_delta_log`.

## [v2.10.0] — 2026-06-11

### Changed

- `pipeline deploy` and `clavesa deploy`/`plan` now regenerate `orchestration.tf` from the installed binary's emitter before terraform runs. Emitter fixes reach deployed pipelines on the next deploy instead of waiting for a version-bump `upgrade`. `orchestration.tf` is a generated file — manual edits to it no longer survive a deploy.
- `make test` now includes the docker-gated runner suite (`test-runner`); docker is required, no silent skip.
- New cloud smoke gate: `make smoke-cloud` verifies a release end-to-end against a deployed AWS workspace (SFN run, Athena/Glue readback, UI API, backfill cycle); `make release-check` requires a green stamp for the version being released.

### Fixed

- Lambda runner `/tmp` exhaustion during large Spark shuffles (GH #43): ephemeral storage raised from 512 MB to 10 GB in generated `orchestration.tf`; the Spark session is recycled after any failure (transform, backfill stage, or operation — Spark's shutdown hooks clean blockmgr/spill dirs) and before any invocation when `/tmp` is already >50% full on a warm Lambda container. The pressure check is Lambda-only: local Docker containers see the host disk there, and recycling on a half-full laptop would defeat warm-session bundling.
- Fresh cloud deploys with a partitioned s3 source never ingested pre-existing files: the trigger queue (empty, since the files predate it) was consulted before the first-run `start_from` listing, so every run skipped. The queue now takes over only after the first listed run commits its watermark. The flat-source variant is GH #44.
- `pipeline run --force` now actually forces past an empty trigger queue (full-range listing re-read; queued messages are left for the next unforced drain). On cloud the flag never reached the runner at all — the orchestrator read it from the wrong event level.
- Cloud runs stamp `clavesa.trigger` on Delta commits again (the manual/scheduled/upstream badges on the table volume timeline) — same wrong-event-level read.

## [v2.9.0] — 2026-06-10

### Added

- `clavesa deploy` applies the workspace infra and every pipeline in one command (workspace first, since pipelines read its remote state). `clavesa plan` is the no-apply dry run. Re-running is a cheap no-op; terraform decides what actually changes.
- `clavesa pipeline reset` drops a pipeline's canonical output tables (Delta data + Glue catalog entries) and, by default, its CDF watermarks, so the next run rebuilds everything from source — without touching the deployed Lambda/SFN/IAM stack. `--node` scopes to one transform; `--include-watermarks=false` keeps cursors. Also available from the pipeline dashboard ("Reset data"). (#10)

### Fixed

- Saving SQL from the UI editor failed with a parse error (`Syntax error at or near 'file'`) whenever the warm Spark worker was up — the authoring parse-check validated the editor's `file("<node>.sql")` reference instead of the SQL it points at, leaving the node half-saved. The check now validates the referenced file's content.

## [v2.8.1] — 2026-06-09

### Changed

- Serving SQL (dashboard datasets, widgets, ad-hoc `/query`) is now authored in **Spark SQL** and transpiled to Athena/Trino for cloud serving; local runs the authored Spark unchanged. Previously serving SQL had to be hand-written in the Trino-portable subset. Existing dashboards keep working with no migration, and Spark-only serving SQL is now caught at author time on local workspaces instead of breaking only after a cloud deploy. See ADR-023.

### Fixed

- `clavesa workspace deploy` now always pushes the runner image to ECR. Previously the push was gated on the runner version, so rebuilding the image with new content under the same version (e.g. adding a pip dependency) left ECR — and the deployed Lambda — on the stale image. (#35)
- `clavesa pipeline backfill stage`/`promote`/`discard` on a deployed cloud pipeline silently did nothing — they returned `status: ok` in ~40 ms without running Spark, materializing a staging table, or executing the promote/discard. (The per-pipeline runner Lambda only dispatched full-pipeline runs and ignored single-node backfill/operation payloads.) Backfill stage also now exits non-zero with an accurate message when the staging run is skipped/fails or the staging table can't be registered in Glue, instead of printing "Backfill staged".
- Cloud backfill against a source with event-driven triggers read 0 rows — the runner's notification-queue drain short-circuited before the backfill window was read. The historical window now takes precedence over the live queue.
- Cloud `backfill promote` on the first backfill for a node (no canonical table yet) failed with `TABLE_OR_VIEW_NOT_FOUND`. It now creates the canonical target from the staging table, as the diff output already promised.

## [v2.8.0] — 2026-06-08

### Added

- Runner Python dependencies for UDFs. Add third-party pip packages (e.g. `pyasn`, `crawlerdetect`) to the transform runner image via `clavesa runner requirements add/remove/list/import/show`, the `/runner` UI page, or by editing `.clavesa/runner-requirements.txt` (standard pip format) directly. They install into the image on the next build and are importable from SQL/PySpark transforms. Replaces the dead-end of editing `runner/requirements.txt` (a regenerated mirror that gets clobbered on every build).

### Removed

- `docs/cookbook/migrate-to-v2.md`. The v1.x→v2.x recreate-from-source recipe had no install base to serve; the Iceberg→Delta tradeoff it summarised lives in ADR-018.

### Fixed

- `clavesa pipeline backfill` (`stage`/`diff`/`promote`/`discard`) on a deployed cloud pipeline failed with `node "<name>" not found in SFN definition` for every node, making the whole backfill flow unusable. Node resolution still looked for one Step Functions state per transform, but since v2.2.0 the state machine is a single `RunPipeline` task carrying all transforms in its payload; resolution now reads the node out of that payload (and still handles the pre-v2.2.0 per-state shape).

## [v2.7.5] — 2026-06-08

### Changed

- `world_map` widgets now colour countries with the theme's accent at a value-ramped opacity (dim → solid) and shade no-data countries with the muted "land" token, instead of a light-blue scale that bottomed out near white. Reads correctly on the dark dashboard (and stays right in light mode), and matches the bar/pie palette.

### Fixed

- `workspace upgrade` and `workspace deploy` no longer fail with a missing `:vX.Y.Z` runner image when a version bump ships no runner-code changes. The local runner image is now always rebuilt (docker's layer cache makes a no-change rebuild a fast no-op) and tagged with both `:latest` and the version, replacing a hand-rolled SHA-label staleness check that could leave the version tag uncreated.
- `world_map` dashboard widgets rendered as an empty (all-uncoloured) map: the API and CLI bridge structs dropped `region_field` (and `tooltip_field`) when serving a dashboard, so the choropleth had no region column to join on. Both fields now round-trip.
- `clavesa query` text output no longer prints large integers in scientific notation (`2319046` showed as `2.319046e+06`); counts and IDs render as plain integers, matching `--json`.
- A failed local query (e.g. a typo'd table name) now shows just the Spark error message instead of ~80 lines of Java/Scala stack trace; the command still exits non-zero. Applies to `clavesa query`, notebooks, and dashboards, which share the warm-Spark error path.

## [v2.7.4] — 2026-06-07

### Changed

- The Column profile's top-value breakdown now reads like Kibana's field popover: each value sits in its own aligned column (value · bar · percentage), the percentage is of all rows (not just the shown top-K), and a muted "other" row makes the long tail visible when the top values don't cover everything. Exact counts show on hover.

### Fixed

- The Catalog page no longer stalls for tens of seconds on workspaces with long-lived append tables. Reading a Delta table's schema now uses the table's checkpoint instead of replaying every commit back to version 0, so an append-only table like `node_runs` with thousands of commits reads its schema in a handful of S3 requests rather than one per commit. On a real cloud workspace this dropped the catalog load from ~47s to ~4s.

## [v2.7.3] — 2026-06-06

### Changed

- S3 sources now ingest by draining their notification queue (the SQS queue fed by S3 `Object Created` events) instead of listing the bucket prefix every run, the same file-notification approach as Databricks Auto Loader. Each run reads only the new objects and deletes the messages after the write commits, so source `ListBucket` cost stops growing with accumulated history. Applies to partitioned and flat s3 sources alike; flat sources, which previously re-read the whole prefix every run, benefit most. Default and automatic, with no configuration. Local runs fall back to listing (no queue) and produce identical results. Ingest is at-least-once on retry, so pair `append` outputs with a downstream dedup or use `merge`.

### Fixed

- The source trigger queue's visibility timeout is now sized to the run (default 900s) and backed by a dead-letter queue, so an in-flight run's messages can't be re-read mid-run and a repeatedly-failing object drops to the DLQ instead of cycling forever.

## [v2.7.2] — 2026-06-06

### Fixed

- `.tf` files emitted by `node add` / `node edit` / `node disable`/`enable` are now byte-stable: block attributes write in a fixed canonical order, so re-emitting an unchanged block is a no-op diff instead of reshuffling attribute alignment run-to-run.
- `clavesa ui` now tears down its shared local Derby metastore container on exit, so a subsequent `clavesa pipeline run --env local` no longer fails with "Another instance of Derby may have already booted the database". If a held lock is still hit (e.g. after a SIGKILL, or a `ui` left running), the local run now leads with an actionable remedy: stop `clavesa ui`, or `docker stop` the named container, instead of a raw stack trace.

## [v2.7.1] — 2026-06-05

### Added

- `clavesa pipeline cost [dir]` and a "Cost" card on the pipeline dashboard surfacing clavesa's north-star metric: **cost per billion records processed**. Prices each node's recent runner invocations from a static per-target table (Lambda, Fargate, EMR Serverless; local = $0) and reports the blended cost-per-billion alongside sustained throughput (records/sec). Local pipelines show $0 compute and still report throughput, so the efficiency half holds before deploy. `--json`, `--last N`, local and cloud (ADR-014/015).

### Fixed

- Runner now self-heals a dead Spark session instead of wedging the pipeline. A crashed/heartbeat-killed session was cached and reused on warm Lambda invocations with no liveness check, so every later run (and the scheduled cron) failed with `ConnectionRefusedError` until the container recycled. `_spark()` now probes the cached session and rebuilds it when dead, so the next invocation recovers cleanly. Failed-node telemetry survives a dead session too.
- Runner JVM heap is now sized to the container instead of a hard-coded 1 GB. The launcher capped the driver/executor JVM at `-Xmx1g` regardless of the Lambda's memory, so a shuffle-heavy transform exhausted the heap and GC-thrashed until the session died — even with gigabytes of *container* memory free (it was the JVM heap ceiling, not the container, that ran out). The heap is now ~75% of `AWS_LAMBDA_FUNCTION_MEMORY_SIZE` (or the cgroup limit locally), overridable via `CLAVESA_JVM_HEAP_MB`. Heartbeat/network timeouts were also widened as a secondary cushion, and the resolved Spark master + heap size are logged for diagnosis.
- Local pipeline runs surface the runner container's real stderr. Bundle-run stderr is teed to `_bundle.log` and appended to the failure error even when the container exits 0, so the actual Spark stack trace is visible and failures stop being attributed to the wrong node.

## [v2.7.0] — 2026-06-03

### Added

- `cluster_by` on `output_definitions`: liquid-cluster a non-merge (replace/append) output Delta table on declared columns for prune-friendly reads (e.g. `cluster_by = ["event_date"]` on a fact queried by date). Set via the CLI (`node edit --output-cluster-by`) or the node config panel's "Cluster by" field; it does not change the write mode. Merge outputs already cluster by their merge keys. Capped at Delta's 4-column limit.
- `clavesa pipeline optimize [dir]` and an "Optimize tables" button on the pipeline dashboard: compact a pipeline's Delta output tables. `--recluster` migrates pre-clustering tables to liquid clustering (`ALTER TABLE CLUSTER BY` + `OPTIMIZE`); `--vacuum` prunes tombstoned files. Per-node or whole-pipeline, `--json`, local and cloud.
- `merge_update` on `output_definitions`: per-column merge expressions for `mode = "merge"` outputs, so incrementally-read aggregates accumulate instead of being overwritten. Each column maps to a keyword (`additive`, `min`, `max`, `sketch`) or a raw SparkSQL expression over `target.`/`source.`; unlisted columns keep replace semantics. Fixes lifetime counters, daily `SUM` rollups, and `first_seen`/`last_seen` that merge-replace silently clobbered. Set via `node edit --output-merge-update` or the node config panel's "Merge update" field.

## [v2.6.1] — 2026-06-03

### Fixed

- Cloud per-node run history and column profiles populate again. The runner's `node_runs` / `tables` / `column_stats` observability tables were registered in Glue at an empty placeholder location with no Delta provider, so Athena and the catalog couldn't read them — the data was intact at the warehouse path, just orphaned from the Glue pointer. The runner now repairs each table's Glue location + Delta provider on write; deployed workspaces self-heal on the next run after `workspace upgrade` + deploy. Local was unaffected (no Glue).

### Changed

- `mode = "merge"` output tables are now created with Delta **liquid clustering** on their merge keys (the first 4 if the key is wider — Delta's clustering-column limit), so MERGE upserts and keyed reads prune to the relevant files instead of scanning the whole table. Automatic, no config. Existing tables pick it up when next created (or after a reset); a full recluster of already-written data awaits a compaction command.
- Optimized writes (`delta.optimizeWrite`) are on by default for the runner, coalescing small output files at write time so file counts stay bounded without a manual `OPTIMIZE`.

## [v2.6.0] — 2026-06-02

### Fixed

- Restored table-to-table **incremental (CDF) reads** — the reason for the Iceberg→Delta move (ADR-018) — which had silently broken. The transform module dropped the `incremental_inputs` variable after v0.19.0, so declaring it failed `terraform validate` ("Unsupported argument"), and `pipeline upgrade` *stripped* it — even though the orchestration emitter still read it to build the `delta_table_cdf` descriptor. Net effect: an incremental input fell back to a full scan every run, and a keyed `merge` output behind it that should have deduped instead piled up duplicates. The module re-declares `incremental_inputs` (a passthrough the emitter reads), and `pipeline upgrade` no longer strips it. Authoring shape: `incremental_inputs = ["<alias>"]` + a `merge` output keyed on the upstream's grain. The node config panel's "Incremental upstream reads" toggle now also lists cross-pipeline inputs (it was scoped to same-pipeline transform edges only), so the full-table-vs-CDF choice is settable from the UI for a separate-pipeline medallion, not just the CLI/`.tf`.
- `CLAVESA_MODULE_VERSION` stamped into the pipeline Lambda (provenance on `node_runs`) now tracks the real version — it had drifted, hardcoded at `v2.2.2` since v2.2.2 while the binary moved to v2.5.0. Sourced from the leaf `internal/version` package (no import cycle), so it can't drift again.

### Changed

- The bundled pipeline runner caches an input that multiple nodes read (the medallion shape — one silver table feeding many gold dims) for the duration of a run, so the shared upstream is scanned from S3 once instead of once per node. On the web-traffic gold pipeline this cut per-node overhead enough that `stats = true` now completes in ~526s where it previously hit the 900s Lambda ceiling (GH #14).
- The runner right-sizes `spark.sql.shuffle.partitions` to the runtime instead of using Spark's cluster-oriented default of 200 — ~4 partitions per vCPU (Lambda: 3008 MB → 8, scaling with memory; off-Lambda falls back to CPU count), with AQE coalescing left on. Removes needless task-scheduling overhead on the small-data Lambda tier. (Note: this is a sound default but was *not* the cause of the gold-pipeline 900s timeout — that's per-node file-scan of the small-file upstream plus column-stats passes; see #14.)

### Added

- Nodes can be paused with `enabled = false`: a disabled transform is skipped in runs but keeps its module and last output table, so downstream still reads that table — a pause, not a delete. Settable from the CLI (`clavesa node disable` / `enable <pipeline> <node>`) or the node config panel; paused nodes render dimmed with a "Disabled" badge on the canvas and run DAG.
- Dashboard saves are gated on serving-engine portability (ADR-022). On a cloud workspace each dataset/control query is dry-run via Athena `EXPLAIN` at save, so Spark-only serving SQL (single-arg `to_date`, `APPROX_COUNT_DISTINCT`, a bare timestamp-vs-string comparison, …) is rejected at save with the engine's own message instead of returning 500 at render. Local workspaces (no Athena) are unaffected.

### Fixed

- The "Recent executions" list on a pipeline's Runs tab is ordered newest-first again. Step Functions' `ListExecutions` ordering isn't reliable when several executions start in the same minute (a scheduled run plus cross-pipeline triggers), so the list rendered out of order; the handler now sorts by start time explicitly.
- Catalog now shows real row counts for cloud Delta tables (the "rows" column was blank). The count is derived by walking the Delta commit history — the same computation local already did — instead of reading only the latest commit's record total, which MERGE-mode commits don't carry.
- Catalog's "commits" column shows the true commit count instead of a capped "20+".
- The pipeline runs grid's sticky node column is now opaque — run cells no longer scroll visibly through the "Node · output table" panel.
- The run-detail sheet no longer blurs the page behind it; the backdrop-blur over the live dashboard was the cause of the high CPU and sluggishness while the sheet was open.
- Cloud observability queries (catalog, run history, dashboards) reuse Athena results within a short window, cutting the per-query cold-start on repeated page loads.
- The run-detail DAG now colours live during a cloud (Step Functions) run. The pipeline-status handler's cloud provider was built without an S3 client or the workspace bucket, so it could not read the per-node `_progress/<execARN>/<node>.json` objects the runner publishes each poll tick — in-flight node states came back empty and the DAG stayed grey until the run finished. It is now wired with both, matching the other UI handlers; the runner-side publishing was already working.
- Cloud run status is now live and in sync across the run-detail DAG and the dashboard runs grid: each node turns green the moment it finishes, instead of completed nodes lagging behind a slow Athena read or showing as frozen/pending mid-run. The runner now writes a terminal `succeeded`/`failed` marker into each node's `_progress` file, and the status channel reads node status straight from those files for both running and finished executions — one fast authoritative source per node.
- The run-detail DAG no longer flickers its edge labels or janks the canvas during a live run — per-node status updates no longer trigger a full graph relayout.

- Cloud run history now appears on the dashboard and `/pipelines` (previously "Never run" even though the scheduled runs succeeded). Two causes: (1) the runs-writer Lambda's role was missing `glue:GetDatabase` on the `default` database, so its Spark session failed to initialise and the per-execution `runs` table was never created; (2) on Lake-Formation-enabled accounts the workspace owner — the principal the local `clavesa ui` queries Athena as — had no read grant on clavesa's catalogs, so Athena denied every dashboard query. The orchestration now grants the deploying principal `SELECT`/`DESCRIBE` on each pipeline's database and the system observability catalog.

- Cloud Delta tables now show their real schema in the Glue Data Catalog instead of a single `col array<string>` stub — so the Athena table browser, autocomplete, `information_schema.columns`, external/BI consumers, and Lake Formation (which requires the catalog schema to match the transaction log) all see the genuine columns. Spark's `saveAsTable` registers the stub because the real schema lives in the Delta log; the runner now syncs the actual columns into each Glue table's `StorageDescriptor` after every write, covering transform outputs and the system observability tables (`runs`, `node_runs`, `tables`, `column_stats`). `SELECT` already worked via Spark's `spark.sql.sources.provider=delta` marker; this fixes everything that reads Glue's column metadata.
- Saving a dashboard that uses a control (e.g. a time-range filter) no longer fails with a spurious `PARSE_SYNTAX_ERROR`. The save-time SQL parse-check now expands `{{...}}` control placeholders from the controls' defaults before parsing — the same expansion the render path does — instead of feeding the raw template to the parser, which choked on `{{`.

## [v2.5.0] — 2026-05-31

### Added

- Notebooks have a "Run all" action that runs every code cell top to bottom, sequentially (cells share one Spark session), stopping on the first error. To avoid clobbering the notebook file, the client no longer autosaves while a cell run is in flight: each run is persisted server-side, so a concurrent client autosave during rapid "Run all" execution could otherwise race the server's per-cell write and drop cells. Autosave resumes once runs finish.
- In-flight Spark query feedback in the local UI. While a Spark-backed query runs, the header shows "Spark · running query…" (it previously only reflected worker boot state), the table-detail Columns card shows "querying…" with a spinner, and each column's null % / examples render a loading skeleton instead of a bare "—" — so a pending query reads as loading, not as missing data. Driven entirely client-side from the in-flight query state; "—" now unambiguously means "no data".
- Local querying and pipeline runs now run side-by-side. A shared per-workspace Derby metastore service (the local analog of cloud's Glue) lets the UI's warm Spark query worker keep serving the Catalog, table previews, and `/query` while an on-demand `pipeline run` executes against the same warehouse, and lets a CLI `clavesa pipeline run` run while `clavesa ui` is open. Previously these collided on the single-writer embedded Derby lock and one side failed with `Unable to instantiate SessionHiveMetaStoreClient`. The metastore container is brought up automatically; no configuration needed.

### Changed

- Dashboards are now workspace-level IaC: each definition is a JSON file under `.clavesa/dashboards/<slug>.json`, read directly and version-controlled alongside pipelines and sources (ADR-021). Create/edit now works identically in local and cloud mode (the prior system Delta table could not be written through Athena), survives a warehouse rebuild, and loads hand-authored `*.json` dashboards. Existing dashboards in `.clavesa/dashboards.imported/` or a workspace-root `dashboards/` directory migrate into the registry automatically on first read. Widget SQL still runs through the active engine (local Spark / cloud Athena), unchanged.

### Fixed

- The local warm Spark worker no longer breaks after a long idle. Spark Connect garbage-collects an idle session (default 60m) and the worker cached the session handle forever, so the first query after a few hours failed with `[INVALID_HANDLE.SESSION_CLOSED]` and stayed broken until the worker was restarted. The idle-session timeout is now pushed out to 7 days, and if a session is closed anyway the worker rotates to a fresh session id and retries once (a reaped session id is tombstoned, so reusing it fails again). Queries self-heal transparently.
- The `/query` editor's default query no longer errors on load. It seeded `SHOW NAMESPACES IN clavesa`, but there is no catalog named `clavesa` (tables are addressed `<catalog>__<schema>.<table>` under the default catalog), so it failed with `SCHEMA_NOT_FOUND`. The default is now `SHOW DATABASES`, valid on both the local Spark and cloud Athena engines.
- Catalog no longer double-lists tables that are both deployed and run locally. It now reads only the active environment's world (the Local/Cloud toggle): local mode lists the on-disk warehouse, cloud mode lists Glue. As a bonus, local mode no longer pays the Glue + Delta-log enrichment for cloud tables you weren't viewing.
- Catalog and table-detail no longer spew console errors for a table whose name is not a clean identifier (e.g. a manual `foo.backup_20260530` with a dot). The snapshot, column-stats, and sample queries are skipped for such names instead of firing requests the server rejects with a 400.
- `clavesa ui` now self-heals a missing workspace runner image. If the local `<workspace>/transform-runner:latest` tag is gone (pruned, or only a versioned tag survived a fresh checkout), the warm Spark worker used to fail with a cryptic "pull access denied" and every Spark-backed surface (table preview, `/query`, column profiles) silently errored. Startup now retags the image from the dev/embedded source the same way `workspace init` does, in the background, and prints a clear actionable message if it cannot.
- Pipeline DAG now frames the whole graph on load. A wide fan-out (e.g. a star schema with many dimensions reading one source) no longer spills off-canvas clipped at the top and bottom; the view re-fits once node sizes are measured and can zoom out far enough to show every node.
- Terminal star-schema dimensions no longer raise false "node has no edges" warnings. A transform fed only by a workspace source or a cross-pipeline table is connected to the data flow even though that reference is not an edge between two nodes in its own pipeline.
- Workspace-wide system tables (`runs`, `node_runs`, `column_stats`, `tables`) no longer 400 on their snapshot timeline in a local workspace. They have no owning pipeline, so they carry no `dir`; the data endpoints now dispatch dir-less requests to the workspace-level local provider instead of rejecting them. Removes a batch of console errors on the Catalog page in local mode.
- Catalog and table-detail pages load fast again. The per-table Delta-log schema reads are now cached (5-minute TTL), so repeat catalog loads drop from ~14s to under a second. The table-detail page no longer blocks its Columns card on the whole-catalog query — it renders the schema from the table's own sample as soon as the fast pipelines list resolves, which also fixes the Columns card spinning forever on tables without a column profile.
- Cloud Catalog now shows each Delta table's real schema instead of a single `col array<string>` stub. Glue records Delta tables with a placeholder schema (the real one lives in the Delta log), so the catalog list, the table-detail Columns card, and the editor node cards all mis-reported every cloud table as one column. The catalog now reads the schema from each table's `_delta_log/` on S3, matching the local path (ADR-014). Tables are also correctly badged `DELTA`, which lights up the format and commit-count columns that were blank.

## [v2.4.0] — 2026-05-30

### Added

- Per-run Spark job stats on every node run: peak process memory (`peak_rss_mb`), peak execution memory, memory/disk spill, shuffle read/write, input rows/bytes, stage/task counts (incl. failed tasks), GC time, and executor CPU/run time. Captured by the runner via the Spark event log + `/proc` and stored on the `node_runs` table, so they work for local and cloud pipelines alike. The run-detail node drawer now shows a "Peak memory" reading (with utilization vs allocated) and a "Spark metrics" panel.
- Live in-flight task progress for local and cloud runs: while a transform runs, its stage/task counts stream into the run-detail node (a "124/300 tasks · stage 3/9" progress bar) and the `clavesa pipeline status [dir] [--json]` command. Captured by a Spark statusTracker poller in the runner. Cloud runs surface the same per-node progress, read from the `_progress` objects the runner publishes to S3.
- Rightsizing recommendations (recommend-only): `clavesa pipeline rightsize [dir] [--json] [--last N]` and a "Rightsizing" card in the run-detail node drawer recommend a per-node Lambda memory allocation from the p95 of recent peak RSS, factoring spill. Reads the same `node_runs` metrics for local and cloud pipelines; never re-deploys.

### Fixed

- `clavesa ui` no longer intermittently fails to start its warm Spark worker with `warm Spark spawn failed … docker port … exit status 1 (last output: "")`. Docker Desktop sometimes accepts a port-publish request but never wires the host-side forwarding; the warm-worker spawn now retries with a fresh container, binds the worker to loopback only, and surfaces the real container state + logs when it does fail.

## [v2.3.1] — 2026-05-30

### Added

- The pipeline dashboard's Run button now works for cloud pipelines (was previously local-only) and exposes a Force checkbox + force-nodes input so the UI matches `clavesa pipeline run --force` / `--force-node`.
- `clavesa workspace destroy --yes` and `clavesa pipeline destroy --yes` skip the interactive `yes` prompt. `workspace destroy` also pre-empties the versioned workspace bucket and drains the Athena workgroup so `terraform destroy` doesn't 409 on bucket / workgroup state.

### Changed

- `clavesa workspace upgrade` now upgrades the workspace shell AND every pipeline in one shot; pass `--shell-only` for the previous shell-only behaviour.

### Fixed

- CSV sources now infer numeric column types instead of defaulting every column to STRING (which broke any `WHERE col > N` predicate with a `CAST_INVALID_INPUT` error).
- Local-mode runs that short-circuit early (every node skips, or no work dispatched) now write a terminal `SUCCEEDED` row to the `runs` system table — fixes the phantom `Running` row + `—` duration on the pipeline dashboard.
- `clavesa workspace upgrade` bumps `runner_version` in variables.tf so post-upgrade deploys push the new runner image.
- `clavesa pipeline upgrade --version` help text now states the default is this CLI's module version.
- A transform that reads another transform in the same pipeline no longer fails with `TABLE_OR_VIEW_NOT_FOUND` — a default-only output is now addressed by its bare table name everywhere (module output and runner agreed on the bare name; the module previously emitted a phantom `__default` suffix). (#5)
- String-form intra-pipeline input refs (`inputs = { x = "<schema>.<sibling>" }`) are now ordered correctly; previously they lost their dependency edge and a downstream node could run before its upstream table existed, deadlocking the first run. (#6)
- Cross-pipeline reads now work on Lake-Formation-gated accounts: the runner role is granted read access on each upstream schema it reads, fixing `Insufficient Lake Formation permission(s): Required Describe` that broke the EventBridge medallion cascade. (#4)
- The pipeline dashboard no longer 502s when loading backfills against a cloud workspace (the backfill paths used a non-existent per-node Lambda name instead of the single `clavesa-<pipeline>-runner`).
- `clavesa pipeline backfill list/diff/promote/discard` no longer report `run_id not found` for a default-only transform — the backfill bookkeeping recorded the table as `<node>__default` while the runner writes the bare `<node>`; both canonical-name paths now use the bare name. (#9)

## [v2.3.0] — 2026-05-29

### Added

- `clavesa node edit --set sql=…`, the UI SQL editor, `clavesa dashboards apply`, and `clavesa node preview` now parse SQL before persisting or dispatching — bad SQL is rejected with the parser's pointer-into-SQL message instead of failing after a Spark cold start.
- `clavesa sql lint <file>` — parse-only check for use in pre-commit hooks and CI.
- `clavesa pipeline run --force` (and `--force-node <id>`) bypasses the runner's incremental-skip checks for one run (partitioned source cursor + Delta upstream version cursor). Watermarks still advance on success. Append-mode outputs without `merge_keys` get a duplicate-warning before dispatch.

### Fixed

- Lake Formation-gated AWS accounts (default on accounts created after Aug 2023) now provision cleanly: orchestration emits `aws_lakeformation_permissions` alongside every Glue database it creates, so the runner Lambda no longer hits `Required Describe on clavesa_<workspace>__<schema>` on first read. Deploying principal must be a `DataLakeAdmin`; see the README "Lake Formation-enabled accounts" callout.
- Step Functions executions now fail when any transform in the bundle fails — previously the runner returned a `{status: failed}` payload that SFN treated as success, leaving downstream pipelines silently triggered on hidden failures and the `runs` system table polluted with false-positive successes.
- `clavesa pipeline upgrade` now generates `orchestration.tf` when missing instead of silently skipping the re-sync. Pipelines that ended up without an `orchestration.tf` (older `pipeline create` flows, hand-authored directories) no longer deploy as data-only stacks with no Lambda or Step Function.
- `clavesa pipeline deploy` fails fast with a clear message when `orchestration.tf` is missing, pointing at `pipeline upgrade` or `pipeline orchestration sync` instead of letting terraform emit a cryptic error.
- Append + merge transform outputs now tolerate additive schema drift (default `mergeSchema=true` on append; `MERGE WITH SCHEMA EVOLUTION` on merge). The runner emits one stderr line per run when a new column actually landed.
- Cloud observability and dashboard endpoints return an empty result instead of 500 when the system Delta tables don't exist yet (fresh deploy before first run, or after a system-catalog Glue DB rebuild).

## [v2.2.2] — 2026-05-28

### Fixed

- `clavesa workspace plan`, `clavesa pipeline plan`, and `clavesa
  pipeline destroy` now run `terraform init -input=false` before
  shelling out, so a fresh checkout or a tree after `pipeline
  upgrade` (which rewrites module versions and invalidates
  `.terraform/`) no longer fails with `Initialization required`.
  Idempotent when `.terraform/` is current. Matches what
  `workspace deploy` / `pipeline deploy` have always done.
- Pipeline Lambda's `CLAVESA_MODULE_VERSION` env var now reports
  the actual module version (v2.2.2). v2.2.1 missed bumping the
  emitter's hardcoded literal, so newly-deployed pipelines stamped
  the stale `"v2.2.0"` string into Lambda env and into provenance
  observability output. Architectural follow-up to thread the value
  through `Pipeline` so this can't be missed again is filed in
  TODO.md.

### Changed

- Pipeline-runner Lambda's default `memory_size` is now 3008MB,
  down from 10240MB. New AWS accounts cap per-function memory at
  3008MB until the Service Quotas limit is raised, so the previous
  default made every new-account deploy fail at `terraform apply`
  with a quota error. Users with a raised quota can edit the
  emitted `orchestration.tf` to bump it back up for headroom on
  Spark broadcast tables. Existing pipelines pick up the new
  default on the next `pipeline upgrade` (which re-runs
  `SyncOrchestration`).

## [v2.2.1] — 2026-05-28

### Fixed

- Transform module's `var.inputs` is now `any`, so the documented
  cross-pipeline (`inputs = { x = "<schema>.<table>" }`) and
  registry-source (`inputs = { x = "sources.<name>" }`) authoring
  patterns finally pass `terraform validate`. Previously the typed
  `map(object({...}))` rejected bare strings even though the parser +
  orchestration emitter handled them correctly.
- Pipeline Lambda IAM now grants `s3:GetObject` on external (non-
  workspace) input buckets. v2.2.0 collapsed the per-transform Lambda
  IAM into one pipeline-Lambda role scoped to the workspace bucket
  only, so any pipeline reading from a cross-account S3 source
  (CloudFront logs, public datasets) started 403'ing on upgrade.
  Orchestration emitter now walks every transform's inline + registered
  s3 source buckets, dedupes, and emits an `S3ReadExternal` IAM
  statement listing them. Empty list → no statement.
- `clavesa pipeline backfill stage --node <downstream>` no longer
  errors with `"upstream node X has not produced output yet"` on
  multi-stage pipelines. The single-node backfill path now seeds
  `outputPath` / `outputFormat` for transitive intra-pipeline transform
  upstreams via the same `autoDeltaTableID(...)` the normal-run path
  uses, so `buildInputs` resolves them just like a full pipeline run.
- `resolveWorkspace` now prefers a cwd that IS a workspace over the
  stale global state file at `~/.config/clavesa/current-workspace`.
  Previously `clavesa workspace destroy` could target a different,
  last-used workspace when run from inside a workspace dir — and tear
  down the wrong one. Destructive commands (`workspace deploy`,
  `workspace destroy`, `pipeline deploy`, `pipeline destroy`,
  `pipeline run`) now also echo the resolved workspace name + path
  before acting.
- Dashboard editor: opening a dashboard whose datasets reference a
  control placeholder (e.g. `{{period.start}}`) no longer 400s the
  widget grid. `EditorGrid` now forwards the resolved control params
  to each `<Widget>`, matching the viewer.
- Dashboard editor: the widget drawer's body has padding again; the
  header still spans edge-to-edge so its bottom border looks intact.
- Dashboard editor: the widget drawer now shows a live results
  preview (up to 10 rows) under the SQL editor, sourced from the
  same query that populates the field pickers — no extra request,
  same React Query cache entry.

### Changed

- Transform module's `var.output_definitions.mode` validator now
  accepts `"merge"` (previously `replace, append` only) and the object
  schema includes `merge_keys = optional(list(string), [])`. Merge-mode
  outputs authored via `node edit --output-mode merge --output-merge-keys`
  now pass `terraform plan`; previously failed only on `compute = "cloud"`
  because local runs skip plan.

### Removed

- Transform module's `var.runner_image` (no caller after v2.2.0's
  per-transform-Lambda collapse). `clavesa pipeline upgrade` now
  strips `runner_image = ...` from existing v2.1.x pipeline `module
  "X"` blocks during the v2.1.x → v2.2.1 hop; new transforms authored
  via `node add` don't emit the attribute.
- `"local"` from the transform module's `var.compute` validation list.
  The Go side already rejects `compute = "local"` on input and strips
  it on upgrade; the module's validator now matches.
- Dead `input_buckets` local in `modules/transform/aws/main.tf` (its
  only consumer was the per-transform IAM policy dropped in v2.2.0).
- `internal/orchestration/aslgen` package — multi-state ASL builder
  with no callers after v2.2.0's single-Task SFN collapse.

## [v2.2.0] — 2026-05-28

### Changed

- Pipeline runs (local AND cloud Lambda) now share one container/Lambda
  and one Spark session across every transform in a pipeline. JVM cold
  start is paid once per pipeline run instead of once per transform —
  pipelines with many small transforms see large wallclock wins (a
  14-transform pipeline saves 50–70 s of pure JVM boot on first run
  after idle). Per-node observability (progress, status, output rows,
  error class, node_runs rows) is preserved.
- Cloud: the orchestration emitter now creates one
  `aws_lambda_function "pipeline_runner"` per pipeline (image-based,
  invokes `runner.pipeline_handler`) and a single-Task Step Functions
  state machine that hands the topo-ordered transform list to it as
  the Lambda payload. Per-transform Lambda functions are no longer
  created — the next `terraform apply` after upgrade destroys them and
  creates the pipeline-level Lambda. The 15-minute Lambda cap now
  applies to the whole pipeline.
- Local: `clavesa pipeline run` boots one runner container per
  invocation; transforms execute sequentially via the runner's
  shared `_SPARK` singleton. Per-transform progress streams to stdout
  as JSON-line `_event` markers the Go side dispatches to the run
  channel in real time, so the UI's state.json updates per node as
  before.

### Removed

- The Step Functions PipelineFailed state and per-state Retry/Catch.
  Terminal failures bubble through SFN itself; runs_writer's
  EventBridge rule still captures status changes.
- Multi-task ASL emission paths in `internal/orchestration/aslgen` /
  `tfgen` (`emitStates`, `emitTask`, `emitParallel`, `emitRetryCatch`).
  Side benefit: the multi-root DAG limitation filed after v2.1.2 is
  gone — the runner sees the topo order in the event payload and the
  ASL is always a single Task.

## [v2.1.2] — 2026-05-28

### Added

- Cross-pipeline auto-trigger: pipelines that read another pipeline's
  output via `<schema>.<table>` references now emit an EventBridge rule
  that auto-starts them when the producer pipeline's Step Functions
  execution succeeds. No knob — the cross-pipeline reference is the
  opt-in. Runs from this path stamp `runs.trigger = "upstream"` and
  carry the producer name in `_upstream_pipeline` on the SFN input.

## [v2.1.1] — 2026-05-28

### Fixed

- Pipeline editor now draws edges from cross-pipeline source nodes
  (`<schema>.<table>` references) to their consuming transforms.
- Clicking a cross-pipeline source node in the editor no longer
  crashes the inspector drawer.

## [v2.1.0] — 2026-05-28

### Added

- `clavesa --version` (and `-v`) print the binary version, alongside the
  existing `clavesa version` subcommand.
- SQL editor catches the common `FROM "db"."table"` double-quote mistake
  before sending to the runner, with a friendly hint that Spark reads
  double-quoted text as a string literal not an identifier.

### Changed

- `clavesa workspace init <name>` now scaffolds into `./<name>/` when
  `--workspace` is omitted, instead of writing in-place into the current
  directory. Re-initializing a workspace (existing `clavesa.json`) is
  refused with a clear error. Explicit `--workspace <path>` is unchanged.
- TableDetail's sample query emits bare identifiers (`db.table`) instead
  of double-quoted ones, so the default `SELECT * FROM ... LIMIT 100`
  succeeds on Spark.
- Single-output transforms write their output as `<node>` instead of
  `<node>__default`. Multi-output nodes still use `<node>__<key>`. Read
  paths transparently resolve both the new bare form and the legacy
  suffixed form, so existing tables and bookmarks keep working.
- Local pipelines write Delta tables under a per-catalog warehouse
  layout (`<warehouse>/<catalog>/<schema>/<table>/`), replacing the flat
  `<warehouse>/<catalog>__<schema>.db/<table>/` form. The Hive
  metastore database name stays at `<catalog>__<schema>` for now (Delta
  4.0 doesn't yet support DeltaCatalog as a non-session V2 catalog);
  the nested on-disk shape comes from a `LOCATION` clause on
  `CREATE DATABASE`. The catalog page and table reads transparently
  fall back to the legacy layout for not-yet-rewritten workspaces.
- Catalog API exposes `catalog`, `schema`, and `table` as separate
  fields on each entry. The legacy `database` field stays as a back-
  compat alias for one release.
- UI displays the three-level `<catalog>.<schema>.<table>` shape on
  every table-naming surface — Catalog page tree, TableDetail header
  chip, lineage panel rows, transform input picker, and the SQL
  editor's table browser. The `__default` suffix on single-output
  tables is hidden from display throughout. SQL editors and the
  TableDetail SQL pane still emit the wire form
  (`<catalog>__<schema>.<table>`) because that's what Spark and
  Athena accept (ADR-020).

### Fixed

- Catalog page's "Rows" column shows real counts for local Delta tables.
  Previously rendered `—` because the runner emits per-commit
  `numOutputRows` but no running total; the snapshots endpoint walks
  the commit log respecting each commit's semantics: overwrite (CTAS,
  CREATE OR REPLACE, WRITE Overwrite) resets the running total to that
  commit's `numOutputRows`; MERGE adds `numTargetRowsInserted -
  numTargetRowsDeleted` (updates don't change row count); append adds
  `numOutputRows`; delete subtracts. Merge-keyed dim tables in
  particular now report the correct stable row count across runs.

## [v2.0.0] — 2026-05-27

### Fixed

- Cloud-deployed Delta transforms now register their output tables in
  Glue Data Catalog. Pre-fix, the runner's cloud Spark session ran
  with an in-memory session catalog, so `saveAsTable` wrote Parquet
  + `_delta_log/` to S3 correctly but the table only lived inside
  the Lambda container and vanished on exit — UI Catalog, Athena,
  and cross-pipeline reads all saw nothing. The runner now bundles
  the AWS Glue Data Catalog client for Hive Metastore JARs (Spark 4
  build) and wires `AWSGlueDataCatalogHiveClientFactory` so Spark's
  session catalog federates to Glue. New `CREATE DATABASE` calls
  pin a `LOCATION` derived from `CLAVESA_WAREHOUSE`, fixing the
  follow-on `IllegalArgumentException: Can not create a Path from
  an empty string` from `saveAsTable` on a freshly-created Glue DB.
- Cloud runs against Spark 4 + hadoop-aws no longer fail with
  `NumberFormatException: For input string: "60s"` on the first
  `spark.read.parquet("s3://...")`. The bundled hadoop-aws is now
  3.4.1 (was 3.3.4) to match Spark 4.0.2's hadoop-client-3.4.1
  jars, which use duration strings (`"60s"`) for s3a timeouts.
- `clavesa workspace deploy` no longer rejects a freshly-retagged
  workspace runner image with "does not match the embedded runner
  SHA". The retag path now stamps the `clavesa.runner_sha` label
  via a tiny `docker build` (FROM + LABEL) so the deploy preflight
  recognises it as current.

### Changed (BREAKING — v2.0.0 cutover)

- **Delta Lake replaces Apache Iceberg as the default table format.**
  [ADR-018](docs/decisions/018-delta-table-format.md) supersedes ADR-013.
  Existing Iceberg workspaces (v1.x) cannot be auto-upgraded; recreate
  the workspace under v2.0.0 and re-run pipelines from sources. Athena
  loses INSERT/MERGE on clavesa-managed tables (Athena's Delta support
  is read-only). Gained: Change Data Feed (`readChangeFeed = true`)
  delivers the incremental-MERGE-downstream-of-MERGE-upstream pattern
  Iceberg v2 couldn't serve.
- **Runner upgraded to Spark 4.0.2 + Delta 4.0.0 + Java 17 + Scala 2.13.**
  Iceberg JARs removed; `delta-spark_2.13-4.0.0` + `delta-storage-4.0.0`
  added. Spark session config loads `io.delta.sql.DeltaSparkSessionExtension`
  and wraps `spark_catalog` with `DeltaCatalog`. Single-writer log store
  (`S3SingleDriverLogStore`) is the default for S3-backed warehouses.
  `pyspark[connect]==4.0.2`, pandas 3.0, numpy 2.4, pyarrow 24.0 ride in
  on the pyspark bump.
- **ANSI SQL is now on by default.** Lax casts that silently returned
  NULL in Spark 3 now throw `CAST_INVALID_INPUT`; division by zero
  throws `DIVIDE_BY_ZERO`; integer overflow throws `ARITHMETIC_OVERFLOW`.
  Use `try_cast(x AS <type>)` when you want the old silent-NULL
  behaviour and guard divisions with `NULLIF(divisor, 0)`. Cookbook
  examples already follow these patterns; pre-existing transforms that
  relied on Spark-3 lax casts need updating.
- **VARIANT type + Delta 4 identity columns + type widening GA.**
  New surface inherited from the Spark 4 / Delta 4 bump. VARIANT
  stores semi-structured columns without a declared schema (relevant
  for evolving event payloads); identity columns give monotonically-
  increasing surrogate keys without runner-side wiring; type widening
  lets columns broaden (`int` → `bigint`, `float` → `double`) without
  rewrites.
- **Runner write paths use Delta `DataFrameWriter`.**
  Transform output + system tables (`node_runs`, `runs`, `tables`,
  `column_stats`) and backfill-promote writes now go through
  `df.write.format("delta").mode("…").saveAsTable(…)` instead of
  Iceberg's `df.writeTo(…).createOrReplace()` / `.append()` / `.create()`.
  Append-first-run no longer branches on `tableExists` (Delta auto-
  creates); MERGE first-run still does.
- **Provenance via Delta `commitInfo.userMetadata`.** `clavesa.trigger`
  and `clavesa.run-id` are stamped on every Delta commit (DataFrame
  writes + `MERGE INTO`) by setting
  `spark.databricks.delta.commitInfo.userMetadata` once per
  transform / backfill-promote scope. Surfaces via
  `DESCRIBE HISTORY <table>` — replaces Iceberg's
  `snapshot-property.<key>` summary entries.
- **Incremental reads use Delta Change Data Feed.** The
  snapshot-id-bounded scan (`start-snapshot-id` / `end-snapshot-id`,
  blocked on MERGE upstreams by [apache/iceberg#1949](https://github.com/apache/iceberg/issues/1949))
  is replaced by `spark.read.format("delta").option("readChangeFeed", "true")`
  over `(last_version, current_version]`. CDF is enabled session-wide
  (`delta.properties.defaults.enableChangeDataFeed = true`) so every
  table the runner creates carries it by default — no per-table opt-in.
  When the descriptor carries `merge_keys`, the framework dedupes to
  the latest row per key by `_commit_version DESC`, replacing the
  obsolete v1.x `recency_column` design. The four Iceberg
  metadata-table reads (`.history`, `.snapshots`) now go through
  `DESCRIBE HISTORY`.
- **Docs sweep + v1.x migration recipe.** README, CLAUDE.md, TODO.md,
  and all cookbook recipes updated to reflect Delta as the default
  format. `merge-dim-table.md` gains a "Consuming this dim
  incrementally" section covering the CDF downstream pattern.
  New `docs/cookbook/migrate-to-v2.md` documents the recreate-from-source
  upgrade path for existing Iceberg workspaces.

### Added

- **Dashboard autosave + restore.** The editor now debounces every
  state change to `localStorage["dashboard-draft:<slug>"]`. A reload
  mid-edit surfaces a "Restore unsaved changes" banner; accepting
  re-seeds the editor with the autosaved spec, dismissing discards
  it. Server `updated_at` decides whether a draft is fresher than
  the saved copy (an out-of-date draft is silently discarded so the
  user isn't pestered).
- **Publish-time validation gate on Save.** A pure validator
  (`validateDraft`) runs before the POST and blocks publishes that
  would otherwise break: widget bound to a missing dataset, widget
  with required field-mapping unset for its type, dataset
  referencing `{{name}}` no control declares, field-mapping pointing
  at a column the dataset's last successful result didn't return.
  Failures surface as an inline banner listing each issue; clicking
  one opens the offending widget's drawer. Save pill on the header
  reflects state: saving · saved · blocked.
- **"Create dashboard from this table" on `/tables/:db/:table`.** New
  button next to the table-type badge that opens a fresh dashboard
  preloaded with a `SELECT * FROM <table> LIMIT 100` and one
  full-width table widget bound to it. Disabled when the owning
  pipeline isn't known (a dataset needs a `dir` to dispatch). Spec
  flows via React Router location state so the editor opens directly
  on it, no extra round trip.
- **Dashboard template gallery on `?new=1`.** Picker shows before the
  editor opens: Blank / Scoreboard (four big-numbers) / Line + bar /
  Top-N table. Selection materialises a starting spec and stamps
  `?template=<id>` on the URL so a mid-edit reload rebuilds the same
  shape rather than re-prompting.
- **`world_map` widget — country choropleth.** New dashboard widget that
  colors world countries by a numeric metric from a `(region, value)`
  result. Region codes accepted in ISO 3166-1 alpha-2 (`US`, `DE`) or
  alpha-3 (`USA`, `DEU`); auto-detected from the first non-empty row.
  Optional `tooltip_field` shows on hover. Topology ships in the binary
  via the `world-atlas` package's `countries-50m` TopoJSON — no Mapbox
  token, no tile server. Bundle cost: dashboard chunk grew ~280KB gz.
  Unknown region codes are skipped silently (`console.debug` for the
  author), missing regions render grey. v2 follow-ons deferred (US-state
  choropleth, lat/lng pin maps).
- **Unknown placeholder linter on dataset SQL.** The widget drawer's SQL
  editor now flags `{{name}}` references that no declared control
  provides, with a warning-level gutter mark and an inline hint listing
  the placeholders the dashboard actually accepts. Same regex as the
  server-side parser (`internal/dashboardsql/expand.go`) so what the
  linter accepts is what the runtime accepts. The drawer also surfaces
  an "Available:" chip strip under the SQL editor for click-to-insert.
- **Time-range picker on AWS Console + Grafana standards.** Dashboard
  `time_range` controls now offer 11 quick-pick presets matching AWS
  CloudWatch's range dropdown (5m / 15m / 30m / 1h / 3h / 12h / 24h
  / 3d / 7d / 30d / 90d). "Custom range" reveals a relative
  expression field that accepts Grafana's `now-<n><unit>` syntax
  (`now-1h`, `now-2w`, units `m|h|d|w`) plus the existing absolute
  start/end inputs. URL gains an optional `?<name>.rel=now-1h`
  that re-evaluates on every render — picking "Last 1 hour" no
  longer freezes after the first paint. Absolute pairs (`.start`
  + `.end`) still freeze the window for shareable point-in-time
  links. Legacy preset keys (`last_24h` / `last_7d` / `last_30d`
  / `last_90d`) keep working: dashboards saved before this change
  read back through the back-compat alias in
  `internal/service/timerange.go` and `ui/src/lib/timeRange.ts`.
- **Auto-refresh dropdown on the dashboard controls strip.** Off
  (default) / 30s / 1m / 5m / 15m, URL-synced as `?refresh=30s`.
  When set, the page re-fires every widget query on the interval —
  the knob the prior "per-dashboard refresh interval" TODO asked
  for.

### Changed

- **Dashboard editor is chart-first.** The three-tab editor (Datasets /
  Controls / Widgets) is gone; the new shell renders the live grid with
  a per-widget side drawer that holds everything for that widget — title,
  type, SQL, field mapping, layout — in one place. Selection is URL-synced
  (`?widget=<id>`) so deep links and the back button work. Field pickers
  populate automatically as you type SQL (idle-debounced, last good
  columns kept sticky through transient errors), with per-role type
  hints (numeric columns first for `value_field` / `y_field`, etc.).
  Datasets stay shareable — promote any widget's inline query to a
  named dataset from the drawer, then bind other widgets to it.

### Fixed

- **SQL linter now installs on the first paint.** `CodeEditor`'s lint
  compartment was reconfigured in a post-mount `useEffect` that ran
  before CodeMirror created its view, so the initial reconfigure
  dispatch was a no-op and the linter never attached. `onCreateEditor`
  now also reconfigures the lint compartment, so the linter is live
  immediately. Affects the dataset-SQL placeholder linter (above) and
  the transform-editor SQL parse-error linter.

## [v1.1.7] — 2026-05-25

### Added

- **`clavesa workspace upgrade`.** Refreshes the workspace's embedded
  modules tree and the local runner image to the running binary's
  `ModuleVersion`, and rewrites `module "workspace" { source = … }`
  in `main.tf` to the new version with the `./` prefix Terraform 1.x
  requires. Per-pipeline counterpart is `pipeline upgrade <dir>`;
  before v1.1.7 there was no discoverable workspace equivalent and
  the workaround was re-running `workspace init` (not advertised by
  its help text).

### Fixed

- **Local-mode pipelines now surface run history.** `GET /pipeline/status`
  and `GET /pipeline/execution` were cloud-only — local pipelines
  showed empty "Recent executions" forever. Local mode now reads from
  the on-disk run-state files.
- **Local-mode `/data/*` endpoints return 400 instead of 500 when `?dir`
  is missing.** Previously fell back to the cloud provider, whose nil
  Athena client crashed the request. Cloud mode unchanged.
- **Pre-ADR-016 Glue DBs (`clavesa_<pipeline>`) now appear in the
  catalog.** Un-migrated workspaces showed "AWS available, 0 tables"
  with no signal; the catalog filter now accepts the legacy
  single-underscore form and logs a hint to run
  `clavesa pipeline upgrade`.
- **`pipeline list` no longer false-positives on dirs whose .tf files
  literally contain the substring "clavesa"** (e.g.
  `bucket = "clavesa-prod"` in a non-pipeline sibling). The marker
  now matches the embedded-modules path (`.clavesa/modules/`) or the
  legacy GitHub `?ref=` form.
- **Hyphenated pipeline names (`marketing-funnel`) now render runs in
  PipelinesList.** UI was sanitising `-`→`_` before joining against
  `runs.pipeline`, but the runs writer stores the literal name.

### Changed

- **HTTP handlers route through one canonical service.Service instead of
  building a fresh one per request.** Two endpoints (`node rename`,
  `node connect`) plus the workspace-level pipeline-CRUD handlers
  previously bypassed cache eviction; the wired service is now used
  uniformly.

### Fixed

- **Orchestration: ASL Catch.Next no longer references PipelineFailed
  from inside a Parallel branch.** v1.1.5's tfgen emitted
  `Catch = [{ Next = "PipelineFailed" }]` on every Task — including
  those nested inside Parallel branches. AWS rejected the state
  machine with `MISSING_TRANSITION_TARGET` because a branch's States
  map is its own scope; PipelineFailed only exists at the top level.
  Inner Tasks and inner Parallels now omit the Catch — errors
  propagate up to the enclosing Parallel state, whose own Catch (in
  top-level scope) sends control to PipelineFailed. Same semantic
  behaviour, valid ASL.
- **`workspace init` writes `source = "./.clavesa/modules/…"` with the
  required `./` prefix.** Terraform 1.x rejects the bare form as
  "ambiguous registry / local". Existing workspaces parse the bare
  form via hclparser's embedded-form heuristic and get rewritten on
  next `clavesa workspace upgrade`.
- **`pipeline upgrade` strips deprecated `incremental_inputs = [...]`
  from `main.tf`.** The transform module dropped the variable in
  v0.19.0 but `pipeline upgrade` left old declarations in place;
  affected pipelines failed `terraform validate` with "Unsupported
  argument". The upgrade migration now removes the line alongside
  the existing `compute = "local"` cleanup.
- **`tests/runner/test_runs_writer.py` references the new sidecar
  path.** v1.1.5 moved `runs_writer/index.py` to
  `internal/orchestration/sidecar/runs_writer/` but the Python test
  file kept the deleted path, leaving the v1.1.5 release commit
  test-red.

## [v1.1.5] — 2026-05-25

### Added

- **Notebooks.** Multi-cell SQL + PySpark notebooks (Jupyter `.ipynb`)
  at `<workspace>/notebooks/<name>.ipynb`. Cells share one SparkSession
  via per-notebook Spark Connect session_id; Python globals persist
  across cells. `%%sql` / `%%python` magic for per-cell language.
  Local-only in v1. CLI parity: `clavesa notebook
  create|list|show|run|delete|clear-outputs`.
- **Query.** Ad-hoc SparkSQL surface — top-level `/query` page and
  a collapsible "Query this table" pane on `/tables/:db/:table`
  pre-filled with `SELECT * FROM <table> LIMIT 100`. CLI peer:
  `clavesa query "<SQL>"` (or stdin) with `--json`.
- **Graduate cell → transform.** Per-cell `Graduate` button (and
  `clavesa notebook graduate <nb> --cell <id> --to <pipeline> --as
  <name>`) writes the cell source to
  `<pipeline>/transforms/<name>.{sql,py}` and registers a new
  transform node. Closes the explore → productionize loop.
- **Catalog browser sidebar on `/query` and in the notebook editor.**
  Click any workspace table to insert its fully-qualified name at the
  cursor; expand a table to insert column names.
- **Local commands auto-refresh the workspace runner image after a CLI
  upgrade.** CLI now checks the workspace image's `clavesa.runner_sha`
  label against the SHA of the runner files embedded in the binary at
  every local docker entry point; on mismatch it auto-retags from a
  candidate image (cheap) or rebuilds from embedded files (one-time
  per CLI upgrade that touches runner code). Lifts the
  `workspace.EnsureLocalRunnerImage` helper out of `workspace init`
  for reuse by `pipeline run`, `pipeline backfill`, and preview.

### Changed

- **Orchestration is now plain Terraform, not a clavesa module.**
  Generated `orchestration.tf` contains the Step Functions state
  machine, IAM roles, log group, Glue DB, runs_writer Lambda, and
  optional schedule / poller wiring as direct resources. Detaching from
  clavesa now means deleting one header comment and editing standard
  Terraform — no module dependency to vendor. Existing pipelines pinned
  at older versions keep working until re-deployed.
- `/tables/:db/:table` collapses the old Schema-on-left / Sample-on-
  right grid into a single column-oriented "Columns" card (per-column
  name + type + null % + example values, or the rich profile when
  `stats=true`). "Query this table" pane is open and auto-running
  `SELECT * … LIMIT 100` on page load; the separate Sample card is gone.
- Dashboards `CatalogBrowser` lifted to a shared
  `components/CatalogBrowser` with a new `scope="workspace"` mode;
  existing `scope="pipeline"` behaviour unchanged.
- Warm Spark worker now runs Spark Connect (Spark 3.5). Internal
  prep for Spark 4 and per-session isolation; no user-visible change.
- `pipeline run` no longer tears down the warm Spark container —
  Catalog and dashboards stay responsive throughout a transform run.

### Fixed

- **Orchestration: nested fanouts + multi-hop branch states no longer
  unreachable.** v1.1.4 emitted top-level orphan states for any branch
  whose work continued past one Lambda invocation — AWS rejected the
  state machine with `MISSING_TRANSITION_TARGET`. The ASL builder moved
  from HCL (which can't recurse) into Go.
- **`node_runs.module_version` now tracks the CLI version, not the
  image's baked-in build-arg.** Cache retags share an image digest
  across multiple version tags, so the runner's `CLAVESA_MODULE_VERSION`
  ENV (set at image-build time from the Dockerfile ARG) could lag the
  CLI version and the run-detail triage strip would show the stale
  value. Every local `docker run` now passes
  `-e CLAVESA_MODULE_VERSION=<current>`.

## [v1.1.4] — 2026-05-24

### Fixed

- **`backfill promote` evolves the target schema instead of silently
  dropping new columns.** Adding a column to a transform between the
  canonical run and the backfill used to silently drop the new column
  on MERGE (`UPDATE SET *` / `INSERT *` resolved against the target
  schema, then ignored unresolved staging columns), or error with
  `INSERT_COLUMN_ARITY_MISMATCH` on append+allow_duplicates. Promote
  now `ALTER TABLE … ADD COLUMN`s any staging-only columns before the
  merge (Iceberg schema evolution); existing canonical rows read back
  NULL for the added columns. CLI prints the evolved columns; UI
  surfaces them in the promote-success toast; the promote API now
  returns `{"columns_added": [...]}` instead of 204.
- **Backfills card now shows for local pipelines.** The pipeline
  dashboard previously hid the card and stage dialog whenever the
  workspace env was local, even though `backfill_local.go` was fully
  wired. Local pipelines now stage/diff/promote/discard through the
  same UI as cloud (ADR-014).

## [v1.1.3] — 2026-05-23

### Fixed

- **GitHub Release pages actually carry the CHANGELOG section now.**
  v1.1.2 tried to wire this via `goreleaser release --release-notes
  <file>`, but the body came out empty above the footer — most likely
  a silent conflict with `changelog.disable: true`. The release
  workflow now exports the extracted CHANGELOG section as a multiline
  `$GITHUB_ENV` variable, and `.goreleaser.yaml`'s `release.header`
  templates it in via `{{ .Env.CLAVESA_RELEASE_NOTES }}`. Bulletproof,
  doesn't depend on flag-vs-config precedence in GoReleaser.

## [v1.1.2] — 2026-05-23

### Fixed

- **`release` GitHub Action no longer trips GoReleaser's dirty-tree check.**
  The workflow's `Build UI` step ran `vite build` directly — and Vite's
  `emptyOutDir: true` wipes the tracked `internal/ui/dist/.gitkeep`
  placeholder. GoReleaser then refused with `git is in a dirty state`
  and no binaries shipped. The workflow now re-touches the placeholder
  after the Vite build, matching what `make build-ui` does locally. The
  v1.1.1 release tag exists but had no binaries attached because of
  this; v1.1.2 is the first tag to actually publish on the new
  `release` workflow path.
- **GitHub Release pages now show the per-version CHANGELOG section.**
  GoReleaser was configured with `changelog.disable: true` and only a
  static footer, so every release page said the same thing — two
  boilerplate lines. The workflow now extracts the `## [vX.Y.Z]`
  section out of `CHANGELOG.md` and passes it to GoReleaser as
  `--release-notes`, so what users see on the Release page matches
  what shipped.

## [v1.1.1] — 2026-05-23

### Fixed

- **Release snapshot no longer strips `internal/ui/dist/.gitkeep`.** The
  rsync exclude that drops the root-level GoReleaser `dist/` directory
  was unanchored, so it also stripped the nested
  `internal/ui/dist/.gitkeep` placeholder — leaving `go test ./...` to
  blow up on `//go:embed all:dist` until a UI build regenerated the
  directory. v1.0.3 and v1.1.0 both shipped with a red `test` CI
  workflow because of this; the actual binary releases were unaffected
  (their workflow runs a UI build before the embed).

## [v1.1.0] — 2026-05-23

### Added

- **`pipeline backfill` works on `compute = "local"` pipelines.** `stage`,
  `list`, `diff`, `promote`, `discard`, and `dedup-check` all now route
  through the runner image directly against the workspace warehouse when
  the workspace env mode is local, mirroring the cloud (Lambda + Athena +
  Glue) path. Sidecar JSON next to each staging Iceberg dir replaces the
  Glue table tagging the cloud uses, so `list` finds the same metadata
  without a catalog roundtrip.
- **Dashboard controls.** Dashboards can declare top-of-page filter
  controls — a time-range picker (presets `last_24h` / `last_7d` /
  `last_30d` / `last_90d` / custom) and a select dropdown populated by
  a SQL query or static options. Values bind to dataset SQL via
  `{{name}}` placeholders (`{{name.start}}` / `{{name.end}}` for time
  ranges) and round-trip through URL search params so a filtered view
  is shareable. CLI: `clavesa dashboards render <slug> --param key=value`.
- **Pie and donut widgets.** Two new widget types for share-of-total
  categoricals; long-tail categories beyond the top 7 collapse into
  one "Other" slice so the chart stays legible.

### Changed

- **Eager Spark warmup on `clavesa ui`.** The warm Spark worker now starts
  in the background the moment the UI server boots, so the header
  indicator flips to "Starting Spark…" on the first poll and is
  "Spark ready" by the time you click into a table — instead of staying
  stuck on "Spark idle" until a Spark-backed page triggers the lazy
  cold-boot. Skipped in uninitialized workspaces.
- **Airflow-style runtime bars on the pipeline Runs grid.** Each run's
  column header now carries a vertical bar whose height encodes its
  duration and whose color encodes its status, replacing the small
  duration text. Slow runs jump out at a glance.
- **Sticky Node / output-table column reads as a distinct band.** The
  edge-fade gradients on the Runs grid are gone; the sticky left column
  now carries a different background to the scrollable run matrix, so
  it's obvious which side is fixed and which scrolls.

### Fixed

- **Warm Spark worker detects "container up, JVM dead".** `/healthz` now
  runs a probe SQL against the Spark gateway, and the UI server evicts +
  respawns the worker on the next query when py4j surfaces a
  gateway-shutdown error — instead of every dashboard query hanging on a
  dead JVM until you manually restart `clavesa ui`.

## [v1.0.3] — 2026-05-23

### Fixed

- **`brew install --cask` no longer leaves the binary Gatekeeper-quarantined.**
  v1.0.2's cask was missing a post-install hook to strip
  `com.apple.quarantine`, so running `clavesa` after a fresh
  `brew install --cask` got SIGKILL'd. The cask now strips the attr
  via a `postflight` xattr call.

## [v1.0.2] — 2026-05-23

### Changed

- **Homebrew install is now a cask, not a formula.** New invocation:
  `brew install --cask vesahyp/clavesa/clavesa`. Existing formula
  installs are migrated to the cask transparently on `brew upgrade`
  via the tap's `tap_migrations.json`. Driven by GoReleaser's
  deprecation of `brews:` in favor of `homebrew_casks:` (removal
  scheduled for GoReleaser v2.16).

## [v1.0.1] — 2026-05-22

### Added

- **Prebuilt binaries on every release.** GitHub Actions cross-compiles
  `darwin/amd64`, `darwin/arm64`, `linux/amd64`, `linux/arm64` on tag
  push and attaches tar.gz archives + checksums to the GitHub Release.
- **Homebrew tap** at `vesahyp/homebrew-clavesa`. Install with
  `brew install vesahyp/clavesa/clavesa`; `brew upgrade` picks up new
  versions automatically.
- **`clavesa version`** subcommand prints the module version. Used by the
  Homebrew formula's smoke test and as a quick discoverability path for
  anyone wondering which build they're on.
- **Pipeline dashboard "Runs" tab** (renamed from "Nodes"). Airflow-style
  status squares (ok / failed / running / skipped / missing) with hover
  tooltips; "← N older / N newer →" pills when older / newer runs are off
  screen.
- **Run-detail Sheet** — clicking a run column header opens a right-side
  panel with header, DAG, and per-node breakdown. `?run=<id>` URL state;
  `/pipelines/run?…` redirects in for deep-link parity.
- **Cascade skip:** when every upstream of a transform skipped this run,
  the transform skips too — no runner invocation, no Spark cold start.
  Backfilled node_runs rows record the skip.
- **Persistent Spark indicator** in the top header — idle / starting /
  ready, with tooltip on what needs Spark.
- **Live in-flight column** in the grid, sourced from state.json, with
  per-node cells painting live as the run progresses.

### Changed

- **Dashboard reads from the filesystem,** not Spark. Node-runs project
  from `state.json` files, tables-state from each Iceberg
  `metadata.json`. ~40× faster on node-runs, ~20× on tables-state. The
  drill-down Sheet still hits Spark for the richer columns
  (`runner_image_digest`, `cold_start`, etc.).
- **"Rows written" reports net change** (`added - deleted`) instead of
  raw `added-records`. A pure-update merge that rewrites rows in place
  now honestly reports 0.
- **Cloud-only panels** ("Recent executions", "Backfills") hide based on
  workspace env mode, not the per-pipeline `compute` attribute — a
  pipeline that doesn't declare `compute = "local"` no longer nags about
  `terraform apply` while running locally.
- **Run pipeline** stays on the dashboard. The new column appears in the
  grid live; opening the Sheet is explicit.
- **Brand:** sidebar / tab title now read **Clavesλ**, with a database
  SVG favicon.

### Fixed

- **Orphan RUNNING runs** (state.json from a killed orchestrator) are
  auto-downgraded to FAILED on read when the file hasn't been touched in
  60s — the dashboard stops painting them as in-flight indefinitely.
- **`UNKNOWN_MODULE_SOURCE` validator gap** that flagged every node in a
  v0.30.0+ pipeline (the embedded `../.clavesa/modules/vX.Y.Z/...` source
  shape was missing from the allowlist).
- **Graph-tab node overlap** when nodes carry column profiles — dagre
  now gets the rendered card height per node so adjacent rows no longer
  collide.

## [v1.0.0] — 2026-05-21

### Changed

- **Renamed astrophage → clavesa.** Go module path, binary name (`bin/clavesa`),
  CLI command, `CLAVESA_*` env vars, `clavesa_<pipeline>` Iceberg namespace
  prefix, `<workspace>/.clavesa/` metadata dir, `clavesa:*` AWS resource tags,
  local Docker tag (`clavesa/transform-runner`). No upgrade path from v0.x;
  existing v0.x deployments continue to resolve their old `?ref=` via the
  renamed GitHub repo. New deploys land on v1.0.0 fresh.

### Added

- **MIT LICENSE** at the repo root. Copyright 2026 Vesa Hyppönen.

## [v0.30.0] — 2026-05-21

### Changed

- **Terraform modules now ship embedded in the binary.** `workspace init`
  extracts them into `<workspace>/.clavesa/modules/v0.30.0/`; generated
  pipeline and workspace `.tf` files reference modules via relative
  local paths (`../.clavesa/modules/v0.30.0/<type>/aws`). `terraform
  init` no longer fetches from GitHub. `pipeline upgrade` rewrites legacy
  `github.com/vesahyp/clavesa//modules/...?ref=` source URLs into the
  embedded form at the current `ModuleVersion`.
- **Node editor splits into Code and Settings tabs and gains an
  expand-to-fullscreen toggle.** Clicking a transform in the pipeline
  dashboard still opens the right drawer, but the contents are now
  split — *Code* (inputs + SQL/Python editor + output sample) and
  *Settings* (output mode, merge keys, stats, compute target,
  incremental upstream toggles). The expand button (top-right of the
  drawer) swaps the drawer for an overlay that covers the page area
  (left nav stays visible) with a single-column Code layout — inputs,
  editor, then output sample. `Esc` collapses the overlay before
  closing the panel; the SQL/Python buffer survives tab switches.
- **Editor folded into the pipeline dashboard.** `/pipelines/dashboard?dir=…`
  is now the single pipeline page — authoring (DAG, ConfigPanel, node
  palette, preview, pipeline settings) lives in the Graph tab alongside
  the Nodes grid, history, and backfills. The `/editor` route redirects.
- **Click a source or external-table node in the DAG** to open a
  read-only inspector showing the source kind, location, and inferred
  columns (or the catalog row + columns for an external table).
- **Click any node on the run page DAG** to open a drawer with its
  inputs, output, run status, and step logs — no more bouncing back to
  the editor to triage a failed step.
- **Remove a transform input with the X button on each input row** —
  source attachments, external-table references, and upstream edges
  all share one affordance.
- **Edge-delete keybinding works again.** Clicking an edge then pressing
  Backspace or Delete removes it. The previous attempt was swallowed by
  upstream keydown handlers.
- **Pipeline-specific actions moved from the global header to the local
  pipeline header.** Run, Settings, and the validation badge now live in
  PipelineHealthHeader's right side; the app's top bar holds workspace-
  level affordances only (AWS profile, env toggle).
- **DAG nodes show columns and write mode without a click.** Catalog-
  resolved column lists populate every node whose Iceberg table exists,
  and the footer shows the output write mode (`replace`/`append`/`merge`)
  next to the deploy target.
- **Editor drawer extends to the full app height.** ConfigPanel and the
  source / external-table inspector now overlay at the app-shell level
  rather than inside the Graph tab card, so they're not cropped.
- **Auto-preview when an output table exists.** Opening a transform whose
  Iceberg table has rows now samples 10 rows inline and lists the output
  columns in the right-side inputs browser — no Preview click needed.
  The Preview button still re-executes when you want to validate unsaved
  SQL edits.

### Added

- **`clavesa source detach`** — remove an attached input from a
  transform regardless of kind (registry source, external table, or
  upstream edge). The HTTP twin is `POST /api/pipeline/inputs/detach`.

### Fixed

- **Pipeline dashboard's per-node run cells populate again for pipelines
  whose name contains a hyphen** (e.g. `cloudfront-model`). The
  `/api/data/{node-runs,runs,tables-state}` validator rejected hyphens
  on the `pipeline=` query param, and the UI silently underscored the
  name before querying — a contract that broke once the runner started
  storing the literal `pipeline_name` (dashes preserved) in
  `node_runs.pipeline` / `runs.pipeline`. Validator now accepts the
  shape `pipeline create` accepts; UI passes the dir-derived name as-is.

- **Catalog page now labels `column_stats` and `dashboards` as clavesa
  system tables.** Both live in the workspace system catalog alongside
  `node_runs` / `runs` / `tables` but the allowlist was incomplete, so
  they rendered as user tables.

### Changed

- **README quick-start now lands raw NYC TLC trip data as its own
  `trips` transform with `Compute column stats` turned on**, then
  aggregates into `revenue_by_payment`. The Column profile card on
  `/tables/.../trips__default` is part of the documented walkthrough.

- **Preview reuses each upstream transform's existing Iceberg snapshot
  when the pipeline hasn't been edited since the last run.** Previously
  every Preview re-ran every upstream (and re-fetched every source);
  now an upstream's already-materialized output is sampled directly,
  skipping the SQL/PySpark re-execution and the source fetch behind
  it. Any edit to a `.tf`/`.sql`/`.py` file in the pipeline dir
  invalidates the snapshot and falls back to a full re-execute, so
  unsaved upstream edits are never silently ignored.

## [v0.29.0] - 2026-05-20

### Changed

- **The SQL and Python editors are now CodeMirror 6 (was Monaco).** Same
  keywords, schema-aware completion, advisory SQL parse warning, and
  catalog-insert in the dashboard editor. The swap fixes the space-key
  bug where typing space inside the suggest widget sometimes inserted
  a dot.

### Fixed

- **Pipeline dashboard's sticky health header no longer gets painted over
  by the nodes grid as you scroll.** Both were on `z-10`; bumped the
  header to `z-30` so page chrome outranks embedded scroll content.

- **`compute=local` pipelines with a partitioned S3 source now get AWS
  credentials forwarded into the runner container.** `hasS3Input` only
  matched `kind=s3`, not the `kind=partitioned_path` shape registered
  s3 sources resolve to at run time, so the bronze transform failed
  with "Unable to locate credentials".

### Added

- **Opt-in column stats on the Catalog table page.** Toggle "Compute
  column stats" on a transform (editor checkbox or `node edit
  --output-stats`) to render a Column profile card with null %, approx
  distinct, top-10 values, min/max, and p50/p95 per column. Default off.

- **The SQL transform editor has autocomplete and a syntax check.**
  Completion covers SparkSQL keywords and the transform's input aliases
  and columns; `<alias>.` suggests that input's columns. A best-effort
  parse flags syntax errors as advisory warnings (Preview stays the
  authoritative check). The space key no longer accepts a suggestion
  mid-type.

- **Nodes can be renamed.** Click a node's name in the editor config
  panel to rename it, or run `clavesa node rename <pipeline> <old>
  <new>`. The rename moves the module block, every downstream edge that
  reads it, and the transform's SQL/PySpark script files. Note: a node's
  id is also its Iceberg output table name, so a rename renames that
  table too.

- **Compute target is editable in the pipeline editor.** A transform's
  config panel has a **Compute** select — `lambda` / `fargate` /
  `emr-serverless` — matching what `node edit --set compute=` already did
  on the CLI.

- **In-UI dashboard builder.** Create and edit dashboards from
  `/dashboards` — name datasets, bind widgets, save. New `clavesa
  dashboards` CLI: `list` / `show` / `render` / `apply` / `delete`.
- **Stacked bar and bar+line chart widgets.** Stacked bar picks an x
  column and several value columns, stacking one segment per value
  column; bar+line draws a bar metric and a line metric on a shared x
  with dual axes.
- **Filter box on the Dashboards and Credentials lists**, matching the
  Catalog, Pipelines, and Sources pages.
- **Table detail shows the fully-qualified table name** —
  `clavesa.<catalog>__<schema>.<table>` — with a copy button, so it
  drops straight into a dashboard dataset or ad-hoc SQL.
- **Pipeline commands infer the directory from the current directory.**
  Every command that takes a `<pipeline-dir>` argument now accepts it as
  optional — omit it and the command uses the current directory once you
  have cd'd into the pipeline. Run outside any pipeline with no argument
  and the command reports a clear error instead of a bare usage line.

### Changed

- **Pipeline editor wiring is a guided menu, not drag-to-connect.** Each
  node's output handle has a **+** button: create a downstream node
  already wired in, or connect to an existing one. It works on registered
  source nodes too — the menu attaches the source into a new or existing
  transform. Connecting two nodes no longer drops earlier inputs. Select
  an edge and press Backspace to remove it.

- **Dashboard editing is direct-manipulation.** Drag widgets to move
  them and drag a corner to resize, instead of typing grid coordinates.
  Chart fields are picked from dropdowns of the dataset's real columns,
  dataset SQL has a **Run** button that previews the result inline, and
  **Add widget** opens a type picker that seeds sensible defaults. The
  editor is split into **Datasets** and **Widgets** tabs, and each
  dataset's SQL editor has a table browser listing the pipeline's tables
  and columns — click one to drop its name into the query. Saving keeps
  the editor open instead of kicking back to the rendered view.
- **Left-nav order** groups the surfaces you work in — Catalog,
  Pipelines, Dashboards — ahead of the Sources and Credentials
  registries, instead of interleaving them.
- **Dashboards are a shared system table.** Dashboards moved from
  per-workspace JSON files into the `dashboards` system Iceberg table, so
  everyone with workspace access sees the same ones. They follow a
  datasets model: a named SQL query feeds one or more widgets, and each
  dataset names its own pipeline — one dashboard can blend several.
  Existing dashboard files migrate automatically on first load.

- **`pipeline backfill diff/promote/discard` take the pipeline directory
  as a positional argument**, e.g. `backfill diff <pipeline-dir> <run_id>`.
  The `--dir` flag is removed, matching every other pipeline command.
- **Commands prefer the workspace you are standing in.** When the current
  directory is inside a workspace, that workspace wins over one pinned by
  `workspace use`. The pinned workspace still applies from anywhere else.

### Fixed

- **The run-detail DAG shows registered sources.** The per-run graph at
  `/pipelines/run` omitted `source:` nodes; it now renders them like the
  editor and pipeline dashboard do.

- **Dashboard bar and line charts render correctly.** They were drawn
  with `hsl(var(--primary))`, which a browser does not resolve in an SVG
  attribute — bars came out black and lines were invisible; the color is
  now a resolved literal and line widgets show point dots. Y-axis ticks
  compact large numbers (`60M` instead of a clipped `00000`), and the
  hover tooltip is dark-themed, names both the X and Y columns, and
  shows values with thousands separators (`65,533,599.31`). Big-number
  widgets likewise show a compact value (`79.46M`) with the exact figure
  on hover.
- **Drawing an edge from a source node in the editor no longer corrupts
  the pipeline.** Source nodes are read-only; an edge from one used to be
  written as invalid HCL, leaving the pipeline's `.tf` unparseable. The
  editor now refuses the connection and `add-edge` rejects an unknown
  from-node.

## [v0.28.0] — 2026-05-19

### Added

- **Snapshot provenance on the table timeline.** Every entry on a
  table's Volume timeline now carries a badge for what produced it —
  `backfill`, `triggered`, `scheduled`, or `manual` — alongside the
  runner invocation id. Snapshots written outside clavesa show as
  `external`. Works the same for local and deployed pipelines.

### Fixed

- **Backfill review screen no longer errors on leaving.** Promoting or
  discarding a backfill could fire failed requests against the
  just-dropped staging table; the page now exits cleanly.

## [v0.27.0] — 2026-05-18

### Added

- **AWS profile switcher in the app header.** The AWS identity chip is
  now a dropdown: it shows `profile · account-id` and lets you switch to
  any profile in `~/.aws`. The choice is persisted per-workspace
  (`.clavesa/aws-profile.json`, gitignored) and the server restarts
  itself to apply it. CLI twin: `clavesa workspace use --profile`.

- **Compute deploy-target badge on transform nodes.** Each transform
  node in the pipeline graph shows its `compute` target (`lambda` /
  `fargate` / `emr-serverless`) as a small chip in the node footer.

- **AWS identity chip in the app header.** Shows which AWS account /
  profile the UI server is operating as — the quick answer to "why did
  this preview/run 403?". Hidden in local-only mode. Backed by
  `GET /api/runtime/identity`.

- **Warm-Spark status in the app header.** The first Catalog or table
  query of a session waited ~30s while the local Spark worker booted,
  with no hint. The header now shows a "Starting Spark…" indicator
  while it spawns and a brief "Spark ready" when it finishes; it stays
  hidden otherwise. Backed by `GET /api/runtime/workers`.

- **Workspace environment mode (local / cloud).** A per-workspace mode
  drives local-vs-cloud dispatch for pipeline runs and the observability
  surfaces; it defaults to `local`. Set it from the CLI —
  `clavesa workspace use --env local|cloud`, or `pipeline run --env`
  to override a single run — or from the UI: a Local/Cloud toggle in the
  app header switches the whole workspace and refetches every page.

- **Schema-ownership validation (ADR-016).** `pipeline create`, the
  orchestration emitter, and `pipeline deploy` now refuse a configuration
  where a pipeline's schema is already owned by another pipeline in the
  workspace, with an error naming the conflicting pipeline. Each schema has
  exactly one producing pipeline.

- **Schema-scoped Catalog view.** The Catalog page accepts `?catalog=`
  and `?schema=` query params and filters to that catalog or schema,
  with an active-filter banner and a clear affordance. Catalog and
  schema names — in the Catalog headers and the TableDetail breadcrumb
  — are now links that set them. `clavesa workspace tables` gains
  matching `--catalog` / `--schema` filter flags.
- **Preview a registered source.** New `clavesa source preview
  <name>` CLI command and a per-row Preview button on `/sources` sample
  a source's data — http and s3 — without attaching it to a pipeline.
- **Cookbook recipe: changing HTTP source.** New
  `docs/cookbook/http-changing-source.md` — re-fetch a moving HTTP API
  (Hacker News) into a merge-keyed dimension plus an append snapshot
  fact that captures the change history the API never exposes.
  Backed by `GET /api/sources/{name}/preview`. Credential-backed sources
  aren't previewable yet (works in `pipeline run`).
- **Edit a registered source.** New `clavesa source edit <name>` CLI
  command and a per-row edit form on `/sources` update a source's URL,
  format, credentials, partitions, and start-from in place — previously
  the only way to change a source was delete + re-register. The name is
  fixed (pipelines reference it); renaming is still delete + register.
  Backed by `PUT /api/sources/{name}`.
- **Pipeline delete from the UI.** Each pipeline card on `/pipelines`
  carries a trash affordance that fires a confirm dialog and the new
  `DELETE /api/pipelines?dir=` endpoint, mirroring `clavesa pipeline
  delete --force`. The confirm dialog is the UI equivalent of the
  mandatory `--force` flag; cloud teardown still requires `clavesa
  pipeline destroy` first.
- **Pipeline module-version chip on the per-pipeline dashboard.** Shows
  `Module: vX.Y.Z` with `→ vY.Z.A` and an Upgrade button when the
  pipeline's `?ref=` lags behind the latest tag on
  github.com/vesahyp/clavesa. Backed by new `GET
  /api/pipeline/module-version` and `POST /api/pipeline/upgrade`
  endpoints that delegate to `service.UpgradePipeline` — same code path
  the CLI's `pipeline upgrade` uses, so both surfaces rewrite .tf and
  re-sync orchestration identically.
- **Keyboard input wiring in the editor.** The transform Inputs panel
  gains a "Pipeline node" tab alongside Source and Workspace table:
  pick an upstream transform in the same pipeline and type the SQL
  alias, the typed mirror of dragging an edge in the DAG (and of the
  CLI's `node connect --from … --input …`). Intra-pipeline node inputs
  now also appear in the panel's input list, not just the DAG.
- **Source-registration inference hint.** The `/sources` register form
  shows the kind / bucket / prefix / format it will infer from the
  pasted URL, live as you type, before submitting.
- **Workspace creation from the UI.** `clavesa ui` started in a
  directory with no `clavesa.json` now shows a "Create a workspace"
  screen instead of a broken app. The create action POSTs to the new
  `POST /api/workspace/init` — same code path as
  `clavesa workspace init` (manifest, workspace Terraform, runner
  source, local preview image). No server restart needed: the root
  directory is unchanged, it just gains a manifest.
- **`clavesa pipeline lineage <dir>` CLI command.** Prints the
  data-lineage graph (source/transform/destination edges, the catalog
  table each edge flows through, cross-pipeline reads) the UI's
  TableDetail panel already showed. `--json` for scripting. Closes a
  CLI/UI parity gap found in the `--json` audit.
- **`clavesa workspace tables` CLI command.** Lists every Iceberg
  table the workspace catalog owns — the CLI counterpart of the
  Catalog page. `--json` for scripting. Both surfaces call the same
  `CatalogHandler.Tables` core, so the list is identical. Local-pipeline
  tables show without AWS; cloud (Glue) tables need credentials.
- **Type-to-filter search on the list pages.** Catalog, Pipelines, and
  Sources each gain a search box that filters the list client-side as
  you type — Esc or the inline clear button resets it. Catalog matches
  table name, node, output key, catalog, and schema; the count line
  shows `N of M` while filtering. Matching substrings are highlighted in
  the rows that survive the filter.

### Changed

- **CLI commands honor the workspace's AWS profile.** Every CLI command
  now applies `.clavesa/aws-profile.json` (the profile the UI
  switcher / `workspace use --profile` sets) — previously only
  `clavesa ui` did, so a terminal `pipeline run` against a
  cross-account source still needed `AWS_PROFILE` exported by hand.
  `pipeline run` and `pipeline deploy` / `workspace deploy` also print a
  one-line target summary (environment mode + AWS profile) to stderr.

- **The local/cloud toggle is now authoritative.** The workspace
  environment mode is the sole switch for local-vs-cloud dispatch — the
  per-node `compute` attr no longer overrides it. Previously any
  pipeline still carrying `compute = "local"` stayed pinned to the
  local warehouse regardless of the toggle, so switching to Cloud
  appeared to do nothing.

- **"Run pipeline" gives immediate feedback.** Clicking Run now jumps
  straight to the run page, which shows the run live (DAG colored per
  node) instead of the UI freezing until the whole run finished. Local
  runs dispatch in the background; a second run of the same pipeline
  while one is in flight is rejected with a clear message.

- **Pipeline ≡ schema is visible in the UI.** Each Catalog schema
  section now names its producing pipeline and links to that pipeline's
  dashboard; Pipelines list cards show the schema each pipeline writes
  into. The New pipeline dialog hides the schema field behind an
  "Advanced" disclosure — schema defaults to the pipeline name.

- **`compute` is now strictly a cloud deploy target.** `node add` no
  longer writes `compute = "local"` and `node edit --set compute=local`
  is rejected — `compute` selects `lambda` / `fargate` /
  `emr-serverless`. Pipelines run locally by default regardless.
  `pipeline upgrade` strips the legacy `compute = "local"` attribute
  from existing pipelines' `.tf`.

- **Editor laid out around the canvas.** The DAG canvas now fills the
  editor; the node palette, config panel and data preview overlay it
  instead of permanently flanking it. "Add node" is a floating button
  (top-left) that opens a popover. Selecting a node opens a right-edge
  config drawer — closed with its ✕ or Escape — and pans the canvas so
  the node stays clear of the drawer. Preview opens as a centered modal
  (closes on Escape or an outside click), and renders rows as a real
  column-header grid with a sticky header and horizontal scroll —
  previously each record was transposed into one row per field, which
  was unnavigable for wide tables like CloudFront logs (30+ columns).

- **Cross-pipeline reads now work on `compute = "local"`.** A local
  transform can read another pipeline's Iceberg table via `node connect
  --from-table <schema>.<table>` — previously this only resolved under
  `compute = "lambda"`. The local Iceberg warehouse moved from per-pipeline
  (`<pipeline>/.clavesa/warehouse/`) to one workspace-shared warehouse
  (`<workspace>/.clavesa/warehouse/`), so every local pipeline's tables
  share one Hadoop catalog. Existing workspaces auto-migrate their
  per-pipeline warehouses on first load; pre-migration local run history
  for all but one pipeline is dropped and rebuilds on the next run.

- **Pipeline dashboard redesigned around health and a nodes grid.** A
  pinned header answers "is this pipeline healthy?" at a glance — status,
  last run, success rate. Below it, two tabs: Nodes and Graph. The Nodes
  tab is one row per node — its output table (row count + freshness) on
  the left, an Airflow-style run matrix on the right: one column per run
  grouped by day (newest right, each header showing the run's time and
  total duration), each cell a bar whose height encodes that node's
  runtime for that run, so a row reads as the node's duration trend.
  Clicking a node or a cell opens a right-side detail drawer in place —
  the node's inputs, output table + write mode, the chosen run's facts
  (rows written, cold start, compute, runner build, error) and its step
  logs — with a run switcher; a run-column header still opens the full
  run page. Replaces the old stack of disconnected cards (run history,
  per-node activity, output tables) — node, its table, and its runs now
  read as one row instead of three separate vocabularies.
- **Navigation redesign — collapsible sidebar + breadcrumb header.** The
  global nav (Catalog, Sources, Credentials, Pipelines, Dashboards) moved
  from a per-page top bar into a left sidebar that collapses to an icon
  rail; the collapse state is remembered. The header now shows a
  breadcrumb of the current location — every segment clickable, so going
  up a level is one click — and the page's own actions. One consistent
  shell across every page, including the editor, which previously had a
  bespoke bar with no global nav. The ad-hoc per-page "Back to …" links
  are gone; the breadcrumb replaces them.
- **The Pipelines list uses full-width rows, with compute target and run
  health.** It was a grid of cards while every other list page (Catalog,
  Sources, Credentials) used full-width rows; it now matches them — one
  row per pipeline. Each row also shows the compute target (`local` /
  `lambda` / …) and a strip of the last few runs colored by status, with
  the latest run's recency. The run strip loads lazily per row, so the
  list itself still renders instantly.
- **Pipeline DAG shows where each transform writes and how edges read.**
  On both the editor and the pipeline dashboard, every transform node
  footer names its Iceberg output table (`<schema>.<table>`), linked to
  the table's Catalog page. Edges into a transform marked
  `incremental_input` are drawn dashed and animated with an `incremental`
  label; full-read edges stay plain.
- **Pipelines show the registered sources they consume.** The
  `/pipelines` cards list each pipeline's `sources.<name>` references as
  chips, and the per-pipeline dashboard DAG renders them as source nodes
  feeding the transforms. `pipeline list --json` (and `GET /pipelines`)
  carry a new `sources` array. Covers both the http and typed-s3
  reference forms.
- **Catalog groups tables by catalog, with schemas nested inside.**
  Each catalog is one box; its schemas (one per pipeline) are labelled,
  collapsible sub-sections within it, instead of every `(catalog,
  schema)` pair being a separate card that repeated the catalog name. A
  catalog reads as one data model.
- **The `__default` output-key suffix is hidden in the UI.** Catalog
  rows, the TableDetail heading/breadcrumb, and the pipeline dashboard's
  Output tables card show `revenue_by_payment` instead of
  `revenue_by_payment__default` for single-output transforms.
  Multi-output nodes still show their key. The underlying Glue/Iceberg
  table identifier is unchanged.
- **`POST /api/pipeline/edges` and `GET /api/pipelines` now delegate to
  the service layer.** Both HTTP handlers carried their own copy of
  logic the CLI reached through `service.AddEdge` / `service.ListPipelines`.
  The edge handler's inline version *replaced* a transform's whole
  `inputs` map on every connect, silently dropping other edges into the
  same node; routing through `service.AddEdge` (which merges) fixes that.
  `service.PipelineInfo` gained the `cloud` / `compute` fields the list
  handler used to compute on its own, so the CLI's `pipeline list --json`
  now reports them too.

### Fixed

- **Merge-mode transform outputs now deploy to cloud.** A transform with
  `mode = "merge"` + `merge_keys` previously failed `terraform plan` —
  the transform module's output validation only accepted `replace` and
  `append`. Merge is the idempotent shape for dimension tables and
  backfill promotes.

- **Cloud mode no longer 500s on an undeployed workspace.** Switching a
  workspace with no deployed AWS infrastructure to Cloud now shows empty
  observability surfaces (Catalog, dashboards, table snapshots, run
  history) instead of 500 errors.

- **DAG node-output labels show the pipeline's own schema.** A node's
  output-table footer derived the schema from a lineage `via_table`,
  which for a pipeline that only reads cross-pipeline pointed at the
  *upstream* pipeline's schema — the silver `events` node showed
  `bronze.events` instead of `silver.events`. The lineage response now
  carries the queried pipeline's own catalog + schema; the label uses
  that directly.

- **Preview works for transforms that read cross-pipeline.** Previewing a
  transform whose input is an ADR-016 `external_inputs` (`--from-table`)
  reference failed — preview resolved graph edges and registered sources
  but not cross-pipeline tables, so the runner got an empty input map
  (`KeyError` / `TABLE_OR_VIEW_NOT_FOUND`). Preview now samples the
  referenced table from the workspace-shared local warehouse via a
  query-mode runner. Also: the UI preview endpoint now resolves a
  `sql = file("…")` attribute to the file's contents (it already did so
  for `python = file("…")`).

- **Graphs show where a transform's data comes from.** The DAG derived
  synthetic upstream nodes only for registered sources
  (`source_inputs`), and only on the per-pipeline dashboard. A pipeline
  whose only input is a cross-pipeline read (`external_inputs`) — or any
  pipeline opened in the editor — rendered a lone disconnected node. The
  derivation now also covers cross-pipeline reads, and the editor enables
  it too (synthetic source / external nodes are read-only — clicks on
  them are ignored).

- **Editor no longer blanks on a transform with an `s3` source input.**
  Selecting a node whose `source_inputs` held a kind=s3 attachment crashed
  the ConfigPanel (React error #31 — the resolved `{spec_name, bucket,
  prefix, format}` descriptor was rendered directly as a child). The
  inputs list now shows `sources.<name>` for both the s3 descriptor form
  and the http string sentinel.

- **Hive-partitioned `s3` sources keep their partition columns.** The
  runner read prefix-style sources with `recursiveFileLookup`, which finds
  nested files but disables Spark's partition discovery — a source laid
  out `…/day=26/hour=NN/` lost the `hour` column. The runner now detects a
  Hive-partition layout (`name=value/` children) and reads it with default
  partition discovery instead, so the keys surface as columns; non-Hive
  nested layouts still use `recursiveFileLookup`. Runner-image change.

- **Failed-transform errors show the real message.** The runner recorded
  a failed node's `error_msg` with `repr(exc)`, which for PySpark
  exceptions is just `AnalysisException()` — the message dropped. Run
  detail now shows the actual Spark error (e.g. the unresolved-column name
  and suggestions). Runner-image change; rebuild with `make build-runner`.

- **Editor DAG zoom controls are dark-themed.** The React Flow `<Controls>`
  buttons rendered with the library's default white background, showing as
  a stray white box bottom-left of the canvas. They now match the dark
  editor theme, like the minimap.
- **TableDetail sample rows no longer render large numbers in scientific
  notation.** A revenue figure now reads as `79456384.28`, not
  `7.945638428e+07`. Affects local-catalog sample rows and dashboard
  query results.
- **Editor: connecting a second input to a transform no longer drops the
  first.** `POST /api/pipeline/edges` replaced the node's entire `inputs`
  map instead of merging — a transform wired to two upstreams via the UI
  kept only the last one. (See Changed above.)
- **Warm-Spark runner picked up a workspace created mid-session.** The
  persistent query runner resolved its Docker image name once at
  `clavesa ui` startup; if the workspace didn't exist yet it cached
  the invalid `clavesa//transform-runner` reference and every
  catalog / dashboard query failed with "docker: invalid reference
  format". The image name is now resolved lazily per container spawn.
- **Preview now resolves registry-source inputs.** Transforms whose inputs
  reference a workspace-registered source (`inputs = { x = "sources.<name>" }`
  or a typed `source_inputs[x] = { spec_name = "..." }` block) previewed
  empty and failed with `TABLE_OR_VIEW_NOT_FOUND` since v0.21.0. Both the
  CLI (`clavesa node preview`) and the editor's Preview button now
  fetch http and s3 sources from the workspace registry, matching what
  `pipeline run` already does.
- **Editor Preview no longer 400s on relative pipeline dirs.** The UI
  sends `dir=demo`; the preview HTTP handler now resolves that against
  the active workspace (CLI sends absolute paths and was unaffected).

## [v0.26.0] — 2026-05-14

### Added

- Uniform AWS resource tagging across every workspace-managed
  resource. Workspace-emitted `main.tf` now declares
  `provider "aws" { default_tags { tags = {...} } }` with
  `clavesa:workspace` + `clavesa:managed-by = "clavesa"`,
  so every resource any module creates carries the workspace identity
  even if a module forgets to thread tags explicitly. `transform`,
  `source`, and `destination` modules gain a `tags` input variable
  (default `{}`) that merges on top of each module's own `clavesa:*`
  tags. Tag schema documented in `docs/architecture.md` under
  "Resource tagging". One-time billing-console activation of the
  `clavesa:*` keys is still required for Cost Explorer to roll up
  spend by workspace / pipeline.

### Changed

- `clavesa workspace destroy` now sweeps the workspace's system-catalog
  Glue DB (`<system_catalog>__pipelines`, holding the multi-writer
  `runs` / `node_runs` / `tables` tables across every pipeline in the
  workspace) before invoking `terraform destroy`. Same shape as the
  shipped `pipeline destroy` sweep — explicit `yes` confirmation,
  per-table delete via the Glue SDK, `--skip-sweep` to bypass. Pipelines
  should still be destroyed individually first via `clavesa pipeline
  destroy`; this command does not chain into per-pipeline destroys.
- `clavesa pipeline destroy` now sweeps runtime-created Glue tables
  before invoking `terraform destroy`. The runner creates Iceberg
  tables (`<node>__<output>`, plus per-pipeline storage) at execution
  time; none of them are in terraform state, so vanilla `terraform
  destroy` refused with "database is not empty" on
  `aws_glue_catalog_database.pipeline` and the user had to drop into
  the AWS console. The sweep lists every table in the pipeline's Glue
  DB (default `<catalog>__sanitize(<pipeline>)` per ADR-016), prints
  them, asks for explicit `yes` confirmation, then deletes each via
  the Glue SDK before running `terraform destroy`. `--skip-sweep`
  bypasses the step; `--glue-db <name>` targets a different DB (use
  when `var.schema` was overridden from its default). System-DB row
  cleanup (workspace-shared runs / node_runs / tables) is NOT done —
  those rows live inside multi-writer Iceberg tables and would need an
  Athena DELETE; filed as a follow-up.
- `clavesa workspace deploy` and `clavesa pipeline deploy` now run
  the substantive lifecycle `terraform init -upgrade → plan -out=tfplan
  → apply tfplan` with preflight checks, instead of one-shot
  `terraform apply`. Preflight refuses to invoke terraform when
  `clavesa.json` is missing, when AWS credentials don't resolve
  (10s `sts:GetCallerIdentity` against the default credential chain),
  or — for `workspace deploy` only — when the local runner image's
  `clavesa.runner_sha` label doesn't match the embedded runner files
  (catches the stale-image-pushed-silently case). The flow saves the
  plan to `tfplan` and pauses for a `yes` confirmation before applying;
  the plan is removed on success or cancel. New `--yes` / `-y` skips
  the prompt (CI / scripted use); new `--plan-only` stops after `plan`
  without applying. Preflight prints the resolved AWS account + ARN
  before invoking terraform so it's clear which account is about to
  receive the apply.

### Added

- Workspace bucket gets an S3 lifecycle rule expiring objects under
  `athena-results/` (the Athena workgroup's query-result location)
  after `athena_results_retention_days` days (default 14). Without
  this, a workspace running daily accumulates one tiny result object
  per Catalog page hit, dashboard widget reload, and Athena query —
  tens of thousands per year. Set the variable to 0 to disable. Per-
  pipeline `<pipeline>/_athena-results/` written by `runs_writer` is
  not covered (lifecycle prefix filters can't match a wildcard
  segment); lower-volume, deferred.

## [v0.25.0] — 2026-05-14

### Changed

- New pipelines now default `trigger_batch_window = "rate(1 minute)"`
  in their `variables.tf` (was: `null`). S3-event-driven pipelines
  (`source register --kind s3 … --manage-notifications` + transform
  attach) now deploy with a working SQS poller Lambda end-to-end with
  no extra config — matching what `s3-trigger.md`
  promises. Before this, the EventBridge → SQS path was wired but no
  poller drained the queue, so dropped S3 files never triggered runs.
  Existing pipelines on disk keep their old `null` default until the
  user manually edits `variables.tf` or sets the value in
  `terraform.tfvars`; future fresh `pipeline create` invocations get
  the new default.

### Fixed

- `node_runs` and `tables` Iceberg data now lands at the workspace-shared
  `s3://<bucket>/_system/pipelines/<table>/` prefix, matching where
  `runs` already lives. Previously these two were auto-located by Spark
  under the invoking pipeline's per-pipeline `_warehouse/` prefix, so a
  second pipeline in the same workspace would have written to a
  different S3 path even though both register against the workspace-
  wide system Glue DB. Tables created before this change keep their
  existing location (Iceberg pins LOCATION at create time); fresh
  deployments get the unified path.
- S3-trigger pipelines no longer occasionally miss a freshly-arrived
  event. The poller Lambda now uses `receive_message(VisibilityTimeout=0)`
  instead of `ApproximateNumberOfMessages`, which is eventually
  consistent. IAM policy gains `sqs:ReceiveMessage`, drops
  `sqs:GetQueueAttributes`.
- Workspace `main.tf` no longer emits the `data.aws_region.current.name`
  deprecation warning on every `terraform plan` / `apply`. Renamed to
  `.region` (AWS provider v6+ form).
- `clavesa node edit … --output-merge-keys <col>` on its own now
  flips the output's `mode` to `"merge"` in the emitted HCL — the flag's
  help text and `merge-dim-table.md` both promise this, but the CLI was
  only setting `merge_keys` while leaving `mode` empty. Side effect:
  the local-pipeline-run path fell through to `mode = "replace"` and
  ran a full-table `createOrReplace` instead of `MERGE INTO`, so
  snapshot history showed repeated `append +N` ops instead of the COW
  `overwrite +N/-N` the recipe documents. Now matches the cloud
  orchestration path and the runner's own merge-keys-implies-merge
  default.

### Added

- TableDetail's **Lineage** panel now surfaces registered-source upstreams
  (`inputs = { x = "sources.<name>" }`) as a synthetic upstream chip
  labelled `sources.<name> · source-registry`. Previously the panel said
  "No upstream" for transforms whose only input was a registered source,
  contradicting the `multi-stage-pipeline` cookbook's claim that bronze's
  lineage shows the source as upstream.

### Fixed

- `clavesa workspace init --workspace <dir>` now creates `<dir>` if it
  doesn't exist. Previously the command errored with a confusing message
  pointing at `clavesa.json`, forcing every cookbook to start with
  `mkdir -p <dir>`.

## [v0.24.0] — 2026-05-14

### Added

- **Snapshot-bounded incremental reads on transform upstreams.**
  `multi-stage-pipeline.md`'s "what's coming" placeholder is now
  shipped. Mark an upstream alias on a downstream transform with
  `clavesa node edit <node> --incremental-input <alias>` (or the
  matching checkbox in the editor's right-panel "Incremental upstream
  reads" section). The runner reads only Iceberg snapshots committed
  since the consumer's last successful run, tracking watermark per
  `(consumer, alias)`. First run reads full, stamps watermark to the
  current snapshot; subsequent runs read the
  `(last_seen, current_snapshot]` range via Spark's
  `start-snapshot-id` / `end-snapshot-id` options. ADR-014 parity:
  local pipelines store watermarks under `.clavesa/watermarks/`,
  cloud uses the existing pipeline-bucket convention. At-least-once
  on retry, same caveat as partitioned-source incremental; pair with
  `mode = "merge"` + `merge_keys` for idempotent shapes.
- **Multi-output transforms work end-to-end** (rolled up from
  Unreleased). `python-transform.md`'s "Multiple outputs" recipe was
  honest-but-broken; the orchestration emitter hard-coded `outputs = {
  default = "" }` so cloud deployments silently dropped non-default
  keys back to runner-side auto-tables with no per-key mode or
  merge_keys plumbing. Emitter now writes one entry per declared
  `output_definitions` key, and local `pipeline run` carries the same
  per-key payload. New `clavesa node edit --add-output <key>` /
  `--remove-output <key>` flags declare extra output keys without
  hand-editing HCL; matching "Extra outputs" list in the editor's
  right-panel **Output** section. Single-default replace-mode
  transforms emit unchanged (bare-string back-compat).

## [v0.23.0] — 2026-05-14

### Added

- **Registered s3 sources auto-wire S3 event triggers.** Attaching a
  kind=s3 source now materialises one `module "src_<name>"` per source
  into `orchestration.tf`, so the SQS queue + EventBridge rule + poller
  Lambda actually exist on `terraform apply`. Without this, registered
  sources only fired on the cron schedule. Existing pipelines pick up
  the wiring on the next `clavesa source attach` or `pipeline upgrade`.
- **`source register --manage-notifications`.** Have terraform own the
  source bucket's `aws_s3_bucket_notification` (EventBridge enabled).
  Skips the out-of-band `aws s3api put-bucket-notification-configuration`
  step when clavesa owns the bucket. Off by default; the resource is
  authoritative and replaces other notification config. Matching
  checkbox on `/sources` Register → Advanced.

## [v0.22.0] — 2026-05-14

### Added

- **Registered s3 sources work on cloud-compute.** New
  `var.source_inputs` on `modules/transform/aws` accepts the resolved
  source descriptor (bucket / prefix / format / partitions /
  start_from) as a typed object; `clavesa source attach` writes
  there. Closes the TODO #29 plan-time rejection: cloud-deployed
  transforms with registered s3 sources now `terraform plan` cleanly,
  and the Lambda's IAM read scope includes the source bucket
  automatically. Legacy `inputs = { x = "sources.X" }` still parses
  and runs locally; cloud users with that shape re-`source attach` to
  migrate.

- **`source register --partitions` / `--start-from`.** Declare
  Hive-style partition keys on a registered s3 source for incremental
  reads. Runner walks the partition tree, advances a watermark each
  run, reads only new partitions. Matching fields on the `/sources`
  Register form (Advanced). Parquet only.

- **`node edit --output-mode` / `--output-merge-keys`.** Set the
  default-output write mode (`replace` / `append` / `merge`) and the
  merge-key list from the CLI without hand-editing
  `output_definitions` in `.tf`. The editor's right-panel grows a
  matching "Output" section. ADR-015 parity for the merge workflow.

- **Backfill UI (Gate 1, UI half).** PipelineDashboard grows a Backfills
  card on cloud pipelines: list open staging tables, **Stage backfill**
  opens a dialog (node + from + to + `--direct`), each row links to a
  new `/backfills?dir=&run=` review page that mirrors `pipeline backfill
  diff` (staging vs canonical row counts, schema match, merge-key
  counts) plus inline **Promote** / **Discard** actions. ADR-015 parity
  with the v0.21.0 CLI; backed by new `/api/backfills` REST endpoints.
  Append-mode Promote uses a column dropdown sourced from the staging
  schema (auto-picks `event_id`-shaped columns) with a live "would
  update X / would insert Y" preview so the user sees consequences
  before pressing the button; "just append anyway" is tucked under
  Advanced. Local pipelines hide the card (cloud-only feature today).

### Changed

- **Backfill matching/new-key counts now count staging rows, not
  joins.** `pipeline backfill diff` (and the new dedup-check) used
  `staging JOIN canonical` which double-counted when canonical had
  duplicate keys — "200 staging rows would update 400" was confusing
  nonsense. Now uses `WHERE EXISTS` so matching + new always sums to
  staging row count.

### Fixed

- **Backfill Stage dialog: clicking Stage was a silent dead end.** The
  dialog mounts when the dashboard mounts (it's always present, just
  hidden via the `open` prop), and `useState` captured an empty
  `transformNodes` array because the pipeline graph fetch hadn't
  returned yet. The dropdown visually showed `passthrough` (browsers
  render the first option when a controlled `value=""` doesn't match),
  but React state stayed empty — `handleStage` hit the "no node"
  early-return, the toast fired and auto-faded in milliseconds, and
  the user just saw a closed dialog and nothing else. Now a useEffect
  syncs `node` when `transformNodes` lands. Caught the hard way by a
  real button-click rather than a curl test.
- **Console 502s after Promote/Discard.** React Query was refetching
  the diff and dedup-check endpoints for a staging table that had
  just been dropped. Switched to `removeQueries` for those per-run
  keys before navigating away.

- **Local `runs` table now matches the cloud schema (ADR-014 parity).**
  v0.21.0 added `target_table` to the cloud runs_writer's Iceberg schema
  but I missed the matching column in the runner-side `_runs_schema()`,
  so local pipelines wrote 11-column runs tables while cloud wrote 12.
  Surfaced by a README walkthrough against `/tmp/clavesa-readme-walk`:
  catalog page showed `runs · 11 columns`. Existing local tables widen
  on next write via `.option("mergeSchema", "true")`; no migration
  needed. Caught the lesson too: runner-touching commits need the
  README walkthrough before push, not after.

### Removed

## [v0.21.0] — 2026-05-13

### Added

- **Backfill (Gate 1) — CLI surface.** Replay a transform over a historical
  partition window into a parallel Iceberg staging table; review before
  promote.

      clavesa pipeline backfill stage <dir> --node <n> --from <c> --to <c>
      clavesa pipeline backfill list <dir>
      clavesa pipeline backfill diff <run_id> --dir <pipeline>
      clavesa pipeline backfill promote <run_id> --dir <pipeline>
      clavesa pipeline backfill discard <run_id> --dir <pipeline>

  Staging table named `<canonical>__backfill__<run_id>`, tagged in Glue
  with `clavesa:backfill = true` plus the window range so the Catalog
  page and `backfill list` can find it. Promote/discard route through
  the runner Lambda (Spark MERGE INTO, same engine that wrote the
  staging); diff reads via Athena (read-only COUNT + schema). Mode-aware
  promote: `merge` outputs MERGE on declared keys; `append` outputs
  refuse unless `--force-dedup <col>` (drops dupes via MERGE) or
  `--allow-duplicates` (plain INSERT); `replace` outputs not supported
  in this slice — use `--direct` at stage time.
- **`--direct` escape hatch on stage** writes straight to the canonical
  target, skipping staging. Trigger stamped as `backfill-direct` so it's
  distinguishable from a normal manual run.
- **Runner `_operation` event kind.** When the Lambda event carries
  `_operation = "backfill_promote"` or `_operation = "backfill_discard"`,
  the runner skips the transform path and runs the matching SparkSQL
  MERGE / DROP TABLE. Same Spark/Iceberg path that powers transform
  writes, so MERGE semantics stay consistent with `mode = "merge"`
  outputs.

### Changed

- **`runs.target_table` column** added to the workspace system catalog's
  `runs` Iceberg table. NULL on regular runs; on SFN-driven backfill
  runs (future slice) the runs_writer Lambda extracts the staging table
  from `_backfill.target_outputs` and records it so the UI can join
  target → staging. `ALTER TABLE ADD COLUMNS` ships in the
  runs_writer's bootstrap, so pre-v0.21 tables widen on next write.
- **TRIGGER_VALUES** in runs_writer accepts `backfill` and
  `backfill-direct` alongside `manual`/`scheduled`/`event`.

### Fixed

### Removed

## [v0.20.2] — 2026-05-13

### Added

- **`mode = "merge"` output (Gate 4).** Transforms declare
  `output_definitions = { default = { merge_keys = ["id"] } }`; the
  runner generates `MERGE INTO target USING source ON keys WHEN MATCHED
  UPDATE * WHEN NOT MATCHED INSERT *`. First run creates the table (no
  rows to match against); subsequent runs upsert on the declared keys.
  When `merge_keys` is set and `mode` is unset, defaults to `"merge"`.
- **Node palette accepts an optional name** before adding a transform —
  the node and its output table id (`<name>__default`) both carry the
  name. Empty falls back to `transform1`.
- **Editor breadcrumb links to the pipeline dashboard.** Click the
  pipeline name in the editor header to reach Run pipeline.
- **Editor input picker — cross-pipeline tables (ADR-016 Slice 2d).**
  The transform "Add input" affordance gains a *Workspace table* tab
  beside the existing *Source* tab. Picks any Iceberg table produced
  by another pipeline in this workspace; writes the
  `inputs = { alias = "<schema>.<table>" }` shorthand. New endpoint
  `POST /api/pipeline/external-table/attach` is the HTTP twin of the
  CLI `node connect --from-table` command.

### Changed

- **PipelinesList rows open the pipeline dashboard** (not the editor
  directly). Dashboard's Open editor button keeps the round-trip one
  click.
- **Orchestration module `var.nodes` typed `any`** (was
  `map(object({inputs = map(any), outputs = map(any), ...}))`).
  Terraform's map-of-object unification refused multi-node pipelines
  whose nodes carried mixed shapes — partitioned-source inputs (object)
  next to Iceberg-table inputs (string), or merge outputs next to
  replace outputs. The new emitter always writes dict-form outputs for
  non-default modes, including `merge_keys = []` for non-merge outputs,
  so the module accepts both old and new pipelines.

### Fixed

- **Partitioned-source reads now preserve Hive partition columns.**
  Multi-path reads (`spark.read.parquet(*paths)`) drop year/month/day/
  hour columns unless `basePath` is set, so a transform appending to a
  table created in full-prefix mode failed with
  `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA`. Runner now passes
  `option("basePath", "s3://<bucket>/<prefix>/")` on partitioned reads.
- README quick-start now matches reality 1:1 — UI surfaces, navigation
  flow, table names, bonus-dashboard SQL.
- Pipeline dashboard no longer 500s on a fresh pipeline (empty
  ExecutionStates / NodeRuns).
- Transform Save no longer 500s when the round-tripped config carries
  `output_definitions = { default = {} }` or parser synthetic keys.
- Pipeline-run OOM on default Docker Desktop memory: the warm-Spark
  worker is now evicted for the duration of the run.
- Inputs section refreshes immediately after Attach instead of needing
  a node re-select.

## [v0.20.1] — 2026-05-12

### Added

- **Cross-pipeline reads (ADR-016 Slice 2).** Transforms can address
  Iceberg tables produced by other pipelines in the same workspace
  via `<schema>.<table>` strings in their `inputs` map. CLI:
  `clavesa node connect <pipeline> --from-table <schema>.<table>
  --to <transform>`. Orchestration emitter resolves the reference to
  the runner's `spark.table()` call at sync time.
- **Cross-pipeline lineage edges.** The Lineage panel on TableDetail
  surfaces upstream/downstream rows that cross pipeline boundaries
  with a distinct chip + the producing/consuming pipeline name.
  Unresolved references render as `(external)`.

### Changed

- **Catalog page and TableDetail surface the three-level namespace.**
  Tables group under `<catalog> / <schema>` headers; the workspace
  system catalog renders with a `system` badge and sorts last. Table
  URLs become `/tables/<catalog>/<schema>/<table>`; pre-v0.20
  `/tables/<db>/<table>` bookmarks auto-redirect.
- **Transform IAM scoped to the workspace catalog instead of `*`**
  (ADR-016 Slice 2). Transforms read any Iceberg table in their
  workspace's `<catalog>__*` Glue DBs and `<bucket>/*/_warehouse/*`
  S3 prefixes. Writes still pin to this pipeline's schema plus the
  workspace system DB. Resolves Session F P2.

## [v0.20.0] — 2026-05-12

### Changed

- **`runs` / `node_runs` / `tables` moved out of the pipeline schema**
  into a workspace-owned `<workspace>_system.pipelines.*` catalog
  (ADR-016). User pipeline schemas now show only the user's outputs.
  Pre-v0.20 per-pipeline observability tables stay in place but are
  no longer written or read — query them directly in Athena for history.

- **Warm Spark worker for `clavesa ui`.** The Catalog / dashboards /
  TableDetail pages used to spawn a fresh runner container per query,
  paying the ~18-30s Spark JVM cold start every time (1–3 min on
  the literal README landing page). One warm container per pipeline
  warehouse now stays alive for the lifetime of the UI process: first
  call ~15s, subsequent <500ms. Stopped cleanly on Ctrl-C; orphans
  from a SIGKILL'd prior session are swept on next startup. CLI
  one-shots (`pipeline run`, `node preview`) keep per-call containers.

### Added

### Removed

- **Inline source modules — slice 4 (ADR-017) flag day.** Sources are
  workspace-registry entries only. `clavesa node add --type source`
  errors with a clear `source register` redirect; `node add --from`
  is gone (was deprecated in slice 1, dead now). Service
  `AddSourceFromURL`, HTTP `POST /pipeline/sources-from-url`, the UI
  palette's "S3 Source" entry, and the `sourceFetchBridge` plumbing all
  removed. Existing inline `module "src_X" { source = "...source/aws" }`
  blocks in already-authored pipelines continue to parse and run for
  backward compatibility — only the *creation* path is gone. The
  README quick-start collapses from `node add --from … node connect …`
  to `source register --from … source attach …`.

### Added

- **`s3` source kind — slice 3 (ADR-017).** Sources can now point at
  same-account S3 prefixes, not just public http(s) URLs.
  - **CLI:** `source register --from s3://bucket/prefix/` (auto-promotes
    to `kind=s3`, derives bucket+prefix+format from the URL) or explicit
    `--kind s3 --bucket … --prefix … --format …`.
  - **UI:** the same single URL field handles both `https://` and
    `s3://` — server sniffs the prefix.
  - **Runner:** `kind=s3` reads via Spark's S3A. Recursive prefix
    listing on by default for prefix-style paths so `s3://b/events/`
    picks up `events/2024/jan.json` without users encoding the
    partition layout.
  - **Local pipeline-run** forwards `AWS_*` env vars + mounts `~/.aws`
    read-only so `compute=local` pipelines pick up dev creds without
    extra config. Honors `CLAVESA_S3_ENDPOINT` for moto/MinIO
    test infrastructure.
  - **Output cleanups:** `source list --json` and `credential list
    --json` now include the `name` field (was previously dropped via
    storage `json:"-"` tag, breaking `jq` pipes). `source delete
    <unknown>` and `credential delete <unknown>` print "X not
    registered" instead of leaking the filesystem path.
  - **Bug fix:** `file:`-backed credentials now work for local pipeline
    runs — workspace credentials dir is bind-mounted into the runner
    container so the secret payload at the host-absolute path the
    descriptor inlines actually resolves.
- **Credentials registry — slice 2 (ADR-017).** Named secrets at
  `<workspace>/.clavesa/credentials/<name>.json`; sources reference
  them via `--credentials <name>`. The credential file records the
  *reference*, not the secret material itself. Slice 2 supports
  `kind=header` only.
  - **CLI:** `clavesa credential register|list|show|delete`. Three
    secret backends: `arn:aws:secretsmanager:...`, `env:VAR`,
    `file:<workspace-rel>`. Local-only backends (`env:`/`file:`) get
    rejected at orchestration emit for cloud-deployed transforms with a
    clear message.
  - **CLI source register** gains `--credentials <name>` (validated
    against the registry at register time).
  - **UI:** new `/credentials` route + nav link. `/sources` register
    form gains a credential dropdown; rows show a `cred:` chip.
  - **HTTP:** `GET/POST /api/credentials`, `GET/DELETE /api/credentials/{name}`.
    409 + structured `{usages: [{source_name}]}` body when in use.
  - **Runner:** kind=http path resolves the credential at runtime —
    env/file backends in stdlib, `arn:aws:secretsmanager:` via boto3.
  - **`workspace init`** writes `.gitignore` excluding
    `.clavesa/credentials/*.secret` for `file:`-backed payloads.
- **Workspace source registry — slice 1 (ADR-017).** Sources are now
  workspace-level resources at `<workspace>/.clavesa/sources/<name>.json`.
  Pipelines reference sources by name (`inputs = { x = "sources.<name>" }`)
  alongside the existing inline `module "src_X"` shape (inline support is
  removed in slice 4).
  - **CLI:** `clavesa source register|list|show|delete|attach`. Slice 1
    supports `kind=http` only (no auth — credentials registry lands in
    slice 2). `delete` refuses when pipelines reference the source;
    `--force` overrides.
  - **UI:** new `/sources` route — list view, register form, delete with
    inline dependency surfacing.
  - **HTTP:** `GET/POST /api/sources`, `GET/DELETE /api/sources/{name}`,
    `POST /api/sources/{name}/attach`.
  - **Runner:** new `kind=http` input descriptor — runner downloads the
    URL at execution time (cached per Lambda container) and reads the
    file with the registered format.
  - **Orchestration emitter / pipeline run:** both resolve `sources.<name>`
    references against the workspace registry and emit kind-specific
    runner descriptors.
- URL-source authoring on both surfaces (ADR-015 parity):
  - **CLI:** `clavesa node add --from <url>` fetches a public dataset
    (http/https) into the pipeline's `inputs/` dir, infers `format`
    from the file extension, and configures `bucket`/`prefix` in one
    step. Implies `--type=source`; `--name` derives from the URL
    filename when omitted.
  - **UI:** new "Source from URL" affordance in the editor's node
    palette — paste a URL, hit "Fetch & add", same backend service
    method as the CLI.
  - **HTTP:** `POST /api/pipeline/sources-from-url`.
  Collapses the README quick-start's mkdir/curl/node-add/node-edit
  dance into one command.
- README: worked second-dashboard example over the demo pipeline's
  `revenue_by_payment__default` gold table — a copy-pasteable JSON file
  showing all four widget types against real data.

### Fixed

- Seeded `pipeline-runs-<name>` dashboard now queries the ADR-016
  `<catalog>__<schema>` Glue namespace (e.g.
  `clavesa_demo_ws__demo`) instead of the pre-ADR-016
  `clavesa_<pipeline>` form. Previously the seed SQL silently
  returned 0 rows on every workspace where workspace-name ≠
  pipeline-name, which is most of them.
- `node disconnect` and `DELETE /api/pipeline/edges/{id}` actually remove the
  edge for transforms — previously they cleared a non-existent singular
  `input` attr while the canonical `inputs = { … }` map went untouched.
- `clavesa pipeline plan|deploy|destroy <pipeline>` now resolve the
  pipeline arg against the active workspace, matching `pipeline run` and
  every other `pipeline X <dir>` command.

## [v0.19.0] — 2026-05-10

### Added

- `clavesa workspace use <path>` records the current workspace so later
  commands resolve without `--workspace`.
- `clavesa pipeline run` dispatches cloud pipelines to SFN
  `StartExecution` (ADR-014). `--wait` blocks until terminal.
- Workspace bucket: versioning, SSE-S3 default (KMS via `var.kms_key_id`),
  public-access-block. New `var.force_destroy` (default `false`).
- `make validate-examples` runs `terraform validate` on every module
  example; gates `make release-check`.

### Changed (breaking module contract)

- `transform.runner_image` is required and must be a private ECR URI.
  The old public-ECR default never worked.
- `workspace.force_destroy` defaults to `false`. Tear-down of test
  workspaces requires `force_destroy = true` or a manual `s3 rm` first.
- Removed `modules/output-table/aws/` (dead module, no consumers).

### Changed

- `clavesa ui` auto-derives `ATHENA_OUTPUT_BUCKET` from
  `terraform.tfstate` when unset.
- `workspace init` / `pipeline create` print editor/CLI-oriented next
  steps.
- `runs.trigger` rejects unknown values (coerced to `"manual"`); allowed
  set documented as `runs_writer/index.py:TRIGGER_VALUES`.
- All module READMEs rewritten — old content described the retired
  Athena/Glue Jobs/CTAS architecture.

### Fixed

- Pipeline dashboard run-history / node-runs / tables-state panels load
  for cloud pipelines (post-ADR-016 DB encoding).
- Empty pipelines render an empty state instead of a 500.

## [v0.18.1] — 2026-05-09

### Fixed

- Orchestration module now creates the Glue DB at the same encoded
  `<catalog>__<schema>` name the transform module writes to, so
  run-history and table records land in the workspace's catalog
  instead of an orphan `clavesa_<pipeline>` DB. Without this,
  v0.18.0 cloud deploys failed on the transform Lambda's first
  write (Glue `CreateDatabase` AccessDenied).

### Changed (breaking module contract)

- `modules/orchestration/aws` now requires `catalog` and `schema`
  variables (parity with the v0.18.0 transform module). Pipelines
  re-emit `orchestration.tf` automatically on the next mutation
  via the v0.18.1 binary; manual callers must thread both through.

## [v0.18.0] — 2026-05-09

### Removed (breaking)

- Pre-ADR-016 fallback paths dropped. `catalog` and `schema` are
  required everywhere — runner, transform module, encoder, catalog
  handler. Pipelines pinning to v0.18+ must thread both through
  every transform module call or `terraform validate` fails.

### Changed

- Workspaces without a `catalog` field auto-migrate on first
  `Manifest.Load` (gets `clavesa_<sanitize(name)>`). The
  deferred slice 5 migrate-catalog tooling is dropped — this
  one-shot covers the residual case.

### Fixed

- Catalog page (`GET /api/workspace/tables`) no longer surfaces
  tables from other workspaces' Glue DBs in the same AWS account.
  Pre-1g it filtered by the global `clavesa_` prefix; now it
  scopes to the current workspace's catalog. Side benefit: the
  500-error noise from cross-workspace S3 snapshot fetches is gone.

## [v0.17.0] — 2026-05-09

### Added — Three-level namespace (ADR-016 slices 1a–1f)

- `<catalog>.<schema>.<table>` addressing end-to-end. New flags:
  `workspace init --catalog`, `pipeline create --schema`, plus a
  Schema field on the UI's New-pipeline form. Defaults:
  `clavesa_<sanitize(workspace_name)>` and
  `sanitize(pipeline_name)`. Display name and identifier are now
  distinct (e.g. workspace `demo-ws` → Glue DB `clavesa_demo_ws`).
- New-workspace Glue DBs encode as `<catalog>__<schema>` (e.g.
  `clavesa_demo_ws__cloudfront` instead of `clavesa_cloudfront`)
  — different workspaces no longer share a Glue namespace.
- Legacy workspaces (no `catalog` field) keep today's
  `clavesa_<pipeline>` until they migrate.
- `pipeline create` over HTTP now matches the CLI: trigger vars,
  `.gitignore`, orchestration sync, and seed dashboard. Previously
  the HTTP shortcut had drifted.

### Added — Dashboards

- New `/dashboards` route. Saved SQL widgets (`big_number`, `line`,
  `bar`, `table`) over the workspace catalog, authored as JSON in
  `<workspace>/.clavesa/dashboards/<slug>.json`. First
  `pipeline create` in an empty workspace seeds a "Pipeline runs"
  dashboard. Recharts is lazy-loaded so the front-door bundle stays
  ~229 KB gzip. In-UI authoring (drag-resize, query editor, save)
  is follow-up.

### Fixed — ADR-014 local↔cloud parity

- Local pipeline run history populates the dashboard panel (was
  always empty — querying an Iceberg table the local orchestrator
  never wrote). Local provider now reads the filesystem progress
  channel directly.
- Local ExecutionLogs carry per-event `timestamp` (was always `""`).
- Local SampleTable / Query responses carry per-column types.
- ExecutionLogs response carries `source: "cloudwatch"|"local"` so
  the UI can show backend-appropriate hints (`tail <file>` vs
  "query CloudWatch directly").
- `POST /api/dashboards/query` requires `dir` on both backends
  (cloud previously accepted missing `dir` silently).
- Run-duration line widget's X-axis now reads oldest → newest (was
  reversed). Existing dashboards keep their old SQL until edited.
- "Recent executions" placeholder card no longer renders on local
  pipelines (duplicated the Run-history card downstack).
- Catalog correctly labels the `tables` system table.

### Fixed — Backend HTTP error contract

- `GET /api/pipeline*` returns 404 (was 500) when `?dir=` doesn't
  exist.
- `POST /api/pipeline/edges` surfaces parse errors instead of
  silently writing malformed Terraform.
- `GET /api/workspace/tables` uses the standard `{"error":"…"}`
  envelope and degrades to `aws_available: false` (was 500) when
  Glue is unreachable.

### Fixed

- `CLAVESA_QUERY=1` runner mode no longer crashes on
  `TimestampType` columns — Dockerfile installs `tzdata` and sets
  `TZ=UTC`.

## [v0.16.0] — 2026-05-08

- Lineage panel on TableDetail: upstream + downstream neighbors, click-through.
- Catalog freshness chip now lights up for cloud (`compute = "lambda"`)
  pipelines, not just local.
- Sample panel works for local-only Iceberg tables (was 500ing — went
  through Athena unconditionally).
- New `node_runs.output_rows` column (sum of added-records across this run's
  Iceberg outputs); RunDetail surfaces it.
- ~32 KB gzip off the data-first bundle by lazy-loading the legacy editor
  (`/editor` only).

## [v0.15.0] — 2026-05-08

- Per-transform `freshness_sla = "4h"` → Fresh / Aging / Stale chip on
  Catalog tiles. Hidden when no SLA declared.
- Run-detail page (`/pipelines/run?dir=…&run=…`): pipeline DAG colored
  by per-node status, triage strip (module version + image digest),
  inline failure detail, per-node breakdown.
- Per-node sparkline on the dashboard — recent run durations, surfaces
  slow-creep regressions the pass/fail strip misses.
- `clavesa_<pipeline>.tables` writer — runner appends one row per
  Iceberg-mode output. Catalog dashboard panel shows row count + age
  per table.
- Local `pipeline run` writes Iceberg outputs by default (was plain
  Parquet). Closes catalog parity gap.
- Catalog snapshot fetches dispatch by pipeline dir — local tables
  no longer 500.
- Local `runs ↔ node_runs` join works (both sides now stamp
  `sf_execution_arn` consistently).

## [v0.14.0] — 2026-05-07

- New `runner_image_digest` + `module_version` columns on `node_runs`.
  "Which build produced this row?" is a SQL query now.
- `runs.trigger` populated (manual / scheduled / event) via SFN-input
  smuggling. Trigger badge on dashboard Run history.
- Local `runs` table writer — `clavesa pipeline run` appends to
  `clavesa_<pipeline>.runs` so the dashboard's run history works for
  `compute = "local"` too.
- Local–cloud observability parity (ADR-014). The `/api/data/*` and
  `/api/pipeline/execution/*` endpoints accept `dir=`; new
  `internal/observability/` package picks Cloud or Local provider per
  request based on the pipeline's `compute` attr.
- Filesystem progress channel for local runs at
  `<pipelineDir>/.clavesa/runs/<runID>/`.
- Per-pipeline Hadoop warehouse at `<pipelineDir>/.clavesa/warehouse/`
  (was a shared `/tmp` dir).
- Catalog page surfaces local Iceberg tables alongside Glue ones.
- Fixed: `pipeline run` honored only Parquet sources, now CSV/JSON too.
- Fixed: `workspace init` cache stopped serving stale runner images on
  embedded-source edits.

**Upgrade note:** existing cloud `node_runs` schema evolves on the first
write after the upgrade (Iceberg mergeSchema). Trigger one transform run
before querying the new columns from Athena.

## [v0.13.0] — 2026-05-07

- Per-pipeline run history queryable from Athena.
  `clavesa_<pipeline>.runs` (per-execution rollup, EventBridge writer
  Lambda) and `clavesa_<pipeline>.node_runs` (per-invocation, runner
  self-reports). Same SQL surface as user data.
- New endpoints: `GET /api/data/tables/{db}/{t}/snapshots`,
  `/api/data/node-runs`, `/api/data/runs`,
  `/api/pipeline/execution/{states,logs}`.
- Data-first UI: Catalog at `/`, TableDetail at `/tables/:db/:table`,
  per-pipeline dashboard at `/pipelines/dashboard?dir=…`. Legacy editor
  remains at `/editor?dir=…`.
- Live SFN run state on the editor DAG (PipelineNode borders pulse during
  in-flight executions).
- Inline CloudWatch log lines on failed nodes.
- UI rewritten on Tailwind v4 + shadcn + TanStack Query. All backend
  routes mount under `/api/*`.

## [v0.12.0]

Partitioned-source incremental reads + append output mode. Watermarks
land per `(node, input_alias)`. (Pre-CHANGELOG era; see `git log
v0.11.0..v0.12.0`.)

## [v0.11.3]

Fix: orchestration emits Iceberg table id for transform→transform inputs.
See `8d244ed`.

## [v0.11.2]

`pipeline upgrade` re-syncs orchestration; Lambda image digest auto-
updates via `aws_ecr_image` data source. See `b9b1428`.

## [v0.11.1]

Fix: `s3://` scheme mapping for Hadoop-AWS; widened Iceberg warehouse IAM.
See `debd85a`.

## [v0.11.0]

Iceberg auto-tables — every transform output lands as an Iceberg table in
Glue Data Catalog by default (per ADR-013). See `f67aa34`.

[Unreleased]: https://github.com/vesahyp/clavesa/compare/v0.16.0...HEAD
[v0.16.0]: https://github.com/vesahyp/clavesa/compare/v0.15.0...v0.16.0
[v0.15.0]: https://github.com/vesahyp/clavesa/compare/v0.14.0...v0.15.0
[v0.14.0]: https://github.com/vesahyp/clavesa/compare/v0.13.0...v0.14.0
[v0.13.0]: https://github.com/vesahyp/clavesa/compare/v0.11.3...v0.13.0
[v0.12.0]: https://github.com/vesahyp/clavesa/compare/v0.11.3...v0.12.0
[v0.11.3]: https://github.com/vesahyp/clavesa/compare/v0.11.2...v0.11.3
[v0.11.2]: https://github.com/vesahyp/clavesa/compare/v0.11.1...v0.11.2
[v0.11.1]: https://github.com/vesahyp/clavesa/compare/v0.11.0...v0.11.1
[v0.11.0]: https://github.com/vesahyp/clavesa/releases/tag/v0.11.0
