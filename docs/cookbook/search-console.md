# Search Console: your site's Google search data, every day

> **When you have one:** a site that Google indexes, and you want its clicks, impressions, click-through rate and average position per day, by query, page, country and device, in a table you own and chart.

The `search-console` source kind calls the Google Search Console API when a pipeline runs. It keeps the last imported day as the source's watermark, so each run imports only the new final days. The first run has no watermark and imports the 16 months the API keeps: that is the backfill. The API is free.

## What you'll end up with

- A table `search_console` with one row per day and grain (see below), growing by the new final days on every run.
- A dashboard: clicks and impressions per day, average position, the hidden share, top queries, top pages, clicks by country and by device.

## Prerequisites

- A workspace per the [README quick-start](../../README.md#quick-start).
- A Search Console property for your site that your Google account can see, for example the domain property `sc-domain:example.com`.
- One Google OAuth client of type **Desktop app**, in a Google Cloud project with the Search Console API enabled, and its downloaded JSON (a hand step in Google Cloud Console, done once for all your sites). Google accepts the loopback redirect of a Desktop client without registering it. Pass the JSON with `--client-file`; `clavesa credential connect-google --help` lists the other options.

## The recipe

```bash
cd my-workspace

# 1. Connect Google. A browser opens, you click Allow, and the refresh
#    token lands in .clavesa/credentials/gsc.secret (not committed).
bin/clavesa credential connect-google gsc --client-file client_secret.json

# 2. Register the source.
bin/clavesa source add search --kind search-console \
  --site-url sc-domain:example.com --credentials gsc

# 3. One pipeline, one SQL transform that keeps every row, appended.
bin/clavesa pipeline create search
bin/clavesa node add search --type transform --name search_console
bin/clavesa source attach search search --to search_console --as gsc
bin/clavesa node edit search search_console --set "sql=SELECT * FROM gsc"
bin/clavesa node edit search search_console --output-mode append

bin/clavesa pipeline run search
```

The pipeline file reads the source as `inputs = { gsc = "sources.search" }`, and the output has `mode = "append"`.

Run `pipeline run search` again the next day, or put it on a schedule. The run imports the days after the watermark and appends them. Google finalizes a day 2 to 3 days after it ends, so the newest day in the table is about 3 days old, and a run with no new final day appends nothing.

## The grain column, and the hidden share

The table holds five kinds of rows, told apart by `grain`. The columns that are not filled are NULL.

| grain | filled columns | complete? |
|---|---|---|
| `site` | date | yes: the property total |
| `page` | date, page | yes: every click is on some page (counted by page, see below) |
| `country` | date, country | yes |
| `device` | date, device | yes |
| `query` | date, query, page, country, device | no: rare queries are missing |

Google anonymizes queries that few people searched. Those clicks are in the `site`, `page`, `country` and `device` grains but never in the `query` grain, so a sum of clicks over `grain = 'query'` is lower than the real total. The difference is the hidden share of a day: `1 - clicks(query grain) / clicks(site grain)`. The dashboard draws it as its own line, so you see how much of your traffic the query list cannot name. For a small site it is often more than half.

Country and device are their own grains because Google also drops the anonymized queries when a request combines page with country or device. For `sc-domain:tienoo.com`, 2026-11-01 to 2026-12-17, date and page gave 132 clicks, date and country gave 132, but date, page, country and device gave 41, the same as the query level.

The `page` grain uses Google's count by page: a search that shows two of your pages counts once for each page. So its totals can be a little higher than the `site` totals. For `sc-domain:tienoo.com`, 2026-08-19 to 2026-12-17, the page grain had 498 clicks and 28,727 impressions, the site grain 494 and 27,403; the clicks differed on 4 of 121 days. Use the `site` grain for the totals of the property, and `page` to compare pages.

Never add rows of different grains together: a sum over the whole table counts every click five times. Always filter on `grain`.

Columns: `date` (DATE), `grain`, `query`, `page`, `country` (ISO 3166-1 alpha-3, lowercase, as Google sends it), `device`, `clicks`, `impressions`, `ctr`, `position`, `search_type` (`web` by default).

## The dashboard

[`search-console/dashboard.json`](search-console/dashboard.json) is the template. Its SQL names the table `clavesa_cookbook__search.search_console`: replace `cookbook` with your workspace name (the part after `clavesa_`), then apply it:

```bash
sed 's/clavesa_cookbook__/clavesa_my_workspace__/g' docs/cookbook/search-console/dashboard.json > search-console.json
bin/clavesa dashboards apply search-console.json
bin/clavesa dashboards render search-console
bin/clavesa ui
```

Open `/dashboards/search-console`. A date range control (30 days by default) filters every chart. The queries are Spark and Trino portable ([ADR-022](../decisions/022-interactive-read-engine.md)), so the same file runs on Athena after you deploy.

## Verify

```bash
bin/clavesa source show search                                  # kind search-console, site_url, credentials gsc
bin/clavesa query "SELECT grain, count(*), sum(clicks) FROM clavesa_my_workspace__search.search_console GROUP BY grain"
bin/clavesa pipeline run search                                 # a second run right away appends 0 rows
bin/clavesa dashboards render search-console ; echo "exit=$?"   # exit=0, every widget prints rows
```

To import all 16 months again, for example after a change of the grains, force one run. It starts from `start_from` again, replaces the rows of the days it reads (a Delta `replaceWhere` on `date`, one commit, so the table never holds a day twice), and moves the watermark to the newest final day:

```bash
bin/clavesa pipeline run search --force
```

Every run replaces the days it read in the same way, so a retry after a failed run does not double rows either. The node's output must keep the `date` column for this; if it drops it, the rows are appended.

When Google's load quota for the Search Analytics API runs out during a long first import, the run keeps the complete days it has and the next run continues from there.

[`make verify-cookbook`](../../CLAUDE.md) walks this recipe against a fake Google (`scripts/fake-google.py`, `CLAVESA_GOOGLE_ENDPOINT`) and asserts exact row counts per grain, the site totals, equal clicks in the site, page, country and device grains, a lower query grain and its hidden share, the empty second run and every widget's query. `make gsc-e2e` runs only this recipe.

## Troubleshooting

**`invalid_grant`.** Google refused the refresh token: the consent was revoked, or the OAuth consent screen is in "Testing" status, where Google expires tokens after 7 days. Set the screen to "In production", then run `credential connect-google` again.

**"the Search Console API is not enabled".** Enable it in the Google Cloud project of the OAuth client; the error carries the link.

**A property is missing or returns nothing.** The Google account that clicked Allow must be a user of the property in Search Console. A new property has no data before the day you verified it.
