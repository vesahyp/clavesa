# Build a dashboard

> **When you have one:** a handful of queries you keep re-running, and you want them saved, laid out, and shareable — charts over your pipeline's tables, refreshed on demand.

A clavesa dashboard is a JSON spec: a set of **datasets** (named SQL queries) and **widgets** (charts bound to those datasets). You author it with `dashboards apply`, smoke-test it from the CLI with `dashboards render`, and view it in the UI at `/dashboards/<slug>`. It runs against the same catalog your pipelines write to — local now, Athena once deployed (same spec, [ADR-014](../decisions/014-local-cloud-parity.md)).

> **Continues from** [multi-stage-pipeline](multi-stage-pipeline.md) and [merge-cdf](merge-cdf.md) — it charts the `taxis` and `daily` tables those built. Run their **Setup** blocks first if you're starting cold.

## Setup (self-contained)

You need the `cookbook` workspace with the `taxis` pipeline (`revenue_kpis`, `revenue_by_payment`) and the `daily` pipeline (`daily_revenue`). If you don't have them, run the recipes above, then:

```bash
export WS=/tmp/clavesa-cookbook
export CLAVESA_WORKSPACE=$WS
```

## Write the spec

A dashboard is one JSON file. Save this as `taxi-revenue.json` — **the file name is the slug** (override with `--slug`; the `slug` field inside the JSON is not used by `apply`):

```json
{
  "title": "Taxi Revenue",
  "datasets": [
    {"name": "totals",     "dir": "taxis", "sql": "SELECT total_trips, total_revenue, revenue_per_trip FROM clavesa_cookbook__taxis.revenue_kpis"},
    {"name": "by_payment", "dir": "taxis", "sql": "SELECT CAST(payment_type AS STRING) AS payment_type, revenue FROM clavesa_cookbook__taxis.revenue_by_payment ORDER BY revenue DESC"},
    {"name": "daily",      "dir": "daily", "sql": "SELECT trip_date, revenue FROM clavesa_cookbook__daily.daily_revenue ORDER BY trip_date"}
  ],
  "widgets": [
    {"id": "w_rev",   "type": "big_number", "title": "Total revenue",          "dataset": "totals",     "value_field": "total_revenue", "layout": {"x": 0, "y": 0, "w": 3, "h": 2}},
    {"id": "w_trips", "type": "big_number", "title": "Total trips",            "dataset": "totals",     "value_field": "total_trips",   "layout": {"x": 3, "y": 0, "w": 3, "h": 2}},
    {"id": "w_pay",   "type": "bar",        "title": "Revenue by payment type", "dataset": "by_payment", "x_field": "payment_type", "y_field": "revenue", "layout": {"x": 0, "y": 2, "w": 6, "h": 4}},
    {"id": "w_daily", "type": "line",       "title": "Daily revenue",          "dataset": "daily",      "x_field": "trip_date",    "y_field": "revenue", "layout": {"x": 6, "y": 0, "w": 6, "h": 6}}
  ]
}
```

- **Datasets** are named SQL queries. `dir` is the pipeline whose context the query runs in (it also picks local vs cloud mode); the SQL itself is fully qualified, so a dashboard can pull from several pipelines at once — this one spans `taxis` and `daily`.
- **Widgets** bind a `type` to a `dataset` and map columns to roles. The role fields depend on the type:
  - `big_number` → `value_field`
  - `sparkline` → `x_field`, `value_field`: a stat tile with a small trend chart of the rows in dataset order. The number is the sum of `value_field` over the rows, or the last row's value with `"aggregate": "last"`. Optional `compare_field` names a column of the same rows to compare with, aggregated the same way, and the tile shows the percent change (only when every row it reads has a value). Your SQL decides what the comparison is, for example `LAG(sessions, 7) OVER (ORDER BY day) AS prev_sessions` for the week before.
  - `line` / `bar` / `stacked_bar` / `bar_line` → `x_field`, `y_field` (+ `series_fields` for stacked, `line_field` for bar_line)
  - `bar` also takes optional `"horizontal": true`: bars run left to right with the labels on the y axis, in dataset order (first row on top), for ranked lists with long labels. Other types refuse it.
  - Any widget takes optional `"headline": true`. The home page of the hosted UI (and the workspace overview) draws the first four headline widgets of each workspace, so a workspace picks its own key charts. List them with `clavesa dashboards headlines` (`--json` for the full specs). A dashboard cannot use the slug `headlines`.
  - `heatmap` → `x_field` (columns), `y_field` (rows), `value_field` (the cell, summed when rows repeat a cell). Categories come in the order of the rows, so put the order in `ORDER BY`; an axis of whole numbers fills every number between its smallest and largest, so a gap still has a column. A tap names the cell. For activity by weekday and hour: `SELECT hour(ts) AS hour, date_format(MIN(ts), 'E') AS weekday, COUNT(*) AS n FROM ... GROUP BY dayofweek(ts), hour(ts) ORDER BY dayofweek(ts), hour`.
  - `funnel` → `x_field` (step name) and `value_field`: one funnel, a step per row in row order (`ORDER BY` sets it). With two or more `series_fields` it draws a funnel per row instead: `x_field` names the row's funnel and the columns are its steps, in the order listed, for example `SELECT button, SUM(viewed) AS viewed, SUM(clicked) AS clicked ... GROUP BY button`. Each step shows its count, its share of the first step and of the step before. Count sessions, not events, so no step can pass the one before.
  - `pie` / `donut` → `y_field`
  - `table` → no field mapping; shows the dataset as-is
  - `world_map` → `value_field`, `region_field` (ISO country code), optional `tooltip_field`
  - `region_map` → `map`, `region_field`, `value_field`, optional `region_key` and `tooltip_field`: a choropleth over your own shapes. Put a GeoJSON FeatureCollection in `.clavesa/maps/<map>.geojson` (at most 4 MB; simplify detailed shapes first). `region_key` is the feature property whose value matches `region_field` (default `name`), compared trimmed and in any case. A region's colour follows the square root of its value, a tap names it, and the regions of your data that the map does not have are listed under it. Either ring winding works. `workspace summary --publish` carries the map files to the hosted UI.
- **Layout** is a 12-column grid: `x` + `w` must be ≤ 12. Widgets flow into the columns you give them.

## Apply and render

```bash
bin/clavesa dashboards apply taxi-revenue.json --workspace $WS
```

```
Applied dashboard taxi-revenue (3 dataset(s), 4 widget(s))
```

`dashboards render` executes every widget's SQL and prints the results — a CLI smoke test that the queries all run. It **exits non-zero if any widget errors**, so it's safe in CI:

```bash
bin/clavesa dashboards render taxi-revenue --workspace $WS
```

```
Taxi Revenue  (taxi-revenue)

• Total revenue  [big_number]
total_trips  total_revenue  revenue_per_trip
2964624      79456384.28    26.8

• Revenue by payment type  [bar]
payment_type  revenue
1             65533599.31
2             10050669.22
...

• Daily revenue  [line]
trip_date                revenue
2024-01-01T00:00:00.000  2442843.25
...
```

## View it

```bash
bin/clavesa ui --workspace $WS
```

Open `/dashboards/taxi-revenue`. The four widgets render on the grid: **Total revenue** shows `79.46M`, **Total trips** `2.96M`, the bar chart breaks revenue down by payment type (axis to 80M), and the line chart plots all 60 days from January through February. The header reads "3 datasets over 2 pipelines". The same page is the editor — click **Edit** to rearrange widgets or tweak SQL, which writes the spec back to `.clavesa/dashboards/taxi-revenue.json`.

## Controls (optional)

Add interactive filters with a `controls` array. A `time_range` control exposes `{{name.start}}` / `{{name.end}}` placeholders to every dataset's SQL; a `select` control exposes `{{name}}`:

```json
"controls": [
  {"name": "tr", "type": "time_range", "label": "Date range", "default": "now-30d"}
]
```

The period picker offers the last 1 hour, 24 hours, 7, 30 and 90 days, plus a custom range. Leave `default` out and the period comes from the time column of the SQL that uses the control (an item of its SELECT list or GROUP BY: `event_hour` or `date_trunc('hour', ts)`, `event_date` or `CAST(ts AS DATE)`, `date_trunc('month', ts)`): 24 hours for data by the hour or finer, 7 days for daily data, 90 days for weekly or monthly data, and 7 days when there is no such column. Table names and WHERE filters do not count, nor does a breakdown such as `hour(ts)`. A period under an hour is read as an hour (the picker shows "Last 1 hour"), and an older default the picker no longer offers (`now-5m`, `now-3h`, `now-12h`, `now-3d`) takes the nearest one left. The page refreshes itself only if the viewer asks (Refresh: off, 5 min, 15 min or 1 hour); each refresh moves a relative period to the new time, so the charts show the newer rows.

Then reference it: `... WHERE trip_date BETWEEN {{tr.start}} AND {{tr.end}}` (clavesa inserts each value as a quoted string literal: do not add quotes). From the CLI, pass values with `--param`:

```bash
bin/clavesa dashboards render taxi-revenue --param tr.start=2024-02-01 --param tr.end=2024-02-29 --workspace $WS
```

Missing params fall back to the control's `default`, with the same rules as the picker. Select controls take a static `options` list or a `sql` query that populates them.

## Verify

```bash
bin/clavesa dashboards apply taxi-revenue.json --workspace $WS    # → "Applied dashboard taxi-revenue (3 dataset(s), 4 widget(s))"
bin/clavesa dashboards list --workspace $WS                       # → taxi-revenue present
bin/clavesa dashboards render taxi-revenue --workspace $WS ; echo "exit=$?"   # → exit=0, all widgets print rows
```

In the UI: `/dashboards/taxi-revenue` shows all four widgets populated (big numbers `79.46M` / `2.96M`, bar + line charts), and `playwright-cli console error` reports 0.

Assertable signals: `render` exits 0 when every widget's SQL succeeds and **non-zero if any fails** (point a dataset at a missing table to see exit 1); `apply` reports the dataset/widget counts; the spec round-trips through `.clavesa/dashboards/<slug>.json`.

## What to expect — and the limits

- **Slug = file name (or `--slug`).** The `slug` field in the JSON is ignored on `apply`; name the file what you want the slug to be.
- **Local renders through warm Spark; deployed pipelines render through Athena.** The spec is portable, but keep widget SQL Trino-compatible if the dashboard will run against a deployed pipeline (see the dialect note in [query-your-data](query-your-data.md#what-to-expect--and-the-limits)).
- **No automatic row cap.** A `table` widget over a million-row dataset will try to return all of it — add `LIMIT` / aggregate in the dataset SQL.
- **First render pays the Spark warm-up** (tens of seconds), then it's quick.
- **Charts animate.** A chart draws in on first show, moves to new values when a control changes (the old values stay on screen, dimmed, while the query runs), and a series turned off from the legend animates out and back in. With "reduce motion" set in the system, charts draw at once.

## Troubleshooting

**`render` exits non-zero / a widget shows an error.** One dataset's SQL failed — `render` prints the failing widget's error. Run that SQL through `clavesa query` to debug it in isolation.

**Widget renders blank in the UI but `render` works on the CLI.** Usually a field-mapping mismatch — e.g. a `line` widget whose `y_field` names a column the dataset doesn't return. Check the widget's role fields against the dataset's columns.

**`apply` created a dashboard with the wrong name.** The slug came from the file name. Rename the file or pass `--slug`.

## Next

You've now gone from a raw URL to a multi-stage pipeline, folded in new data with merge + CDF, explored it in SQL and a notebook, and charted it. That's the round trip. From here, branch into the **real-world ingestion** recipes (S3, HTTP, triggers) in the [cookbook index](README.md).

## See also

- [query-your-data](query-your-data.md) — every widget is a saved query; debug them with `clavesa query`.
- The auto-seeded `pipeline-runs-demo` dashboard (`bin/clavesa dashboards show pipeline-runs-demo`) is a worked example over the `runs` / `node_runs` system tables.
