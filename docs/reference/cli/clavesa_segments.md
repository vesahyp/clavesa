# clavesa segments

Size segments of a dashboard's sessions, and keep saved segments

Size segments over the sessions dataset a dashboard names in its
"segments" block (ADR-037), and keep saved segments.

A segment is JSON: {"match": "all"|"any", "conditions": [...]}. A condition
is {"field", "op", "values"} or a nested group {"match", "conditions"}.
Fields: source, referrer, landing_page, page, country, device, browser,
visitor_type (new|returning), visits (the visitor's sessions in the range).
Ops: is, is_not, contains, not_contains, starts_with; gte, lte, is for visits.

Saved segments live in .clavesa/segments/<dashboard>.json.

Examples:
  clavesa segments sources
  clavesa segments query heineli --segment '{"match":"all","conditions":[{"field":"device","op":"is","values":["mobile"]}]}'
  clavesa segments query heineli --saved --start 2026-11-01 --end 2026-11-30 --json
  clavesa segments save heineli "Mobile" --segment '{"match":"all","conditions":[{"field":"device","op":"is","values":["mobile"]}]}'
  clavesa segments list heineli
  clavesa segments delete heineli "Mobile"

## Usage

```
clavesa segments
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## Subcommands

- [clavesa segments count](clavesa_segments_count.md) — Count a segment of an event source (the Segments page's size)
- [clavesa segments delete](clavesa_segments_delete.md) — Delete a saved segment
- [clavesa segments event-sources](clavesa_segments_event-sources.md) — List the event sources of the Segments page, and whether each counts people
- [clavesa segments list](clavesa_segments_list.md) — List the saved segments of a dashboard
- [clavesa segments map](clavesa_segments_map.md) — Choose a table's columns for the Segments page (visitor, time, person, users...)
- [clavesa segments members](clavesa_segments_members.md) — List the known users who match a segment (the Segments page's member table)
- [clavesa segments query](clavesa_segments_query.md) — Count the sessions and visitors of segments
- [clavesa segments save](clavesa_segments_save.md) — Save a segment by name (replaces one of the same name)
- [clavesa segments sources](clavesa_segments_sources.md) — List the dashboards that have a segment source

## See also

- [clavesa](clavesa.md) — Visual ETL for Terraform pipelines
- [Command index](README.md)
