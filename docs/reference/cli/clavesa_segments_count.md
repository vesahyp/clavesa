# clavesa segments count

Count a segment of an event source (the Segments page's size)

Count one or two segments of an event source, as the Segments page does
(ADR-038). A segment is JSON: {"match": "all"|"any", "within": "",
"conditions": [...]}. Conditions: came_from, pages, event, attr (device,
country, language, plan), sequence, signed_in; any one can carry
"not": true. --scope people counts people: a person is a known user (a
user id on the events or in the app's user store), one person on every
browser. A browser that never signed in is a visitor and no person. People
in the range are the known users with an event in it; the users of the
app's user store with no visit in the range are counted apart, as "no
visit" (ADR-041).

Examples:
  clavesa segments count --source map-events --scope people --days 30 \
    --segment '{"conditions":[{"kind":"attr","field":"plan","values":["paid"]},{"kind":"signed_in","not":true}]}'

## Usage

```
clavesa segments count [flags]
```

## Flags

```
      --days int              Days ending at the newest day of the data (default 30)
      --end string            Last day, yyyy-mm-dd
      --json                  Output as JSON
      --scope string          visitors, sessions or people (default "visitors")
      --segment stringArray   A segment, JSON or @file (repeatable, at most 2)
      --source string         Event source slug (clavesa segments event-sources)
      --start string          First day, yyyy-mm-dd
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa segments](clavesa_segments.md) — Size segments of a dashboard's sessions, and keep saved segments
- [Command index](README.md)
