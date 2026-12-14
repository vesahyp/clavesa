# clavesa segments count

Count a segment of an event source (the Segments page's size)

Count one or two segments of an event source, as the Segments page does
(ADR-038). A segment is JSON: {"match": "all"|"any", "within": "",
"conditions": [...]}. Conditions: came_from, pages, event, attr (device,
country, language, plan), sequence, signed_in; any one can carry
"not": true. --scope people counts people: a signed-in user is one person
on every browser. People in the range are the people with an event in it,
as visitors are; the users of the app's user store with no visit in the
range are counted apart, as "no visit" (ADR-041). Only a browser shared by
two or more users gives more people than browsers.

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
