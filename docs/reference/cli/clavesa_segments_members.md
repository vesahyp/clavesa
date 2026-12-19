# clavesa segments members

List the known users who match a segment (the Segments page's member table)

List the members of a segment in the people scope (ADR-042): the known
users (a user id on the events or in the app's user store) who match the
segment's conditions, with the columns of the user store (email, plan, and
any other column but the user id), the last visit, and the visits
(sessions) in the range. The accounts of the user store with no visit in
the range match too: they come last, marked "no visit".

The segment is JSON, or @file; with none, every known user is listed.
--csv writes the columns of Download CSV on the page. The page lists
only the members with a visit, a page at a time, and its file holds at
most 5,000 of them; this command lists every member.

Examples:
  clavesa segments members --source map-events --days 30 \
    --segment '{"conditions":[{"kind":"attr","field":"plan","values":["paid"]}]}'
  clavesa segments members --source map-events --csv > members.csv

## Usage

```
clavesa segments members [flags]
```

## Flags

```
      --csv              Output as CSV
      --days int         Days ending at the newest day of the data (default 30)
      --end string       Last day, yyyy-mm-dd
      --json             Output as JSON
      --segment string   The segment, JSON or @file (default: every known user)
      --source string    Event source slug (clavesa segments event-sources)
      --start string     First day, yyyy-mm-dd
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa segments](clavesa_segments.md) — Size segments of a dashboard's sessions, and keep saved segments
- [Command index](README.md)
