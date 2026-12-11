# clavesa segments query

Count the sessions and visitors of segments

Count the sessions and visitors of segments (--segment, at most 2,
inline JSON or @file; --saved adds every saved segment) in a
range of days (--start, --end, inclusive; default the last 30 days of the
data). With no segment it prints the totals.

## Usage

```
clavesa segments query <dashboard> [flags]
```

## Flags

```
      --detail                Add the top pages, sources and countries of each segment (with --json)
      --end string            Last day, yyyy-mm-dd
      --json                  Output as JSON
      --saved                 Also count every saved segment of the dashboard
      --segment stringArray   A segment definition, JSON or @file (repeatable, at most 2)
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
