# clavesa segments map

Choose a table's columns for the Segments page (visitor, time, person, users...)

Save the column mapping of a table for the Segments page (ADR-038 point 1),
the same as Choose a table on the page. Visitor (or session) and time are
required. --person names the pipeline's person_id column, and --users-table
the app's user store (one row per user, with its user id and plan): both
turn on the people scope, where a signed-in user is one person on every
browser and every user of the store is counted, events or not (ADR-041).

The Mac builds the table's data on the next pipeline run or snapshot.

Examples:
  clavesa segments map clavesa_ws__traffic.events --visitor uid --session sid \
    --time event_ts --page path --event e --properties q --person person_id \
    --users-table clavesa_ws__traffic.dim_user --users-user user_id --users-plan plan
  clavesa segments map clavesa_ws__traffic.events --delete

## Usage

```
clavesa segments map <database.table> [flags]
```

## Flags

```
      --delete               Remove the mapping
      --event string         Event name column
      --json                 Output as JSON
      --page string          Page path column
      --person string        Person id column: the signed-in user where known, else the browser id (ADR-041)
      --properties string    Event properties column (map, struct, JSON or query string)
      --referrer string      Referrer column
      --session string       Session id column
      --time string          Time column (timestamp or date)
      --users-plan string    Plan column of --users-table
      --users-table string   The app's user store, <database.table> (ADR-041)
      --users-user string    User id column of --users-table (the id the site passes to setAuthId)
      --visitor string       Visitor (browser) id column
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa segments](clavesa_segments.md) — Size segments of a dashboard's sessions, and keep saved segments
- [Command index](README.md)
