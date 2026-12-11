# clavesa workspace hosted upload

Upload the tree copy to the hosted UI without a deploy

Upload the read-only tree copy (the same files every deploy uploads)
without a deploy. Use it after a change to dashboards only: the hosted UI
runs only SQL that the tree copy holds (ADR-034). A cloud workspace only;
a local workspace publishes with its summary.

## Usage

```
clavesa workspace hosted upload
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa workspace hosted](clavesa_workspace_hosted.md) — Join or leave the hosted read-only UI
- [Command index](README.md)
