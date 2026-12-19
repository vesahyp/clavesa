# clavesa credential delete

Delete a registered credential

Delete a registered credential.

Refuses if any source in the workspace references it. Use --force to
delete anyway (intended for scripted teardown).

A secret in Secrets Manager (arn:aws:secretsmanager:...) stays in AWS;
the command prints, on stderr, its ARN and the command that deletes it.

## Usage

```
clavesa credential delete <name> [flags]
```

## Flags

```
      --force   delete even if sources reference this credential
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa credential](clavesa_credential.md) — Manage workspace credentials (registry)
- [Command index](README.md)
