# clavesa credential connect-google

Connect a Google account for Search Console (browser consent)

Connect a Google account and store its refresh token as a
google-oauth credential, for a search-console source.

The OAuth client is a Desktop app client (Google Cloud console,
Credentials, Create OAuth client ID, Desktop app). It comes from
--client-file (the client's JSON download; a Web application client is
refused), or --client-id with --client-secret-env VAR (the name of an
environment variable that holds the client secret), or the environment
variables CLAVESA_GOOGLE_CLIENT_ID and CLAVESA_GOOGLE_CLIENT_SECRET.

The command listens on http://127.0.0.1:53682/callback (Google accepts
this loopback redirect for a Desktop app client without registration),
opens the consent page and waits up to 5 minutes. A request to the
callback without this connect's state is answered 400 and ignored.
The secret is written to .clavesa/credentials/<name>.secret (mode 0600,
gitignored), or with --store aws to the Secrets Manager secret
clavesa/<workspace>/<name>, which a cloud deploy needs.

Connecting an existing google-oauth credential again replaces its token.

Example:
  clavesa credential connect-google gsc --client-file ~/Downloads/client_secret.json
  clavesa source add search --kind search-console --site-url sc-domain:example.com --credentials gsc

## Usage

```
clavesa credential connect-google <name> [flags]
```

## Flags

```
      --client-file string         the JSON download of a Desktop app OAuth client
      --client-id string           Desktop app OAuth client ID (default $CLAVESA_GOOGLE_CLIENT_ID)
      --client-secret-env string   name of the environment variable that holds the client secret (default CLAVESA_GOOGLE_CLIENT_SECRET)
      --no-browser                 print the consent URL only; do not open a browser
      --store string               where the secret goes: file (.clavesa/credentials/<name>.secret) or aws (Secrets Manager) (default "file")
```

## Global flags

```
      --keep-metastore     leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)
      --workspace string   workspace root directory (default: current directory)
```

## See also

- [clavesa credential](clavesa_credential.md) — Manage workspace credentials (registry)
- [Command index](README.md)
