---
adr: 44
title: The hosted UI may store one Google consent per workspace, and nothing else
date: 2026-12-16
status: Proposed
deciders: Vesa
---

# 044: Google connect in the hosted UI

Adds to [ADR-032](032-hosted-read-only-ui.md) (hosted read-only UI) and
[ADR-017](017-workspace-source-registry.md) (source and credential
registry). The source kind it serves is planned in
[docs/ideas/search-console.md](../ideas/search-console.md).

## Context

The `search-console` source kind reads the Search Console API with a
Google refresh token, kept in a `google-oauth` credential. On the Mac,
`clavesa credential connect-google` gets the token through a loopback
redirect. A person who uses only the hosted UI (https://ui.clavesa.dev)
has no loopback address, so the consent must end at a route of the hosted
service.

ADR-032 keeps the hosted UI read-only. Its server refuses every method
except GET and HEAD (plus the reads of ADR-034), its roles can only read,
it never writes the workspace tree and it never starts a run. ADR-032 left
acting to a later ADR and listed what an action needs: an allowlist of one
route, a fresh sign-in, an `Origin` check and an audit line.

## Decision

**The hosted service may write one thing: a Google refresh token, into
Secrets Manager, under `clavesa/connect/<workspace>/<credential>`.** It
still does not write the workspace tree, does not register the source and
does not start a run.

1. **Two routes.** `POST /w/<ws>/api/connect/google/start` (allowlisted in
   the method guard) returns the Google consent address. It needs a
   sign-in from the last 5 minutes, an `Origin` equal to the UI domain,
   and access to `<ws>` under ADR-035. It keeps the PKCE verifier, the
   workspace and the person in a pending record in the hosted bucket
   (`connect/pending/<state>.json`, 10 minutes). Google redirects to the
   SPA page `/connect/google/callback`, which calls `GET
   /api/connect/google/callback?state&code` with the same Bearer token as
   every other call (the SPA keeps its Cognito token in sessionStorage and
   sets no cookie, and a cross-site request cannot add the header). The
   route takes and deletes the pending record by `state`, checks that the
   token's `sub` is the person who started, then exchanges the code.
   A fresh sign-in is the ID token's `auth_time` within 5 minutes.
2. **The OAuth client** is read at request time from SSM
   `/clavesa-ui/google-connect` (`{"client_id","client_secret"}`). It may
   be the same Google client as sign-in; its redirect list must contain
   `https://<ui_domain>/connect/google/callback`.
3. **The Lambda role can write and cannot read the tokens.**
   `secretsmanager:CreateSecret`, `DescribeSecret` and `TagResource` on
   `secret:clavesa/connect/*`. No `GetSecretValue`, and no
   `PutSecretValue`: a connect only creates. When the secret name
   exists the callback answers 409 ("a secret for credential <name> of
   workspace <ws> exists; choose another name or delete it on the Mac")
   and writes no audit line, so a connect can never replace a token
   that another person stored.
4. **An audit line per connect** in `connect/audit/<date>.jsonl` in the
   hosted bucket: who, when, which workspace, which credential name, the
   secret ARN. Never the token.
5. **The page then shows the two lines to run on the Mac**, with the ARN
   filled in:

   ```
   clavesa credential register <name> --kind google-oauth --secret <arn>
   clavesa source add <name> --kind search-console --site-url <property> --credentials <name>
   ```

   The source enters git as every other source does (ADR-032: git on the
   Mac is the source of the tree).

The pipeline reads the secret where it runs: a local workspace through the
Mac's AWS profile, a cloud workspace through the `secretsmanager:GetSecretValue`
grant that tfgen adds for an `arn:` credential of a `search-console`
source. Both work when the workspace is in the hosted service's account.

## Consequences

- The hosted UI is no longer strictly read-only. The write is one kind of
  object under one prefix, and the role cannot read it back, so a bug in
  the hosted server cannot leak a token it stored.
- A workspace in another AWS account cannot read the secret yet: the
  default `aws/secretsmanager` key does not work across accounts. That
  needs a customer key and a resource policy per workspace account, and
  waits until such a workspace exists.
- Turning the source on still needs the Mac (two lines). A hosted route
  that writes the source into the tree would break ADR-032's rule that
  the hosted tree is a copy taken at deploy.
- While this ADR is Proposed the connect is built but off: the hosted
  stack turns it on only with the Terraform variable
  `google_connect_enabled = true` (default false), and the SSM parameter
  alone does nothing. It stays off until someone without the Mac needs
  it; until then `clavesa credential connect-google` on the Mac is the
  way to connect.
