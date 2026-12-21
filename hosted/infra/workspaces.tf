########################################################################
# The workspace registry (ADR-032 section 2, "How a new workspace joins").
# One entry per workspace the hosted UI shows. Every signed-in user sees
# every workspace: the per-workspace viewers list of the ADR is left out
# until there is a second viewer.
#
#   name             the workspace name (clavesa.json "name"); /w/<name>/
#                    and summaries/<name>.json
#   kind             "cloud": the Lambda reads it through its reader role
#                    and refreshes the summary on its run events.
#                    "local": the Mac publishes the summary through the
#                    publisher role (clavesa workspace summary --publish).
#   account, region  cloud only: where the workspace lives (a local
#                    entry is just name and kind; its summary names its
#                    region)
#   reader_role_arn  cloud only: clavesa-ui-reader-<name> (the workspace
#                    deploy creates it; `clavesa workspace hosted show`)
#   bucket           cloud only: the workspace's pipeline bucket
#   admin_role_arn   cloud only, column tags: clavesa-ui-admin-<name>
#                    (`terraform output hosted_admin_role_arn` in the
#                    workspace); the Lambda reads with it for a viewer in
#                    the group "all", who sees every column
#
# What a viewer may read of a cloud workspace's tables is set by its
# column tags in Lake Formation (docs/ideas/column-tags.md).
#
# The list reaches the Lambda as JSON (REGISTRY), lets the event bus
# accept the accounts, and lets the publisher role write the local names.
########################################################################

locals {
  workspaces = [
    {
      name            = "smoke2"
      kind            = "cloud"
      account         = "699166197771"
      region          = "eu-north-1"
      reader_role_arn = "arn:aws:iam::699166197771:role/clavesa-ui-reader-smoke2"
      bucket          = "smoke2-clavesa"
      # Column tags: admins (group "all") read with the admin role.
      admin_role_arn = "arn:aws:iam::699166197771:role/clavesa-ui-admin-smoke2"
    },
    {
      name            = "ucpub"
      kind            = "cloud"
      account         = "699166197771"
      region          = "us-east-2"
      reader_role_arn = "arn:aws:iam::699166197771:role/clavesa-ui-reader-ucpub"
      bucket          = "ucpub-clavesa"
    },
    {
      name            = "ucguide"
      kind            = "cloud"
      account         = "699166197771"
      region          = "us-east-2"
      reader_role_arn = "arn:aws:iam::699166197771:role/clavesa-ui-reader-ucguide"
      bucket          = "ucguide-clavesa"
    },
    # The webbaa account's web traffic analytics (aabbew/monorepo
    # analytics/web-traffic). Its reader role came with monorepo PR 341.
    {
      name            = "web-traffic"
      kind            = "cloud"
      account         = "471112936790"
      region          = "eu-north-1"
      reader_role_arn = "arn:aws:iam::471112936790:role/clavesa-ui-reader-web-traffic"
      bucket          = "web-traffic-clavesa"
    },
    # The nightly site-traffic pipelines on the main Mac (local warehouse).
    # Each run publishes summaries/<name>.json through the publisher role
    # (hosted/README.md, "Adding a local workspace").
    { name = "site-traffic", kind = "local" },
    { name = "omatienoo-traffic", kind = "local" },
    { name = "podbay-traffic", kind = "local" },
    { name = "kivikko-traffic", kind = "local" },
    { name = "keitos-traffic", kind = "local" },
    { name = "vinkki-traffic", kind = "local" },
    { name = "rakka-traffic", kind = "local" },
    # ecarbrowser.fi, with a segments source (ADR-037);
    # ecarbrowser docs/ideas/clavesa-traffic.md.
    { name = "ecarbrowser-traffic", kind = "local" },
    # tienoo.com in Google Search Console, nightly on the main Mac (jeeves
    # scripts/gsc-import; docs/cookbook/search-console.md).
    { name = "gsc-tienoo", kind = "local" },
    # tennis.tienoo.com and kirja.tienoo.com (tennis-courts and kuuntele
    # analytics/clavesa), each with its own Search Console rows (ADR-045).
    { name = "tennis-traffic", kind = "local" },
    { name = "kuuntele-traffic", kind = "local" },
    # One view over every site workspace on the main Mac, read through
    # kind=workspace sources (jeeves scripts/sites, ADR-046 point 7).
    { name = "sites", kind = "local" },
  ]

  # Only cloud workspaces send events, so only their accounts may put
  # events on the bus.
  workspace_accounts = distinct([for w in local.workspaces : w.account if w.kind == "cloud"])
  local_workspaces   = [for w in local.workspaces : w.name if w.kind == "local"]
  # Column tags: the admin roles the Lambda may assume.
  admin_role_arns = [for w in local.workspaces : w.admin_role_arn if try(w.admin_role_arn, "") != ""]

  # A local entry leaves account, region, reader_role_arn and bucket out;
  # they reach the Lambda as "".
  registry_json = jsonencode([for w in local.workspaces : {
    name            = w.name
    kind            = w.kind
    account         = try(w.account, "")
    region          = try(w.region, "")
    reader_role_arn = try(w.reader_role_arn, "")
    bucket          = try(w.bucket, "")
    admin_role_arn  = try(w.admin_role_arn, "")
  }])
}
