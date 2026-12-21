# Read another workspace's table

> **When you have one:** two workspaces, and one of them needs a table the other one already makes. A second workspace rolls up the tables of several first ones, or a team reads another team's output without copying it.

A source of kind `workspace` names the producing workspace and its `<schema>.<table>`. The consumer reads the table in place: on the Mac from the producer's local warehouse (a read-only mount), in the cloud from the producer's Glue table. Nothing is copied, so the consumer always sees the producer's last run.

> **Continues from** the [multi-stage pipeline](multi-stage-pipeline.md) recipe: it reads `taxis.revenue_by_payment` of the `cookbook` workspace. Run that recipe first, or its **Setup** block and recipe.

## Setup (self-contained)

```bash
make build                                   # produces ./bin/clavesa
export WS=/tmp/clavesa-cookbook              # the producer, from multi-stage-pipeline.md
export ROOT=/tmp/clavesa-cookbook-root       # a directory of workspaces, or links to them
export WS2=/tmp/clavesa-cookbook-finance     # the consumer
mkdir -p $ROOT $WS2
ln -sfn $WS  $ROOT/cookbook
ln -sfn $WS2 $ROOT/finance
```

## What you'll end up with

- A second workspace, `finance`, whose pipeline reads the `cookbook` workspace's `taxis.revenue_by_payment` table and writes its own `payment_share` table.
- On `finance`'s Inputs page: the source, its producer and when the producer last wrote the table.
- On `cookbook`'s table page for `revenue_by_payment`: "Read by finance".
- In `finance`'s lineage: the upstream is `cookbook · taxis.revenue_by_payment`.

## The recipe

```bash
# 1. The consumer workspace, and where it finds other workspaces. The
#    root can also be set per shell: export CLAVESA_WORKSPACES_ROOT=$ROOT.
#    `clavesa ui --workspaces $ROOT` uses its directory as the root.
bin/clavesa workspace init finance --workspace $WS2
jq '.workspaces_root = "'$ROOT'"' $WS2/clavesa.json > $WS2/clavesa.json.new && mv $WS2/clavesa.json.new $WS2/clavesa.json
jq '.workspaces_root = "'$ROOT'"' $WS/clavesa.json  > $WS/clavesa.json.new  && mv $WS/clavesa.json.new  $WS/clavesa.json

# 2. Register the producer's table. --workspace-name is the name in the
#    producer's clavesa.json; --table is <schema>.<table> there.
bin/clavesa source register revenue --workspace-name cookbook --table taxis.revenue_by_payment --workspace $WS2

# 3. A pipeline over it, like over any source.
bin/clavesa pipeline create payments --workspace $WS2
bin/clavesa node add payments --type transform --name payment_share --workspace $WS2
bin/clavesa node edit payments payment_share --set "sql=
  SELECT payment_type, revenue,
         ROUND(100 * revenue / SUM(revenue) OVER (), 1) AS share_pct
  FROM revenue" --workspace $WS2
bin/clavesa source attach payments revenue --to payment_share --as revenue --workspace $WS2

# 4. Run it.
bin/clavesa pipeline run payments --workspace $WS2
```

## Verify

```bash
# The consumer's table holds one row per payment type of the producer.
bin/clavesa query "SELECT COUNT(*) FROM clavesa_finance__payments.payment_share" --workspace $WS2
bin/clavesa query "SELECT COUNT(*) FROM clavesa_cookbook__taxis.revenue_by_payment" --workspace $WS
# The same count twice.

# The source names its producer.
bin/clavesa source list --workspace $WS2
# revenue  workspace  cookbook:taxis.revenue_by_payment
```

In the UI (`bin/clavesa ui --workspaces $ROOT`): `finance` → Inputs shows "Updated … by cookbook"; `cookbook` → Outputs → `revenue_by_payment` shows "Read by finance".

## Gotchas

- **The producer must have run.** A local run stops with "workspace cookbook has no table taxis.revenue_by_payment yet" until the producer's pipeline has written it.
- **The name is the producer's `clavesa.json` name**, not its directory name. `source register` does not check it; the first run does, and lists the workspaces it found in the root.
- **Local reads local, cloud reads cloud.** A local run reads only a local-warehouse producer. A cloud-deployed pipeline reads the producer's Glue table. The generated IAM grants that one Glue table and only that table's own S3 location in the producer's bucket (`<name>-clavesa`): `s3:GetObject` under the table's prefix and `s3:ListBucket` with an `s3:prefix` condition, read-only. The other tables and files in the producer's bucket stay out of reach. `terraform plan` reads the location from the Glue table, so the producer must have deployed and run first. A producer with Lake Formation needs its own grant to the consumer's runner role; whether a direct S3 read gets past Lake Formation column tags is not tested yet.
- **Hosted UI.** `workspace summary --publish` carries the producer's last write on the consumer's Inputs, and the readers on the producer's table page. A viewer of one workspace sees the other workspace's name, never its tables or rows (ADR-035).
