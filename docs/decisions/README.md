# Architecture Decision Records

We use lightweight ADRs to document key technical decisions.

## Format

Each ADR follows this structure:

- **Status**: Proposed / Accepted / Superseded
- **Context**: What is the situation and what forces are at play?
- **Decision**: What did we decide?
- **Consequences**: What are the tradeoffs?

## Index

| # | Decision | Status |
|---|----------|--------|
| [001](001-iac-output.md) | Terraform as source of truth | Accepted |
| [002](002-orchestration.md) | Pipeline orchestration engine | Accepted |
| [003](003-transform-runtime.md) | Transform execution runtime | Accepted (revised by 012) |
| [004](004-ui-framework.md) | UI framework and DAG library | Accepted |
| [005](005-deployment-model.md) | Self-hosted deployment model | Withdrawn, amended by 032 |
| [006](006-modules-vs-provider.md) | Terraform modules over custom provider | Accepted |
| [007](007-storage-format.md) | Apache Iceberg as storage format | Superseded by 018 |
| [008](008-backend-language.md) | Go backend over Node.js | Accepted |
| [009](009-go-project-layout.md) | Go project layout | Accepted |
| [010](010-local-preview-engine.md) | DuckDB for local SQL preview | Superseded by 012 |
| [011](011-raw-ingestion-strategy.md) | Raw ingestion strategy and transform time travel | Superseded by 012 + 013 |
| [012](012-pyspark-universal-engine.md) | PySpark as universal execution engine | Accepted |
| [013](013-table-format.md) | Apache Iceberg as table format | Superseded by 018 |
| [014](014-local-cloud-parity.md) | Local–cloud parity across the user surface | Accepted (extends 012) |
| [015](015-cli-ui-parity.md) | CLI / UI parity across authoring + operating surfaces | Accepted |
| [016](016-catalog-schema-namespace.md) | Three-level catalog / schema / table namespace | Accepted |
| [017](017-workspace-source-registry.md) | Workspace source registry (External Locations) | Accepted |
| [018](018-delta-table-format.md) | Delta Lake as the table format (supersedes 013) | Accepted (v2.0.0 cutover) |
| [019](019-three-level-namespace-native.md) | Native three-level namespace | Superseded before shipping (see 020) |
| [020](020-three-level-display-normalization.md) | Three-level display normalization | Accepted (co-exists with 016) |
| [021](021-dashboards-as-iac.md) | Dashboards as IaC (workspace dashboard registry) | Accepted |
| [022](022-interactive-read-engine.md) | Interactive read engine and serving-vs-authoring SQL | Accepted (partially superseded by 023) |
| [023](023-single-serving-dialect-spark-transpile.md) | Author serving SQL in Spark, transpile to Trino | Accepted |
| [024](024-warehouse-compute-split.md) | Split environment mode into warehouse and compute | Accepted |
| [025](025-remote-terraform-backend.md) | Remote Terraform backend for shared cloud deploys | Accepted |
| [026](026-local-source-mirror.md) | Mirror s3 sources locally for local-warehouse runs | Accepted |
| [027](027-unity-catalog-publish.md) | Clavesa replaces steps in existing Databricks pipelines, writing their existing Unity Catalog tables | Accepted (decision 6 and the work size open) |
| [028](028-kinesis-stream-source.md) | A Kinesis stream is a workspace source, drained by Spark Structured Streaming in each scheduled run | Accepted |
| [029](029-cheaper-sql-on-unity-catalog-tables.md) | Scheduled SQL moves into clavesa transforms; ad hoc SQL stays on a right-sized serverless warehouse; Athena through Glue federation later | Proposed |
| [030](030-question-agent-over-mcp.md) | Ad hoc questions go to an agent whose queries run in DuckDB on Lambda through MCP, as the asking user; the warehouse stays for dashboards and fallback | Proposed |
| [031](031-dab-bundles-on-clavesa.md) | One Databricks bundle, two deploy targets: a DAB job deploys to Databricks, to clavesa in the team's AWS account, or mixed per task | Accepted |
| [032](032-hosted-read-only-ui.md) | A hosted, read-only UI at ui.clavesa.dev shows every workspace on the phone, from the same handlers and pages as `clavesa ui` | Accepted; section 1 (the four pages) superseded by 033 |
| [033](033-hosted-ui-parity.md) | The hosted UI is the local UI minus writes; every page is in its navigation, and a page that cannot work hosted says what to do instead | Accepted |
| [034](034-hosted-post-reads.md) | The hosted UI answers two reads that use POST, and runs no SQL that a request writes | Accepted |
| [035](035-per-workspace-viewers.md) | A hosted UI user sees only the workspaces they are a viewer of, by Cognito group; a workspace they may not see does not exist for them | Accepted |
| [036](036-local-warehouse-snapshots.md) | A local-warehouse workspace publishes a catalog snapshot and its dashboards' widget results at run end; ad-hoc query stays on the Mac | Accepted |
| [037](037-segment-builder.md) | Segments are filtered on the server from a deployed sessions dataset; no condition from a request reaches SQL | Proposed |
| [038](038-segment-builder-v2.md) | Segments are built over any mapped visitor table, with behaviour conditions, by SQL that the server composes from a fixed grammar with bound values | Accepted; the property allowlist superseded by 039 |
| [039](039-segment-props-all-keys.md) | A segment extract keeps every event property key, with no allowlist and no value redaction | Accepted |
| [040](040-browser-language.md) | The tracker sends the browser language, and segments read it as a built-in visitor property | Accepted |
| [041](041-known-users.md) | Signed-in users are linked to their browsers, and segments count people with the app's own plan | Accepted |
| [043](043-shared-bot-classifier.md) | One bot classifier in the runner image flags crawlers, test runs and datacenter scanners for every site | Accepted |
| [045](045-workspace-headlines.md) | A workspace marks headline widgets in its own dashboards, and the home page shows them for each workspace the viewer may see | Accepted; points 3 and 5 superseded by 046 |
| [046](046-the-console.md) | The web UI is a console over workspaces; the home page shows workspace health only, and a workspace reads another workspace's tables through a workspace source | Accepted |
