package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/spf13/cobra"
	"github.com/vesahyp/clavesa/internal/api"
	"github.com/vesahyp/clavesa/internal/observability"
	tuiservice "github.com/vesahyp/clavesa/internal/service"
	"github.com/vesahyp/clavesa/internal/workspace"
)

func newWorkspaceCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "workspace",
		Short: "Manage workspaces",
		Long: `Manage workspaces (init, plan, deploy, destroy).

A workspace is a directory that contains one or more pipeline subdirectories.

Examples:
  clavesa workspace init my-project
  clavesa workspace init my-project --cloud aws
  clavesa workspace plan
  clavesa workspace deploy`,
		RunE: requireSubcommand(),
	}

	cmd.AddCommand(
		newWorkspaceInitCmd(),
		newWorkspaceUpgradeCmd(),
		newWorkspaceUseCmd(),
		newWorkspaceTablesCmd(),
		newWorkspaceSummaryCmd(),
		newWorkspacePlanCmd(),
		newWorkspaceDeployCmd(),
		newWorkspaceDestroyCmd(),
		newWorkspaceBackendCmd(),
		newWorkspaceSetBackendCmd(),
		newWorkspaceMigrateStateCmd(),
		newWorkspaceConnectCmd(),
		newWorkspaceDisconnectCmd(),
		newWorkspaceDatabricksCmd(),
		newWorkspaceHostedCmd(),
		newWorkspaceAccessCmd(),
	)

	return cmd
}

func newWorkspaceUpgradeCmd() *cobra.Command {
	var shellOnly bool
	cmd := &cobra.Command{
		Use:   "upgrade",
		Short: "Upgrade the workspace shell and every pipeline to the binary's module version",
		Long: `Upgrade the workspace shell AND every pipeline in it to match the
running ` + "`clavesa`" + ` binary's ModuleVersion, then rebuild the local
runner image. One shot — no need to walk pipelines by hand.

Mechanics:
  - Re-extracts the embedded Terraform modules to .clavesa/modules/<version>/
    (idempotent; skips when the SHA stamp already matches).
  - Rewrites the workspace's ` + "`module \"workspace\"`" + ` source line to
    the new version with the leading "./" prefix Terraform 1.x requires.
  - Bumps ` + "`runner_version`" + `'s default in variables.tf so the next
    deploy pushes the matching runner image.
  - Upgrades every pipeline (rewrites module sources, strips deprecated
    module arguments, re-syncs orchestration.tf). Continue-on-error: a
    pipeline that fails is reported and the rest still run.
  - Rebuilds the local Docker runner image from the embedded runner
    sources, tagging both :latest and :<version>. The build runs every
    time; docker's layer cache makes a no-change rebuild a fast cache hit.

Pass --shell-only to upgrade just the workspace shell and skip the
pipeline walk — the pre-one-shot behaviour.

Does NOT touch clavesa.json or the rest of main.tf — your provider
blocks and any extra resources are preserved.

Run this after upgrading ` + "`clavesa`" + ` itself (` + "`brew upgrade clavesa`" + ` or
swapping the binary).`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			target := tuiservice.ModuleVersion
			res, err := svc.UpgradeWorkspace(target, !shellOnly)
			if err != nil {
				return fmt.Errorf("workspace upgrade: %w", err)
			}
			// Image build is a separate step — UpgradeWorkspace is
			// pure-TF so pure-Go tests can exercise it without Docker.
			// Surface the image error but don't abort: the TF rewrites are
			// already on disk and useful on their own. The build is
			// unconditional; docker's layer cache makes a no-change rebuild
			// a fast cache hit.
			runnerNote := "runner image built"
			if _, imgErr := workspace.EnsureLocalRunnerImage(root); imgErr != nil {
				fmt.Fprintf(os.Stderr, "warning: build local runner image: %v\n", imgErr)
				runnerNote = "runner image build FAILED (see warning above)"
			}
			prev := res.PrevVersion
			switch {
			case prev == "":
				fmt.Printf("Workspace at %s: module source line not found in main.tf; modules refreshed, %s.\n", root, runnerNote)
			case prev == target && res.WorkspaceRewritten == 0:
				fmt.Printf("Workspace at %s: already on %s; modules refreshed, %s.\n", root, target, runnerNote)
			default:
				fmt.Printf("Upgraded workspace at %s: %s -> %s (%s)\n", root, prev, target, runnerNote)
				if res.WorkspaceRewritten > 0 {
					fmt.Printf("  shell: rewrote %d file(s) (main.tf / variables.tf)\n", res.WorkspaceRewritten)
				}
			}
			if shellOnly {
				fmt.Println("\nNext: run `clavesa pipeline upgrade <pipeline>` on each pipeline in this workspace.")
				return nil
			}
			// Per-pipeline roll-up. Empty when the workspace has no
			// pipelines yet.
			if len(res.Pipelines) == 0 {
				fmt.Println("\nNo pipelines to upgrade.")
				return nil
			}
			fmt.Printf("\nPipelines (%d):\n", len(res.Pipelines))
			failures := 0
			for _, p := range res.Pipelines {
				if p.Err != "" {
					failures++
					fmt.Printf("  %s: FAILED %s\n", p.Name, p.Err)
					continue
				}
				cur := p.CurrentRef
				if cur == "" {
					cur = "(none)"
				}
				fmt.Printf("  %s: %s -> %s (%d sources, %d migrated)\n",
					p.Name, cur, p.TargetRef, p.Updated, p.Migrated)
			}
			if failures > 0 {
				return fmt.Errorf("%d pipeline(s) failed to upgrade", failures)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&shellOnly, "shell-only", false, "upgrade only the workspace shell; skip the per-pipeline walk")
	return cmd
}

func newWorkspaceInitCmd() *cobra.Command {
	var cloud string
	var catalog string
	var backendType, stateBucket, stateRegion, stateKeyPrefix string
	var region string

	cmd := &cobra.Command{
		Use:   "init <name>",
		Short: "Initialize a new workspace",
		Long: `Initialize a new workspace.

Pass --backend s3 --state-bucket <b> --state-region <r> to start the
workspace on a remote Terraform backend (ADR-025) instead of local
state: the manifest records the backend, main.tf carries no local
backend block, and a clavesa-owned backend.tf is written alongside it.
Omit the flags and the workspace is created exactly as before —
local state, no backend.tf.

The bucket must already exist, with versioning and default encryption
enabled — see docs/remote-state.md. For an existing local-state
workspace, use ` + "`clavesa workspace set-backend`" + ` followed by
` + "`clavesa workspace migrate-state`" + ` instead.

Pass --region <r> to record the AWS region the workspace deploys to.
Without it, the first ` + "`clavesa workspace deploy`" + ` records the region it
applied in (AWS_REGION or the profile's region). Every later AWS call
and Terraform run of the workspace uses the recorded region.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			backend, err := parseBackendFlags(backendType, stateBucket, stateRegion, stateKeyPrefix)
			if err != nil {
				return err
			}
			if region != "" && !workspace.ValidRegion(region) {
				return fmt.Errorf("--region %q is not an AWS region name (such as us-east-2)", region)
			}
			// workspace init uses the simpler --workspace-or-cwd resolution
			// rather than the env-var/state-file chain — a remembered
			// workspace from a previous session shouldn't redirect a
			// brand-new init into someone else's directory. When no
			// --workspace is given, scaffold into ./<name>/ rather than
			// the current directory — `init` is creation, not in-place.
			root, err := resolveWorkspaceForInit(cmd, name)
			if err != nil {
				return err
			}
			if _, statErr := os.Stat(filepath.Join(root, "clavesa.json")); statErr == nil {
				return fmt.Errorf("workspace init: %s is already a clavesa workspace (clavesa.json exists)", root)
			}
			if err := workspace.Init(root, name, cloud, catalog, tuiservice.ModuleVersion, backend); err != nil {
				return fmt.Errorf("workspace init: %w", err)
			}
			if region != "" {
				if err := workspace.RecordRegion(root, region); err != nil {
					return fmt.Errorf("workspace init: record region: %w", err)
				}
			}
			// Remember the new workspace so subsequent commands don't need
			// --workspace. Best-effort: a state-file write failure does
			// not abort the init.
			stateNote := ""
			if err := writeWorkspaceStateFile(root); err != nil {
				stateNote = fmt.Sprintf("  (could not record current workspace: %v)\n", err)
			}
			fmt.Printf("Initialized workspace %q at %s\n", name, root)
			if stateNote != "" {
				fmt.Print(stateNote)
			}
			if backend != nil {
				fmt.Printf("Remote backend: s3://%s/%s (region %s)\n", backend.Bucket, backend.KeyPrefixOrDefault(), backend.Region)
			}
			if region != "" {
				fmt.Printf("AWS region: %s\n", region)
			}
			fmt.Println()
			fmt.Println("Next steps:")
			fmt.Println("  clavesa pipeline create <name>          # add a pipeline")
			fmt.Println("  clavesa ui                              # open the visual editor")
			fmt.Println()
			fmt.Println("To pin this workspace in your shell:")
			fmt.Printf("  export CLAVESA_WORKSPACE=%s\n", root)
			fmt.Println()
			fmt.Println("To deploy to AWS later:  clavesa workspace deploy --workspace " + root)
			return nil
		},
	}

	cmd.Flags().StringVar(&cloud, "cloud", "aws", "cloud provider (aws)")
	cmd.Flags().StringVar(&catalog, "catalog", "", "three-level-namespace catalog identifier (default: clavesa_<sanitize(name)>)")
	cmd.Flags().StringVar(&backendType, "backend", "", `remote Terraform backend type (ADR-025; only "s3" is supported)`)
	cmd.Flags().StringVar(&stateBucket, "state-bucket", "", "S3 bucket the backend stores state in (required with --backend)")
	cmd.Flags().StringVar(&stateRegion, "state-region", "", "AWS region of the state bucket (required with --backend)")
	cmd.Flags().StringVar(&stateKeyPrefix, "state-key-prefix", "", `key prefix inside the bucket (default "clavesa/")`)
	cmd.Flags().StringVar(&region, "region", "", "AWS region the workspace deploys to (default: recorded at the first deploy)")

	return cmd
}

// parseBackendFlags builds a *workspace.Backend from the --backend /
// --state-* flags shared by `workspace init` and `workspace
// set-backend`, or returns (nil, nil) when --backend is not set. Both
// commands validate here so a malformed flag combination is rejected
// with a clear CLI error instead of a confusing failure three layers
// down in Terraform or the manifest.
func parseBackendFlags(backendType, bucket, region, keyPrefix string) (*workspace.Backend, error) {
	if backendType == "" {
		if bucket != "" || region != "" || keyPrefix != "" {
			return nil, fmt.Errorf("--state-bucket/--state-region/--state-key-prefix require --backend")
		}
		return nil, nil
	}
	if bucket == "" || region == "" {
		return nil, fmt.Errorf("--backend requires --state-bucket and --state-region")
	}
	b := &workspace.Backend{Type: backendType, Bucket: bucket, Region: region, KeyPrefix: keyPrefix}
	if err := b.Validate(); err != nil {
		return nil, fmt.Errorf("invalid backend config: %w", err)
	}
	return b, nil
}

// resolveWorkspaceForInit only consults --workspace and cwd. Skips the env-
// var / state-file chain so a previously-remembered workspace doesn't
// redirect a fresh `workspace init` into a stale parent directory.
//
// When --workspace is omitted, the workspace dir defaults to ./<name>/
// in the current directory — `init` is a creation step, so scaffolding
// in-place over whatever else lives in cwd is the surprising option.
// An explicit --workspace path is used verbatim.
func resolveWorkspaceForInit(cmd *cobra.Command, name string) (string, error) {
	if w, _ := cmd.Flags().GetString("workspace"); w != "" {
		return filepath.Abs(w)
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	return filepath.Join(cwd, name), nil
}

func newWorkspaceUseCmd() *cobra.Command {
	var warehouseFlag string
	var env string
	var profile string
	profileSet := false
	cmd := &cobra.Command{
		Use:   "use [path]",
		Short: "Switch the current workspace, or set its warehouse / AWS profile",
		Long: `With <path>, record it as the current workspace — subsequent commands
without --workspace and without $CLAVESA_WORKSPACE resolve to it. The
selection is stored in $XDG_CONFIG_HOME/clavesa/current-workspace
(default: ~/.config/clavesa/current-workspace).

With --warehouse, set where all workspace state lives:

  - local: author and run against the local runner + Hadoop catalog.
  - cloud: operate the deployed pipeline (Step Functions, Glue, Athena).

The warehouse is stored per-workspace in .clavesa/environment.json
(gitignored) and defaults to "local". It drives local-vs-cloud dispatch
for pipeline runs and the observability surfaces. (--env is the
deprecated alias.)

With --profile, set the AWS profile the workspace operates as — the
profile ` + "`clavesa ui`" + ` resolves AWS credentials from, and forwards
into the runner for S3-source reads. Stored in
.clavesa/aws-profile.json (gitignored). Pass an empty value
(--profile "") to clear the override and fall back to the ambient
AWS_PROFILE / default credential chain. The profile must exist in
~/.aws; a running ` + "`clavesa ui`" + ` server picks the change up on its
next start.

Run with no arguments to print the current workspace, warehouse, and AWS profile.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var root string
			if len(args) == 1 {
				abs, err := filepath.Abs(args[0])
				if err != nil {
					return fmt.Errorf("resolve path: %w", err)
				}
				if _, err := os.Stat(filepath.Join(abs, "clavesa.json")); err != nil {
					return fmt.Errorf("%s does not look like a clavesa workspace (no clavesa.json)", abs)
				}
				if err := writeWorkspaceStateFile(abs); err != nil {
					return fmt.Errorf("write state file: %w", err)
				}
				root = abs
			} else {
				r, err := resolveWorkspace(cmd)
				if err != nil {
					return err
				}
				if _, err := os.Stat(filepath.Join(r, "clavesa.json")); err != nil {
					return fmt.Errorf("%s does not look like a clavesa workspace (no clavesa.json)", r)
				}
				root = r
			}
			// --warehouse wins when both it and the deprecated --env
			// alias are set.
			raw := warehouseFlag
			if raw == "" {
				raw = env
			}
			if raw != "" {
				wh, ok := workspace.ParseWarehouse(raw)
				if !ok {
					return fmt.Errorf(`--warehouse must be "local" or "cloud", got %q`, raw)
				}
				if err := workspace.WriteWarehouse(root, wh); err != nil {
					return fmt.Errorf("write warehouse: %w", err)
				}
			}
			if profileSet {
				if profile != "" {
					avail := workspace.ListAWSProfiles()
					if !slices.Contains(avail, profile) {
						return fmt.Errorf("AWS profile %q not found in ~/.aws (available: %s)",
							profile, strings.Join(avail, ", "))
					}
				}
				if err := workspace.WriteAWSProfile(root, profile); err != nil {
					return fmt.Errorf("write AWS profile: %w", err)
				}
			}
			fmt.Printf("Current workspace: %s\n", root)
			fmt.Printf("Warehouse:         %s\n", workspace.LoadWarehouse(root))
			if p := workspace.LoadAWSProfile(root); p != "" {
				fmt.Printf("AWS profile:       %s\n", p)
			} else {
				fmt.Printf("AWS profile:       (ambient / default credential chain)\n")
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&warehouseFlag, "warehouse", "", `set the workspace warehouse: "local" or "cloud"`)
	cmd.Flags().StringVar(&env, "env", "", `deprecated alias for --warehouse`)
	cmd.Flags().MarkHidden("env")
	cmd.Flags().MarkDeprecated("env", "use --warehouse")
	cmd.Flags().StringVar(&profile, "profile", "", `set the AWS profile (must exist in ~/.aws); "" clears the override`)
	cmd.PreRun = func(cmd *cobra.Command, _ []string) {
		profileSet = cmd.Flags().Changed("profile")
	}
	return cmd
}

// newWorkspaceBackendCmd shows the workspace's configured remote
// Terraform backend (ADR-025), or "local" when none is set. There is no
// general `workspace info` command today (see `workspace use` with no
// arguments for warehouse/profile), so this stands on its own — the CLI
// counterpart of GET /workspace/backend (ADR-015).
func newWorkspaceBackendCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "backend",
		Short: "Show the workspace's configured Terraform backend",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			m, err := workspace.Load(root)
			if err != nil {
				return fmt.Errorf("load manifest: %w", err)
			}
			if m == nil {
				return fmt.Errorf("%s is not a clavesa workspace (no clavesa.json)", root)
			}
			if jsonOut {
				return printJSON(os.Stdout, api.BackendResponseFrom(m.Backend))
			}
			if m.Backend == nil {
				fmt.Println("local")
				return nil
			}
			fmt.Printf("s3://%s/%s (region %s)\n", m.Backend.Bucket, m.Backend.KeyPrefixOrDefault(), m.Backend.Region)
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "output as JSON")
	return cmd
}

// newWorkspaceSetBackendCmd records (or clears) the ADR-025 remote
// Terraform backend in clavesa.json. It never touches Terraform state —
// that's `clavesa workspace migrate-state`, run separately so the
// manifest change can be reviewed (e.g. committed and reviewed by a
// teammate) before any state moves. Delegates to Service.SetBackend so
// the CLI and the UI's PUT /workspace/backend apply the identical
// validation and clear-refusal rules (ADR-015).
func newWorkspaceSetBackendCmd() *cobra.Command {
	var backendType, stateBucket, stateRegion, stateKeyPrefix string
	var clear bool
	cmd := &cobra.Command{
		Use:   "set-backend",
		Short: "Configure (or clear) the workspace's remote Terraform backend",
		Long: `Record the ADR-025 remote Terraform backend in clavesa.json:

  clavesa workspace set-backend --backend s3 --state-bucket <b> --state-region <r>

--state-key-prefix is optional (default "clavesa/"). The bucket must
already exist with versioning and default encryption enabled — see
docs/remote-state.md for the aws s3api commands to create one.

This only writes the manifest. Nothing is deployed and no Terraform
state moves — run ` + "`clavesa workspace migrate-state`" + ` next to move
every stack's state onto the new backend.

--clear removes the backend from the manifest, restoring local state.
It refuses once any stack has a backend.tf (i.e. has already migrated):
moving a migrated stack back to local state is a state operation this
command deliberately doesn't perform.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}

			if clear {
				if backendType != "" || stateBucket != "" || stateRegion != "" || stateKeyPrefix != "" {
					return fmt.Errorf("--clear cannot be combined with --backend/--state-bucket/--state-region/--state-key-prefix")
				}
				if err := svc.SetBackend(nil); err != nil {
					return fmt.Errorf("workspace set-backend --clear: %w", err)
				}
				fmt.Printf("Cleared the remote backend for workspace at %s; state is local again.\n", root)
				return nil
			}

			backend, err := parseBackendFlags(backendType, stateBucket, stateRegion, stateKeyPrefix)
			if err != nil {
				return err
			}
			if backend == nil {
				return fmt.Errorf("set-backend requires --backend (with --state-bucket and --state-region), or --clear")
			}
			if err := svc.SetBackend(backend); err != nil {
				return fmt.Errorf("workspace set-backend: %w", err)
			}
			fmt.Printf("Recorded remote backend for workspace at %s: s3://%s/%s (region %s)\n",
				root, backend.Bucket, backend.KeyPrefixOrDefault(), backend.Region)
			fmt.Println()
			fmt.Println("Next: clavesa workspace migrate-state")
			return nil
		},
	}
	cmd.Flags().StringVar(&backendType, "backend", "", `remote Terraform backend type (only "s3" is supported)`)
	cmd.Flags().StringVar(&stateBucket, "state-bucket", "", "S3 bucket the backend stores state in")
	cmd.Flags().StringVar(&stateRegion, "state-region", "", "AWS region of the state bucket")
	cmd.Flags().StringVar(&stateKeyPrefix, "state-key-prefix", "", `key prefix inside the bucket (default "clavesa/")`)
	cmd.Flags().BoolVar(&clear, "clear", false, "clear the configured backend (refused once any stack has migrated)")
	return cmd
}

// migrateResultFailed reports whether res carries a failed stack or a
// post-migration plan error — the CLI's and the API's shared definition
// of "this run needs attention" (ADR-025 step "f": migrate-state never
// applies, so a reported "changes" plan is not itself a failure, but a
// plan the run couldn't even evaluate is).
func migrateResultFailed(res tuiservice.MigrateResult) (n int) {
	for _, s := range res.Stacks {
		if s.Status == tuiservice.MigrateStatusFailed || s.Plan == tuiservice.PlanError {
			n++
		}
	}
	return n
}

// migrateSummaryLine renders the one-line status-count summary that
// follows the per-stack table.
func migrateSummaryLine(res tuiservice.MigrateResult) string {
	var migrated, already, skipped, failed int
	for _, s := range res.Stacks {
		switch s.Status {
		case tuiservice.MigrateStatusMigrated:
			migrated++
		case tuiservice.MigrateStatusAlreadyMigrated:
			already++
		case tuiservice.MigrateStatusSkippedNoState:
			skipped++
		case tuiservice.MigrateStatusFailed:
			failed++
		}
	}
	return fmt.Sprintf("%d migrated, %d already migrated, %d skipped (no state), %d failed", migrated, already, skipped, failed)
}

// printMigrateResultTable renders one row per stack: dir, S3 key,
// status, and the post-migration plan outcome. Any per-stack error
// detail is printed below the table, one line per affected stack.
func printMigrateResultTable(w io.Writer, res tuiservice.MigrateResult) {
	rows := make([][]string, len(res.Stacks))
	for i, s := range res.Stacks {
		plan := s.Plan
		if plan == "" {
			plan = "—"
		}
		rows[i] = []string{s.Dir, s.Key, string(s.Status), plan}
	}
	printTable(w, []string{"DIR", "KEY", "STATUS", "PLAN"}, rows)
	for _, s := range res.Stacks {
		if s.Err != "" {
			fmt.Fprintf(w, "  %s: %s\n", s.Dir, s.Err)
		}
	}
}

// newWorkspaceMigrateStateCmd moves the workspace's Terraform state onto
// the backend recorded by `workspace set-backend` (ADR-025 "Migration,
// not recreate"). Delegates to Service.MigrateState — the identical
// call the UI's "Migrate state" action makes (ADR-015) — streaming
// terraform's own init/plan output to stderr so a long migration isn't
// silent.
func newWorkspaceMigrateStateCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "migrate-state",
		Short: "Move the workspace's Terraform state onto the configured remote backend",
		Long: `Move every stack's Terraform state (the workspace root, then each
pipeline) from local files onto the S3 backend recorded by
` + "`clavesa workspace set-backend`" + `. Nothing is destroyed or recreated:
each stack runs ` + "`terraform init -migrate-state -force-copy`" + `, and the
pre-migration local state is kept on disk as terraform.tfstate.pre-migrate
so a botched run can be recovered by hand.

Resumable: a stack already migrated on a previous run is reported
"already-migrated" and skipped. Every stack the run reaches is planned
(never applied) afterward and reported "no changes" / "changes" / "error".

Exits non-zero if any stack failed or its post-migration plan errored.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			printTargetContext("workspace migrate-state", root, "")

			res, runErr := svc.MigrateState(cmd.Context(), tuiservice.MigrateStateOptions{Out: os.Stderr, Err: os.Stderr})

			if jsonOut {
				if jerr := printJSON(os.Stdout, res); jerr != nil {
					return jerr
				}
			} else {
				fmt.Println()
				printMigrateResultTable(os.Stdout, res)
				fmt.Println()
				fmt.Println(migrateSummaryLine(res))
			}

			if runErr != nil {
				return runErr
			}
			if n := migrateResultFailed(res); n > 0 {
				return fmt.Errorf("migrate-state: %d stack(s) failed or reported a plan error", n)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "output the migration result as JSON")
	return cmd
}

// newWorkspaceTablesCmd lists every Delta table the workspace catalog
// owns — the CLI counterpart of the Catalog page (ADR-015 parity). Uses
// the same api.CatalogHandler.Tables core the UI's GET /workspace/tables
// route does, so both surfaces report an identical list. Cloud (Glue)
// tables need AWS; local-pipeline tables come from the workspace walk
// and surface even without credentials.
func newWorkspaceTablesCmd() *cobra.Command {
	var jsonOut bool
	var catalogFilter, schemaFilter string

	cmd := &cobra.Command{
		Use:   "tables",
		Short: "List Delta tables in the workspace catalog",
		Long: `List every Delta table the workspace catalog owns.

Filter to one catalog or schema (ADR-016 three-level namespace) — the
CLI twin of the Catalog page's ?catalog=&schema= view:

  clavesa workspace tables --schema taxis
  clavesa workspace tables --catalog clavesa_demo_ws --json`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()

			// Glue client is best-effort: a workspace with only
			// compute=local pipelines (or no AWS creds) still has tables
			// worth listing. Mirrors the UI handler's nil-Glue degradation.
			// The S3 client (built from the same config) lets the cloud half
			// read each Delta table's real schema from its `_delta_log/` —
			// Glue only carries a stub `col array<string>` for Delta tables.
			var glueClient api.GlueClient
			var s3Client api.S3API
			if cfg, cfgErr := workspace.LoadAWSConfig(ctx, root); cfgErr == nil {
				glueClient = glue.NewFromConfig(cfg)
				s3Client = s3.NewFromConfig(cfg)
			}

			catalogHandler := api.NewCatalogHandler(glueClient).WithWorkspace(root)
			if s3Client != nil {
				catalogHandler = catalogHandler.WithS3(s3Client)
			}
			resp := catalogHandler.Tables(ctx)
			// ADR-016: a Glue DB name encodes <catalog>__<schema>.
			// --catalog / --schema filter on those pieces.
			if catalogFilter != "" || schemaFilter != "" {
				kept := resp.Tables[:0]
				for _, t := range resp.Tables {
					cat, sch := t.Database, ""
					if i := strings.Index(t.Database, "__"); i >= 0 {
						cat, sch = t.Database[:i], t.Database[i+2:]
					}
					if catalogFilter != "" && cat != catalogFilter {
						continue
					}
					if schemaFilter != "" && sch != schemaFilter {
						continue
					}
					kept = append(kept, t)
				}
				resp.Tables = kept
			}
			if len(resp.Tables) == 0 {
				if jsonOut {
					return printJSON(os.Stdout, catalogResponseWithMetrics{
						Tables:       []catalogTableWithMetrics{},
						AWSAvailable: resp.AWSAvailable,
					})
				}
				if catalogFilter != "" || schemaFilter != "" {
					fmt.Println("No tables match the filter.")
				} else {
					fmt.Println("No tables yet — run a pipeline to produce one.")
				}
				if !resp.AWSAvailable {
					fmt.Println("(AWS not configured — cloud Glue tables, if any, are not shown.)")
				}
				return nil
			}

			// Enrich each table with the observability layer's per-table
			// file count and byte size (ADR-014: same figures the UI's
			// tables-state surfaces). Best-effort — a workspace with no
			// warehouse or no creds simply renders "—" for the metrics
			// rather than failing the listing. One provider call per
			// distinct owning pipeline; matched back to catalog rows by
			// table name.
			enriched := enrichTablesWithMetrics(cmd, ctx, resp.Tables)

			if jsonOut {
				return printJSON(os.Stdout, catalogResponseWithMetrics{
					Tables:       enriched,
					AWSAvailable: resp.AWSAvailable,
				})
			}
			rows := make([][]string, len(enriched))
			for i, t := range enriched {
				rows[i] = []string{
					t.Database, t.Name,
					strconv.Itoa(len(t.Columns)),
					fileCountCell(t.FileCount),
					avgSizeCell(t.FileCount, t.TotalBytes),
					t.OwningPipeline,
				}
			}
			printTable(os.Stdout, []string{"DATABASE", "TABLE", "COLUMNS", "FILES", "AVG SIZE", "PIPELINE"}, rows)
			if !resp.AWSAvailable {
				fmt.Println("\n(AWS not configured — only local-pipeline tables shown.)")
			}
			return nil
		},
	}

	cmd.Flags().BoolVar(&jsonOut, "json", false, "output as JSON")
	cmd.Flags().StringVar(&catalogFilter, "catalog", "", "show only tables in this catalog")
	cmd.Flags().StringVar(&schemaFilter, "schema", "", "show only tables in this schema")

	return cmd
}

// newWorkspaceSummaryCmd is the CLI twin of GET /workspace/summary and the
// health card on the Catalog page (ADR-032, ADR-015): one call to
// Service.WorkspaceSummary.
func newWorkspaceSummaryCmd() *cobra.Command {
	var jsonOut, publish bool
	var outFile string
	cmd := &cobra.Command{
		Use:   "summary",
		Short: "Show the workspace health summary",
		Long: `Show the health of the workspace: its status, the last run, runs per
day, tables past their freshness_sla and the compute cost of the last 30
days.

The status is the worst of: the last run of a pipeline failed (fail), a
table is past its freshness_sla (warn), a pipeline did not run inside its
expected interval (warn). The expected interval comes from the pipeline's
trigger_schedule; else from its trigger_batch_window when the pipeline has
a source poller and the window is an hour or longer; else, in a cloud
workspace, from the upstream pipelines whose success starts it.

Days are counted, and times written, in one time zone: $CLAVESA_TIME_ZONE
when set, else "time_zone" in clavesa.json (an IANA name such as
"Europe/Helsinki"), else the machine's local zone. The UI shows days in
the same zone, so the 14 and 30 day counts agree.

With --publish, the summary is also written to the hosted UI's data
bucket (summaries/<workspace>.json, ADR-032) through the hosted UI's
publisher role, which the workspace's own AWS identity assumes. The
bucket and the role come from <hosted url>/.well-known/clavesa.json, so
the workspace needs a hosted block (clavesa workspace hosted enable). The
role writes only the names registered as local-warehouse workspaces in
the hosted UI's hosted/infra/workspaces.tf.

With --out <file>, the object --publish would upload (with a local
workspace's drill-down and snapshot) is written to the file instead, and
nothing is uploaded: make hosted-local serves such files the way the
hosted UI does.

Both exit non-zero when a part of the snapshot could not be read or ran out
of time, and name it on stderr; the parts that finished are written.

  clavesa workspace summary
  clavesa workspace summary --json
  clavesa workspace summary --publish
  clavesa workspace summary --out /tmp/summaries/<workspace>.json`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
			defer cancel()
			// A one-shot command shows the state now: no Athena result
			// reuse (the UI's polling keeps it).
			ctx = observability.WithFreshReads(ctx)
			sum, err := svc.WorkspaceSummary(ctx, tuiservice.WorkspaceSummaryQuery{})
			if err != nil {
				return err
			}
			var incomplete error
			if outFile != "" {
				body, missing, err := svc.PublishBody(ctx, sum)
				incomplete = tuiservice.IncompletePublish(missing)
				if err != nil {
					return err
				}
				if err := os.WriteFile(outFile, body, 0o644); err != nil {
					return err
				}
				fmt.Fprintf(os.Stderr, "Wrote %s (%d bytes)\n", outFile, len(body))
			}
			var pub *tuiservice.PublishResult
			if publish {
				if pub, err = svc.PublishSummary(ctx, sum); err != nil {
					return err
				}
				if err := pub.Err(); err != nil {
					incomplete = err
				}
			}
			if jsonOut {
				var doc any = sum
				if pub != nil {
					doc = struct {
						*tuiservice.WorkspaceSummary
						Published *tuiservice.PublishResult `json:"published"`
					}{sum, pub}
				}
				if err := printJSON(os.Stdout, doc); err != nil {
					return err
				}
				return incomplete
			}
			printWorkspaceSummary(os.Stdout, sum)
			if pub != nil {
				fmt.Printf("Published: %s\n", pub.URI)
			}
			return incomplete
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "output as JSON")
	cmd.Flags().BoolVar(&publish, "publish", false, "also write the summary to the hosted UI's data bucket (ADR-032)")
	cmd.Flags().StringVar(&outFile, "out", "", "write the object --publish would upload to this file; nothing is uploaded")
	return cmd
}

// printWorkspaceSummary renders the human block of `workspace summary`.
func printWorkspaceSummary(w io.Writer, s *tuiservice.WorkspaceSummary) {
	where := s.Kind + " warehouse"
	if s.Region != "" {
		where += ", " + s.Region
	}
	fmt.Fprintf(w, "%s (%s): %s\n", s.Name, where, strings.ToUpper(s.Status))
	for _, r := range s.StatusReasons {
		fmt.Fprintf(w, "  - %s\n", r)
	}
	for _, n := range s.Notes {
		fmt.Fprintf(w, "  note: %s\n", n)
	}
	if s.LastRun != nil {
		d := s.LastRun.DurationMs
		fmt.Fprintf(w, "Last run:   %s %s at %s (%s)\n", s.LastRun.Pipeline, s.LastRun.Result,
			formatLocalTimestamp(s.LastRun.StartedAt), humanDurationMs(&d))
	} else {
		fmt.Fprintln(w, "Last run:   none")
	}
	var ok, failed int
	for _, d := range s.RunsPerDay14d {
		ok += d.Succeeded
		failed += d.Failed
	}
	fmt.Fprintf(w, "Runs, 14 d: %d succeeded, %d failed\n", ok, failed)
	switch s.FreshnessState {
	case tuiservice.FreshnessStale:
		fmt.Fprintf(w, "Freshness:  %d table(s) past freshness_sla, oldest %s\n", s.StaleTables,
			(time.Duration(s.OldestTableAgeSeconds) * time.Second).String())
	case tuiservice.FreshnessFresh:
		fmt.Fprintf(w, "Freshness:  all %d table(s) with a freshness_sla fresh\n", s.SLATables)
	case tuiservice.FreshnessUnknown:
		fmt.Fprintf(w, "Freshness:  unknown (%s)\n", s.FreshnessReason)
	default:
		fmt.Fprintln(w, "Freshness:  no freshness_sla declared")
	}
	if s.Kind == "local" {
		fmt.Fprintf(w, "Cost, 30 d: $0 (local), %.0f records/s\n", s.RecordsPerSec)
	} else {
		fmt.Fprintf(w, "Cost, 30 d: $%.4f, $%.2f per billion records\n", s.CostUSD30d, s.CostPerBillion)
	}
	if len(s.Pipelines) == 0 {
		fmt.Fprintln(w, "\nNo pipelines yet.")
		return
	}
	rows := make([][]string, len(s.Pipelines))
	for i, p := range s.Pipelines {
		last := "—"
		if p.LastRun != nil {
			last = p.LastRun.Result + " " + formatLocalTimestamp(p.LastRun.StartedAt)
		}
		sched := p.Schedule
		if sched == "" {
			sched = "—"
		}
		rows[i] = []string{p.Name, strings.ToUpper(p.Status), last, strconv.Itoa(len(p.Runs)), sched}
	}
	fmt.Fprintln(w)
	printTable(w, []string{"PIPELINE", "STATUS", "LAST RUN", "RUNS 30D", "SCHEDULE"}, rows)
}

// tablesStateLimit caps how many per-table rows the observability layer
// returns per owning pipeline when enriching the catalog listing. Well
// above any realistic single-pipeline output-table count.
const tablesStateLimit = 500

// catalogTableWithMetrics wraps api.CatalogTable with the observability
// layer's per-table file count and byte size. It's a CLI-local view struct
// (not a change to api.CatalogTable) so the enrichment stays contained to
// the CLI and does not touch the UI's /workspace/tables wire shape or its
// Zod boundary. The embedded CatalogTable flattens into the JSON at the top
// level, so `file_count` / `total_bytes` sit alongside the existing fields.
type catalogTableWithMetrics struct {
	api.CatalogTable
	FileCount  *int64 `json:"file_count,omitempty"`
	TotalBytes *int64 `json:"total_bytes,omitempty"`
}

// catalogResponseWithMetrics mirrors api.CatalogResponse for the enriched
// `--json` output.
type catalogResponseWithMetrics struct {
	Tables       []catalogTableWithMetrics `json:"tables"`
	AWSAvailable bool                      `json:"aws_available"`
}

// enrichTablesWithMetrics attaches per-table file-count / byte-size metrics
// (from the observability layer) onto each catalog row. It groups the
// tables by owning pipeline, calls TablesStateForDir once per distinct
// pipeline, and matches the returned rows back by table name. Best-effort:
// a failure to build the service or fetch a pipeline's tables leaves the
// affected rows with nil metrics (rendered "—") rather than failing.
func enrichTablesWithMetrics(cmd *cobra.Command, ctx context.Context, tables []api.CatalogTable) []catalogTableWithMetrics {
	byDir := map[string][]observability.TableInfo{}
	if svc, _, err := newService(cmd); err == nil {
		// dir -> owning pipeline (the sanitized schema form the runner
		// writes into the tables `pipeline` column).
		seen := map[string]string{}
		for _, t := range tables {
			if t.Dir == "" || t.OwningPipeline == "" {
				continue
			}
			seen[t.Dir] = t.OwningPipeline
		}
		for dir, pipeline := range seen {
			res, err := svc.TablesStateForDir(ctx, pipeline, dir, tablesStateLimit)
			if err != nil || res == nil {
				continue
			}
			byDir[dir] = res.Rows
		}
	}
	return mergeTableMetrics(tables, byDir)
}

// mergeTableMetrics is the pure join between catalog rows and the
// observability tables-state rows (keyed by pipeline dir). Match is by
// table name, falling back to `<node>__<output_key>`. Rows with no owning
// pipeline dir, or whose dir the fetch couldn't answer for, keep nil
// metrics. Extracted for unit testing without a live provider.
func mergeTableMetrics(tables []api.CatalogTable, byDir map[string][]observability.TableInfo) []catalogTableWithMetrics {
	idx := make(map[string]map[string]observability.TableInfo, len(byDir))
	for dir, rows := range byDir {
		m := make(map[string]observability.TableInfo, len(rows)*2)
		for _, ti := range rows {
			if ti.TableName != "" {
				m[ti.TableName] = ti
			}
			if ti.Node != "" {
				m[ti.Node+"__"+ti.OutputKey] = ti
			}
		}
		idx[dir] = m
	}
	out := make([]catalogTableWithMetrics, len(tables))
	for i, t := range tables {
		out[i] = catalogTableWithMetrics{CatalogTable: t}
		m, ok := idx[t.Dir]
		if !ok {
			continue
		}
		ti, ok := m[t.Name]
		if !ok {
			ti, ok = m[t.OwningNode+"__"+t.OutputKey]
		}
		if !ok {
			continue
		}
		out[i].FileCount = ti.FileCount
		out[i].TotalBytes = ti.TotalBytes
	}
	return out
}

// fileCountCell renders a nullable file count, or an em-dash when unknown.
func fileCountCell(v *int64) string {
	if v == nil {
		return "—"
	}
	return strconv.FormatInt(*v, 10)
}

// avgSizeCell renders total_bytes / file_count as a human-readable size, or
// an em-dash when either input is missing or the file count is zero.
func avgSizeCell(fileCount, totalBytes *int64) string {
	if fileCount == nil || totalBytes == nil || *fileCount == 0 {
		return "—"
	}
	return formatBytes(*totalBytes / *fileCount)
}

// formatBytes renders a byte count in binary units (B/KB/MB/GB/…) with one
// decimal place above the byte range.
func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for x := n / unit; x >= unit; x /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

func newWorkspacePlanCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "plan",
		Short: "Run terraform plan on the workspace",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			env, err := tuiservice.New(root).TerraformEnv(cmd.Context())
			if err != nil {
				return err
			}
			if err := tfInit(root, root, os.Stdout, os.Stderr); err != nil {
				return fmt.Errorf("terraform init: %w", err)
			}
			c := exec.Command("terraform", "plan")
			c.Dir = root
			c.Env = env
			c.Stdout = os.Stdout
			c.Stderr = os.Stderr
			return c.Run()
		},
	}
}

func newWorkspaceDeployCmd() *cobra.Command {
	var autoApprove bool
	var planOnly bool
	cmd := &cobra.Command{
		Use:   "deploy",
		Short: "terraform init -upgrade → plan -out=tfplan → apply tfplan, with preflight",
		Long: `Run the substantive deploy lifecycle against the workspace's terraform.

Preflight refuses to invoke terraform unless clavesa.json is present and
the local runner image's clavesa.runner_sha label matches the embedded
runner files (catches the stale-image-pushed-silently case). The flow saves
the plan to ./tfplan and pauses for a 'yes' confirmation before applying;
the plan is cleaned up on success.

Use --yes to skip the confirmation prompt (for CI / scripted use).
Use --plan-only to stop after plan without applying.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			printTargetContext("workspace deploy", root, "")
			flow, err := newDeployFlow(cmd, root, root)
			if err != nil {
				return err
			}
			flow.BuildRunnerImage = true
			flow.AutoApprove = autoApprove
			flow.PlanOnly = planOnly
			flow.AfterApply = func() error {
				// ADR-027: an env:/file: Databricks secret reaches the
				// runner through the Secrets Manager secret the apply just
				// created; the value is written here, never by Terraform.
				svc := tuiservice.New(root)
				put, err := svc.PutDatabricksRunnerSecret(cmd.Context(), func() (string, error) {
					return terraformOutput(root, flow.Env, "databricks_runner_secret_arn")
				})
				if err != nil {
					return fmt.Errorf("copy the Databricks secret for the runner: %w", err)
				}
				if put {
					fmt.Fprintln(os.Stdout, "Copied the Databricks OAuth secret into Secrets Manager for the runner.")
				}
				return nil
			}
			if err := flow.Run(); err != nil {
				return err
			}
			if planOnly {
				return nil
			}
			// ADR-032: a hosted workspace's tree copy follows each deploy.
			return uploadHostedTree(cmd, root, os.Stdout)
		},
	}
	cmd.Flags().BoolVarP(&autoApprove, "yes", "y", false, "skip the interactive 'Apply this plan?' confirmation")
	cmd.Flags().BoolVar(&planOnly, "plan-only", false, "stop after terraform plan (don't apply)")
	return cmd
}

func newWorkspaceDestroyCmd() *cobra.Command {
	var skipSweep bool
	var autoApprove bool
	cmd := &cobra.Command{
		Use:   "destroy",
		Short: "terraform destroy on the workspace (sweeping system-catalog Glue tables first)",
		Long: `Run terraform destroy after deleting Glue tables that the runner + the
runs_writer Lambda created at runtime against the workspace-wide system
catalog. The system DB holds runs / node_runs / tables — workspace-shared
Delta tables, multi-writer across every pipeline in the workspace
(ADR-016 v0.20.0). They aren't in terraform state, so without the sweep,
` + "`aws_glue_catalog_database.system_pipelines`" + ` refuses to destroy
with "database is not empty".

Tear down individual pipelines first via ` + "`clavesa pipeline destroy`" + `
— this command does not chain into per-pipeline destroys. The sweep
targets the system DB only (` + "`<system_catalog>__pipelines`" + ` per ADR-016).

Workspace destroy also pre-empties the versioned workspace S3 bucket
and drains the Athena workgroup with RecursiveDeleteOption=true so
terraform destroy doesn't 409 on bucket / workgroup state.

--skip-sweep bypasses the sweep step; the sweep itself asks for explicit
'yes' confirmation before deleting anything.
Use --yes to skip both the sweep confirmation and the terraform destroy
prompt (for CI / scripted use). The workspace name + path are still
echoed to stderr before any AWS calls.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			root, err := resolveWorkspace(cmd)
			if err != nil {
				return err
			}
			printTargetContext("workspace destroy", root, "")
			if !skipSweep {
				var sweepIn io.Reader = os.Stdin
				if autoApprove {
					sweepIn = autoYesReader()
				}
				if err := sweepWorkspaceSystemGlueTables(cmd.Context(), root, os.Stdout, sweepIn); err != nil {
					return err
				}
			}

			// Pre-flight: empty the versioned workspace bucket and drain
			// the Athena workgroup. Both block `terraform destroy` if
			// they still carry runtime-written state. The workspace
			// module names them deterministically — see
			// `modules/workspace/aws/main.tf` (bucket: `<name>-clavesa`,
			// workgroup: `clavesa-<name>`).
			m, mErr := workspace.Load(root)
			if mErr != nil {
				return fmt.Errorf("load manifest: %w", mErr)
			}
			if m == nil {
				return fmt.Errorf("not a clavesa workspace at %s (no clavesa.json)", root)
			}
			bucketName := m.Name + "-clavesa"
			workgroupName := "clavesa-" + m.Name
			if err := emptyVersionedBucket(cmd.Context(), root, bucketName, os.Stderr); err != nil {
				return err
			}
			if err := drainAthenaWorkgroup(cmd.Context(), root, workgroupName, os.Stderr); err != nil {
				return err
			}

			env, err := tuiservice.New(root).TerraformEnv(cmd.Context())
			if err != nil {
				return err
			}
			args2 := []string{"destroy"}
			if autoApprove {
				args2 = append(args2, "-auto-approve")
			}
			c := exec.Command("terraform", args2...)
			c.Dir = root
			c.Env = env
			c.Stdout = os.Stdout
			c.Stderr = os.Stderr
			c.Stdin = os.Stdin
			return c.Run()
		},
	}
	cmd.Flags().BoolVar(&skipSweep, "skip-sweep", false, "skip the Glue-table sweep preflight")
	cmd.Flags().BoolVarP(&autoApprove, "yes", "y", false, "skip the interactive confirmation prompt")
	return cmd
}
