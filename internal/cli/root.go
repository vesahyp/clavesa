// Package cli implements the command-line interface for Clavesa pipeline
// operations using Cobra.
package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/service"
)

// newRootCmd builds a fresh command tree. Using a factory (not a package-level
// var) so parallel tests each get their own tree.
func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "clavesa",
		Short: "Visual ETL for Terraform pipelines",
		Long: `Clavesa — visual ETL for Terraform pipelines

Pipelines are Terraform. The visual UI reads and writes .tf files directly.

Quick start:
  clavesa workspace init my-project        # scaffold a workspace
  clavesa pipeline create my-pipeline      # add a pipeline
  clavesa source register trips --from https://example.com/data.parquet
  clavesa node add my-pipeline --type transform
  clavesa source attach my-pipeline trips --to transform1 --as trips
  clavesa node edit my-pipeline transform1 --set sql="SELECT * FROM trips"
  clavesa node preview my-pipeline transform1
  clavesa ui                               # open the visual editor`,
		Version:           service.ModuleVersion,
		SilenceUsage:      true,
		SilenceErrors:     true,
	}
	root.SetVersionTemplate("{{.Version}}\n")

	root.PersistentFlags().String("workspace", "", "workspace root directory (default: current directory)")
	root.PersistentFlags().Bool("keep-metastore", false, "leave the workspace's shared metastore container running after this command exits (env CLAVESA_KEEP_METASTORE=1)")

	root.CompletionOptions.DisableDefaultCmd = true

	root.AddCommand(
		newUICmd(),
		newWorkspaceCmd(),
		newPipelineCmd(),
		newDeployCmd(),
		newBundleCmd(),
		newPlanCmd(),
		newNodeCmd(),
		newSourceCmd(),
		newCredentialCmd(),
		newRunnerCmd(),
		newDashboardsCmd(),
		newSegmentsCmd(),
		newNotebookCmd(),
		newQueryCmd(),
		newSQLCmd(),
		newStreamCmd(),
		newVersionCmd(),
	)

	return root
}

// NewRootCmd returns a fresh command tree for tooling that needs to inspect the
// CLI surface without executing it (e.g. the docs generator in cmd/docsgen).
func NewRootCmd() *cobra.Command { return newRootCmd() }

// requireSubcommand returns a RunE that prints help and returns an error,
// used for parent commands that should not be invoked without a subcommand.
func requireSubcommand() func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		_ = cmd.Help()
		return fmt.Errorf("missing subcommand")
	}
}

// Execute runs the CLI with os.Args.
func Execute() error {
	cmd := newRootCmd()
	err := cmd.Execute()
	// Tear down any per-invocation resources (warm-worker containers
	// spawned by the Slice 3 SQL parser, etc) before returning. Always
	// runs, even on error — leaking a ~1GB container on every failed
	// `clavesa node edit` would shred Docker Desktop's memory budget.
	runCloseables(cmd)
	// Then the metastore this command may have started (GH #99). After
	// runCloseables on purpose: the release check looks for other running
	// containers of the workspace, and our own warm workers must be gone
	// by then or they would count as "someone else is using it".
	releaseMetastores(cmd)
	if err != nil {
		fmt.Fprintf(os.Stderr, "clavesa: %v\n", err)
		os.Exit(1)
	}
	return nil
}

// Run dispatches CLI commands from the given args slice. Kept for backward
// compatibility with unit tests that call Run([]string{...}).
func Run(args []string) error {
	cmd := newRootCmd()
	cmd.SetArgs(args)
	err := cmd.Execute()
	runCloseables(cmd)
	releaseMetastores(cmd)
	return err
}
