package cli

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/modules"
	"github.com/vesahyp/clavesa/internal/runner"
	tuiservice "github.com/vesahyp/clavesa/internal/service"
	"github.com/vesahyp/clavesa/internal/version"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// deployFlow is the substantive `terraform init -upgrade → plan → apply`
// sequence shared by `clavesa workspace deploy` and `clavesa
// pipeline deploy`. Replaces the previous one-line `terraform apply`
// shells so destructive surprises stay reviewable behind a saved plan
// and preflight failures abort before any AWS state changes.
type deployFlow struct {
	// WorkspaceRoot is the workspace dir (the one with clavesa.json).
	// Always set; the preflight refuses to run if clavesa.json isn't
	// present here.
	WorkspaceRoot string
	// TfDir is where terraform actually runs — equal to WorkspaceRoot
	// for `workspace deploy`, equal to a pipeline subdirectory for
	// `pipeline deploy`.
	TfDir string
	// BuildRunnerImage gates `workspace deploy` only — it owns the runner
	// image lifecycle. The local image is rebuilt in preflight (docker
	// decides what work is needed), and after the apply that creates the ECR
	// repository the image is pushed to ECR unconditionally (see
	// pushRunnerImage). Pipeline deploys don't build or push images (they pin
	// the Lambda to an ECR digest), so both steps skip there.
	BuildRunnerImage bool
	// AutoApprove skips the interactive "Apply this plan? [y/N]" prompt.
	// For scripted / CI use; the prompt is the default safety.
	AutoApprove bool
	// PlanOnly stops after `terraform plan -out=tfplan` without applying.
	// Useful for "what would change" inspection without destructive risk.
	PlanOnly bool
	// In/Out/Err override stdin/stdout/stderr — leave nil to use os.*
	// (tests inject buffers).
	In  io.Reader
	Out io.Writer
	Err io.Writer

	// CheckTerraformVersion overrides the ADR-025 Terraform-floor check
	// the backend guard runs (see checkBackendGuard). Nil uses
	// workspace.TerraformVersionOK (execs `terraform version`); tests
	// inject a stub so the guard is exercised without a terraform
	// binary on PATH.
	CheckTerraformVersion func(ctx context.Context) error

	// Env is the environment terraform runs with (Service.TerraformEnv:
	// the process environment plus DATABRICKS_CLIENT_SECRET for a
	// workspace connected to Databricks, ADR-027). Nil inherits the
	// process environment, as before.
	Env []string
	// AfterApply runs after a successful apply, before the runner image
	// push. Workspace deploy uses it to copy the Databricks OAuth secret
	// into the runner's Secrets Manager secret (ADR-027).
	AfterApply func() error
}

// newDeployFlow builds the deploy flow for a workspace or pipeline stack
// with the workspace's Terraform environment (ADR-027).
func newDeployFlow(cmd *cobra.Command, root, tfDir string) (deployFlow, error) {
	svc := tuiservice.New(root)
	env, err := svc.TerraformEnv(cmd.Context())
	if err != nil {
		return deployFlow{}, err
	}
	flow := deployFlow{WorkspaceRoot: root, TfDir: tfDir, Env: env}
	if filepath.Clean(tfDir) != filepath.Clean(root) {
		flow.AfterApply = pruneLineageAfterApply(cmd, root, tfDir)
	}
	return flow, nil
}

// lakeFormationLock runs service.LakeFormationLock and then
// service.AccessSync, and prints what they changed. A no-op for a
// workspace with no "access" block.
func (d deployFlow) lakeFormationLock() error {
	res, err := tuiservice.New(d.WorkspaceRoot).LakeFormationLock(context.Background())
	if err != nil {
		return fmt.Errorf("lake formation: %w", err)
	}
	for _, r := range res {
		if r.DefaultCleared {
			fmt.Fprintf(d.stdout(), "Lake Formation: %s gives new tables no IAM_ALLOWED_PRINCIPALS grant\n", r.Database)
		}
		for _, x := range r.Revoked {
			fmt.Fprintf(d.stdout(), "Lake Formation: revoked IAM_ALLOWED_PRINCIPALS on %s %s\n", r.Database, x)
		}
	}
	// Then the column tags on every table that exists (slice 1b).
	tags, err := tuiservice.New(d.WorkspaceRoot).AccessSync(context.Background())
	if err != nil {
		return fmt.Errorf("column tags: %w", err)
	}
	if tags != nil {
		printAccessSync(d.stdout(), d.stderr(), tags)
	}
	return nil
}

// pruneLineageAfterApply removes the Unity Catalog lineage objects of
// nodes a pipeline no longer has (a task taken out of a bundle job) once
// its deploy applied. A failure is a warning: the deploy itself is done.
func pruneLineageAfterApply(cmd *cobra.Command, root, tfDir string) func() error {
	return func() error {
		removed, err := tuiservice.New(root).PruneStaleLineage(cmd.Context(), tfDir)
		for _, n := range removed {
			fmt.Fprintf(cmd.OutOrStdout(), "Unity Catalog: deleted lineage object %s (its node is no longer in the pipeline)\n", n)
		}
		if err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "warning: stale lineage objects in Unity Catalog not removed: %v\n", err)
		}
		return nil
	}
}

// terraformOutput reads one string output of the stack in dir. A null
// output is "" (`-raw` exits non-zero on null, which is the normal value
// of databricks_runner_secret_arn for an arn: credential, so this reads
// the JSON form).
func terraformOutput(dir string, env []string, name string) (string, error) {
	c := exec.Command("terraform", "output", "-json", name)
	c.Dir = dir
	c.Env = env
	out, err := c.Output()
	if err != nil {
		return "", fmt.Errorf("terraform output %s: %w", name, err)
	}
	var v *string
	if err := json.Unmarshal(out, &v); err != nil {
		return "", fmt.Errorf("terraform output %s: %w", name, err)
	}
	if v == nil {
		return "", nil
	}
	return *v, nil
}

// planFilename is the saved-plan file written by `plan` and consumed by
// `apply`. Cleared on success / failure so a stale plan can never get
// applied against a different state.
const planFilename = "tfplan"

func (d deployFlow) stdout() io.Writer {
	if d.Out != nil {
		return d.Out
	}
	return os.Stdout
}

func (d deployFlow) stderr() io.Writer {
	if d.Err != nil {
		return d.Err
	}
	return os.Stderr
}

func (d deployFlow) stdin() io.Reader {
	if d.In != nil {
		return d.In
	}
	return os.Stdin
}

// Run executes the deploy flow. Returns a non-nil error if any step
// fails — caller should print the error and exit non-zero.
func (d deployFlow) Run() error {
	if err := d.preflight(); err != nil {
		return err
	}

	planPath := filepath.Join(d.TfDir, planFilename)
	// Best-effort: remove any stale plan from a previous interrupted run.
	// A stale plan from a different state would be rejected by terraform
	// apply, but cleaning up keeps the directory tidy.
	_ = os.Remove(planPath)

	if err := modules.Refresh(d.WorkspaceRoot, tuiservice.ModuleVersion); err != nil {
		return fmt.Errorf("refresh modules: %w", err)
	}
	if err := d.tf("init", "-upgrade", "-input=false"); err != nil {
		return fmt.Errorf("terraform init: %w", err)
	}

	if err := d.tf("plan", "-out="+planFilename, "-input=false"); err != nil {
		return fmt.Errorf("terraform plan: %w", err)
	}

	if d.PlanOnly {
		fmt.Fprintf(d.stdout(), "\nPlan saved to %s. Skipping apply (--plan-only).\n", planPath)
		return nil
	}

	if !d.AutoApprove {
		if err := d.confirm(); err != nil {
			// Cleanup the plan on cancel so it doesn't accidentally get
			// applied later from a stale state.
			_ = os.Remove(planPath)
			return err
		}
	}

	if err := d.tf("apply", "-input=false", planFilename); err != nil {
		// Keep the plan around on apply failure — the user may want to
		// inspect it or retry against the same plan.
		return fmt.Errorf("terraform apply: %w", err)
	}

	d.recordRegion()

	if d.AfterApply != nil {
		if err := d.AfterApply(); err != nil {
			return err
		}
	}

	// Column tags (docs/ideas/column-tags.md): in a workspace with an
	// "access" block, every apply ends with the Glue databases under Lake
	// Formation. A failure fails the deploy (a database left open to IAM
	// is the state the block exists to prevent), but only after the
	// runner image push below, so a failed lock never leaves ECR behind.
	lockErr := d.lakeFormationLock()

	// Workspace deploy owns the runner-image lifecycle. The image was rebuilt
	// in preflight; now (with the ECR repository created by the apply above)
	// push it. The push is unconditional — no staleness gate — so a rebuild
	// under an unchanged module version still reaches ECR. ECR's
	// content-addressed layers dedup, so an unchanged image re-pushes only
	// metadata. This replaces the version-gated null_resource.push_runner,
	// which skipped the push whenever runner_version was unchanged.
	//
	// A workspace made before that change still has null_resource.push_runner
	// in its Terraform: it pins its own runner (var.runner_version) and the
	// apply above already pushed that image as :latest. clavesa does not
	// push over it. Pushing the binary's runner there moved :latest of a
	// shared account's workspace to a runner nobody chose (monorepo
	// web-traffic, 2026-11-16); upgrading such a workspace's runner is the
	// owner's change in its Terraform.
	if d.BuildRunnerImage {
		if file, ok := terraformPushesRunner(d.TfDir); ok {
			fmt.Fprintf(d.stdout(), "\n→ Runner image: not pushed. %s has null_resource.push_runner, so this workspace's Terraform pins and pushes its own runner (runner_version).\n", file)
		} else if err := d.pushRunnerImage(); err != nil {
			return errors.Join(err, lockErr)
		}
	}
	if lockErr != nil {
		return lockErr
	}

	// Success: remove the saved plan. A plan that already applied is
	// strictly worse than no plan — terraform apply against the same
	// file again would either no-op or error.
	_ = os.Remove(planPath)
	return nil
}

func (d deployFlow) preflight() error {
	manifestPath := filepath.Join(d.WorkspaceRoot, "clavesa.json")
	if _, err := os.Stat(manifestPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("not a clavesa workspace: %s (no clavesa.json — run `clavesa workspace init` first)", d.WorkspaceRoot)
		}
		return fmt.Errorf("read clavesa.json: %w", err)
	}

	if err := d.checkBackendGuard(); err != nil {
		return err
	}

	// Column tags (docs/ideas/column-tags.md): a tag value that
	// clavesa.json does not declare, or tags with no "access" block, stop
	// the deploy before the apply.
	// A workspace whose pipelines cannot be read here is left to the plan,
	// which reports that itself.
	if rep, err := tuiservice.New(d.WorkspaceRoot).AccessTags(); err != nil {
		fmt.Fprintf(d.stderr(), "warning: column tags not checked: %v\n", err)
	} else if len(rep.Problems) > 0 {
		return fmt.Errorf("column tags have problems (clavesa workspace access show):\n  %s", strings.Join(rep.Problems, "\n  "))
	}

	// ADR-032: hosted.tf follows clavesa.json, and its legacy per-pipeline
	// name list follows the pipelines, so re-emit it before the plan.
	if filepath.Clean(d.TfDir) == filepath.Clean(d.WorkspaceRoot) {
		if err := tuiservice.New(d.WorkspaceRoot).SyncHostedTF(""); err != nil {
			return fmt.Errorf("write %s: %w", workspace.HostedTFFile, err)
		}
		// Column tags (docs/ideas/column-tags.md): lakeformation.tf follows
		// clavesa.json's "access" block.
		if err := tuiservice.New(d.WorkspaceRoot).SyncLakeFormationTF(""); err != nil {
			return fmt.Errorf("write %s: %w", workspace.LakeFormationTFFile, err)
		}
	}

	if err := d.verifyAWSCredentials(); err != nil {
		return err
	}

	if !d.BuildRunnerImage {
		return nil
	}

	// Build the local runner image (docker's layer cache decides what work is
	// needed) so a current `:<version>` tag exists for the post-apply push.
	// Cheap when nothing changed.
	tag, err := workspace.EnsureLocalRunnerImage(d.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("build runner image before deploy: %w", err)
	}
	// The Lambdas must run on the architecture the image was built for:
	// an arm64 image (any Apple Silicon Mac) on an x86_64 Lambda fails
	// every invocation with Runtime.InvalidEntrypoint / ProcessSpawnFailed.
	// Recorded as a workspace output the pipeline stacks read.
	arch, err := workspace.LocalImageArchitecture(tag)
	if err != nil {
		return err
	}
	if err := workspace.WriteRunnerArchitectureTF(d.WorkspaceRoot, arch); err != nil {
		return fmt.Errorf("write runner_architecture.tf: %w", err)
	}
	return nil
}

// checkBackendGuard is the ADR-025 "No split-brain" guard: once a
// workspace's manifest names a remote backend, deploy refuses to run
// against a stack that hasn't been migrated (no backend.tf) or that
// still has its pre-migration local state sitting next to it. Without
// this, a developer who pulled the manifest's `backend` field but not
// the migrated .tf files could apply against stale local state and
// diverge from the shared remote state. A workspace with no backend
// configured is untouched — this whole check is a no-op for it, exactly
// as before ADR-025.
func (d deployFlow) checkBackendGuard() error {
	m, err := workspace.Load(d.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("load clavesa.json: %w", err)
	}
	if m == nil || m.Backend == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	checkVersion := d.CheckTerraformVersion
	if checkVersion == nil {
		checkVersion = workspace.TerraformVersionOK
	}
	if err := checkVersion(ctx); err != nil {
		return err
	}

	if _, err := os.Stat(filepath.Join(d.TfDir, "backend.tf")); err != nil {
		return fmt.Errorf("%s has no backend.tf but the workspace manifest names a remote backend — run `clavesa workspace migrate-state` first", d.TfDir)
	}
	if info, err := os.Stat(filepath.Join(d.TfDir, "terraform.tfstate")); err == nil && info.Size() > 0 {
		return fmt.Errorf("%s still has a non-empty local terraform.tfstate even though the workspace manifest names a remote backend — run `clavesa workspace migrate-state` first", d.TfDir)
	}
	return nil
}

// verifyAWSCredentials runs sts:GetCallerIdentity against the default
// credential chain so a missing/expired profile fails fast — before
// `terraform init -upgrade` writes `.terraform/` and provider plugin
// caches. The provider would surface the same error eventually, but
// after a state-mutating step; recoverable, but the .terraform/ then
// needs cleaning before retry.
func (d deployFlow) verifyAWSCredentials() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, err := workspace.LoadAWSConfig(ctx, d.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("load AWS config: %w (check AWS_PROFILE / AWS_REGION / ~/.aws/credentials)", err)
	}
	client := sts.NewFromConfig(cfg)
	out, err := client.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return fmt.Errorf("AWS credentials check failed: %w (check AWS_PROFILE / AWS_REGION / ~/.aws/credentials)", err)
	}
	fmt.Fprintf(d.stdout(), "→ AWS account %s as %s\n", aws.ToString(out.Account), aws.ToString(out.Arn))
	return nil
}

// terraformPushesRunner reports whether a .tf file in dir declares
// null_resource.push_runner, the runner push of workspaces made before
// clavesa moved it into the deploy flow. It returns the file's base name.
func terraformPushesRunner(dir string) (string, bool) {
	files, _ := filepath.Glob(filepath.Join(dir, "*.tf"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		if pushRunnerDecl.Match(b) {
			return filepath.Base(f), true
		}
	}
	return "", false
}

var pushRunnerDecl = regexp.MustCompile(`(?m)^\s*resource\s+"null_resource"\s+"push_runner"\s*\{`)

// pushRunnerImage tags the freshly-built local runner image into the
// workspace ECR repository and pushes it — unconditionally. The local image
// is rebuilt on every deploy (preflight), so the push mirrors that: always
// push, let ECR's content-addressed layers decide what actually uploads (an
// unchanged image re-pushes only metadata). Must run after the apply that
// creates aws_ecr_repository.runner. Called for workspace deploy only.
func (d deployFlow) pushRunnerImage() error {
	fmt.Fprintf(d.stdout(), "\n→ Pushing runner image to ECR…\n")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	m, err := workspace.Load(d.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("push runner image: load workspace: %w", err)
	}
	if m == nil {
		return fmt.Errorf("push runner image: %s is not a clavesa workspace", d.WorkspaceRoot)
	}

	cfg, err := workspace.LoadAWSConfig(ctx, d.WorkspaceRoot)
	if err != nil {
		return fmt.Errorf("push runner image: load AWS config: %w", err)
	}
	region := cfg.Region
	if region == "" {
		return fmt.Errorf("push runner image: no AWS region configured (set AWS_REGION or a profile region)")
	}
	ident, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return fmt.Errorf("push runner image: resolve AWS account: %w", err)
	}

	registry := fmt.Sprintf("%s.dkr.ecr.%s.amazonaws.com", aws.ToString(ident.Account), region)
	// Mirrors aws_ecr_repository.runner.name in the workspace main.tf.
	repoURL := fmt.Sprintf("%s/clavesa-%s/transform-runner", registry, m.Name)
	// The repository Terraform made says where it is: a workspace in
	// another region than the profile's default pushed to a repository
	// that does not exist (found on a us-east-2 workspace with an
	// eu-north-1 profile).
	if img, err := terraformOutput(d.TfDir, d.Env, "runner_image"); err == nil && img != "" {
		if repo, reg, ok := ecrRepoOf(img); ok {
			repoURL, registry = repo, strings.SplitN(repo, "/", 2)[0]
			if reg != region {
				cfg.Region, region = reg, reg
			}
		}
	}
	// The build (EnsureLocalRunnerImage) always tags the local image with the
	// binary's version.Module, so that tag is guaranteed present here.
	localImage := runner.LocalImageName(m.Name) + ":" + version.Module

	if err := dockerLoginECR(ctx, cfg, registry, d.stderr()); err != nil {
		return fmt.Errorf("push runner image: %w", err)
	}

	// pipeline deploy pins the Lambda to the :latest digest, so :latest must
	// always carry the current image; also push the versioned tag for refs.
	for _, tag := range []string{version.Module, "latest"} {
		if err := d.docker(ctx, "tag", localImage, repoURL+":"+tag); err != nil {
			return fmt.Errorf("push runner image: docker tag %s: %w", tag, err)
		}
	}
	for _, tag := range []string{version.Module, "latest"} {
		if err := d.docker(ctx, "push", repoURL+":"+tag); err != nil {
			return fmt.Errorf("push runner image: docker push %s: %w", tag, err)
		}
	}

	// The push succeeded, so the repository holds the new :latest: delete
	// the images no Lambda or task definition uses (GH #114).
	n, size, err := pruneRunnerImages(ctx, ecr.NewFromConfig(cfg), lambda.NewFromConfig(cfg), ecs.NewFromConfig(cfg), repoURL)
	reportRunnerPrune(d.stdout(), d.stderr(), n, size, err)
	return nil
}

func (d deployFlow) docker(ctx context.Context, args ...string) error {
	c := exec.CommandContext(ctx, "docker", args...)
	c.Stdout = d.stderr()
	c.Stderr = d.stderr()
	return c.Run()
}

// dockerLoginECR fetches an ECR authorization token via the AWS SDK and runs
// `docker login --password-stdin`, so the deploy flow needs only the AWS SDK
// credential chain — not the `aws` CLI the old null_resource.push_runner
// provisioner shelled out to.
func dockerLoginECR(ctx context.Context, cfg aws.Config, registry string, errOut io.Writer) error {
	out, err := ecr.NewFromConfig(cfg).GetAuthorizationToken(ctx, &ecr.GetAuthorizationTokenInput{})
	if err != nil {
		return fmt.Errorf("ECR authorization: %w", err)
	}
	if len(out.AuthorizationData) == 0 || out.AuthorizationData[0].AuthorizationToken == nil {
		return fmt.Errorf("ECR authorization: empty token")
	}
	decoded, err := base64.StdEncoding.DecodeString(*out.AuthorizationData[0].AuthorizationToken)
	if err != nil {
		return fmt.Errorf("decode ECR token: %w", err)
	}
	creds := strings.SplitN(string(decoded), ":", 2)
	if len(creds) != 2 {
		return fmt.Errorf("malformed ECR token")
	}
	c := exec.CommandContext(ctx, "docker", "login", "--username", "AWS", "--password-stdin", registry)
	c.Stdin = strings.NewReader(creds[1])
	c.Stdout = errOut
	c.Stderr = errOut
	if err := c.Run(); err != nil {
		return fmt.Errorf("docker login to %s: %w", registry, err)
	}
	return nil
}

func (d deployFlow) tf(args ...string) error {
	c := exec.Command("terraform", args...)
	c.Dir = d.TfDir
	c.Env = d.env()
	c.Stdout = d.stdout()
	c.Stderr = d.stderr()
	c.Stdin = d.stdin()
	return c.Run()
}

// tfInit runs `terraform init -input=false` in dir before a raw `terraform
// <cmd>` shell-out (plan / destroy from outside the deployFlow). Idempotent
// when `.terraform/` is current; on a fresh checkout or after `pipeline
// upgrade` rewrites module versions it pulls the providers so the next
// command doesn't fail with "Initialization required".
//
// It first refreshes the workspace's extracted modules (modules.Refresh), so
// the provider pins of this binary apply to the init.
func tfInit(workspaceRoot, dir string, stdout, stderr io.Writer) error {
	if err := modules.Refresh(workspaceRoot, tuiservice.ModuleVersion); err != nil {
		return fmt.Errorf("refresh modules: %w", err)
	}
	c := exec.Command("terraform", "init", "-input=false")
	c.Dir = dir
	c.Stdout = stdout
	c.Stderr = stderr
	return c.Run()
}

// env is the environment terraform runs with: Env (or the process
// environment) with AWS_REGION and AWS_DEFAULT_REGION set to the
// workspace's recorded region (GH #107), so both the workspace and the
// pipeline stacks apply in the region the workspace lives in.
func (d deployFlow) env() []string {
	env := d.Env
	if env == nil {
		env = os.Environ()
	}
	return workspace.SetRegionEnv(env, workspace.ResolveRegion(context.Background(), d.WorkspaceRoot))
}

// recordRegion writes the region the workspace stack was just applied in
// to clavesa.json (GH #107), read from the fresh state. Workspace stack
// only; a failure is a warning, the apply itself is done.
func (d deployFlow) recordRegion() {
	if filepath.Clean(d.TfDir) != filepath.Clean(d.WorkspaceRoot) {
		return
	}
	workspace.ForgetCachedState()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	data, err := workspace.ReadStackState(ctx, d.WorkspaceRoot, d.WorkspaceRoot)
	if err != nil {
		fmt.Fprintf(d.stderr(), "warning: could not read the workspace state to record its region: %v\n", err)
		return
	}
	region := workspace.RegionFromState(data)
	if region == "" {
		return
	}
	prev := workspace.RecordedRegion(d.WorkspaceRoot)
	if prev == region {
		return
	}
	if err := workspace.RecordRegion(d.WorkspaceRoot, region); err != nil {
		fmt.Fprintf(d.stderr(), "warning: could not record the workspace region %s in clavesa.json: %v\n", region, err)
		return
	}
	if prev != "" {
		fmt.Fprintf(d.stderr(), "warning: clavesa.json said region %s, but the workspace stack is in %s; recorded %s\n", prev, region, region)
	}
	fmt.Fprintf(d.stdout(), "→ Recorded AWS region %s in clavesa.json\n", region)
}

func (d deployFlow) confirm() error {
	fmt.Fprintf(d.stdout(), "\nApply this plan? Type 'yes' to confirm (anything else cancels): ")
	r := bufio.NewReader(d.stdin())
	line, err := r.ReadString('\n')
	if err != nil && err != io.EOF {
		return fmt.Errorf("read confirmation: %w", err)
	}
	if strings.TrimSpace(line) != "yes" {
		return fmt.Errorf("deploy cancelled")
	}
	return nil
}

// ecrRepoOf splits an ECR image reference
// <account>.dkr.ecr.<region>.amazonaws.com/<repo>[:tag] into the repository
// URL (no tag) and the region.
func ecrRepoOf(image string) (repo, region string, ok bool) {
	host, path, found := strings.Cut(image, "/")
	if !found {
		return "", "", false
	}
	parts := strings.Split(host, ".")
	if len(parts) < 6 || parts[1] != "dkr" || parts[2] != "ecr" {
		return "", "", false
	}
	if i := strings.LastIndex(path, ":"); i >= 0 {
		path = path[:i]
	}
	return host + "/" + path, parts[3], true
}
