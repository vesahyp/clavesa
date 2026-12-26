package service

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vesahyp/clavesa/internal/credentials"
	"github.com/vesahyp/clavesa/internal/errs"
	"github.com/vesahyp/clavesa/internal/graph"
	"github.com/vesahyp/clavesa/internal/hclparser"
	"github.com/vesahyp/clavesa/internal/identutil"
	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/procstart"
	"github.com/vesahyp/clavesa/internal/runlock"
	"github.com/vesahyp/clavesa/internal/runner"
	"github.com/vesahyp/clavesa/internal/runtiming"
	"github.com/vesahyp/clavesa/internal/sources"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// RunResult summarises a `pipeline run` invocation.
type RunResult struct {
	Workdir string          `json:"workdir"`
	RunID   string          `json:"run_id"`
	Nodes   []NodeRunStatus `json:"nodes"`
	// Timing is the run's timing record (also written to
	// `_progress/<run>/_timing.json` and the run history dir). Nil when the
	// run never reached its terminal block.
	Timing *runtiming.Record `json:"timing,omitempty"`
}

// NodeRunStatus is the per-node outcome of RunPipeline.
type NodeRunStatus struct {
	NodeID string `json:"node_id"`
	Type   string `json:"type"`
	Status string `json:"status"`           // ok | skipped | failed
	Output string `json:"output,omitempty"` // path to the data this node produced
	Note   string `json:"note,omitempty"`   // human-readable detail
}

// runPrep is the synchronous setup for a pipeline run — everything that
// must happen before the run id is meaningful (parse, topo-sort, the
// initial RUNNING progress channel). StartRun returns the run id right
// after prepareRun so the UI can navigate to the run page instantly;
// executeRun then walks the DAG (synchronously for the CLI, in a
// background goroutine for the UI).
type runPrep struct {
	abs           string
	graph         graph.PipelineGraph
	order         []string
	workdir       string
	image         string
	catalog       string
	systemCatalog string
	schema        string
	runID         string
	// store is the warehouse-rooted progress sink the run-level `_run.json`
	// marker is written through (ADR-024). For a local-warehouse run it's a
	// file store at the workspace LocalWarehouseDir; the runner writes the
	// per-node `<node>.json` markers into the same `_progress/<run>/` tree.
	store observability.ProgressStore
	// outcome accumulates the run-level status the `_run.json` marker + the
	// runs-row rollup are built from. The runner is the source of per-node
	// state now; Go only tracks the overall RUNNING→SUCCEEDED/FAILED arc.
	outcome *runOutcome
	// metastoreNetwork / metastoreAddr carry the shared local Derby
	// metastore wiring resolved once per run in prepareRun. When non-empty
	// the per-node bundle / transform / record-run containers join
	// metastoreNetwork and connect to metastoreAddr over JDBC instead of
	// each opening the embedded single-writer Derby DB — the local analog
	// of cloud's shared Glue. Empty when EnsureMetastore failed; the
	// containers then fall back to embedded Derby (safe, since no server
	// is serving).
	metastoreNetwork string
	metastoreAddr    string
	// force / forceNodes carry the operator's --force / --force-node intent
	// from the CLI into runPipelineBundle, which embeds them in the bundle
	// event so the runner's per-transform _is_forced() check fires.
	// force=true with forceNodes empty == every node in this dispatch.
	force      bool
	forceNodes []string
	// bundleParams are the job parameter values of a bundle pipeline run.
	bundleParams map[string]string
	// lease is the per-pipeline run lock acquired in prepareRun (ADR-024:
	// runs are serialized by a lease in the warehouse — here the file
	// backend on the workspace's local warehouse dir). Released by
	// releaseTerminal the moment the run is observably terminal.
	lease *runlock.Lease
	// onTerminal is extra in-process cleanup hooked by StartRunWithOpts
	// (clearing runsInFlight). Runs inside releaseTerminal, after the
	// lease release.
	onTerminal   func()
	terminalOnce sync.Once
	// clock accumulates the run-level phase timings the `_timing.json`
	// record is built from. Never nil after prepareRunWith.
	clock *runClock
}

// releaseTerminal frees the run's concurrency guards — the warehouse lease
// lock and the in-process runsInFlight flag — at the moment the run is
// observably terminal (the terminal `_run.json` marker has been written).
// GH #48: this must happen BEFORE the recordLocalRun rollup, which spins one
// more container after terminal; holding the guards through that container
// made a Run clicked right after visible completion 409 for ~20s+.
// Idempotent — every exit path of executeRun calls it, plus the caller's
// belt-and-suspenders defer.
func (p *runPrep) releaseTerminal() {
	p.terminalOnce.Do(func() {
		if p.lease != nil {
			if err := p.lease.Release(context.Background()); err != nil {
				fmt.Fprintf(os.Stderr, "[clavesa] release run lock: %v\n", err)
			}
		}
		if p.onTerminal != nil {
			p.onTerminal()
		}
	})
}

// ErrRunInFlight is returned by StartRun when the pipeline already has a
// run executing. The synchronous RunPipeline naturally serialized runs
// because the HTTP request blocked; async dispatch needs this explicit
// guard against a double-click / concurrent run of the same pipeline.
// Re-exported from internal/errs so both the service and the HTTP layer
// answer the same sentinel without bridge code (C10, 2026-05-24).
var ErrRunInFlight = errs.ErrRunInFlight

// RunPipeline executes every transform node in `dir` in topological order,
// using the same handler() that Lambda invokes. Source nodes contribute
// their configured local-FS paths; destination nodes are reported but not
// written to in this v1. Synchronous — blocks until the run finishes;
// used by `clavesa pipeline run`. The UI uses StartRun instead.
//
// During execution the runner writes a filesystem progress channel under
// <pipelineDir>/.clavesa/runs/<runID>/ so observability.LocalProvider can
// surface the same live state + per-node logs the cloud provider sources from
// SFN + CloudWatch (ADR-014).
//
// Local FS only — S3-style source paths return an error. Remote S3 sources
// will land when scheduled-remote support is wired.
func (s *Service) RunPipeline(ctx context.Context, dir string) (*RunResult, error) {
	return s.RunPipelineWithOpts(ctx, dir, RunOpts{})
}

// RunOpts carries optional run-time controls for RunPipeline /
// RunPipelineWithOpts. Zero-value behaves identically to the legacy
// signature.
//
//   - Force      — bypass incremental-skip checks for this run. The runner
//     re-reads the full source range on partitioned_path inputs
//     and Delta CDF inputs that otherwise would have skipped
//     because the cursor didn't advance. Watermarks still
//     advance on success — the next unforced run resumes
//     normal incremental dispatch.
//   - ForceNodes — narrows Force to the named node IDs. Empty (with Force
//     true) means "every node in this dispatch."
type RunOpts struct {
	Force      bool
	ForceNodes []string
	// Trigger labels the run in the `_run.json` marker, the runs row, the
	// bundle event and the timing record. Empty means "manual". The CLI
	// fills it from CLAVESA_TRIGGER (see TriggerFromEnv).
	Trigger string
	// BundleParams are job parameter values for a pipeline generated
	// from a Databricks bundle (ADR-031); the job's defaults fill the rest.
	BundleParams map[string]string
}

// TriggerFromEnv returns $CLAVESA_TRIGGER, or "manual" when it is unset or
// empty. Any non-empty string is accepted (cron, ci, ...).
func TriggerFromEnv() string {
	if t := strings.TrimSpace(os.Getenv("CLAVESA_TRIGGER")); t != "" {
		return t
	}
	return "manual"
}

func (o RunOpts) trigger() string {
	if t := strings.TrimSpace(o.Trigger); t != "" {
		return t
	}
	return "manual"
}

// RunPipelineWithOpts is RunPipeline with operator-controlled bypass
// switches. Used by `clavesa pipeline run --force / --force-node`.
func (s *Service) RunPipelineWithOpts(ctx context.Context, dir string, opts RunOpts) (*RunResult, error) {
	// The synchronous path is the CLI's: the run's total starts at process
	// start, so the `startup` phase covers CLI boot + flag parsing.
	entry := time.Now()
	prep, err := s.prepareRunWith(dir, opts.trigger(), procstart.At, entry)
	if err != nil {
		return nil, err
	}
	// ForceNodes implies Force. The CLI normalizes this too, but the
	// service layer is the only contract entrypoint with HCL access, so
	// defend in depth.
	prep.force = opts.Force || len(opts.ForceNodes) > 0
	prep.forceNodes = append([]string(nil), opts.ForceNodes...)
	prep.bundleParams = opts.BundleParams
	// Belt-and-suspenders: executeRun releases the run lock at the terminal
	// moment on every exit path; this defer only covers the impossible
	// in-between. Idempotent.
	defer prep.releaseTerminal()
	return s.executeRun(ctx, prep)
}

// StartRun begins a local pipeline run asynchronously. It prepares the
// run synchronously — so the run id is immediately meaningful and the
// RUNNING progress channel exists — then walks the DAG in a background
// goroutine and returns the run id. The UI navigates to the run page
// with this id instead of blocking for the whole run. Returns
// ErrRunInFlight if the pipeline already has a run executing.
func (s *Service) StartRun(dir string) (string, error) {
	return s.StartRunWithOpts(dir, RunOpts{})
}

// StartRunWithOpts is StartRun with operator-controlled bypass switches
// (force / force-node). Used by POST /api/pipeline/run when the UI's
// Run button passes through the force-checkbox / force-nodes input —
// keeps CLI and UI calling the same execution-input shape (ADR-015).
func (s *Service) StartRunWithOpts(dir string, opts RunOpts) (string, error) {
	// The UI server is long-lived; process start says nothing about this
	// run, so the total starts here and `startup` is 0.
	entry := time.Now()
	abs := s.resolveDir(dir)
	s.runsMu.Lock()
	if s.runsInFlight[abs] {
		s.runsMu.Unlock()
		return "", ErrRunInFlight
	}
	// Reserve before prepareRun so two racing callers can't both prepare.
	s.runsInFlight[abs] = true
	s.runsMu.Unlock()

	clear := func() {
		s.runsMu.Lock()
		delete(s.runsInFlight, abs)
		s.runsMu.Unlock()
	}

	prep, err := s.prepareRunWith(dir, opts.trigger(), entry, entry)
	if err != nil {
		clear()
		return "", err
	}
	// ForceNodes implies Force (mirrors RunPipelineWithOpts).
	prep.force = opts.Force || len(opts.ForceNodes) > 0
	prep.forceNodes = append([]string(nil), opts.ForceNodes...)
	// Clear the in-flight flag together with the run lock at the moment the
	// run is observably terminal (the terminal `_run.json` write) — NOT when
	// executeRun returns, one recordLocalRun rollup container later (GH #48).
	prep.onTerminal = clear
	go func() {
		// Belt-and-suspenders: executeRun's exit paths all release; this
		// defer is idempotent and only covers the impossible in-between.
		defer prep.releaseTerminal()
		// context.Background(): the run outlives the HTTP request that
		// dispatched it (and any browser tab that closes).
		_, _ = s.executeRun(context.Background(), prep)
	}()
	return prep.runID, nil
}

// prepareRun does the synchronous setup: parse + validate, topo-sort,
// evict the warm worker, resolve the runner image + ADR-016 (catalog,
// schema), generate the run id, and write the initial RUNNING progress
// channel. After it returns, GET /pipeline/execution/states reports the
// run as RUNNING with every node PENDING.
func (s *Service) prepareRun(dir string) (*runPrep, error) {
	now := time.Now()
	return s.prepareRunWith(dir, "manual", now, now)
}

// prepareRunWith is prepareRun with the run's trigger and the two clock
// anchors: start (where the run's total begins) and entry (the run service
// call; entry - start is the `startup` phase).
func (s *Service) prepareRunWith(dir, trigger string, start, entry time.Time) (*runPrep, error) {
	clock := &runClock{start: start}
	clock.phases.Startup = msBetween(start, entry)
	defer func() { clock.phases.Prepare = clock.prepareRemainder(entry) }()
	abs := s.resolveDir(dir)
	g, err := hclparser.Parse(abs)
	if err != nil {
		return nil, fmt.Errorf("parse pipeline: %w", err)
	}
	if len(g.Validation.Errors) > 0 {
		return nil, fmt.Errorf("pipeline has validation errors: %s", g.Validation.Errors[0].Message)
	}

	// GH #6: a string-form input ref "<own-schema>.<sibling-table>" parses into
	// external_inputs with no graph edge. Rewrite those into real edges before
	// the topo sort so the consumer is ordered after its sibling producer and
	// resolves the table as an intra-pipeline read.
	reclassifyIntraPipelineEdges(&g, resolvePipelineSchema(abs, filepath.Base(abs)))

	order, err := topoSort(&g)
	if err != nil {
		return nil, err
	}
	if err := s.validateKinesisNodes(&g); err != nil {
		return nil, err
	}
	if err := s.validatePositionAliases(&g); err != nil {
		return nil, err
	}

	// Per-pipeline run lock (ADR-024, GH #48). Acquired before any of the
	// expensive setup below so a second dispatcher — another process, the
	// CLI racing the UI, a second laptop on a shared warehouse — is
	// rejected with the holder's identity instead of corrupting the
	// single-driver Delta log. The run id is generated here (rather than
	// just before the channel) because it identifies the lock holder.
	pipelineName := filepath.Base(abs)
	workspaceRoot := filepath.Dir(abs)
	runID := newRunID()
	hostname, _ := os.Hostname()
	lockStart := time.Now()
	locker, err := runlock.New(workspace.LocalWarehouseDir(workspaceRoot), pipelineName)
	if err != nil {
		return nil, fmt.Errorf("run lock: %w", err)
	}
	lease, err := locker.Acquire(context.Background(), runlock.Holder{
		RunID:   runID,
		Compute: "local",
		Host:    hostname,
		PID:     os.Getpid(),
	})
	if err != nil {
		var held *runlock.HeldError
		if errors.As(err, &held) {
			// Keep the sentinel (the HTTP layer maps errors.Is(…,
			// ErrRunInFlight) to 409) and carry the holder detail.
			return nil, fmt.Errorf("%w: %s", ErrRunInFlight, held.Error())
		}
		return nil, fmt.Errorf("acquire run lock: %w", err)
	}
	clock.phases.Lock = msSince(lockStart)
	// Renew every 30s so the 120s TTL survives long runs; a setup failure
	// below must release so the next dispatch isn't locked out for a TTL.
	lease.StartHeartbeat()
	failPrep := func(err error) (*runPrep, error) {
		if rerr := lease.Release(context.Background()); rerr != nil {
			fmt.Fprintf(os.Stderr, "[clavesa] release run lock after failed prepare: %v\n", rerr)
		}
		return nil, err
	}

	// Shared local Derby metastore (the local analog of cloud's shared
	// Glue Data Catalog). Bring up (or reuse) the per-workspace Derby
	// Network Server once per run, then thread the network + addr onto
	// every per-node container below so they connect to it over JDBC
	// instead of each opening the embedded single-writer DB. Concurrency
	// between the run's containers and the UI's warm query worker /
	// notebooks is now INTENDED — the shared metastore is what lets them
	// coexist, so we no longer evict the warm worker for memory headroom
	// the way the embedded-Derby-lock era required (slice 5 covers any
	// follow-on heap tuning). EnsureMetastore is idempotent and fast, so
	// one ensure per run is enough; the per-node builders just reuse the
	// stashed (network, addr). Best-effort: the injected ensurer logs and
	// returns both empty on failure so the containers fall back to
	// embedded Derby (the no-op default in unit tests returns empty too).
	metastoreStart := time.Now()
	metastoreNetwork, metastoreAddr := s.metastoreEnsure(context.Background(), s.workspace, s.workspaceName())
	clock.phases.Metastore = msSince(metastoreStart)

	workdir, err := os.MkdirTemp("", "clavesa-run-")
	if err != nil {
		return failPrep(fmt.Errorf("create workdir: %w", err))
	}

	// Resolve the workspace-scoped runner image name and the ADR-016
	// (catalog, schema) pair for this pipeline run. Catalog comes from
	// the workspace manifest (empty for legacy / pre-ADR workspaces);
	// schema is read from the pipeline's variables.tf default with
	// terraform.tfvars override applied. Both flow into the runner via
	// CLAVESA_CATALOG / CLAVESA_SCHEMA env vars and end up
	// encoded as the Glue DB name `_glue_db()` writes to — keeps local
	// runs writing to the same backend names as their cloud twin.
	image := workspace.LocalRunnerImageTag(workspaceRoot)
	catalog := ""
	systemCatalog := ""
	if m, _ := workspace.Load(workspaceRoot); m != nil {
		// Auto-refresh the workspace runner image if a CLI upgrade
		// shipped new runner code — bypasses the silent-stale-image
		// trap users would otherwise hit after `brew upgrade`.
		imageStart := time.Now()
		ensured, err := workspace.EnsureLocalRunnerImage(workspaceRoot)
		clock.phases.Image = msSince(imageStart)
		if err != nil {
			return failPrep(fmt.Errorf("ensure runner image: %w", err))
		}
		image = ensured
		catalog = m.CatalogIdentifier()
		systemCatalog = m.SystemCatalogIdentifier()
	}
	schema := resolvePipelineSchema(abs, pipelineName)

	// Run-level progress marker (`_progress/<run>/_run.json`) lives under the
	// workspace local warehouse — the same tree the runner writes the per-node
	// `<node>.json` markers into. Write the RUNNING marker now so the dashboard
	// renders an in-flight column the instant StartRun returns, before the
	// bundle container has produced any per-node marker.
	store := observability.NewFileProgressStore(workspace.LocalWarehouseDir(workspaceRoot))
	outcome := newRunOutcome(runID, pipelineName, trigger)
	writeRunMarker(context.Background(), store, outcome)

	return &runPrep{
		abs: abs, graph: g, order: order, workdir: workdir,
		image: image, catalog: catalog, systemCatalog: systemCatalog,
		schema: schema, runID: runID, store: store, outcome: outcome,
		metastoreNetwork: metastoreNetwork, metastoreAddr: metastoreAddr,
		lease: lease, clock: clock,
	}, nil
}

// executeRun walks the prepared DAG, invoking the runner per transform.
// Shared by RunPipeline (synchronous) and StartRun (background goroutine).
func (s *Service) executeRun(ctx context.Context, prep *runPrep) (*RunResult, error) {
	g := prep.graph
	abs := prep.abs
	workdir := prep.workdir
	image := prep.image
	catalog := prep.catalog
	schema := prep.schema
	runID := prep.runID
	store := prep.store
	outcome := prep.outcome

	// Belt-and-suspenders: every reachable exit from executeRun runs the
	// `done:` block (outcome.finish + the `_run.json` write + recordLocalRun),
	// but a panic inside the bundle walker or any other unexpected early
	// return would skip it — leaving the run's `_run.json` frozen at RUNNING
	// and no terminal row in the `runs` Delta table. The dashboard then paints
	// a phantom Running row with `—` duration. The defer closes that gap by
	// force-finishing the outcome and writing the terminal marker + row on
	// panic. outcome.finish is idempotent on endedMs (the explicit `done:`
	// call still wins when it ran first).
	var terminalFired bool
	defer func() {
		if r := recover(); r != nil {
			if !terminalFired {
				outcome.finish(fmt.Errorf("pipeline runner panicked: %v", r))
				writeRunMarker(ctx, store, outcome)
				prep.releaseTerminal()
				s.recordRun(ctx, image, abs, outcome, nil, s.metastoreEnsure)
			}
			panic(r) // re-raise so the caller / Go runtime sees it
		}
		if !terminalFired {
			// Reached only when an unexpected return path bypasses
			// `done:`. Synthesise a SUCCEEDED terminal row to match
			// the cloud runs_writer Lambda's shape (ADR-014 parity);
			// outcome.Status stays "RUNNING" until finish() is called.
			outcome.finish(nil)
			writeRunMarker(ctx, store, outcome)
			prep.releaseTerminal()
			s.recordRun(ctx, image, abs, outcome, nil, s.metastoreEnsure)
		}
	}()

	result := &RunResult{Workdir: workdir, RunID: runID}
	outputPath := map[string]string{}   // nodeID -> path containing this node's output data
	outputFormat := map[string]string{} // nodeID -> format for downstream readers ("parquet" for transforms; source-declared otherwise)
	skippedThisRun := map[string]bool{} // nodeID -> true when the node skipped this run (cascade-skip source of truth)
	// Cascade-skipped nodes bypass the runner entirely, so they leave no
	// node_runs row behind. Collect them here in topological order so
	// recordLocalRun can backfill one row per node in its single end-of-run
	// runner invocation (UI Runs grid would otherwise show "missing").
	var cascadeSkipped []string
	nodeByID := map[string]*graph.Node{}
	for i := range g.Nodes {
		nodeByID[g.Nodes[i].ID] = &g.Nodes[i]
	}
	// Reverse adjacency for cascade-skip: parents[nodeID] = upstream node IDs
	// (only intra-pipeline edges; `sources.<name>` references are workspace-
	// level registry entries and don't appear in g.Edges).
	parents := map[string][]string{}
	for _, e := range g.Edges {
		parents[e.ToNode] = append(parents[e.ToNode], e.FromNode)
	}

	finalErr := error(nil)

	// Phase A bundle execution (v2.2.0): all transforms run in one
	// container so the JVM cold-start is paid once per `pipeline run`,
	// not once per transform. Sources and destinations stay inline
	// (sources resolve to local paths with no container; destinations
	// are no-ops in v1). The bundle path:
	//   1. First pass: resolve sources (cheap), pre-compute every
	//      transform's outputPath/format from autoDeltaTableID, collect
	//      the per-transform bundle configs.
	//   2. Issue one `docker run` with the pipeline event.
	//   3. The runner writes the per-node `_progress/<run>/<node>.json`
	//      markers itself for live UI state (ADR-024); runPipelineBundle
	//      reads only the final aggregate response for the per-node statuses.
	//   4. Destinations afterward (always leaves in v1).
	var bundle []bundleTransformConfig
	transformResults := map[string]NodeRunStatus{}

	prep.clock.inputsStart = time.Now()
	// First pass — sources, pre-compute transform tableIDs/outputs so
	// downstream buildInputs sees every upstream-transform's tableID
	// before the bundle runs.
	for _, nodeID := range prep.order {
		node := nodeByID[nodeID]
		if node == nil {
			continue
		}
		switch node.Type {
		case "source":
			path, perr := localSourcePath(node)
			if perr != nil {
				status := NodeRunStatus{NodeID: nodeID, Type: node.Type, Status: "failed", Note: perr.Error()}
				outcome.markFailed(nodeID, "source_error", perr.Error())
				result.Nodes = append(result.Nodes, status)
				finalErr = fmt.Errorf("source %s: %w", nodeID, perr)
				goto done
			}
			outputPath[nodeID] = path
			outputFormat[nodeID] = sourceFormat(node)
			result.Nodes = append(result.Nodes, NodeRunStatus{NodeID: nodeID, Type: node.Type, Status: "ok", Output: path})

		case "transform":
			outputPath[nodeID] = autoDeltaTableID(catalog, schema, nodeID)
			outputFormat[nodeID] = "iceberg"
		}
	}

	// Second pass — assemble transform bundle entries. Each one knows
	// its inputs (resolved against the now-fully-populated outputPath),
	// its outputs HCL, and its parent list (for the cascade-skip rule
	// pipeline_handler enforces internally).
	for _, nodeID := range prep.order {
		node := nodeByID[nodeID]
		// A Databricks bundle task (ADR-031): the runner reads the task
		// from bundle-job.json; its code writes its own tables.
		if node != nil && node.Type == "task" {
			if !nodeEnabled(*node) {
				continue
			}
			var taskParents []string
			for _, p := range parents[nodeID] {
				if up := nodeByID[p]; up != nil && up.Type == "task" && !nodeEnabled(*up) {
					continue
				}
				taskParents = append(taskParents, p)
			}
			bundle = append(bundle, bundleTransformConfig{
				NodeID:       nodeID,
				Node:         node,
				Inputs:       map[string]any{},
				Outputs:      map[string]any{},
				LogicPath:    bundleJobPath(prep.abs),
				Language:     "task",
				Parents:      taskParents,
				BundleParams: prep.bundleParams,
			})
			continue
		}
		if node == nil || node.Type != "transform" {
			continue
		}
		// Disabled node: skip execution but keep its output-path registration
		// (first pass) so downstream consumers resolve to its existing table.
		// Mirrors the orchestration emitter's nodeEnabled filter (ADR-014).
		if !nodeEnabled(*node) {
			continue
		}
		tableID := outputPath[nodeID]
		inputs, ierr := s.buildInputs(ctx, &g, nodeID, outputPath, outputFormat, catalog)
		if ierr != nil {
			status := NodeRunStatus{NodeID: nodeID, Type: node.Type, Status: "failed", Note: ierr.Error()}
			outcome.markFailed(nodeID, "input_error", ierr.Error())
			result.Nodes = append(result.Nodes, status)
			finalErr = fmt.Errorf("transform %s inputs: %w", nodeID, ierr)
			goto done
		}
		language, _ := node.Config["language"].(string)
		if language == "" {
			language = "sql"
		}
		logic, lerr := readNodeLogic(node, language, abs)
		if lerr != nil {
			status := NodeRunStatus{NodeID: nodeID, Type: node.Type, Status: "failed", Note: lerr.Error()}
			outcome.markFailed(nodeID, "logic_error", lerr.Error())
			result.Nodes = append(result.Nodes, status)
			finalErr = fmt.Errorf("transform %s logic: %w", nodeID, lerr)
			goto done
		}
		logicPath := filepath.Join(workdir, nodeID, "logic.txt")
		if err := os.MkdirAll(filepath.Dir(logicPath), 0o755); err != nil {
			finalErr = err
			goto done
		}
		if err := os.WriteFile(logicPath, []byte(logic), 0o644); err != nil {
			finalErr = err
			goto done
		}
		// Exclude disabled upstreams from the cascade-skip parent list — a
		// disabled node never runs, so it's never in pipeline_handler's
		// skipped_set, and leaving it in would block legitimate cascade-skip
		// (mirror of the orchestration emitter's Parents filter).
		var enabledParents []string
		for _, p := range parents[nodeID] {
			if up := nodeByID[p]; up != nil && up.Type == "transform" && !nodeEnabled(*up) {
				continue
			}
			enabledParents = append(enabledParents, p)
		}
		bundle = append(bundle, bundleTransformConfig{
			NodeID:    nodeID,
			Node:      node,
			Inputs:    inputs,
			Outputs:   buildLocalOutputs(node, tableID),
			LogicPath: logicPath,
			Language:  language,
			Parents:   enabledParents,
			TableID:   tableID,
		})
	}

	// Run the whole pipeline in one container. Per-transform channel
	// events stream out of pipeline_handler via stdout JSON lines; the
	// scanner inside runPipelineBundle dispatches them to the channel
	// in real time. Returns the per-transform terminal statuses for
	// the destination-pass loop below.
	prep.clock.markInputsDone()
	if len(bundle) > 0 {
		br, berr := s.runBundle(ctx, prep, bundle)
		var bundleStatuses []NodeRunStatus
		if br != nil {
			bundleStatuses = br.Statuses
			prep.clock.absorbBundle(br)
		}
		// Even on bundle error, walk whatever per-node results we got
		// before the failure so result.Nodes carries the partial picture
		// (the UI uses this for the per-node breakdown).
		for _, bs := range bundleStatuses {
			transformResults[bs.NodeID] = bs
			if bs.Status == "skipped" && bs.Note == "all upstreams skipped" {
				cascadeSkipped = append(cascadeSkipped, bs.NodeID)
			}
			if bs.Status == "skipped" {
				skippedThisRun[bs.NodeID] = true
			}
		}
		// Append in topo order so result.Nodes matches today's ordering
		// guarantee.
		for _, bt := range bundle {
			if bs, ok := transformResults[bt.NodeID]; ok {
				result.Nodes = append(result.Nodes, bs)
			}
		}
		if berr != nil {
			// The bundle error names the failed node only inside its text.
			// Record it structurally (first failed transform in topo order)
			// so the `_run.json` marker carries failed_step and the runner's
			// concise error instead of the stderr tail — the marker feeds
			// `pipeline runs` and the dashboard's Runs grid.
			for _, bt := range bundle {
				if bs, ok := transformResults[bt.NodeID]; ok && bs.Status == "failed" {
					outcome.markFailed(bs.NodeID, "transform_error", bs.Note)
					break
				}
			}
			finalErr = berr
			goto done
		}
	}

	// Destinations (always leaves in v1): report what would be written.
	for _, nodeID := range prep.order {
		node := nodeByID[nodeID]
		if node == nil || node.Type != "destination" {
			continue
		}
		upstream := upstreamOutput(&g, nodeID, outputPath)
		status := NodeRunStatus{NodeID: nodeID, Type: node.Type, Status: "skipped", Output: upstream, Note: "destinations not executed in v1; data left at upstream output path"}
		result.Nodes = append(result.Nodes, status)
	}

done:
	outcome.finish(finalErr)
	// Run-level terminal marker (`_progress/<run>/_run.json`). The runner has
	// already written the per-node `<node>.json` markers into the same tree;
	// this is the overall RUNNING→SUCCEEDED/FAILED arc the dashboard's Runs
	// grid + RunDetail read.
	writeRunMarker(ctx, store, outcome)
	// The run is observably terminal now (the `_run.json` marker carries the
	// terminal status) — release the run lock and the in-flight flag BEFORE
	// the rollup container below, so a Run dispatched the moment the dashboard
	// shows completion isn't 409-rejected for the rollup's ~20s (GH #48).
	// The next run's containers racing the rollup's Delta append is safe on
	// the local warehouse: the FS log store serializes commits on the
	// node_runs/runs tables via atomic rename, and the rollup never touches
	// the transform output tables the next run writes.
	prep.releaseTerminal()
	// Append the run-level rollup row to <pipeline>.runs so the dashboard's
	// "Run history" panel works for local pipelines (cloud uses an EventBridge
	// → runs-writer Lambda that does the same write through Athena). Best-effort:
	// a failure here logs to stderr but doesn't change the run's outcome — the
	// data the user cares about already landed via runTransform.
	prep.clock.markInputsDone() // no-op unless an input/source error jumped here
	recordStart := time.Now()
	s.recordRun(ctx, image, abs, outcome, cascadeSkipped, s.metastoreEnsure)
	prep.clock.phases.Record = msSince(recordStart)
	terminalFired = true
	// Timing record: `_progress/<run>/_timing.json` + the history mirror.
	// Best effort; a write failure logs and never changes the run outcome.
	result.Timing = s.writeRunTiming(ctx, prep, result)
	if finalErr != nil {
		return result, finalErr
	}
	return result, nil
}

// topoSort returns node IDs in dependency order (sources first, destinations last).
// Errors on a cycle.
func topoSort(g *graph.PipelineGraph) ([]string, error) {
	indegree := map[string]int{}
	children := map[string][]string{}
	for _, n := range g.Nodes {
		indegree[n.ID] = 0
	}
	for _, e := range g.Edges {
		indegree[e.ToNode]++
		children[e.FromNode] = append(children[e.FromNode], e.ToNode)
	}

	var queue []string
	for id, d := range indegree {
		if d == 0 {
			queue = append(queue, id)
		}
	}

	order := make([]string, 0, len(g.Nodes))
	for len(queue) > 0 {
		// Stable order: pop smallest ID for determinism across runs.
		// Tiny graphs — bubble down isn't a problem.
		minIdx := 0
		for i, id := range queue {
			if id < queue[minIdx] {
				minIdx = i
			}
		}
		curr := queue[minIdx]
		queue = append(queue[:minIdx], queue[minIdx+1:]...)
		order = append(order, curr)

		for _, child := range children[curr] {
			indegree[child]--
			if indegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if len(order) != len(g.Nodes) {
		return nil, fmt.Errorf("pipeline has a cycle (visited %d/%d nodes)", len(order), len(g.Nodes))
	}
	return order, nil
}

// localSourcePath returns the local filesystem path for a source node, or an
// error if the configured `bucket` isn't a local path.
func localSourcePath(node *graph.Node) (string, error) {
	bucket, _ := node.Config["bucket"].(string)
	prefix, _ := node.Config["prefix"].(string)
	if bucket == "" {
		return "", fmt.Errorf("source has no `bucket` config")
	}
	// Mirror the rule used in service/preview: anything not starting with
	// /, ./, or ../ is treated as an S3 bucket name.
	if !strings.HasPrefix(bucket, "/") && !strings.HasPrefix(bucket, "./") && !strings.HasPrefix(bucket, "../") {
		return "", fmt.Errorf("source bucket %q looks like S3; v1 of `pipeline run` is local-only", bucket)
	}
	return filepath.Join(bucket, prefix), nil
}

// buildInputs resolves each parent edge to a descriptor the runner can read.
//
// String form (back-compat) is emitted whenever the upstream output is plain
// Parquet — covers every transform→transform edge plus source→transform edges
// where the source declared `format = "parquet"` (or left it unset). Anything
// else (csv, json, …) emits the `{"kind":"path","path":...,"format":...}` dict
// form so the runner can branch its `spark.read.<fmt>(...)` call accordingly.
// The dict form deliberately does not collide with the existing
// `{"kind":"partitioned_path", ...}` shape used for v0.12.0 incremental S3
// sources — those still go through their own path.
//
// ADR-017 slice 1: also resolves workspace-registry `sources.<name>`
// references on the target transform into kind-discriminated descriptors
// (currently `{"kind":"http","url":...,"format":...}`). Workspace-level
// registry lookup is the reason this is a method on Service.
//
// ADR-016: cross-pipeline `external_inputs` (`<schema>.<table>` references
// authored via `node connect --from-table`) resolve to the bare-string
// catalog identifier `clavesa.<catalog>__<schema>.<table>` — the same
// translation the cloud orchestration emitter applies, shared via
// identutil.EncodeExternalTableRef so the two surfaces can't drift. `catalog`
// is the workspace catalog identifier.
func (s *Service) buildInputs(ctx context.Context, g *graph.PipelineGraph, nodeID string, outputPath, outputFormat map[string]string, catalog string) (map[string]any, error) {
	inputs := map[string]any{}
	// Workspace-source references first.
	for _, n := range g.Nodes {
		if n.ID != nodeID {
			continue
		}
		if srcInputs, ok := n.Config["source_inputs"].(map[string]interface{}); ok {
			store := sources.New(s.workspace)
			credStore := credentials.New(s.workspace)
			for alias, raw := range srcInputs {
				name := ""
				switch v := raw.(type) {
				case string:
					name = strings.TrimPrefix(v, "sources.")
				case map[string]interface{}:
					if sn, ok := v["spec_name"].(string); ok {
						name = sn
					}
				}
				if name == "" {
					return nil, fmt.Errorf("input %q: malformed source_inputs entry %v", alias, raw)
				}
				spec, err := store.Get(name)
				if err != nil {
					return nil, fmt.Errorf("input %q references source %q which is not registered: %w", alias, name, err)
				}
				var credDescriptor map[string]any
				if spec.Credentials != "" {
					cred, err := credStore.Get(spec.Credentials)
					if err != nil {
						return nil, fmt.Errorf("source %q references credential %q which is not registered", name, spec.Credentials)
					}
					credDescriptor = credentials.LocalRunnerDescriptor(s.workspace, cred)
				}
				switch spec.Kind {
				case sources.KindSearchConsole:
					inputs[alias] = sources.SearchConsoleDescriptor(spec, credDescriptor)
				case "http":
					descriptor := map[string]any{
						"kind":   "http",
						"url":    spec.URL,
						"format": spec.Format,
					}
					if credDescriptor != nil {
						descriptor["credentials"] = credDescriptor
					}
					inputs[alias] = descriptor
				case sources.KindUnityCatalog:
					inputs[alias] = map[string]any{
						"kind":  "uc_table",
						"table": spec.Table,
					}
				case sources.KindWorkspace:
					// Another workspace's output table, read in place
					// (ADR-046 point 7). A path input, so the runner
					// mounts the producer's table folder read-only.
					prod, err := workspace.FindProducer(s.workspace, spec.Workspace)
					if err != nil {
						return nil, fmt.Errorf("source %q: %w", name, err)
					}
					if workspace.LoadWarehouse(prod.Path) != workspace.WarehouseLocal {
						return nil, fmt.Errorf("source %q: workspace %q has a cloud warehouse; a local run reads only a local-warehouse workspace's tables", name, spec.Workspace)
					}
					dir := prod.LocalTableDir(spec.Table)
					if _, err := os.Stat(filepath.Join(dir, "_delta_log")); err != nil {
						return nil, fmt.Errorf("source %q: workspace %q has no table %s yet (no %s): run its pipeline first", name, spec.Workspace, spec.Table, dir)
					}
					inputs[alias] = map[string]any{
						"kind":   "path",
						"path":   dir,
						"format": "delta",
					}
				case sources.KindKinesis:
					stream, region, pos, endpoint := kinesisDescriptorFields(spec)
					inputs[alias] = map[string]any{
						"kind":              "kinesis",
						"spec_name":         spec.Name,
						"stream_name":       stream,
						"region":            region,
						"starting_position": pos,
						"endpoint_url":      endpoint,
					}
				case "s3":
					if len(spec.Partitions) > 0 {
						// Incremental read — runner walks the partition
						// tree under the prefix, advances a watermark on
						// each run. partitioned_path expects an s3://
						// path; bucket+prefix → "s3://<bucket>/<prefix>".
						parts := make([]any, len(spec.Partitions))
						for i, p := range spec.Partitions {
							parts[i] = p
						}
						startFrom := spec.StartFrom
						if startFrom == "" {
							startFrom = "all"
						}
						inputs[alias] = map[string]any{
							"kind":       "partitioned_path",
							"path":       "s3://" + spec.Bucket + "/" + spec.Prefix,
							"partitions": parts,
							"start_from": startFrom,
							"format":     spec.Format,
						}
						break
					}
					// Listing read. ADR-026 (GH #91): buildInputs only feeds
					// the local-warehouse run paths (the bundle walk in
					// executeRun and the local backfill's runTransform —
					// cloud dispatch and cloud-warehouse `--compute local`
					// read their post-apply descriptors from the deployed
					// SFN definition), so mirror the source into the
					// workspace cache and hand the runner a kind=path
					// descriptor instead of a full bucket/prefix scan over
					// the network per Spark action. Credentialed sources
					// stay direct-S3 (cross-account mirror creds are out of
					// scope), as does CLAVESA_SOURCE_MIRROR=off. A sync
					// failure fails the run, loudly — no stale-mirror
					// fallback.
					if credDescriptor == nil && sourceMirrorEnabled() {
						descriptor, merr := s.mirrorSourceDescriptor(ctx, spec)
						if merr != nil {
							return nil, fmt.Errorf("source %q: %w", name, merr)
						}
						inputs[alias] = descriptor
						break
					}
					// Direct-S3 descriptor (mirror opt-out / credentialed
					// source). Deliberately no `queue_url`: SQS
					// notification-drain is a cloud-only cost optimization
					// the orchestration emitter stamps onto the cloud
					// descriptor. Local has no SQS, so the runner falls
					// back to the listing/partition-walk read here. Row
					// shape is identical to the cloud descriptor minus that
					// one optional field (ADR-014 parity holds).
					descriptor := map[string]any{
						"kind":   "s3",
						"bucket": spec.Bucket,
						"prefix": spec.Prefix,
						"format": spec.Format,
					}
					if credDescriptor != nil {
						descriptor["credentials"] = credDescriptor
					}
					if len(spec.ReadOptions) > 0 {
						descriptor["read_options"] = spec.ReadOptions
					}
					inputs[alias] = descriptor
				default:
					return nil, fmt.Errorf("source %q kind %q not supported", name, spec.Kind)
				}
			}
		}
		// Cross-pipeline reads (ADR-016). `external_inputs` holds
		// `alias -> "<schema>.<table>"`; resolve each to the runner Delta
		// table identifier `<catalog>__<schema>.<table>`. The runner reads a
		// slashless bare string via `spark.table()`, and the workspace-shared
		// local warehouse means the producing pipeline's table is in the
		// same Hadoop catalog the consumer's Spark sees.
		if extInputs, ok := n.Config["external_inputs"].(map[string]interface{}); ok {
			for alias, raw := range extInputs {
				ref, _ := raw.(string)
				id, err := identutil.EncodeExternalTableRef(catalog, ref)
				if err != nil {
					return nil, fmt.Errorf("input %q: %w", alias, err)
				}
				inputs[alias] = id
			}
		}
		break
	}
	var consumer *graph.Node
	for i := range g.Nodes {
		if g.Nodes[i].ID == nodeID {
			consumer = &g.Nodes[i]
			break
		}
	}
	incremental := map[string]bool{}
	if consumer != nil {
		incremental = incrementalInputAliases(*consumer)
	}
	for _, e := range g.Edges {
		if e.ToNode != nodeID {
			continue
		}
		alias := e.ToInput
		if alias == "" || alias == "default" {
			alias = e.FromNode
		}
		path, ok := outputPath[e.FromNode]
		if !ok {
			return nil, fmt.Errorf("upstream node %s has not produced output yet", e.FromNode)
		}
		format := outputFormat[e.FromNode]
		if format == "iceberg" && incremental[alias] {
			// v2.0.0 (ADR-018): CDF-bounded read on a Delta upstream.
			// Runner discovers the current Delta version via
			// `DESCRIBE HISTORY`, compares against the stored watermark,
			// and reads the (last, current] range through readChangeFeed.
			// Local watermarks live under the pipeline's
			// `.clavesa/watermarks/` (mounted into the container by
			// runTransform); cloud uses the pipeline's S3 bucket.
			//
			// When the upstream producer declares merge_keys (mode=merge),
			// stamp them onto the descriptor so the runner dedupes the CDF
			// range to the latest row per key by `_commit_version DESC`
			// (mirror of the cloud-side wiring in orchestration.go's
			// buildNodeInputsExpr).
			desc := map[string]any{
				"kind":  "delta_table_cdf",
				"table": path,
				"alias": nodeID + "__" + alias,
			}
			var fromNode *graph.Node
			for i := range g.Nodes {
				if g.Nodes[i].ID == e.FromNode {
					fromNode = &g.Nodes[i]
					break
				}
			}
			if fromNode != nil {
				fromOutput := "default"
				if mk := outputMergeKeys(*fromNode, fromOutput); len(mk) > 0 {
					desc["merge_keys"] = mk
				}
			}
			inputs[alias] = desc
			continue
		}
		// Bare-string descriptor handles two cases the runner already
		// dispatches correctly: Delta table ids (no slash → spark.table)
		// and parquet paths (slash → spark.read.parquet). The dict-form
		// descriptor is reserved for non-Parquet path-form sources.
		if format == "" || format == "parquet" || format == "iceberg" {
			inputs[alias] = path
			continue
		}
		inputs[alias] = map[string]any{
			"kind":   "path",
			"path":   path,
			"format": format,
		}
	}
	return inputs, nil
}

// resolvePipelineSchema returns the effective ADR-016 schema identifier
// for a pipeline, with the same precedence Terraform applies at apply
// time: terraform.tfvars / *.auto.tfvars overrides take priority over
// the variable's default in variables.tf. Falls back to the sanitized
// pipeline name when neither exists — matches the legacy
// `clavesa_<pipeline>` Glue DB naming used before ADR-016.
//
// Returning the same value Terraform would resolve at apply time keeps
// local runs writing to the same Glue DB as their cloud twin
// (ADR-014 parity).
func resolvePipelineSchema(pipelineDir, pipelineName string) string {
	if v, ok := readSchemaFromTFVars(pipelineDir); ok && v != "" {
		return v
	}
	if v := readSchemaDefault(pipelineDir); v != "" {
		return v
	}
	return identutil.Sanitize(pipelineName)
}

// readSchemaFromTFVars looks for a `schema = "..."` assignment in any
// tfvars file (terraform.tfvars or *.auto.tfvars) and returns it.
// Conservative implementation: line-prefix match, no full HCL parse —
// matches the readVariableDecls pattern used elsewhere.
func readSchemaFromTFVars(dir string) (string, bool) {
	for _, name := range tfvarsCandidates(dir) {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			t := strings.TrimSpace(line)
			if !strings.HasPrefix(t, "schema") {
				continue
			}
			_, val, ok := strings.Cut(t, "=")
			if !ok {
				continue
			}
			v := strings.TrimSpace(val)
			if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
				return v[1 : len(v)-1], true
			}
		}
	}
	return "", false
}

// readSchemaDefault returns the default value of `variable "schema"`
// in variables.tf, or "" if the variable isn't declared / has no
// default. Pipelines created post-ADR-016 always declare it; legacy
// pipelines don't and fall through to the sanitize(pipeline_name)
// fallback in resolvePipelineSchema.
func readSchemaDefault(dir string) string {
	data, err := os.ReadFile(filepath.Join(dir, "variables.tf"))
	if err != nil {
		return ""
	}
	inSchemaBlock := false
	for _, line := range strings.Split(string(data), "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, `variable "schema"`) {
			inSchemaBlock = true
			continue
		}
		if inSchemaBlock {
			if strings.HasPrefix(t, "}") {
				inSchemaBlock = false
				continue
			}
			if strings.HasPrefix(t, "default") {
				_, val, ok := strings.Cut(t, "=")
				if !ok {
					continue
				}
				v := strings.TrimSpace(val)
				if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
					return v[1 : len(v)-1]
				}
			}
		}
	}
	return ""
}

// tfvarsCandidates returns the tfvars filenames Terraform consumes,
// in precedence order (terraform.tfvars, then *.auto.tfvars sorted).
func tfvarsCandidates(dir string) []string {
	out := []string{"terraform.tfvars"}
	matches, _ := filepath.Glob(filepath.Join(dir, "*.auto.tfvars"))
	sort.Strings(matches)
	for _, m := range matches {
		out = append(out, filepath.Base(m))
	}
	return out
}

// autoDeltaTableID mirrors runner.py::_table_id_for so Go can pass an
// explicit Delta table id into the runner's “outputs.default“ field
// (instead of letting the runner auto-generate, which Go can't observe
// for downstream-input wiring). Same ADR-016 encoding as the runner's
// “_glue_db()“ and “internal/identutil.EncodeGlueDatabase“. Delta
// tables live under Spark's default “spark_catalog“, so the identifier
// is the bare “<db>.<table>“ two-segment form.
//
// ADR-019 Slice 3 drops the “__default“ suffix from single-output
// transforms. The Go-side service only ever feeds the runner the
// “outputs.default“ slot from this pipeline-run path, so the
// bare-node-name table segment is always correct here.
//
// Slice 4 leaves this shape unchanged. The architectural goal of native
// three-level “<catalog>.<schema>.<table>“ addressing is blocked on
// Delta 4.0's session-only DeltaCatalog implementation (see
// runner/spark_conf.py); the on-disk warehouse layout moves to the V2
// tree via “_ensure_database“'s LOCATION clause regardless.
func autoDeltaTableID(catalog, schema, nodeID string) string {
	nodeSafe := identutil.Sanitize(nodeID)
	return fmt.Sprintf("%s.%s",
		identutil.EncodeGlueDatabase(catalog, schema), nodeSafe)
}

// sourceFormat returns the source node's declared `format` attribute,
// defaulting to "parquet" when unset (matches the runner's historical
// assumption — and what most produced-by-an-upstream-transform sources are).
func sourceFormat(node *graph.Node) string {
	if v, ok := node.Config["format"].(string); ok && v != "" {
		return v
	}
	return "parquet"
}

// upstreamOutput finds the first connected upstream node's output, used by
// destination reporting.
func upstreamOutput(g *graph.PipelineGraph, nodeID string, outputPath map[string]string) string {
	for _, e := range g.Edges {
		if e.ToNode == nodeID {
			if p, ok := outputPath[e.FromNode]; ok {
				return p
			}
		}
	}
	return ""
}

// runTransform writes the node's logic to disk, builds the docker-run argv,
// pipes the event JSON via stdin, and waits for completion. On failure the
// returned error's last line names the durable full log — the buffered
// stdout+stderr written to the run-log dir at failure time (GH #82, see
// transformFailureLogRef). Pipeline runs go through runPipelineBundle (which
// tees the whole run to `_bundle.log`); this single-node path serves
// backfill replays.
//
// outputTarget is passed straight through to the runner as `outputs.default`.
// An empty string triggers auto-Iceberg-table mode (the runner generates
// `clavesa.clavesa_<pipeline>.<node>__default`); a path-form string
// would route plain-Parquet output (reserved for destination overrides; not
// emitted by the local pipeline-run flow today).
// runTransform runs one node through the runner container and reports the
// outcome with three states:
//   - (skipReason="", err=nil)    → ran successfully, downstream may proceed
//   - (skipReason!="", err=nil)   → runner reported {"status":"skipped",...}
//     (e.g. no new partitions / no new snapshots) — not a failure, caller
//     should mark the node skipped and continue the DAG.
//   - (skipReason="", err!=nil)   → real failure (container error, malformed
//     output, runner error message, unexpected status value).
//
// outputRows is non-nil when the runner wrote at least one Iceberg-mode
// output and reported the added-records sum across them; the caller surfaces
// it (the runner also stamps it onto the per-node progress marker so the
// dashboard's node-detail drawer reads it without a Spark roundtrip).
//
// extraEvent, when non-nil, gets shallow-merged into the runner event after
// the standard inputs/outputs/_sf_execution_arn/_trigger keys are set. This
// is the seam BackfillStage uses to thread its `_backfill` block (and to
// override `_trigger` from "manual" to "backfill"/"backfill-direct") without
// `pipeline run --env local` having to know anything about backfill.
func (s *Service) runTransform(ctx context.Context, image, pipelineDir, workdir string, node *graph.Node, inputs map[string]any, outputTarget, pipelineRunID, catalog, schema, systemCatalog string, extraEvent map[string]any) (string, *int64, error) {
	language, _ := node.Config["language"].(string)
	if language == "" {
		language = "sql"
	}

	logic, lerr := readNodeLogic(node, language, pipelineDir)
	if lerr != nil {
		return "", nil, lerr
	}

	logicPath := filepath.Join(workdir, node.ID, "logic.txt")
	if err := os.MkdirAll(filepath.Dir(logicPath), 0o755); err != nil {
		return "", nil, err
	}
	if err := os.WriteFile(logicPath, []byte(logic), 0o644); err != nil {
		return "", nil, err
	}

	// Pass the explicit table_id through. The runner's _resolve_output sees
	// a non-path-form string and treats it as an Iceberg table id (the same
	// string the runner would have auto-generated from CLAVESA_PIPELINE +
	// CLAVESA_NODE). Single source of truth lives Go-side now so
	// downstream transforms in this run see the exact same table id when
	// they spark.table() against it.
	//
	// `_sf_execution_arn` carries the pipeline-run id into the runner so
	// every node_runs row stamps the same value the runs writer puts on
	// `runs.sf_execution_arn`. Without this, node_runs.run_id (per-runner-
	// invocation uuid) and runs.run_id (per-pipeline-execution uuid) drift
	// apart and the join breaks. Cloud uses the literal SFN ARN; local
	// uses the pipeline-run uuid — semantically identical for the join.
	//
	// `_trigger` mirrors the value the cloud start paths stamp into the SFN
	// execution input. A local `pipeline run` is always operator-initiated,
	// so it stamps `manual` — the runner copies it into each Iceberg
	// snapshot's summary so the table timeline shows where the rows came from.
	event := map[string]any{
		"inputs":            inputs,
		"outputs":           buildLocalOutputs(node, outputTarget),
		"_sf_execution_arn": pipelineRunID,
		"_trigger":          "manual",
	}
	for k, v := range extraEvent {
		event[k] = v
	}
	eventJSON, _ := json.Marshal(event)

	// Workspace-shared Hadoop-catalog warehouse holds every local pipeline's
	// Iceberg tables under separate `<catalog>__<schema>` namespaces. One
	// warehouse per workspace is what lets a consumer transform read a
	// sibling pipeline's table (cross-pipeline reads on `compute = "local"`);
	// it mirrors the cloud model where one S3 bucket holds every pipeline's
	// tables under DB-per-schema namespaces.
	pipelineName := filepath.Base(pipelineDir)
	warehouse := workspace.LocalWarehouseDir(s.workspace)
	if err := os.MkdirAll(warehouse, 0o755); err != nil {
		return "", nil, fmt.Errorf("create warehouse: %w", err)
	}
	// Local-side watermark directory for v2.0.0's delta_table_cdf kind
	// (and any future watermark-tracking inputs). The runner reads / writes
	// `<watermarks>/<consumer>__<alias>.json`; cloud uses `s3://<bucket>/<pipeline>/_watermarks/`
	// for the same purpose. ADR-014 local-cloud parity.
	watermarks := filepath.Join(pipelineDir, ".clavesa", "watermarks")
	if err := os.MkdirAll(watermarks, 0o755); err != nil {
		return "", nil, fmt.Errorf("create watermarks dir: %w", err)
	}

	env := []string{
		"CLAVESA_LOGIC_S3_PATH=" + logicPath,
		"CLAVESA_LANGUAGE=" + language,
		"CLAVESA_WATERMARKS=" + watermarks,
		"CLAVESA_PIPELINE=" + pipelineName,
		"CLAVESA_NODE=" + node.ID,
		// Three-level namespace (ADR-016). Empty catalog passes through as
		// the legacy signal — the runner's _glue_db() falls back to today's
		// `clavesa_<schema>` literal so pre-ADR pipelines keep finding
		// their data without migration. The system catalog (ADR-016
		// v0.20.0) is where the runner writes node_runs / runs / tables
		// regardless of the pipeline schema.
		"CLAVESA_CATALOG=" + catalog,
		"CLAVESA_SCHEMA=" + schema,
		"CLAVESA_SYSTEM_CATALOG=" + systemCatalog,
	}
	// ADR-017 slice 2: forward env vars referenced by env:-backend
	// credentials so the runner's _resolve_secret can read them. We only
	// forward names referenced by inputs on this transform — no
	// indiscriminate env passthrough. file:-backed credentials need the
	// path mounted (see input mounts below); arn: backends fetch via
	// boto3 and need AWS creds (out-of-scope, the user's docker AWS env
	// covers that if any).
	for _, name := range envVarsForCredentials(inputs) {
		v, present := os.LookupEnv(name)
		if !present {
			return "", nil, fmt.Errorf("credential references env var %q which is not set in the current shell", name)
		}
		env = append(env, name+"="+v)
	}
	env = append(env, searchConsoleEnv(inputs)...)
	// ADR-017 slice 3: forward AWS credentials when any input on this
	// transform is kind=s3. Spark's S3A reads use the
	// DefaultAWSCredentialsProviderChain, which checks env vars first;
	// pass through whatever the host shell has so `compute=local`
	// pipelines work against same-account S3 sources without extra
	// configuration. No-op for transforms with no s3 inputs. An arn:
	// credential needs them too: the runner reads it with boto3.
	var awsArgs []string
	if hasS3Input(inputs) || hasS3Output(buildLocalOutputs(node, outputTarget)) || hasARNCredential(inputs) {
		// Shared passthrough + host-resolved explicit credentials —
		// same args every host-spawned AWS-reaching container gets,
		// see runner.AWSEnvDockerArgs. Also forwarded for S3-writing
		// outputs (e.g. json_object to s3://) whose boto3 put needs creds.
		awsArgs = runner.AWSEnvDockerArgs(ctx, workspace.AWSConfigOptions(ctx, s.workspace)...)
	}

	// Mount the workdir so logic + outputs are accessible, and the
	// per-pipeline watermarks dir for v0.24.0's incremental kinds (runner
	// reads/writes `<watermarks>/<consumer>__<alias>.json` to track the
	// last-seen upstream snapshot id). The warehouse mount comes from the
	// shared builder.
	mounts := []dockerMount{{Host: workdir}, {Host: watermarks}}
	// ADR-017 slice 2: file:-backed credential payloads live in the
	// workspace credentials dir; mount read-only so the runner's
	// _resolve_secret can open them at the host-absolute path the
	// orchestration emitter inlined into the descriptor. No-op cost
	// when no file: backends are used; the dir always exists once
	// `workspace init` has run.
	credsDir := filepath.Join(s.workspace, ".clavesa", "credentials")
	if st, err := os.Stat(credsDir); err == nil && st.IsDir() {
		mounts = append(mounts, dockerMount{Host: credsDir, RO: true})
	}
	// Mount each input path so the runner can read it. Sources may live
	// outside the workdir. Inputs may be string-form (back-compat: parquet) or
	// dict-form (`{"kind":"path","path":...,"format":...}`) once we threaded
	// source format through buildInputs.
	mounted := map[string]bool{workdir: true, warehouse: true}
	for _, v := range inputs {
		p := inputLocalPath(v)
		if p == "" {
			continue
		}
		root := mountRoot(p)
		if !mounted[root] {
			mounts = append(mounts, dockerMount{Host: root, RO: true})
			mounted[root] = true
		}
	}

	// Shared local Derby metastore. runTransform is reached by the
	// single-node backfill path (the bundle path resolves the metastore
	// once in prepareRun and threads it in); resolve it here too so a
	// backfill container connects to the Derby Network Server as a client
	// rather than opening the embedded single-writer DB. EnsureMetastore
	// is idempotent + fast. Best-effort: the injected ensurer returns
	// empty on failure (and in unit tests), so we fall back to embedded
	// Derby (safe, since no server is serving).
	metastoreNetwork, metastoreAddr := s.metastoreEnsure(ctx, s.workspace, s.workspaceName())
	args := dockerRunArgs(dockerRunSpec{
		Image:            image,
		Warehouse:        warehouse,
		MetastoreNetwork: metastoreNetwork,
		MetastoreAddr:    metastoreAddr,
		Env:              env,
		ExtraArgs:        awsArgs,
		Heap:             true,
		Mounts:           mounts,
	})

	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = bytes.NewReader(eventJSON)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	runErr := cmd.Run()
	// On any failure below, point the error at a durable full log: the
	// buffered stdout+stderr written to the run-log location at failure
	// time (GH #82). Inline stderr/stdout stay bounded; the file carries
	// the rest.
	failureLogRef := func() string {
		return transformFailureLogRef(pipelineDir, pipelineRunID, node.ID, s.workspace, stdout.Bytes(), stderr.Bytes())
	}
	if runErr != nil {
		return "", nil, s.withDerbyHint(fmt.Errorf("docker run: %w\nstderr: %s\n%s", runErr, boundedStderrTail(stderr.String()), failureLogRef()), stderr.String())
	}

	// Runner writes a single JSON object to stdout. Parse to surface errors.
	resp := map[string]any{}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		return "", nil, fmt.Errorf("parse runner output: %w\nstdout: %s\nstderr: %s\n%s",
			err, boundedStderrTail(stdout.String()), boundedStderrTail(stderr.String()), failureLogRef())
	}
	if errMsg, _ := resp["error"].(string); errMsg != "" {
		return "", nil, fmt.Errorf("runner error: %s\n%s", errMsg, failureLogRef())
	}
	// output_rows is the added-records sum across this invocation's
	// Iceberg outputs (runner.py builds it). Optional — path-mode-only
	// transforms and skipped runs leave it unset.
	var outputRows *int64
	if v, ok := resp["output_rows"]; ok {
		switch n := v.(type) {
		case float64:
			x := int64(n)
			outputRows = &x
		case json.Number:
			if x, err := n.Int64(); err == nil {
				outputRows = &x
			}
		}
	}
	switch status, _ := resp["status"].(string); status {
	case "ok":
		return "", outputRows, nil
	case "skipped":
		// Runner-emitted skip carries a human-readable reason (see runner.py
		// — "input X has no new partitions", "backfill targets …"). Pass it
		// up so the run record + UI can render it inline.
		reason, _ := resp["reason"].(string)
		if reason == "" {
			reason = "skipped"
		}
		return reason, outputRows, nil
	default:
		return "", nil, fmt.Errorf("runner status: %v\nstdout: %s\n%s", resp["status"], boundedStderrTail(stdout.String()), failureLogRef())
	}
}

// bundleTransformConfig is what runPipelineBundle needs per transform —
// kept as an internal contract between executeRun and the bundle runner.
// Mirrors the per-transform fields of the runner's pipeline_handler event.
type bundleTransformConfig struct {
	NodeID    string
	Node      *graph.Node
	Inputs    map[string]any
	Outputs   map[string]any
	LogicPath string
	Language  string
	Parents   []string
	TableID   string
	// BundleParams carries a bundle pipeline's job parameter values
	// (ADR-031) on its task entries; runPipelineBundle puts them in the
	// event once.
	BundleParams map[string]string
}

// runPipelineBundle invokes the runner image once with CLAVESA_RUN=1 and
// a pipeline-bundle event (presence of `_pipeline_run = true` routes to
// runner.pipeline_handler instead of the per-transform handler). The
// runner shares one Spark session across every transform in the bundle,
// paying the ~3-5s JVM cold-start once instead of once per node.
//
// Progress (ADR-024): pipeline_handler writes the per-node
// `_progress/<run>/<node>.json` markers into the warehouse tree directly —
// the UI/CLI read live state from there, not from a stdout `_event` stream.
// The only JSON the runner emits on stdout is the final aggregate response
// (overall status, failed_node, per-transform statuses); everything else
// (Spark log noise) is teed to the per-bundle log file for debugging.
//
// Returns one NodeRunStatus per transform the runner reported in that
// aggregate response — in topo (bundle) order — plus an error when the
// bundle itself failed (docker exit non-zero, unparseable response,
// transform failure). On a transform failure the runner stops; statuses for
// downstream transforms are absent (they never ran).
func (s *Service) runPipelineBundle(ctx context.Context, image, pipelineDir, workdir string, bundle []bundleTransformConfig, runID, trigger, catalog, schema, systemCatalog string, force bool, forceNodes []string, metastoreNetwork, metastoreAddr string) (*bundleRun, error) {
	pipelineName := filepath.Base(pipelineDir)
	warehouse := workspace.LocalWarehouseDir(s.workspace)
	if err := os.MkdirAll(warehouse, 0o755); err != nil {
		return nil, fmt.Errorf("create warehouse: %w", err)
	}
	watermarks := filepath.Join(pipelineDir, ".clavesa", "watermarks")
	if err := os.MkdirAll(watermarks, 0o755); err != nil {
		return nil, fmt.Errorf("create watermarks dir: %w", err)
	}

	// Build the pipeline event payload. Mirrors the per-transform event
	// shape but carries an array of transforms with the parents map
	// pipeline_handler needs for cascade-skip.
	transforms := make([]map[string]any, 0, len(bundle))
	for _, bt := range bundle {
		entry := map[string]any{
			"node":       bt.NodeID,
			"language":   bt.Language,
			"logic_path": bt.LogicPath,
			"inputs":     bt.Inputs,
			"outputs":    bt.Outputs,
			"parents":    bt.Parents,
		}
		transforms = append(transforms, entry)
	}
	event := map[string]any{
		"_pipeline_run":     true,
		"run_id":            runID,
		"transforms":        transforms,
		"_sf_execution_arn": runID,
		"_trigger":          trigger,
	}
	// A pipeline generated from a Databricks bundle (ADR-031): the job and
	// its tasks from bundle-job.json, and a copy of the bundle's files in
	// the (mounted) workdir.
	var extraMounts []dockerMount
	if bj, err := bundleRunEvent(pipelineDir, workdir, runID, bundle); err != nil {
		return nil, err
	} else if bj != nil {
		event["_bundle_job"] = bj.job
		for _, entry := range transforms {
			if t, ok := bj.tasks[entry["node"].(string)]; ok {
				entry["task"] = t
			}
		}
		extraMounts = bj.mounts
	}
	if force {
		// pipeline_handler unpacks these into each per-transform sub_event;
		// the runner's _is_forced() check fires when a node is in the set
		// (or always, when force_nodes is empty).
		event["_force"] = true
		if len(forceNodes) > 0 {
			event["_force_nodes"] = forceNodes
		}
	}
	eventJSON, _ := json.Marshal(event)

	env := []string{
		"CLAVESA_WATERMARKS=" + watermarks,
		"CLAVESA_PIPELINE=" + pipelineName,
		"CLAVESA_CATALOG=" + catalog,
		"CLAVESA_SCHEMA=" + schema,
		"CLAVESA_SYSTEM_CATALOG=" + systemCatalog,
	}
	// Databricks secrets of a bundle job, set in the shell for a local run
	// (ADR-031: CLAVESA_DBX_SECRET__<scope>__<key>).
	env = append(env, bundleSecretEnv()...)
	// Credential env passthrough — union across every transform's
	// inputs, since one container reads them all. Mirrors the per-
	// transform logic in runTransform.
	seenEnv := map[string]bool{}
	for _, bt := range bundle {
		for _, name := range envVarsForCredentials(bt.Inputs) {
			if seenEnv[name] {
				continue
			}
			seenEnv[name] = true
			v, present := os.LookupEnv(name)
			if !present {
				return nil, fmt.Errorf("credential references env var %q which is not set in the current shell", name)
			}
			env = append(env, name+"="+v)
		}
	}
	// AWS credential forward when any input is kind=s3 (same union policy
	// as runTransform, and the same runner.AWSEnvDockerArgs vector — env
	// passthrough, read-only ~/.aws mount, plus host-resolved explicit
	// credentials so SSO / credential_process profiles work inside the
	// container's JVMs too).
	for _, bt := range bundle {
		if e := searchConsoleEnv(bt.Inputs); len(e) > 0 {
			env = append(env, e...)
			break
		}
	}
	var awsArgs []string
	for _, bt := range bundle {
		if hasS3Input(bt.Inputs) || hasS3Output(bt.Outputs) || hasARNCredential(bt.Inputs) {
			awsArgs = runner.AWSEnvDockerArgs(ctx, workspace.AWSConfigOptions(ctx, s.workspace)...)
			break
		}
	}

	// Mount workdir + watermarks unconditionally (the warehouse mount comes
	// from the shared builder), the credentials dir when present, and the
	// union of input mount roots across every transform's inputs.
	mounts := []dockerMount{{Host: workdir}, {Host: watermarks}}
	mounts = append(mounts, extraMounts...)
	credsDir := filepath.Join(s.workspace, ".clavesa", "credentials")
	if st, err := os.Stat(credsDir); err == nil && st.IsDir() {
		mounts = append(mounts, dockerMount{Host: credsDir, RO: true})
	}
	mounted := map[string]bool{workdir: true, warehouse: true, watermarks: true}
	for _, bt := range bundle {
		for _, v := range bt.Inputs {
			p := inputLocalPath(v)
			if p == "" {
				continue
			}
			root := mountRoot(p)
			if !mounted[root] {
				mounts = append(mounts, dockerMount{Host: root, RO: true})
				mounted[root] = true
			}
		}
	}

	// Metastore network/addr were resolved once in prepareRun and threaded
	// in: this run's Spark connects to the shared Derby Network Server as a
	// client rather than opening the embedded single-writer DB, which lets
	// the UI warm worker keep serving queries while this run writes to the
	// same warehouse. Heap is sized for the whole bundle — one container
	// runs every node, so the uncapped 1 GB fallback would throttle all of
	// them (GH #58).
	args := dockerRunArgs(dockerRunSpec{
		Image:            image,
		Warehouse:        warehouse,
		MetastoreNetwork: metastoreNetwork,
		MetastoreAddr:    metastoreAddr,
		Env:              env,
		ExtraArgs:        awsArgs,
		Heap:             true,
		Mounts:           mounts,
	})

	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = bytes.NewReader(eventJSON)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	// Per-run log file under the pipeline's run dir — the file
	// LocalProvider.ExecutionLogs serves as the run's Logs surface (GH #64).
	// The runner no longer emits per-node `_event` progress lines (it writes
	// per-node `<node>.json` markers into the warehouse `_progress` tree
	// directly); the only stdout JSON is the final aggregate response. Route
	// all other stdout AND all stderr into this pipeline-level log so Spark
	// output (and the real stack trace when the session dies) is recoverable
	// for debugging. Created before cmd.Stderr so stderr can be teed into
	// it. Creation can't fail silently: when the run dir is unusable,
	// createRunnerLogFile falls back to a temp file (workspace .clavesa dir,
	// then the system temp dir) so the full Spark output always lands
	// somewhere the failure returns below can point at. bundleLogPath tracks
	// the path actually used.
	bundleLogPath := observability.RunBundleLogPath(pipelineDir, runID)
	bundleLog, bundleLogPath, bundleLogErr := createRunnerLogFile(bundleLogPath, s.workspace, "clavesa-bundle-"+sanitizeLogToken(runID)+"-*.log")

	// Keep a bounded in-memory copy for the inline error tail; tee the full
	// stream to the bundle log so the Spark stack trace isn't swallowed. The
	// log writes go through one shared timestamping writer (line-buffered,
	// concurrency-safe) so every captured line carries the wall-clock moment
	// it was emitted — ExecutionLogs strips the prefix back off and the UI's
	// Logs drawer shows real per-line timestamps (ADR-014 parity with
	// cloud's CloudWatch payload).
	var stderrBuf bytes.Buffer
	var bundleTS io.WriteCloser
	// firstOut stamps the first byte the container writes on either stream:
	// cmd.Start to that byte is the `container` phase (docker create + start
	// + JVM exec, before the runner says anything).
	firstOut := &firstByte{}
	// Warnings the user must see also go to the CLI's stderr (runnerwarn.go):
	// the nightly jobs keep the CLI output, not the bundle log.
	warnEcho := newWarningEcho(os.Stderr)
	if bundleLog != nil {
		defer bundleLog.Close()
		bundleTS = observability.NewTimestampedLogWriter(bundleLog)
		cmd.Stderr = firstOut.writer(io.MultiWriter(&stderrBuf, bundleTS, warnEcho))
	} else {
		cmd.Stderr = firstOut.writer(io.MultiWriter(&stderrBuf, warnEcho))
	}

	startedAt := time.Now()
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("docker start: %w", err)
	}

	var finalResp map[string]any
	scanner := bufio.NewScanner(firstOut.reader(stdoutPipe))
	scanner.Buffer(make([]byte, 1024*1024), 64*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		var msg map[string]any
		if json.Unmarshal(line, &msg) != nil {
			// Non-JSON: Spark log noise. Tee to the per-bundle log.
			if bundleTS != nil {
				fmt.Fprintln(bundleTS, scanner.Text())
			}
			continue
		}
		// The runner emits exactly one JSON object on stdout now — the
		// aggregate pipeline result. Overwrite on each occurrence so the
		// last one wins (defensive against a future shape change that adds
		// more stdout JSON).
		finalResp = msg
	}
	waitErr := cmd.Wait()
	_ = warnEcho.Close()
	run := &bundleRun{
		Response:    finalResp,
		ContainerMs: firstOut.msSince(startedAt),
		BundleMs:    msSince(startedAt),
	}
	if bundleTS != nil {
		// Flush any partial trailing line so the log is complete before the
		// failure returns below point a reader at it.
		_ = bundleTS.Close()
	}

	// Per-transform statuses come from the runner's aggregate `transforms`
	// array (the runner is the source of per-node truth now). Materialize in
	// topo (bundle) order, defaulting to the resolved table id for Output.
	statusByNode := bundleStatusesFromResponse(finalResp)
	statuses := make([]NodeRunStatus, 0, len(bundle))
	for _, bt := range bundle {
		if st, ok := statusByNode[bt.NodeID]; ok {
			if st.Output == "" {
				st.Output = bt.TableID
			}
			statuses = append(statuses, st)
		}
	}
	run.Statuses = statuses

	// Every failure return carries the inline bounded stderr tail plus a
	// pointer at the durable full log — the tail alone truncates the real
	// Spark stack trace, and without the path the user has no way to know
	// the full log exists.
	logRef := runnerLogRef(bundleLogPath, bundleLogErr)
	if waitErr != nil {
		return run, s.withDerbyHint(fmt.Errorf("pipeline runner: %w\nstderr: %s\n%s", waitErr, boundedStderrTail(stderrBuf.String()), logRef), stderrBuf.String())
	}
	if finalResp == nil {
		return run, s.withDerbyHint(fmt.Errorf("pipeline runner produced no result JSON\nstderr: %s\n%s", boundedStderrTail(stderrBuf.String()), logRef), stderrBuf.String())
	}
	if status, _ := finalResp["status"].(string); status == "failed" {
		failed, _ := finalResp["failed_node"].(string)
		// Docker exited 0 (the runner returned a clean dict), but a node
		// failed. Append the stderr tail so the real Spark stack trace
		// reaches the caller/dashboard rather than blaming a node by name
		// alone.
		return run, fmt.Errorf("pipeline failed at node %q\nstderr: %s\n%s", failed, boundedStderrTail(stderrBuf.String()), logRef)
	}
	return run, nil
}

// derbyLockHint detects the embedded-Derby "already booted" failure in
// captured stderr and returns an actionable one-line remedy, or "" when the
// signature is absent. The usual cause is a warm metastore container left
// holding the workspace's Derby lock — e.g. a `clavesa ui` killed with
// SIGKILL (which skips the graceful StopMetastore on exit), or a `ui` still
// running while a local pipeline run starts (#21). Without this the user
// only sees the raw multi-frame XSDB6 stack trace.
func (s *Service) derbyLockHint(stderr string) string {
	if !strings.Contains(stderr, "XSDB6") && !strings.Contains(stderr, "Another instance of Derby may have already booted") {
		return ""
	}
	container := observability.MetastoreContainerName(s.workspace)
	return fmt.Sprintf(
		"another process holds the local Derby metastore lock — stop `clavesa ui` for this workspace, or run `docker stop %s`, then re-run",
		container,
	)
}

// withDerbyHint prepends the Derby-lock remedy (if the stderr matches) to a
// run error so the actionable message leads and the raw trace follows.
func (s *Service) withDerbyHint(err error, stderr string) error {
	if err == nil {
		return nil
	}
	if hint := s.derbyLockHint(stderr); hint != "" {
		return fmt.Errorf("%s\n\n%w", hint, err)
	}
	return err
}

// boundedStderrTail trims captured stderr to the last 2 KiB so the real
// Spark stack trace surfaces in the returned error without dumping an
// unbounded buffer into the error string.
func boundedStderrTail(s string) string {
	const max = 2048
	if len(s) > max {
		return "…" + s[len(s)-max:]
	}
	return s
}

// bundleStatusesFromResponse projects the runner's aggregate pipeline result
// into a per-node NodeRunStatus map. The runner is the source of per-node
// truth now: it writes the per-node `<node>.json` progress markers itself and
// returns one entry per transform in the response's `transforms` array (shape:
// {"node":…,"status":"ok"|"skipped"|"failed","note":…,"error_msg":…}). The Go
// side no longer reconstructs per-node state from a `_event` stream. Returns an
// empty map when the response is nil or carries no transforms (a docker crash
// before any result) so the caller still materializes a clean — if empty —
// status slice. Shared by the local-warehouse and cloud-warehouse local-compute
// dispatch paths so both project the runner's result identically (ADR-014).
func bundleStatusesFromResponse(resp map[string]any) map[string]NodeRunStatus {
	out := map[string]NodeRunStatus{}
	if resp == nil {
		return out
	}
	transforms, _ := resp["transforms"].([]any)
	for _, raw := range transforms {
		t, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		node, _ := t["node"].(string)
		if node == "" {
			continue
		}
		status, _ := t["status"].(string)
		// The runner stamps "ok"/"skipped"/"failed"; the UI breakdown reads
		// these verbatim. Normalize an empty status to "ok" (a transform that
		// ran without an explicit status) for back-compat.
		if status == "" {
			status = "ok"
		}
		note, _ := t["note"].(string)
		if note == "" {
			// On a failure the runner carries the message under error_msg, not
			// note; surface it so the per-node breakdown shows the cause.
			note, _ = t["error_msg"].(string)
		}
		out[node] = NodeRunStatus{NodeID: node, Type: "transform", Status: status, Note: note}
	}
	return out
}

// recordLocalRun invokes the runner image once with CLAVESA_RECORD_RUN=1
// to append a row to <pipeline>.runs in the local Hadoop-catalog warehouse.
// Mirrors the EventBridge-driven runs_writer Lambda used by the cloud path —
// same Iceberg schema, same column order, so observability.LocalProvider.Runs()
// projects identically against both warehouses.
//
// Best-effort: any failure (image missing, container exec error, Spark crash)
// logs to stderr and returns nil. The run already finished and its data is
// already on disk; failing here would punish the user for an observability
// concern they didn't ask for.
func recordLocalRun(ctx context.Context, image, pipelineDir string, outcome *runOutcome, cascadeSkipped []string, ensureMetastore func(ctx context.Context, workspaceRoot, workspaceName string) (network, addr string)) {
	pipelineName := filepath.Base(pipelineDir)
	// Resolve ADR-016 (catalog, schema) the same way RunPipeline does so
	// the runs row lands in the same Glue DB as the node_runs row this
	// pipeline just produced. Catalog from workspace manifest (empty for
	// legacy); schema from pipeline variables.tf with tfvars override.
	catalog := ""
	systemCatalog := ""
	if m, _ := workspace.Load(filepath.Dir(pipelineDir)); m != nil {
		catalog = m.CatalogIdentifier()
		systemCatalog = m.SystemCatalogIdentifier()
	}
	schema := resolvePipelineSchema(pipelineDir, pipelineName)
	warehouse := workspace.LocalWarehouseDir(filepath.Dir(pipelineDir))
	if err := os.MkdirAll(warehouse, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "[clavesa] runs row: create warehouse: %v\n", err)
		return
	}

	// Same `sf_execution_arn = run_id` join key, cascade-skip backfill rows,
	// and timing fields as the cloud-local path — shared via recordRunPayload.
	payload := recordRunPayload(outcome, cascadeSkipped)

	body, err := json.Marshal(payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[clavesa] runs row: marshal payload: %v\n", err)
		return
	}

	// Shared local Derby metastore — the runs-row write hits the same
	// hive→Derby warehouse the transforms just wrote, and runs while the
	// UI warm worker may still be serving, so it must speak to the Derby
	// Network Server as a client rather than open the embedded DB.
	// workspaceRoot is `filepath.Dir(pipelineDir)` (matches LocalWarehouseDir
	// above). Best-effort: fall back to embedded Derby on Ensure failure.
	recordWorkspaceRoot := filepath.Dir(pipelineDir)
	recordWorkspaceName := ""
	if m, _ := workspace.Load(recordWorkspaceRoot); m != nil {
		recordWorkspaceName = m.Name
	}
	metastoreNetwork, metastoreAddr := ensureMetastore(ctx, recordWorkspaceRoot, recordWorkspaceName)
	args := dockerRunArgs(dockerRunSpec{
		Image:            image,
		RecordRun:        true,
		Warehouse:        warehouse,
		MetastoreNetwork: metastoreNetwork,
		MetastoreAddr:    metastoreAddr,
		Env: []string{
			"CLAVESA_PIPELINE=" + pipelineName,
			"CLAVESA_CATALOG=" + catalog,
			"CLAVESA_SCHEMA=" + schema,
			"CLAVESA_SYSTEM_CATALOG=" + systemCatalog,
		},
	})

	execRecordRunContainer(ctx, args, body)
}

// recordRunPayload assembles the CLAVESA_RECORD_RUN=1 stdin JSON from a
// finished run outcome + cascade-skipped node list. Shared by the local and
// cloud-local runs-row writers so both produce an identical row shape; only
// the warehouse env around it differs (recordLocalRun targets the local
// Hadoop catalog, the cloud-local path the deployed Lambda's s3:// system
// warehouse). outcome.mu is taken internally.
func recordRunPayload(outcome *runOutcome, cascadeSkipped []string) map[string]any {
	outcome.mu.Lock()
	defer outcome.mu.Unlock()
	payload := map[string]any{
		"run_id":           outcome.runID,
		"pipeline":         outcome.pipeline,
		"sf_execution_arn": outcome.runID,
		"status":           outcome.status,
		"trigger":          outcome.trigger,
		"started_at_ms":    outcome.startMs,
		"ended_at_ms":      outcome.endedMs,
		"failed_step":      outcome.failedStep,
		"error_class":      outcome.errorClass,
		"error_msg":        outcome.errorMsg,
		"duration_ms":      outcome.endedMs - outcome.startMs,
	}
	if len(cascadeSkipped) > 0 {
		nowMs := outcome.endedMs
		skipped := make([]map[string]any, 0, len(cascadeSkipped))
		for _, nodeID := range cascadeSkipped {
			skipped = append(skipped, map[string]any{
				"node":          nodeID,
				"reason":        "all upstreams skipped",
				"started_at_ms": nowMs,
				"ended_at_ms":   nowMs,
			})
		}
		payload["cascade_skipped_nodes"] = skipped
	}
	return payload
}

// execRecordRunContainer docker-runs the assembled CLAVESA_RECORD_RUN=1 arg
// vector, feeding the payload on stdin. Best-effort: a failure logs to stderr
// and returns — the run already finished and its data is on disk; failing the
// runs-row write punishes the user for an observability concern.
func execRecordRunContainer(ctx context.Context, args []string, body []byte) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = bytes.NewReader(body)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if runErr := cmd.Run(); runErr != nil {
		fmt.Fprintf(os.Stderr, "[clavesa] runs row write failed: %v\nstderr: %s\n",
			runErr, stderr.String())
	}
}

// readNodeLogic returns the SQL or Python source for a transform node, with
// file("...") references resolved against the pipeline directory.
func readNodeLogic(node *graph.Node, language, pipelineDir string) (string, error) {
	var raw string
	if language == "python" {
		raw, _ = node.Config["python"].(string)
	} else {
		// Mirror preview.extractSQL — node.PreviewSQL is set by the parser.
		if node.PreviewSQL != "" {
			raw = node.PreviewSQL
		} else {
			raw, _ = node.Config["sql"].(string)
		}
	}
	if raw == "" {
		return "", fmt.Errorf("node has no %s configuration", language)
	}
	if path, ok := ParseFileRef(raw); ok {
		data, err := os.ReadFile(filepath.Join(pipelineDir, path))
		if err != nil {
			return "", fmt.Errorf("read %s file %s: %w", language, path, err)
		}
		return string(data), nil
	}
	return raw, nil
}

// ParseFileRef recognises the `file("relative/path")` HCL idiom. Exported
// because the same string reaches the API layer verbatim: the UI's editor
// saves `sql = file("<node>.sql")` as a plain string, and the run path,
// the editor, and the authoring parse-check must all agree on what counts
// as a file reference rather than inline SQL.
func ParseFileRef(expr string) (string, bool) {
	expr = strings.TrimSpace(expr)
	if !strings.HasPrefix(expr, "file(") || !strings.HasSuffix(expr, ")") {
		return "", false
	}
	inner := strings.TrimSpace(expr[len("file(") : len(expr)-1])
	inner = strings.Trim(inner, `"`)
	return inner, true
}

// dockerImageDigest returns the local docker image's content-addressable ID
// (`sha256:<hex>`) for `ref`, or "" if the image isn't present or docker
// isn't reachable. Used to stamp every node_runs / runs row with the exact
// image build that produced it — same intent as the cloud Lambda's
// data.aws_ecr_image.runner.image_digest, just sourced from the local daemon
// instead of ECR.
func dockerImageDigest(ref string) string {
	out, err := exec.Command("docker", "image", "inspect", "--format", "{{.Id}}", ref).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// hasS3Input reports whether any descriptor in inputs reads from S3 (or from
// Kinesis, which needs the same host AWS credentials) — the
// signal for forwarding AWS credentials into the runner container. Covers
// both `kind=s3` (raw s3 source) and `kind=partitioned_path` whose path is
// s3:// (the v0.12.0 incremental shape registered s3 sources resolve to).
func hasS3Input(inputs map[string]any) bool {
	for _, v := range inputs {
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		k, _ := m["kind"].(string)
		if k == "s3" || k == "kinesis" {
			return true
		}
		if k == "partitioned_path" {
			if p, _ := m["path"].(string); strings.HasPrefix(p, "s3://") {
				return true
			}
		}
	}
	return false
}

// hasS3Output reports whether any output in the runner-event outputs map
// writes to S3 (a bare s3:// path target, or a json_object/path descriptor
// whose target/path is s3://). Such a node needs host AWS credentials
// forwarded so the runner's boto3 put_object can authenticate — Spark's S3A
// credential chain doesn't cover the boto3 write path (json_object outputs).
func hasS3Output(outputs map[string]any) bool {
	isS3 := func(s string) bool {
		return strings.HasPrefix(s, "s3://") || strings.HasPrefix(s, "s3a://")
	}
	for _, v := range outputs {
		switch t := v.(type) {
		case string:
			if isS3(t) {
				return true
			}
		case map[string]any:
			if p, _ := t["path"].(string); isS3(p) {
				return true
			}
			if tgt, _ := t["target"].(string); isS3(tgt) {
				return true
			}
		}
	}
	return false
}

// hasARNCredential reports whether any input carries a credential stored
// in Secrets Manager: the runner fetches it with boto3, so a local run
// must forward the host's AWS credentials.
func hasARNCredential(inputs map[string]any) bool {
	for _, v := range inputs {
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		cred, ok := m["credentials"].(map[string]any)
		if !ok {
			continue
		}
		if secret, _ := cred["secret"].(string); strings.HasPrefix(secret, "arn:aws:secretsmanager:") {
			return true
		}
	}
	return false
}

// searchConsoleEnv forwards CLAVESA_GOOGLE_ENDPOINT (the fake Google of
// the tests) into the runner when it is set and an input is a
// search_console source. Empty otherwise.
func searchConsoleEnv(inputs map[string]any) []string {
	v, ok := os.LookupEnv("CLAVESA_GOOGLE_ENDPOINT")
	if !ok || v == "" {
		return nil
	}
	for _, in := range inputs {
		if m, ok := in.(map[string]any); ok && m["kind"] == "search_console" {
			return []string{"CLAVESA_GOOGLE_ENDPOINT=" + v}
		}
	}
	return nil
}

// envVarsForCredentials walks an inputs map looking for env:-backed
// credential references and returns the variable names. Used by the
// docker-exec arg builder to forward only the variables that are
// actually needed (no indiscriminate env passthrough).
func envVarsForCredentials(inputs map[string]any) []string {
	var out []string
	for _, v := range inputs {
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		cred, ok := m["credentials"].(map[string]any)
		if !ok {
			continue
		}
		secret, _ := cred["secret"].(string)
		if strings.HasPrefix(secret, "env:") {
			out = append(out, strings.TrimPrefix(secret, "env:"))
		}
	}
	return out
}

// inputLocalPath extracts the local-FS path from an input descriptor, returning
// "" for descriptors that don't carry one (e.g. Iceberg-table id strings, S3
// paths, partitioned_path dicts — those resolve inside the runner). Used for
// deciding what bind-mounts the runner container needs.
func inputLocalPath(v any) string {
	switch x := v.(type) {
	case string:
		if strings.HasPrefix(x, "/") || strings.HasPrefix(x, "./") || strings.HasPrefix(x, "../") {
			return x
		}
		return ""
	case map[string]any:
		if x["kind"] != "path" {
			return ""
		}
		p, _ := x["path"].(string)
		return p
	}
	return ""
}

// mountRoot returns the deepest directory we can mount that contains `path`.
// Files: parent dir. Directories: the directory itself.
func mountRoot(path string) string {
	st, err := os.Stat(path)
	if err == nil && st.IsDir() {
		return path
	}
	return filepath.Dir(path)
}

// ---------------------------------------------------------------------------
// Local progress channel
// ---------------------------------------------------------------------------

// runOutcome accumulates the run-level status that the `_progress/<run>/_run.json`
// marker and the `runs`-table rollup row are built from. Since ADR-024 the
// runner owns per-node truth (it writes the per-node `<node>.json` progress
// markers and returns the per-transform statuses in its aggregate response);
// the Go dispatch side only tracks the overall RUNNING→SUCCEEDED/FAILED arc and
// the failure context. mu guards the fields against the (rare) concurrent read
// from recordRunPayload off a different goroutine.
type runOutcome struct {
	runID    string
	pipeline string
	trigger  string
	status   string // RUNNING | SUCCEEDED | FAILED
	startMs  int64
	endedMs  int64 // set in finish() — drives the runs row's ended_at_ms

	failedStep string
	errorClass string
	errorMsg   string

	// hideErrorText keeps errorMsg out of the _run.json marker: a run in
	// a workspace with column tags, whose markers the hosted reader reads
	// (an error can quote a row). The runs row keeps it.
	hideErrorText bool

	mu sync.Mutex
}

// newRunOutcome builds a RUNNING outcome stamped at the current wall clock.
func newRunOutcome(runID, pipeline, trigger string) *runOutcome {
	return &runOutcome{
		runID:    runID,
		pipeline: pipeline,
		trigger:  trigger,
		status:   "RUNNING",
		startMs:  time.Now().UTC().UnixMilli(),
	}
}

// markFailed records the first node failure's context (failed step + error
// class/message) so the terminal `_run.json` marker and the runs row carry it.
// First-failure-wins, mirroring the old channel's `FailedStep == ""` guard.
// Used for the Go-side pre-bundle failures (source resolution, input/logic
// build); transform failures inside the bundle are surfaced via finish() from
// the aggregate response's failed_node.
func (o *runOutcome) markFailed(nodeID, errClass, errMsg string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failedStep == "" {
		o.failedStep = nodeID
	}
	if o.errorClass == "" {
		o.errorClass = errClass
	}
	if o.errorMsg == "" {
		o.errorMsg = truncate(errMsg, 4096)
	}
}

// finish stamps the terminal status + end time. finalErr nil → SUCCEEDED;
// non-nil → FAILED with a PipelineFailed fallback class/message when an
// earlier markFailed didn't already record one. Idempotent on endedMs: the
// first call wins, so the executeRun defer's belt-and-suspenders re-finish
// doesn't overwrite the real outcome.
func (o *runOutcome) finish(finalErr error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.endedMs != 0 {
		return
	}
	o.endedMs = time.Now().UTC().UnixMilli()
	if finalErr != nil {
		o.status = "FAILED"
		if o.errorClass == "" {
			o.errorClass = "PipelineFailed"
		}
		if o.errorMsg == "" {
			o.errorMsg = truncate(finalErr.Error(), 4096)
		}
	} else {
		o.status = "SUCCEEDED"
	}
}

// writeRunMarker projects a runOutcome into the run-level `_run.json` marker
// and persists it via the warehouse progress store (ADR-024). Best-effort:
// the store write failure logs to stderr but never masks the run outcome —
// the per-node markers + the runs row carry the durable record. Shared by the
// local-warehouse (file store) and cloud-warehouse local-compute (s3 store)
// dispatch paths. outcome.mu is taken internally.
func writeRunMarker(ctx context.Context, store observability.ProgressStore, outcome *runOutcome) {
	if store == nil {
		return
	}
	outcome.mu.Lock()
	m := observability.RunMarker{
		Status:     outcome.status,
		Trigger:    outcome.trigger,
		Pipeline:   outcome.pipeline,
		StartedMs:  int64Ptr(outcome.startMs),
		FailedStep: outcome.failedStep,
		ErrorClass: outcome.errorClass,
		ErrorMsg:   outcome.errorMsg,
	}
	if outcome.hideErrorText {
		m.ErrorMsg = ""
	}
	if outcome.endedMs != 0 {
		m.EndedMs = int64Ptr(outcome.endedMs)
	}
	runID := outcome.runID
	outcome.mu.Unlock()
	if err := observability.WriteRunMarker(ctx, store, runID, m); err != nil {
		fmt.Fprintf(os.Stderr, "[clavesa] write run marker %s: %v\n", runID, err)
	}
}

// int64Ptr returns &v — a small helper so the marker's optional epoch-millis
// fields can be set inline without a temporary.
func int64Ptr(v int64) *int64 { return &v }

// truncate caps a string to maxLen, appending an ellipsis to signal cut.
// Matches the runner's 4 KB error-message cap so cloud and local errors
// surface uniformly bounded.
func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}

// buildLocalOutputs builds the runner-event outputs map for `pipeline run`.
// Default key gets the caller-resolved target (auto-Iceberg table id);
// any additional keys declared in output_definitions go in as empty
// strings so the runner falls back to its auto-table derivation
// (`clavesa.<db>.<node>__<key>`). Per-key mode + merge_keys flow
// through as dict descriptors when the user declared them. This mirrors
// the cloud-side orchestration emit, so local and cloud carry the same
// payload shape for multi-output transforms (ADR-014).
func buildLocalOutputs(node *graph.Node, defaultTarget string) map[string]any {
	out := map[string]any{"default": defaultTarget}
	defs, _ := node.Config["output_definitions"].(map[string]interface{})
	if len(defs) == 0 {
		return out
	}
	for key, raw := range defs {
		def, _ := raw.(map[string]interface{})
		mode, _ := def["mode"].(string)
		stats, _ := def["stats"].(bool)
		format, _ := def["format"].(string)
		if format == "json" {
			path, _ := def["path"].(string)
			if path == "" {
				// Config error already caught by TF validate; be
				// defensive and fall back to the auto-table shape.
				if _, ok := out[key]; !ok {
					out[key] = ""
				}
				continue
			}
			contentType, _ := def["content_type"].(string)
			if contentType == "" {
				contentType = "application/json"
			}
			desc := map[string]any{
				"kind":         "json_object",
				"path":         path,
				"content_type": contentType,
			}
			if cc, _ := def["cache_control"].(string); cc != "" {
				desc["cache_control"] = cc
			}
			out[key] = desc
			continue
		}
		var mergeKeys []string
		if mk, ok := def["merge_keys"].([]interface{}); ok {
			for _, v := range mk {
				if s, ok := v.(string); ok {
					mergeKeys = append(mergeKeys, s)
				}
			}
		}
		var clusterKeys []string
		if ck, ok := def["cluster_by"].([]interface{}); ok {
			for _, v := range ck {
				if s, ok := v.(string); ok {
					clusterKeys = append(clusterKeys, s)
				}
			}
		}
		var boundKeys []string
		if bk, ok := def["bound_by"].([]interface{}); ok {
			for _, v := range bk {
				if s, ok := v.(string); ok {
					boundKeys = append(boundKeys, s)
				}
			}
		}
		mergeUpdate := map[string]string{}
		if mu, ok := def["merge_update"].(map[string]interface{}); ok {
			for col, v := range mu {
				if s, ok := v.(string); ok {
					mergeUpdate[col] = s
				}
			}
		}
		partitionKeys := stringListValue(def["partition_by"])
		ucTable, _ := def["unity_catalog_table"].(string)
		ucLocation, _ := def["unity_catalog_location"].(string)
		replacesJob := jobIDValue(def["replaces_databricks_job"])
		if mode == "" && len(mergeKeys) == 0 && len(clusterKeys) == 0 && len(boundKeys) == 0 && len(mergeUpdate) == 0 && !stats &&
			len(partitionKeys) == 0 && ucTable == "" && ucLocation == "" && replacesJob == 0 {
			// Replace + no merge keys + stats off: leave bare string.
			// "default" carries the caller's explicit target;
			// everything else gets "" → runner auto-table.
			if _, ok := out[key]; !ok {
				out[key] = ""
			}
			continue
		}
		target := ""
		if key == "default" {
			target = defaultTarget
		}
		// Match the runner's _resolve_output default (runner/runner.py
		// L775) AND the cloud-side `outputMode` resolution in
		// orchestration.go: merge_keys present + mode unset → "merge".
		// Without this, the recipe shape `--output-merge-keys customer_id`
		// (without an explicit --output-mode) silently falls back to
		// "replace" on local pipelines — keeping the row count flat but
		// running full-table createOrReplace instead of MERGE INTO, so
		// snapshot history shows append+full-replace ops instead of the
		// COW-merge overwrites the recipe documents.
		resolvedMode := mode
		if resolvedMode == "" {
			if len(mergeKeys) > 0 {
				resolvedMode = "merge"
			} else {
				resolvedMode = "replace"
			}
		}
		desc := map[string]any{
			"kind":       "delta_table",
			"table_id":   target,
			"mode":       resolvedMode,
			"merge_keys": mergeKeys,
		}
		if stats {
			desc["stats"] = true
		}
		if len(clusterKeys) > 0 {
			desc["cluster_by"] = clusterKeys
		}
		if len(boundKeys) > 0 {
			desc["bound_by"] = boundKeys
		}
		if len(mergeUpdate) > 0 {
			desc["merge_update"] = mergeUpdate
		}
		if len(partitionKeys) > 0 {
			desc["partition_by"] = partitionKeys
		}
		if ucTable != "" {
			desc["uc_table"] = ucTable
		}
		if ucLocation != "" {
			desc["uc_location"] = ucLocation
		}
		if replacesJob != 0 {
			desc["replaces_job"] = replacesJob
		}
		out[key] = desc
	}
	return out
}

// runOperation invokes the runner image with an `_operation` event — the
// non-transform control-plane path the runner exposes for backfill promote /
// discard. Cloud uses `lambda.Invoke` with the same payload; local mode has
// no Lambda, so we run the same image directly against the workspace's
// Hadoop catalog. The container reads its event from stdin (CLAVESA_RUN=1)
// and the operation handler routes on the `_operation` key.
//
// Returns the parsed runner response map (keys vary by operation; the caller
// reads what it needs). An error covers both transport failures and runner-
// reported `{"error": "..."}` envelopes — the caller treats both the same.
func (s *Service) runOperation(ctx context.Context, op map[string]any) (map[string]any, error) {
	image := workspace.LocalRunnerImageTag(s.workspace)
	if _, err := workspace.Load(s.workspace); err == nil {
		// Auto-refresh the workspace runner image if a CLI upgrade
		// shipped new runner code (see EnsureLocalRunnerImage).
		ensured, err := workspace.EnsureLocalRunnerImage(s.workspace)
		if err != nil {
			return nil, fmt.Errorf("ensure runner image: %w", err)
		}
		image = ensured
	}

	warehouse := workspace.LocalWarehouseDir(s.workspace)
	if err := os.MkdirAll(warehouse, 0o755); err != nil {
		return nil, fmt.Errorf("create warehouse: %w", err)
	}

	body, err := json.Marshal(op)
	if err != nil {
		return nil, err
	}

	// Shared local Derby metastore. The operation handler (backfill
	// promote / discard) reads + rewrites Delta tables in the same
	// hive→Derby warehouse and can run while the UI warm worker is live,
	// so it connects to the Derby Network Server as a client when one is
	// up. Best-effort: fall back to embedded Derby on Ensure failure.
	// Heap is sized because OPTIMIZE/VACUUM of a table with many small
	// files is heap-hungry — exactly the _maintenance path that surfaced
	// the 1 GB throttle (GH #58).
	metastoreNetwork, metastoreAddr := s.metastoreEnsure(ctx, s.workspace, s.workspaceName())
	args := dockerRunArgs(dockerRunSpec{
		Image:            image,
		Warehouse:        warehouse,
		MetastoreNetwork: metastoreNetwork,
		MetastoreAddr:    metastoreAddr,
		Heap:             true,
	})

	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = bytes.NewReader(body)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()

	if resp, ok := operationResponse(stdout.Bytes()); ok {
		if msg, _ := resp["error"].(string); msg != "" {
			return nil, fmt.Errorf("runner operation %v: %s", op["_operation"], msg)
		}
		return resp, nil
	}
	if runErr != nil {
		return nil, fmt.Errorf("docker run operation: %w\nstdout: %s\nstderr: %s", runErr, stdout.String(), stderr.String())
	}
	return nil, fmt.Errorf("runner operation %v: no parseable output\nstdout: %s\nstderr: %s", op["_operation"], stdout.String(), stderr.String())
}

// workspaceName resolves the workspace manifest name EnsureMetastore needs
// to pick the runner image the metastore container reuses. Empty when the
// manifest isn't readable (legacy / uninitialized) — EnsureMetastore then
// falls back to the empty-name image.
func (s *Service) workspaceName() string {
	if m, _ := workspace.Load(s.workspace); m != nil {
		return m.Name
	}
	return ""
}

// appendMetastoreArgs appends the `--network` + CLAVESA_METASTORE_ADDR run
// args that point a local Spark client container at the shared Derby
// metastore. No-op when network/addr are empty (EnsureMetastore failed or
// hasn't run), in which case the container falls back to embedded Derby.
// Centralizes the wiring so every local-Spark launch site in this package
// stays consistent.
func appendMetastoreArgs(args []string, network, addr string) []string {
	if network == "" || addr == "" {
		return args
	}
	args = append(args, "--network", network)
	args = append(args, "-e", "CLAVESA_METASTORE_ADDR="+addr)
	return args
}

// newRunID returns a 32-char hex run identifier matching the runner's
// uuid.uuid4().hex shape — keeps both halves of the system speaking the
// same identifier vocabulary.
func newRunID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure on Linux/macOS would be exceptional; fall back
		// to time-based bits rather than panic during a user pipeline run.
		t := time.Now().UnixNano()
		for i := 0; i < 16; i++ {
			b[i] = byte(t >> (8 * (i % 8)))
		}
	}
	return hex.EncodeToString(b[:])
}

// operationResponse reads the runner's JSON answer from an operation's
// stdout. The answer is the last line: Spark itself may print first
// (Delta's VACUUM prints "Deleted N files and directories ..." on stdout).
func operationResponse(stdout []byte) (map[string]any, bool) {
	out := bytes.TrimSpace(stdout)
	var resp map[string]any
	if len(out) > 0 && json.Unmarshal(out, &resp) == nil {
		return resp, true
	}
	if i := bytes.LastIndexByte(out, '\n'); i >= 0 {
		if json.Unmarshal(bytes.TrimSpace(out[i+1:]), &resp) == nil {
			return resp, true
		}
	}
	return nil, false
}
