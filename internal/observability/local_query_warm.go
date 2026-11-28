package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vesahyp/clavesa/internal/runner"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// warmWorkerLabel is the docker label key we tag every persistent runner
// container with so prior-session orphans can be swept on startup.
const warmWorkerLabel = "clavesa.warm-worker"

// PersistentQueryRunner keeps one warm Spark process per warehouse
// alive in a background container and reuses it across HTTP queries.
//
// The cold price of starting Spark (~18-30s) was the dominant cost on every
// Catalog/dashboard/TableDetail render in `clavesa ui`. Eight concurrent
// snapshot calls × ~18s each made the landing page unusable for the first
// 1-3 minutes of every UI session. This runner amortizes that to ~30s once
// per warehouse; subsequent queries are <100ms.
//
// Only `clavesa ui` wires this — CLI one-shots stay on the per-call
// `dockerQueryRunner` to avoid surprising users with lingering containers
// they didn't ask for.
type PersistentQueryRunner struct {
	// workspaceRoot is kept (rather than a pre-resolved image name) so the
	// runner image is resolved lazily at spawn time. `clavesa ui` can
	// be started in an empty directory and have the workspace created
	// later via the UI — resolving at construction would bake in the
	// empty-name `clavesa//transform-runner` fallback and every query
	// would fail with "docker: invalid reference format".
	workspaceRoot string
	labelKV       string // e.g. clavesa.warm-worker=/abs/workspace/path
	wsLabelKV     string // shared clavesa.workspace=<abs root> label (GH #59 reaper)
	httpC         *http.Client
	healthCtx     time.Duration // how long to wait for /healthz before giving up

	// spawnFn replaces spawn. Test-only (no docker in unit tests); nil in
	// production.
	spawnFn func(ctx context.Context, warehouse string) (string, int, error)

	mu      sync.Mutex
	workers map[string]*warmWorker
	closed  bool
}

// workerState is the observable lifecycle state of a warm worker. A
// failed worker is evicted from the map, so only these two are ever seen
// by Workers() / the runtime indicator.
type workerState string

const (
	workerSpawning workerState = "spawning"
	workerReady    workerState = "ready"
)

// warmWorker is one container's handle. Spawning is gated by sync.Once so
// concurrent first-callers for the same warehouse share a single docker run.
type warmWorker struct {
	once        sync.Once
	containerID string
	port        int
	spawnErr    error
	// state and startedAt are the observable runtime status the UI's
	// runtime indicator polls via Workers() / GET /api/runtime/workers.
	// Both are written under PersistentQueryRunner.mu.
	state     workerState
	startedAt time.Time
}

// WorkerStatus is the observable runtime state of one warm-Spark worker,
// surfaced by GET /api/runtime/workers so the UI can show a "Starting
// Spark…" indicator instead of an unexplained first-query freeze.
type WorkerStatus struct {
	// Warehouse is the warehouse directory the worker serves.
	Warehouse string `json:"warehouse"`
	// State is "spawning" while the container boots and /healthz is
	// polled, "ready" once it answers queries. Failed workers are
	// evicted, so they never appear.
	State string `json:"state"`
	// AgeMS is milliseconds since the worker entry was created.
	AgeMS int64 `json:"age_ms"`
}

// NewPersistentQueryRunner constructs the production warm-Spark runner for
// a workspace. The returned runner implements QueryRunner — pass it to
// LocalProvider.WithQueryRunner to take effect.
//
// Callers are responsible for Close() at shutdown; otherwise the docker
// containers keep running. SweepWarmWorkers handles orphans from prior
// sessions that died without calling Close (kill -9, panic, etc.).
func NewPersistentQueryRunner(workspaceRoot string) *PersistentQueryRunner {
	return &PersistentQueryRunner{
		workspaceRoot: workspaceRoot,
		labelKV:       warmWorkerLabel + "=" + workspaceRoot,
		wsLabelKV:     workspaceLabelKV(workspaceRoot),
		httpC:         &http.Client{Timeout: 10 * time.Minute},
		healthCtx:     90 * time.Second,
		workers:       make(map[string]*warmWorker),
	}
}

// resolveImage returns the workspace-scoped runner image tag for this
// warm runner; delegates to the shared workspace.LocalRunnerImageTag.
func (p *PersistentQueryRunner) resolveImage() string {
	return workspace.LocalRunnerImageTag(p.workspaceRoot)
}

// metastoreWorkspaceName resolves the workspace name EnsureMetastore needs
// to pick the runner image the metastore container reuses. Empty when the
// manifest isn't readable yet — EnsureMetastore then falls back to the
// empty-name image, matching resolveImage's own fallback.
func (p *PersistentQueryRunner) metastoreWorkspaceName() string {
	if m, _ := workspace.Load(p.workspaceRoot); m != nil {
		return m.Name
	}
	return ""
}

// ParseError is returned by Parse when the warm worker's SQL parser
// rejected the input. The Message is the parser's pointer-into-SQL
// hint — surface it directly to the user. Transport/runner failures
// return a different error type; callers use errors.As(&ParseError{})
// to distinguish "your SQL is broken" from "the runner is broken".
type ParseError struct {
	Message string
}

func (e *ParseError) Error() string { return e.Message }

// Parse satisfies SQLParser. First call per warehouse spawns the
// container and blocks until /healthz responds (~30s); subsequent
// calls reuse the warm worker, so a parse is a single round-trip
// POST /parse — milliseconds, not seconds.
//
// On parse failure (parser rejects the SQL) Parse returns *ParseError
// carrying the parser's message. Any other return is a transport or
// runner failure (worker dead, docker gone, network) — callers must
// not surface those as parse errors.
func (p *PersistentQueryRunner) Parse(ctx context.Context, warehouse, sql string) error {
	w, err := p.getOrSpawn(ctx, warehouse)
	if err != nil {
		return err
	}
	err = p.parseAt(ctx, w, sql)
	if err != nil && shouldRespawn(err) {
		// Mirror Run()'s one-shot respawn: container died, JVM died,
		// Connect gRPC dead. Drop and try once.
		p.evict(warehouse, w)
		w2, err2 := p.getOrSpawn(ctx, warehouse)
		if err2 != nil {
			return err2
		}
		return p.parseAt(ctx, w2, sql)
	}
	return err
}

func (p *PersistentQueryRunner) parseAt(ctx context.Context, w *warmWorker, sql string) error {
	body, _ := json.Marshal(map[string]string{"sql": sql})
	url := fmt.Sprintf("http://127.0.0.1:%d/parse", w.port)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpC.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read warm-worker /parse response: %w", err)
	}
	// /parse returns 400 on a missing/empty SQL body, 200 in every other
	// shape (ok=true on success, ok=false on parse failure). Treat both
	// 200 and 400 as "envelope present"; everything else is transport.
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusBadRequest {
		return fmt.Errorf("warm worker /parse HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var env struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("decode /parse response: %w (body: %s)", err, string(raw))
	}
	if env.OK {
		return nil
	}
	msg := env.Error
	if msg == "" {
		msg = "SQL parse failed (no message)"
	}
	return &ParseError{Message: msg}
}

// Run satisfies QueryRunner. First call per warehouse spawns the container
// and blocks until /healthz responds (~30s). Subsequent calls reuse the
// warm worker.
func (p *PersistentQueryRunner) Run(ctx context.Context, warehouse, sql string) (*QueryRunnerResult, error) {
	w, err := p.getOrSpawn(ctx, warehouse)
	if err != nil {
		return nil, err
	}
	res, err := p.query(ctx, w, sql)
	if err != nil && shouldRespawn(err) {
		// Worker is unrecoverable: either the container died (socket
		// refused / EOF) or the JVM inside died while the HTTP server
		// still answers (py4j gateway gone, Spark context shut down).
		// Drop it and try once more — but only once, so we don't loop on
		// a genuinely broken image.
		p.evict(warehouse, w)
		w2, err2 := p.getOrSpawn(ctx, warehouse)
		if err2 != nil {
			return nil, err2
		}
		return p.query(ctx, w2, sql)
	}
	return res, err
}

// SQLParserFor returns a Service-compatible SQL parser bound to the
// given workspace warehouse. The returned value satisfies
// service.SQLParser — its Parse(ctx, sql) routes to the warm worker's
// /parse endpoint. Translates *observability.ParseError into
// *service.ParseError at the seam so callers in internal/cli +
// internal/api can `errors.As(&service.ParseError{})` without
// reaching into the observability package.
func (p *PersistentQueryRunner) SQLParserFor(warehouse string) *boundSQLParser {
	return &boundSQLParser{runner: p, resolve: func() (string, error) { return warehouse, nil }}
}

// SQLParserForWorkspace returns a SQL parser bound to the workspace's
// *active* warehouse (ADR-024), resolved lazily on every Parse call via
// workspace.WarehouseURI. Lazy resolution means a `workspace use
// --warehouse` flip takes effect without rebuilding the parser (the
// worker map is keyed by warehouse string, so local and cloud workers
// coexist), and a cloud warehouse on an undeployed workspace surfaces
// WarehouseURI's actionable error at the moment a parse is requested —
// never a silent fallback to local.
func (p *PersistentQueryRunner) SQLParserForWorkspace() *boundSQLParser {
	return &boundSQLParser{runner: p, resolve: func() (string, error) {
		return workspace.WarehouseURI(p.workspaceRoot)
	}}
}

// boundSQLParser binds a PersistentQueryRunner to one warehouse
// resolver so it satisfies the service-layer SQLParser shape (no
// warehouse parameter). The translation to *service.ParseError happens
// at the caller (cli/api) by detecting the *observability.ParseError
// this returns — keeps the observability package free of an import
// cycle.
type boundSQLParser struct {
	runner  *PersistentQueryRunner
	resolve func() (string, error)
}

// Parse satisfies service.SQLParser (and is the parse seam Slice 3
// wires across CLI / UI / dashboards / preview). The underlying
// runner returns *ParseError on parser rejection; we re-return the
// same value so callers can `errors.As(&observability.ParseError{})`
// to detect parser-vs-transport without depending on a separate
// service-layer type. service.ValidateSQL's wrapping turns it into a
// *service.ParseError at the api / cli boundary.
func (b *boundSQLParser) Parse(ctx context.Context, sql string) error {
	warehouse, err := b.resolve()
	if err != nil {
		return err
	}
	err = b.runner.Parse(ctx, warehouse, sql)
	if err == nil {
		return nil
	}
	// Sanity: confirm the error is one shape the caller understands.
	var pe *ParseError
	_ = errors.As(err, &pe)
	return err
}

// Warmup spawns the warm worker for `warehouse` in the background, without
// running a query. Used by `clavesa ui` startup so the ~30s Spark cold boot
// runs while the user is still orienting on the landing page, instead of
// the lazy "first table click pays for it" path that left the runtime
// indicator stuck at "idle" for an unhelpful stretch.
//
// Errors are logged to stderr and swallowed — there's no caller waiting on
// the result, and the next user-triggered query will surface a real spawn
// failure in-context anyway.
func (p *PersistentQueryRunner) Warmup(ctx context.Context, warehouse string) {
	if _, err := p.getOrSpawn(ctx, warehouse); err != nil {
		fmt.Fprintf(os.Stderr, "clavesa: warm Spark spawn failed (will retry on first query): %v\n", err)
	}
}

// Close stops every tracked container. Idempotent — second call is a no-op.
func (p *PersistentQueryRunner) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	workers := p.workers
	p.workers = nil
	p.mu.Unlock()
	for _, w := range workers {
		if w.containerID != "" {
			_ = exec.Command("docker", "stop", w.containerID).Run()
		}
	}
}

// EvictWarehouse stops the warm worker container for one warehouse and
// drops it from the map so the next caller spawns fresh. Called by
// `pipeline run` on local pipelines: each transform invocation spawns
// its own 3GB runner container, and on a Docker Desktop with the
// default 7-8GB memory budget the warm worker + transform runner
// together OOM. Releasing the warm worker for the duration of a run
// keeps memory pressure off the user; the next Catalog / dashboard
// query pays the ~15s warm-up again but only once.
func (p *PersistentQueryRunner) EvictWarehouse(warehouse string) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	w, ok := p.workers[warehouse]
	if !ok {
		p.mu.Unlock()
		return
	}
	delete(p.workers, warehouse)
	p.mu.Unlock()
	if w.containerID != "" {
		_ = exec.Command("docker", "stop", w.containerID).Run()
	}
}

func (p *PersistentQueryRunner) getOrSpawn(ctx context.Context, warehouse string) (*warmWorker, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, fmt.Errorf("persistent query runner closed")
	}
	w, ok := p.workers[warehouse]
	if !ok {
		w = &warmWorker{state: workerSpawning, startedAt: time.Now()}
		p.workers[warehouse] = w
	}
	p.mu.Unlock()

	w.once.Do(func() {
		spawn := p.spawn
		if p.spawnFn != nil {
			spawn = p.spawnFn
		}
		w.containerID, w.port, w.spawnErr = spawn(ctx, warehouse)
	})
	if w.spawnErr != nil {
		// A failed sync.Once is permanent for that *warmWorker. Remove it
		// from the map so a subsequent caller can retry from scratch
		// (typical recovery for a transient docker-daemon hiccup).
		p.evict(warehouse, w)
		return nil, w.spawnErr
	}
	// Spawn succeeded — mark ready for the runtime indicator. Every
	// caller re-asserts this after once.Do; idempotent under the lock.
	p.mu.Lock()
	w.state = workerReady
	p.mu.Unlock()
	return w, nil
}

// WarmWorkerBaseURL returns "http://127.0.0.1:<port>" for the warm worker
// serving `warehouse`, or "" if no worker is tracked for it. Used by the
// notebook session runner (Slice 1) to reach the /repl/* supervisor
// endpoints that live in the same container as /query.
//
// Returning a base URL string (not the port) keeps callers from having to
// know about IPv4 binding details; the warm worker spawn pins 127.0.0.1.
func (p *PersistentQueryRunner) WarmWorkerBaseURL(warehouse string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.workers[warehouse]
	if !ok || w.state != workerReady {
		return ""
	}
	return fmt.Sprintf("http://127.0.0.1:%d", w.port)
}

// Workers reports the warm-Spark workers currently tracked and their
// state, for the UI's runtime indicator. Safe for concurrent use;
// returns an empty slice when none are tracked or the runner is closed.
func (p *PersistentQueryRunner) Workers() []WorkerStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]WorkerStatus, 0, len(p.workers))
	for warehouse, w := range p.workers {
		out = append(out, WorkerStatus{
			Warehouse: warehouse,
			State:     string(w.state),
			AgeMS:     time.Since(w.startedAt).Milliseconds(),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Warehouse < out[j].Warehouse })
	return out
}

func (p *PersistentQueryRunner) spawn(ctx context.Context, warehouse string) (string, int, error) {
	isS3 := strings.HasPrefix(warehouse, "s3://")
	if !isS3 {
		if err := os.MkdirAll(warehouse, 0o755); err != nil {
			return "", 0, fmt.Errorf("create warehouse dir: %w", err)
		}
	}
	var catalog, systemCatalog string
	if m, _ := workspace.Load(p.workspaceRoot); m != nil {
		catalog = m.CatalogIdentifier()
		systemCatalog = m.SystemCatalogIdentifier()
	}
	// Shared local Derby metastore (the local analog of cloud's shared
	// Glue). EnsureMetastore brings up (or reuses) the per-workspace Derby
	// Network Server container; on success the warm worker connects to it
	// over JDBC (CLAVESA_METASTORE_ADDR) on the shared docker network,
	// rather than opening the embedded single-writer DB. That is what lets
	// this warm worker keep serving interactive queries while an on-demand
	// `pipeline run` container is writing to the same warehouse, without
	// either side colliding on the embedded Derby lock. Best-effort: on any
	// failure we log and fall back to embedded Derby (safe precisely
	// because no server is then serving the DB). A cloud (s3://) warehouse
	// uses Glue federation instead — no Derby, no metastore network.
	var metastoreNetwork, metastoreAddr string
	if !isS3 {
		if addr, err := EnsureMetastore(ctx, p.workspaceRoot, p.metastoreWorkspaceName()); err != nil {
			fmt.Fprintf(os.Stderr, "clavesa: warm worker falling back to embedded metastore (shared metastore unavailable): %v\n", err)
		} else {
			metastoreNetwork = metastoreNetworkName()
			metastoreAddr = addr
		}
	}
	var awsArgs []string
	if isS3 {
		awsArgs = runner.AWSEnvDockerArgs(ctx, workspace.AWSConfigOptions(ctx, p.workspaceRoot)...)
	}
	args := warmWorkerRunArgs(p.labelKV, p.wsLabelKV, warehouse, p.resolveImage(), catalog, systemCatalog, metastoreNetwork, metastoreAddr, awsArgs)

	// Docker Desktop intermittently accepts a `-p` publish request but never
	// wires up the host-side forwarding: the container runs fine, Spark boots,
	// yet NetworkSettings.Ports comes back empty and `docker port` exits 1
	// with "no public port '8765/tcp' published". A fresh `docker run` almost
	// always clears the glitch, so retry the whole spawn a couple of times
	// before giving up rather than failing the whole UI session on a
	// transient daemon hiccup.
	const spawnAttempts = 3
	var lastErr error
	for attempt := 1; attempt <= spawnAttempts; attempt++ {
		cmd := exec.CommandContext(ctx, "docker", args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", 0, fmt.Errorf("docker run warm worker: %w\nstderr: %s", err, stderr.String())
		}
		containerID := strings.TrimSpace(stdout.String())
		if containerID == "" {
			return "", 0, fmt.Errorf("docker run warm worker: empty container id")
		}

		port, err := dockerHostPort(ctx, containerID, "8765/tcp")
		if err != nil {
			// Port never got published — the Docker Desktop forwarding glitch.
			// Record what we saw, tear this container down, and try a fresh one.
			lastErr = fmt.Errorf("attempt %d/%d: %w (container %s %s)",
				attempt, spawnAttempts, err, containerID[:12], dockerContainerState(ctx, containerID))
			_ = exec.Command("docker", "stop", containerID).Run()
			select {
			case <-ctx.Done():
				return "", 0, ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
			continue
		}

		if err := p.pollHealthz(ctx, port); err != nil {
			logs := dockerTailLogs(containerID, 20)
			_ = exec.Command("docker", "stop", containerID).Run()
			return "", 0, fmt.Errorf("warm worker %s: %w\ncontainer logs (tail):\n%s", containerID[:12], err, logs)
		}
		return containerID, port, nil
	}
	return "", 0, fmt.Errorf("warm worker: docker never published a host port across %d attempts: %w", spawnAttempts, lastErr)
}

// warmWorkerRunArgs assembles the `docker run` argument list for one warm
// worker. Kept free of docker / filesystem calls so the local-vs-cloud
// branch shapes are unit-testable; spawn() gathers the inputs (metastore
// addr, catalog identifiers, image) and passes them in.
//
// Local warehouse: bind-mount the warehouse dir, join the per-workspace
// Derby metastore network when one is up (empty network/addr → embedded
// Derby fallback).
//
// Cloud (s3://) warehouse (ADR-024): CLAVESA_WAREHOUSE is passed verbatim
// — runner/spark_conf.py keys Glue Hive federation + S3SingleDriverLogStore
// on the s3:// prefix — with no local mount and no Derby metastore (Glue is
// the metastore); awsArgs carries the host-resolved AWS credential
// env/mounts (runner.AWSEnvDockerArgs — resolved by spawn() so this
// function stays pure).
func warmWorkerRunArgs(labelKV, wsLabelKV, warehouse, image, catalog, systemCatalog, metastoreNetwork, metastoreAddr string, awsArgs []string) []string {
	args := []string{
		"run", "-d", "--rm",
		// Two labels: the legacy per-root warm-worker label (raw root —
		// SweepWarmWorkers filters on exact equality, so its value must not
		// change) plus the shared Abs-normalized workspace label the global
		// orphan reaper keys on (GH #59).
		"--label", labelKV,
		"--label", wsLabelKV,
	}
	// The owner label (owner.go): reaped once this process is gone.
	if kv := ownerLabelKV(); kv != "" {
		args = append(args, "--label", kv)
	}
	args = append(args,
		// Bind only to loopback (the Go side always dials 127.0.0.1, and the
		// warm Spark worker has no business being reachable from the LAN) and
		// request an ephemeral host port via the empty-host-port form
		// `127.0.0.1::CONTAINER`. This is the canonical "give me a random
		// port" spelling; the literal `0:CONTAINER` form we used before is
		// what Docker Desktop occasionally fails to forward (see the spawn
		// retry in spawn()).
		"-p", "127.0.0.1::8765/tcp",
		// Spark Connect gRPC binding. Exposed so notebook REPL subprocesses
		// (which connect via gRPC) and host-side debug tools (`grpcurl`) can
		// reach the in-container Connect server.
		"-p", "127.0.0.1::15002/tcp",
		"-e", "CLAVESA_QUERY_SERVER=1",
		"-e", "CLAVESA_QUERY_SERVER_PORT=8765",
		"-e", "CLAVESA_CONNECT_PORT=15002",
		"-e", "CLAVESA_WAREHOUSE="+warehouse,
	)
	// ADR-019 Slice 4: register the V2 multi-catalog so warm reads of
	// three-level addresses ``<catalog>.<schema>.<table>`` resolve. The
	// runner falls back to spark_catalog for legacy two-segment reads
	// (pre-Slice-4 tables under the Hive metastore), so this is purely
	// additive.
	if catalog != "" {
		args = append(args, "-e", "CLAVESA_CATALOG="+catalog)
	}
	if systemCatalog != "" {
		args = append(args, "-e", "CLAVESA_SYSTEM_CATALOG="+systemCatalog)
	}
	if strings.HasPrefix(warehouse, "s3://") {
		args = append(args, awsArgs...)
		args = append(args, image)
		return args
	}
	if metastoreNetwork != "" && metastoreAddr != "" {
		args = append(args, "--network", metastoreNetwork)
		args = append(args, "-e", "CLAVESA_METASTORE_ADDR="+metastoreAddr)
	}
	// No explicit `--memory` / Spark driver heap is set here: the warm
	// worker serves small interactive result sets, and now that the shared
	// metastore lets it coexist with a `pipeline run` container we rely on
	// the Docker Desktop memory budget rather than a per-container cap.
	// Adding a cap would be a new knob with no current symptom to fix.
	args = append(args, "-v", warehouse+":"+warehouse, image)
	return args
}

// dockerContainerState returns a short "running exit=N" summary for a
// container, or "is gone (--rm reaped it)" when it no longer exists — the
// signal that distinguishes a crash-on-boot (gone) from the forwarding
// glitch (still running but unpublished).
func dockerContainerState(ctx context.Context, containerID string) string {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", "is {{.State.Status}} exit={{.State.ExitCode}}", containerID).Output()
	if err != nil {
		return "is gone (--rm reaped it)"
	}
	return strings.TrimSpace(string(out))
}

// dockerTailLogs returns the last n lines of a container's combined logs,
// best-effort (empty string if the container or daemon is unreachable). Used
// to make a /healthz timeout actionable instead of an opaque "not healthy".
func dockerTailLogs(containerID string, n int) string {
	out, _ := exec.Command("docker", "logs", "--tail", strconv.Itoa(n), containerID).CombinedOutput()
	return strings.TrimSpace(string(out))
}

func (p *PersistentQueryRunner) pollHealthz(ctx context.Context, port int) error {
	deadline := time.Now().Add(p.healthCtx)
	url := fmt.Sprintf("http://127.0.0.1:%d/healthz", port)
	// Use a short per-request timeout — long ones serialize poorly with
	// the outer deadline.
	client := &http.Client{Timeout: 1 * time.Second}
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("did not become healthy within %s", p.healthCtx)
}

func (p *PersistentQueryRunner) query(ctx context.Context, w *warmWorker, sql string) (*QueryRunnerResult, error) {
	body, _ := json.Marshal(map[string]string{"sql": sql})
	url := fmt.Sprintf("http://127.0.0.1:%d/query", w.port)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.httpC.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read warm-worker response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("warm worker HTTP %d: %s", resp.StatusCode, string(raw))
	}

	// Mirror dockerQueryRunner.Run: the runner emits either {"error": "..."}
	// or the QueryRunnerResult shape on the same status code, and we surface
	// the error envelope as a Go error so callers don't have to inspect.
	var errEnv struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(raw, &errEnv); err == nil && errEnv.Error != "" {
		return nil, fmt.Errorf("query runner: %s", trimSparkStackTrace(errEnv.Error))
	}
	var res QueryRunnerResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, fmt.Errorf("decode query response: %w (body: %s)", err, string(raw))
	}
	return &res, nil
}

// trimSparkStackTrace strips the Java/Scala stack frames from a Spark
// Connect error string, keeping the human-readable message (and the
// "== SQL ==" caret block, when present) that precedes them. Spark errors
// arrive with the useful diagnostic up top followed by dozens of
// `\tat org.apache.spark…(Foo.scala:123)` frames that are pure noise to a
// SQL user typing `clavesa query`. We cut at the first frame OR at Spark
// Connect's literal "JVM stacktrace:" header (analysis errors emit the
// header then the class + frames), whichever comes first. A string with
// no frames is returned as-is (minus trailing blank lines).
func trimSparkStackTrace(s string) string {
	lines := strings.Split(s, "\n")
	for i, ln := range lines {
		t := strings.TrimSpace(ln)
		if t == "JVM stacktrace:" || (strings.HasPrefix(t, "at ") && strings.HasSuffix(t, ")")) {
			return strings.TrimRight(strings.Join(lines[:i], "\n"), "\n ")
		}
	}
	return strings.TrimRight(s, "\n ")
}

func (p *PersistentQueryRunner) evict(warehouse string, w *warmWorker) {
	p.mu.Lock()
	if cur, ok := p.workers[warehouse]; ok && cur == w {
		delete(p.workers, warehouse)
	}
	p.mu.Unlock()
	if w.containerID != "" {
		_ = exec.Command("docker", "stop", w.containerID).Run()
	}
}

// SweepWarmWorkers stops any leftover warm-worker containers from a prior
// session of this workspace. Called by `clavesa ui` on startup so a
// SIGKILL'd previous run doesn't leak ~1GB-resident containers indefinitely.
// Best-effort: stderr-logs and returns; never blocks startup.
func SweepWarmWorkers(workspaceRoot string) {
	label := warmWorkerLabel + "=" + workspaceRoot
	out, err := exec.Command("docker", "ps", "-q", "--filter", "label="+label).Output()
	if err != nil {
		// Docker not running, not installed, etc. — same condition the rest
		// of the local provider already tolerates (queries will just fail
		// when called).
		return
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return
	}
	fmt.Fprintf(os.Stderr, "clavesa: stopping %d orphan warm-Spark worker(s) from prior session\n", len(ids))
	for _, id := range ids {
		_ = exec.Command("docker", "stop", id).Run()
	}
}

// dockerHostPort returns the host-side port docker bound for a container's
// exposed port (e.g. "8765/tcp"). Output line shape: "0.0.0.0:54321" plus
// often an IPv6 sibling on a second line; we take the first IPv4 line.
//
// Retries briefly on transient failure: `docker run -d` returns when the
// container is created, not when the port mapping is wired up. The
// first one-or-two `docker port` calls race the runtime's
// network-namespace setup and exit non-zero with an empty body. We poll
// for up to ~3 seconds, which is long after every container observed in
// dev/CI but well under the eventual /healthz wait.
func dockerHostPort(ctx context.Context, containerID, containerPort string) (int, error) {
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	var lastOut string
	for {
		out, err := exec.CommandContext(ctx, "docker", "port", containerID, containerPort).Output()
		if err == nil {
			for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
				line = strings.TrimSpace(line)
				if line == "" {
					continue
				}
				// "0.0.0.0:54321" or "[::]:54321" — split on the LAST
				// colon so IPv6 brackets don't confuse us.
				idx := strings.LastIndex(line, ":")
				if idx < 0 {
					continue
				}
				p, perr := strconv.Atoi(line[idx+1:])
				if perr == nil && p > 0 {
					return p, nil
				}
			}
			lastErr = fmt.Errorf("no usable host port in %q", string(out))
			lastOut = string(out)
		} else {
			lastErr = err
			// `docker port` writes "no public port '8765/tcp' published" to
			// stderr, not stdout, so .Output()'s empty stdout left the old
			// message blank. Pull stderr off the ExitError so the failure is
			// diagnosable.
			var ee *exec.ExitError
			if errors.As(err, &ee) && len(ee.Stderr) > 0 {
				lastOut = strings.TrimSpace(string(ee.Stderr))
			}
		}
		if time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return 0, fmt.Errorf("docker port %s %s: %w (last output: %q)", containerID[:12], containerPort, lastErr, lastOut)
}

// isConnRefused recognizes the family of errors net/http returns when the
// remote socket isn't accepting connections — used to trigger one respawn
// after a tracked container died unexpectedly.
func isConnRefused(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	// "connection reset": the warm server exits by itself after
	// CLAVESA_QUERY_SERVER_IDLE_SECONDS, and a connection it accepted but
	// had not yet served is reset when it goes.
	return strings.Contains(s, "connection refused") || strings.Contains(s, "EOF") ||
		strings.Contains(s, "connection reset")
}

// shouldRespawn decides whether a /query error means the worker is
// unrecoverable and should be evicted + respawned. Covers two failure
// shapes: (a) socket-level — container gone (isConnRefused); (b)
// container alive but Spark Connect dead — the runner's /healthz returns 503
// when its Connect-client SELECT 1 fails, and a /query against a dead
// Connect server surfaces gRPC "UNAVAILABLE" / SparkConnectGrpcException
// inside the error envelope. False positives cost one extra cold start;
// missing a real dead JVM hangs the UI on every subsequent query, so err
// on the side of respawning.
func shouldRespawn(err error) bool {
	if err == nil {
		return false
	}
	if isConnRefused(err) {
		return true
	}
	s := err.Error()
	// The /healthz 503 surfaces as "warm worker HTTP 503:" — but that
	// only fires when Go itself polls /healthz mid-query, which we
	// don't do today. The realistic signal is a /query that round-trips
	// to a still-alive HTTP server whose Connect server is gone.
	patterns := []string{
		// Spark Connect surface — what the rewritten /query handler
		// returns when the Connect plugin's gRPC server is dead.
		"SparkConnectGrpcException",
		"StatusCode.UNAVAILABLE",
		"failed to connect to all addresses",
		"Spark Connect server is shutting down",
		"Spark Connect session has been deleted",
		// Generic Spark teardown — still possible since the Connect
		// plugin runs inside a regular SparkContext.
		"SparkContext has been shut down",
		"SparkContext was shut down",
	}
	for _, p := range patterns {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}
