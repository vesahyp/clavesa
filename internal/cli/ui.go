package cli

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/ui"
	"github.com/vesahyp/clavesa/internal/workspace"
	wspkg "github.com/vesahyp/clavesa/internal/workspace"
	"github.com/vesahyp/clavesa/internal/wsdeps"
)

// embeddedUI holds the embedded frontend filesystem, set from main.go.
var embeddedUI fs.FS

// SetEmbeddedUI injects the embedded UI filesystem before Execute is called.
func SetEmbeddedUI(f fs.FS) {
	embeddedUI = f
}

func newUICmd() *cobra.Command {
	var (
		noBrowser     bool
		workspacesDir string
		readOnly      bool
	)

	cmd := &cobra.Command{
		Use:   "ui",
		Short: "Start the visual editor in your browser",
		Long: `Start the UI server and open it in your browser.

The UI reads and writes .tf files in the workspace directory. It renders
pipelines as interactive DAGs and lets you edit nodes, connect edges,
and preview data visually.

With --workspaces <dir>, one server shows every workspace directly under
<dir> (each directory with a clavesa.json). / lists them, /w/<name>/ is
that workspace's UI and /w/<name>/api/ its API. Each workspace's AWS
clients use its own saved AWS profile; reads that go through the default
credential chain use AWS_PROFILE, so set it when the workspaces share
an account.

--read-only answers 405 to every request except GET and HEAD and hides
the controls that change state. It also refuses the two read POSTs
(the SQL query editor and dashboard widget queries).

The server listens on 127.0.0.1:8080. CLAVESA_ADDR changes it: ":8765"
is 127.0.0.1:8765; only an explicit host ("0.0.0.0:8080", a LAN IP)
listens on another interface. The server answers only to the Host names
localhost, 127.0.0.1, [::1], the hosts of CLAVESA_UI_ALLOWED_ORIGINS and
an explicit listen host, and takes changes only from its own page.

CLAVESA_ATHENA_OUTPUT=s3://<bucket>/<prefix>/ sends the results of every
Athena query the UI runs to that prefix in place of
s3://<pipeline bucket>/athena-results/. Use it when your role may read
only its own prefix, so you never read other people's past results. The
role needs s3:PutObject, GetObject, ListBucket and GetBucketLocation on
that prefix. With --workspaces it applies to every workspace. A hosted
tree copy keeps its workgroup's location, and its queries fail while the
setting is set.

Examples:
  clavesa ui
  clavesa ui --workspace /path/to/project
  clavesa ui --no-browser
  clavesa ui --workspaces ~/clavesa-workspaces --read-only`,
		RunE: func(cmd *cobra.Command, args []string) error {
			// Check CLAVESA_ATHENA_OUTPUT at startup, so a bad value fails
			// before the first query.
			if _, err := observability.AthenaOutputLocation(""); err != nil {
				return err
			}
			addr, err := resolveUIAddr(os.Getenv("CLAVESA_ADDR"))
			if err != nil {
				return err
			}
			if embeddedUI == nil {
				return fmt.Errorf("embedded UI not available")
			}
			static, err := fs.Sub(embeddedUI, "dist")
			if err != nil {
				return fmt.Errorf("embed: %w", err)
			}
			if workspacesDir != "" {
				if w, _ := cmd.Flags().GetString("workspace"); w != "" {
					return fmt.Errorf("--workspace and --workspaces cannot be used together")
				}
				return runMultiUI(cmd, addr, workspacesDir, static, readOnly, noBrowser)
			}
			return runLocalUI(cmd, addr, static, readOnly, noBrowser)
		},
	}

	cmd.Flags().BoolVar(&noBrowser, "no-browser", false, "do not open the browser automatically")
	cmd.Flags().StringVar(&workspacesDir, "workspaces", "", "serve every workspace directly under this directory (multi-workspace mode)")
	cmd.Flags().BoolVar(&readOnly, "read-only", false, "answer 405 to every method except GET and HEAD, and hide the controls that change state")

	return cmd
}

// runLocalUI is `clavesa ui` for one workspace: the API at /api/, the SPA
// at /. The Spark warmup, Docker sweeps, notebook pool and the self-restart
// on an AWS profile change live here only, not in BuildWorkspaceMux.
func runLocalUI(cmd *cobra.Command, addr string, static fs.FS, readOnly, noBrowser bool) error {
	workspace, err := resolveWorkspace(cmd)
	if err != nil {
		return err
	}
	workspace, err = filepath.Abs(workspace)
	if err != nil {
		return fmt.Errorf("resolve workspace: %w", err)
	}

	// resolveWorkspace (above) has already applied the workspace's
	// persisted AWS profile to AWS_PROFILE, so the AWS clients built below
	// and the AWS_PROFILE forwarded into the runner (service/run.go) agree
	// on one profile.

	// Sweep leftovers from a prior SIGKILL'd session before the shared
	// constructor's lazy pieces can spawn fresh ones: warm Spark workers;
	// the stale metastore container that would otherwise keep holding the
	// Derby DB lock and block a fresh EnsureMetastore; and orphaned
	// per-workspace metastore networks left by pre-shared-network clavesa
	// versions (GH #42).
	observability.SweepWarmWorkers(workspace)
	observability.SweepMetastores(workspace)
	observability.SweepLegacyMetastoreNetworks()

	// Shared CLI service constructor — the same fully-wired stack every
	// command gets. The ui command's extras layer on top below: the STS
	// identity probe, the notebook REPL pool, the eager Spark warmup, and
	// the self-restart hook.
	deps, err := newServiceDeps(cmd)
	if err != nil {
		return err
	}
	clients := deps.full.Clients
	if clients.Err != nil {
		fmt.Fprintf(os.Stderr, "clavesa: AWS config unavailable (local-only mode): %v\n", clients.Err)
	}
	awsIdentity := ui.ProbeAWSIdentity(context.Background(), clients, "")

	// Eager Spark warmup: the Catalog landing page itself doesn't fire a
	// Spark query, so without this the runtime indicator stays "idle"
	// until the user clicks into a table — at which point Spark starts a
	// ~30s cold boot exactly when they wanted data. Gated on the workspace
	// being initialized; otherwise the runner image doesn't exist.
	//
	// Ensure the workspace runner image before warming (a pruned
	// `<image>:latest` tag would make every Spark-backed surface 500).
	// Runs in the background so a cold build doesn't block `ui` startup.
	if m, _ := wspkg.Load(workspace); m != nil {
		wsName := m.Name
		warmQuery := deps.warm
		go func() {
			if _, err := wspkg.EnsureLocalRunnerImage(workspace); err != nil {
				fmt.Fprintf(os.Stderr,
					"clavesa: local Spark is unavailable — could not prepare the runner image: %v\n"+
						"  Table preview, /query, and column profiles need it. Run `make build-runner` (dev) or re-run `clavesa workspace init`.\n",
					err)
				return
			}
			// Warm the worker for the workspace's *active* warehouse
			// (ADR-024). A cloud warehouse on an undeployed shell logs the
			// actionable error and skips.
			warehouseURI, whErr := wspkg.WarehouseURI(workspace)
			if whErr != nil {
				fmt.Fprintf(os.Stderr, "clavesa: skipping Spark warmup: %v\n", whErr)
				return
			}
			// Bring up the shared local Derby metastore before the first
			// query so the warm worker connects to it as a client rather
			// than racing to create it. Cloud warehouses use Glue — skip.
			if wspkg.LoadWarehouse(workspace) == wspkg.WarehouseLocal {
				if _, err := observability.EnsureMetastore(context.Background(), workspace, wsName); err != nil {
					fmt.Fprintf(os.Stderr,
						"clavesa: shared local metastore unavailable (queries fall back to embedded Derby): %v\n", err)
				}
			}
			warmQuery.Warmup(context.Background(), warehouseURI)
		}()
	}

	// Per-notebook REPL pool — shares the warm container's Spark Connect
	// plugin via per-notebook session_ids. The one Service seam beyond the
	// shared constructor's set — an explicit ui-only addition.
	deps.full.Svc = deps.svc.WithNotebookRunner(observability.NewNotebookSessionRunner(deps.warm))

	// Self-restart hook for PUT /workspace/aws-profile: the AWS SDK clients
	// are built once above and can't be hot-swapped, so a profile change
	// re-execs the process. syscall.Exec keeps the PID, fds, and terminal —
	// the browser just reloads once the server is back.
	restartFn := func() {
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintf(os.Stderr, "clavesa: cannot locate own binary to restart: %v\n", err)
			return
		}
		// Brief pause so the HTTP response flushes before the process
		// image is replaced.
		time.Sleep(250 * time.Millisecond)
		if err := syscall.Exec(exe, os.Args, os.Environ()); err != nil {
			fmt.Fprintf(os.Stderr, "clavesa: self-restart failed: %v\n", err)
		}
	}

	// API mux — all backend routes mount under /api/* so the SPA at / is
	// free to use any path without colliding with the backend.
	apiHandler := ui.BuildWorkspaceMux(ui.WorkspaceDeps{
		Deps:        deps.full,
		AWSIdentity: awsIdentity,
		Restart:     restartFn,
		ReadOnly:    readOnly,
	})
	mux := http.NewServeMux()
	mux.Handle("/api/", http.StripPrefix("/api", apiHandler))
	zone, _ := wspkg.TimeZone(workspace)
	cfg := ui.RuntimeConfig{Mode: "local", Basename: "", APIBase: "/api", ReadOnly: readOnly, TimeZone: zone}
	mux.Handle("/", ui.SPAHandler(static, func(*http.Request) ui.RuntimeConfig { return cfg }))
	var handler http.Handler = mux
	if readOnly {
		handler = ui.ReadOnlyGuard(mux)
	}

	suffix := ""
	if readOnly {
		suffix = ", read-only"
	}
	fmt.Printf("clavesa listening on %s, open %s (workspace: %s%s)\n", addr, uiURL(addr), workspace, suffix)

	// Graceful shutdown: runCloseables stops what newServiceDeps
	// registered (warm query workers, transpile sidecar); the shared Derby
	// metastore is stopped explicitly so it does not keep holding the
	// workspace's Derby lock after `clavesa ui` exits (#21).
	return serveUI(addr, handler, noBrowser, func() {
		runCloseables(cmd)
		observability.StopMetastore(workspace)
	})
}

// runMultiUI is `clavesa ui --workspaces <dir>` (ADR-032): one server over
// every workspace under dir. Each workspace's service stack and mux are
// built on its first request and cached. No Spark warmup, no Docker
// sweeps, no notebook pool and no self-restart: those belong to the
// one-workspace local command.
func runMultiUI(cmd *cobra.Command, addr, dir string, static fs.FS, readOnly, noBrowser bool) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("resolve --workspaces: %w", err)
	}
	entries, err := ui.DiscoverWorkspaces(dir)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return fmt.Errorf("no workspaces under %s (a workspace is a directory with a clavesa.json)", dir)
	}
	// The served workspaces read each other's tables (kind=workspace
	// sources) and see who reads theirs through the same root, unless
	// the user named another one (ADR-046 point 7).
	if os.Getenv(workspace.WorkspacesRootEnv) == "" {
		_ = os.Setenv(workspace.WorkspacesRootEnv, dir)
	}

	var (
		mu    sync.Mutex
		built []*wsdeps.Deps
	)
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	factory := func(e ui.WorkspaceEntry) (http.Handler, error) {
		profile := wspkg.LoadAWSProfile(e.Path)
		d := wsdeps.New(ctx, e.Path, wsdeps.Options{AWSProfile: profile})
		mu.Lock()
		built = append(built, d)
		mu.Unlock()
		return ui.BuildWorkspaceMux(ui.WorkspaceDeps{
			Deps:        d,
			AWSIdentity: ui.ProbeAWSIdentity(ctx, d.Clients, profile),
			ReadOnly:    readOnly,
		}), nil
	}
	var handler http.Handler = ui.NewMultiRouter(entries, factory, static, readOnly)
	if readOnly {
		handler = ui.ReadOnlyGuard(handler)
	}

	suffix := ""
	if readOnly {
		suffix = ", read-only"
	}
	fmt.Printf("clavesa listening on %s, open %s (%d workspaces under %s%s)\n", addr, uiURL(addr), len(entries), dir, suffix)
	for _, e := range entries {
		fmt.Printf("  /w/%s/  %s (%s)\n", e.Slug, e.Name, e.Kind)
	}

	return serveUI(addr, handler, noBrowser, func() {
		mu.Lock()
		defer mu.Unlock()
		for _, d := range built {
			d.Close()
			observability.StopMetastore(d.Workspace)
		}
	})
}

// defaultUIAddr is where `clavesa ui` listens when CLAVESA_ADDR is unset:
// the loopback interface only, so no other machine on the network can
// reach the local UI and its credentials.
const defaultUIAddr = "127.0.0.1:8080"

// resolveUIAddr turns CLAVESA_ADDR into the address to listen on. Unset
// is 127.0.0.1:8080. An empty host (":8765", the form the scripts and
// docs use) is 127.0.0.1 too. Only an explicit host (0.0.0.0:8080, a LAN
// IP, a name) listens elsewhere.
func resolveUIAddr(env string) (string, error) {
	env = strings.TrimSpace(env)
	if env == "" {
		return defaultUIAddr, nil
	}
	host, port, err := net.SplitHostPort(env)
	if err != nil {
		return "", fmt.Errorf("CLAVESA_ADDR %q: want host:port or :port (%v)", env, err)
	}
	if port == "" {
		return "", fmt.Errorf("CLAVESA_ADDR %q: no port", env)
	}
	if host == "" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port), nil
}

// uiURL is the URL to open in the browser and to print for addr. An
// unspecified host (0.0.0.0, ::) is reached at localhost.
func uiURL(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr + "/"
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "localhost"
	}
	return "http://" + net.JoinHostPort(host, port) + "/"
}

// listenHost is the host of addr when it is not a loopback host: the
// one extra name the Host check of the guard accepts.
func listenHost(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "localhost" {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return ""
	}
	return host
}

// localUIHandler is the handler serveUI serves: every route of both
// modes behind the same-origin guard. It refuses a request whose Host is
// not a name of this server (DNS rebinding), and a write from a page of
// another site. CLAVESA_UI_ALLOWED_ORIGINS adds origins (make dev's Vite
// server); addr adds its host when it is not a loopback host.
func localUIHandler(handler http.Handler, addr string) http.Handler {
	return ui.SameOriginGuard(handler, ui.AllowedOriginsFromEnv(), listenHost(addr))
}

// serveUI runs the HTTP server until it fails or SIGINT/SIGTERM arrives,
// then calls shutdown.
func serveUI(addr string, handler http.Handler, noBrowser bool, shutdown func()) error {
	if !noBrowser {
		go openBrowser(uiURL(addr))
	}
	srv := &http.Server{Addr: addr, Handler: localUIHandler(handler, addr)}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()

	select {
	case err := <-serveErr:
		shutdown()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-sigCh:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		shutdown()
		return nil
	}
}

func openBrowser(u string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", u)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", u)
	default:
		cmd = exec.Command("xdg-open", u)
	}
	_ = cmd.Start()
}
