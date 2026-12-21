package ui

import (
	"context"
	"github.com/vesahyp/clavesa/internal/dashboardsql"
	"github.com/vesahyp/clavesa/internal/pathutil"
	wspkg "github.com/vesahyp/clavesa/internal/workspace"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/vesahyp/clavesa/internal/api"
	"github.com/vesahyp/clavesa/internal/dataquery"
	"github.com/vesahyp/clavesa/internal/fileops"
	"github.com/vesahyp/clavesa/internal/graph"
	"github.com/vesahyp/clavesa/internal/hclparser"
	"github.com/vesahyp/clavesa/internal/httputil"
	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/pipelinestatus"
	"github.com/vesahyp/clavesa/internal/preview"
	"github.com/vesahyp/clavesa/internal/runtiming"
	tuiservice "github.com/vesahyp/clavesa/internal/service"
	"github.com/vesahyp/clavesa/internal/wsdeps"
)

// WorkspaceDeps is what BuildWorkspaceMux needs for one workspace.
type WorkspaceDeps struct {
	// Deps is the workspace's service stack (wsdeps.New). Its Svc may
	// already carry a notebook runner: `clavesa ui` adds its REPL pool
	// before calling BuildWorkspaceMux; the multi-workspace router does not.
	*wsdeps.Deps
	// AWSIdentity is what GET /runtime/identity reports. Zero value is the
	// local-only answer.
	AWSIdentity api.AWSIdentity
	// Restart is the self-restart hook for PUT /workspace/aws-profile.
	// Nil when the process must not restart itself (multi-workspace mode).
	Restart func()
	// ReadOnly wraps the mux in ReadOnlyGuard.
	ReadOnly bool
	// SummaryOnly marks a hosted local-warehouse workspace served from
	// its published summary (ADR-032); GET /workspace reports it.
	SummaryOnly bool
	// SnapshotAt: the summary-only workspace's snapshot time (ADR-036);
	// GET /workspace reports it.
	SnapshotAt string
}

// BuildWorkspaceMux returns the /api handler set for ONE workspace, with
// routes at their bare paths (/pipeline, /pipelines, /data/…). The caller
// mounts it behind http.StripPrefix: `clavesa ui` at /api/, the
// multi-workspace router at /w/<name>/api/, the hosted Lambda (ADR-032)
// the same way. Every handler constructor is cheap and lazy, so building
// a mux per workspace on first use costs a few allocations.
func BuildWorkspaceMux(d WorkspaceDeps) http.Handler {
	mux := http.NewServeMux()
	registerWorkspaceRoutes(d, mux)
	h := ContainPathParams(d.Workspace, mux)
	if d.ReadOnly {
		return ReadOnlyGuard(h)
	}
	return h
}

// pathParams are the query parameters that name a file or directory of
// the workspace.
var pathParams = []string{"dir", "path"}

// ContainPathParams answers 400 to a request whose dir or path query
// parameter leaves the workspace root (pathutil.Contain: no absolute
// path outside it, no "..", no symlink out). Each handler resolves dir
// again, some through the service; this is the one check that sees every
// route, so a handler that forgets cannot read outside the workspace.
// The hosted Lambda's /proc/self/environ holds AWS keys (2026-11-17
// review: GET /pipeline/script?dir=/proc/self&path=environ).
func ContainPathParams(root string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		dir := root
		if v := q.Get("dir"); v != "" {
			abs, err := pathutil.Contain(root, v)
			if err != nil {
				httputil.WriteError(w, http.StatusBadRequest, "dir must be inside the workspace")
				return
			}
			dir = abs
		}
		for _, k := range pathParams[1:] {
			if v := q.Get(k); v != "" {
				if _, err := pathutil.Contain(dir, v); err != nil {
					httputil.WriteError(w, http.StatusBadRequest, k+" must be inside the workspace")
					return
				}
			}
		}
		// A repeated parameter (dir=a&dir=/proc) must not slip past the
		// check of the first value.
		for _, k := range pathParams {
			if len(q[k]) > 1 {
				httputil.WriteError(w, http.StatusBadRequest, k+" given more than once")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// registerWorkspaceRoutes registers every route of one workspace on r.
// Split from BuildWorkspaceMux so the read-only test can pass a recording
// router and walk the full route table.
func registerWorkspaceRoutes(d WorkspaceDeps, r httputil.Router) {
	workspace := d.Workspace
	svc := d.Svc
	clients := d.Clients
	athenaOutputBucket := clients.AthenaOutputBucket
	s3Client := clients.S3

	fo := fileops.New()
	pipelineHandler := api.New(fo, workspace).
		WithService(svc).
		WithSyncer(svc).
		WithLineage(lineageBridge{svc: svc}).
		WithNodeAdder(nodeAdderBridge{svc: svc}).
		WithExternalTableAttacher(svc).
		WithInputDetacher(svc).
		WithoutColumnTags(d.ReadOnly)
	workspaceHandler := api.NewWorkspaceHandler(workspace).WithService(svc).WithSummaryOnly(d.SummaryOnly).WithSnapshotAt(d.SnapshotAt)
	if d.Restart != nil {
		workspaceHandler = workspaceHandler.WithRestart(d.Restart)
	}
	statusHandler := pipelinestatus.NewHandler(workspace).
		WithResolver(d.Resolver).
		WithLocalRunner(localPipelineRunnerBridge{svc: svc}).
		WithCloudRunner(cloudPipelineRunnerBridge{svc: svc}).
		WithCloudLocalRunner(cloudLocalPipelineRunnerBridge{svc: svc}).
		WithAthenaOutputBucket(athenaOutputBucket).
		WithoutErrorText(d.Clients.HideErrorText)
	// WithQueryService routes /data/query through the shared Service.Query
	// seam (provider dispatch + Spark→Trino transpile on cloud), the same
	// path `clavesa query` uses (ADR-015).
	dataHandler := dataquery.NewHandler(s3Client, clients.Athena, athenaOutputBucket).(*dataquery.Handler).
		WithResolver(d.Resolver).
		WithQueryService(func(ctx context.Context, sql, dir string, maxRows int) (*observability.QueryResult, error) {
			return svc.Query(ctx, sql, tuiservice.QueryOptions{Dir: dir, MaxRows: maxRows})
		}).
		// GET /data/run-timings reads through Service.RunTimings, the same
		// read as `clavesa pipeline timings` (ADR-015).
		WithRunTimingsService(func(ctx context.Context, dir string, limit int, since time.Duration) ([]runtiming.Record, error) {
			return svc.RunTimings(ctx, dir, tuiservice.RunTimingsQuery{Limit: limit, Since: since})
		})
	// nil-safe: the catalog handler renders an empty list in local-only mode.
	var catalogClient api.GlueClient
	if clients.Glue != nil {
		catalogClient = clients.Glue
	}
	// WithS3: the cloud catalog reads each Delta table's real schema from
	// its `_delta_log/`. Pass it only when the client exists, so a typed-nil
	// *s3.Client never reads as non-nil through the interface.
	catalogHandler := api.NewCatalogHandler(catalogClient).WithWorkspace(workspace)
	if s3Client != nil {
		catalogHandler = catalogHandler.WithS3(s3Client)
	}
	// Dashboards: CRUD against the `dashboards` system Delta table; the
	// widget-SQL query rides the same Service.Query seam as /data/query.
	dashboardsHandler := api.NewDashboardsHandler(dashboardStoreBridge{svc: svc}).
		WithHeadlines(dashboardStoreBridge{svc: svc}.Headlines).
		WithMaps(svc.DashboardMap).
		WithQueryService(func(ctx context.Context, sql, dir string, maxRows int) (*observability.QueryResult, error) {
			return svc.Query(ctx, sql, tuiservice.QueryOptions{Dir: dir, MaxRows: maxRows})
		})
	if d.ReadOnly {
		// ADR-034: read-only runs only SQL that a deployed spec holds,
		// from the template translated at deploy when the tree copy has
		// one (the hosted Lambda has no translator); else as on the Mac.
		dashboardsHandler = dashboardsHandler.WithDeployedSQLOnly().
			WithDeployedQuery(func(ctx context.Context, dir, datasetSQL string, params map[string]string, maxRows int) (*observability.QueryResult, error) {
				// Local warehouse: run the authored SparkSQL as on the Mac.
				if wspkg.LoadWarehouse(workspace) != wspkg.WarehouseCloud {
					expanded, err := dashboardsql.ExpandPlaceholders(datasetSQL, params)
					if err != nil {
						return nil, err
					}
					return svc.Query(ctx, expanded, tuiservice.QueryOptions{Dir: dir, MaxRows: maxRows})
				}
				// Cloud: the serving template, from the translation cache
				// that the tree copy ships (the Lambda has no translator).
				tmpl, err := svc.ServingTemplate(ctx, datasetSQL)
				if err != nil {
					return nil, err
				}
				if err := tuiservice.CheckServedSelect(tmpl); err != nil {
					return nil, err
				}
				expanded, err := dashboardsql.ExpandPlaceholders(tmpl, params)
				if err != nil {
					return nil, err
				}
				return svc.Query(ctx, expanded, tuiservice.QueryOptions{Dir: dir, MaxRows: maxRows, Served: true})
			})
	}
	if d.ReadOnly && wspkg.LoadWarehouse(workspace) == wspkg.WarehouseCloud {
		// ADR-037: a segment source is a deployed dataset; read-only runs
		// its template translated at deploy, with no placeholder from the
		// request, as the deployed dashboard query does (ADR-034).
		svc.WithSegmentRows(func(ctx context.Context, ds tuiservice.DashboardDataset) (*observability.QueryResult, error) {
			tmpl, err := svc.ServingTemplate(ctx, ds.SQL)
			if err != nil {
				return nil, err
			}
			if err := tuiservice.CheckServedSelect(tmpl); err != nil {
				return nil, err
			}
			expanded, err := dashboardsql.ExpandPlaceholders(tmpl, map[string]string{})
			if err != nil {
				return nil, err
			}
			return svc.Query(ctx, expanded, tuiservice.QueryOptions{Dir: ds.Dir, MaxRows: tuiservice.SegmentMaxRows, Served: true})
		})
	}
	if d.ReadOnly {
		// ADR-037 point 5: the read-only UI writes no workspace file; the
		// hosted Lambda sets its own store, which still saves.
		svc.WithSegmentsReadOnly()
	}
	segmentsHandler := api.NewSegmentsHandler(svc)
	sourcesHandler := api.NewSourcesHandler(sourceRegistryBridge{svc: svc})
	credentialsHandler := api.NewCredentialsHandler(credentialRegistryBridge{svc: svc})
	notebooksHandler := api.NewNotebooksHandler(notebookRegistryBridge{svc: svc})
	runnerHandler := api.NewRunnerHandler(svc)
	bundleHandler := api.NewBundleHandler(bundleBridge{svc: svc, root: workspace})
	backfillHandler := api.NewBackfillHandler(backfillBridge{svc: svc})
	resetHandler := api.NewResetHandler(svc)
	optimizeHandler := api.NewOptimizeHandler(svc)
	runtimeHandler := api.NewRuntimeHandler(d.Warm, d.AWSIdentity)

	hclParserFunc := func(dir string) (*graph.PipelineGraph, error) {
		g, err := hclparser.Parse(dir)
		if err != nil {
			return nil, err
		}
		return &g, nil
	}
	// Request dirs are checked by ContainPathParams; this resolves them
	// the same way, and an escaping dir resolves to "" (no directory).
	resolveDirFunc := func(dir string) string {
		if dir == "" {
			return dir
		}
		abs, err := pathutil.Contain(workspace, dir)
		if err != nil {
			return ""
		}
		return abs
	}

	pipelineHandler.RegisterRoutes(r)
	workspaceHandler.RegisterRoutes(r)
	if !d.ReadOnly {
		// Column tags name hidden columns: the Mac's own UI only, never the
		// hosted (read-only) one.
		r.HandleFunc("GET /workspace/access", workspaceHandler.GetAccess)
	}
	statusHandler.RegisterRoutes(r)
	catalogHandler.RegisterRoutes(r)
	dashboardsHandler.RegisterRoutes(r)
	segmentsHandler.RegisterRoutes(r)
	sourcesHandler.RegisterRoutes(r)
	credentialsHandler.RegisterRoutes(r)
	notebooksHandler.RegisterRoutes(r)
	runnerHandler.RegisterRoutes(r)
	bundleHandler.RegisterRoutes(r)
	backfillHandler.RegisterRoutes(r)
	resetHandler.RegisterRoutes(r)
	optimizeHandler.RegisterRoutes(r)
	runtimeHandler.RegisterRoutes(r)
	dataHandler.RegisterRoutes(r)
	preview.RegisterRoutes(r, s3Client, hclParserFunc, resolveDirFunc)
}

// postReadRE matches the POST routes allowed in read-only mode, at the
// bare path of a workspace mux, under the local /api/, or under a hosted
// or multi-workspace /w/<name>/api/: a dashboard widget query (ADR-034),
// a segment query and a saved-segment write (ADR-037).
var postReadRE = regexp.MustCompile(`^(/w/[^/]+)?(/api)?/(dashboards/query|segments/query|segments/saved|segments/mapping|segments/notes)$`)

// PostReadRoute is the dashboard query's pattern in the route table.
const PostReadRoute = "POST /dashboards/query"

// PostReadRoutes are the patterns of every POST ReadOnlyGuard lets pass.
var PostReadRoutes = []string{PostReadRoute, "POST /segments/query", "POST /segments/saved", "POST /segments/mapping", "POST /segments/notes"}

// ConnectStartPath matches the one write of the hosted server (ADR-044):
// POST /w/<name>/api/connect/google/start, which stores a Google consent
// in Secrets Manager. Only at the hosted mount point: it is no route of
// a workspace mux, and the hosted server answers it before any
// workspace mux runs.
var ConnectStartPath = regexp.MustCompile(`^/w/[^/]+/api/connect/google/start$`)

// IsPostReadRoute reports whether pattern is one of PostReadRoutes.
func IsPostReadRoute(pattern string) bool {
	for _, p := range PostReadRoutes {
		if p == pattern {
			return true
		}
	}
	return false
}

// ReadOnlyGuard answers 405 to every method except GET and HEAD, with a
// JSON error body and `Allow: GET, HEAD`. It is the server half of
// read-only mode (ADR-032 section 1); the IAM role is the other. Three
// POSTs pass: POST /dashboards/query (ADR-034), which the read-only
// dashboards handler answers only for SQL that is a dataset of a deployed
// dashboard spec (api.DashboardsHandler.WithDeployedSQLOnly); POST
// /segments/query, which runs no SQL from the request (ADR-037); and POST
// /segments/saved, which writes only the saved-segment store. POST
// /data/query stays refused. One more POST passes at the hosted mount
// only: ConnectStartPath (ADR-044).
func ReadOnlyGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead ||
			(r.Method == http.MethodPost && (postReadRE.MatchString(r.URL.Path) || ConnectStartPath.MatchString(r.URL.Path))) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Allow", "GET, HEAD")
		httputil.WriteError(w, http.StatusMethodNotAllowed,
			"read-only: "+r.Method+" "+r.URL.Path+" is not allowed; this server only answers GET and HEAD")
	})
}

// ProbeAWSIdentity resolves the effective AWS account with one
// GetCallerIdentity, so the UI header can show "operating as account X".
// A short timeout keeps a hung credential provider from stalling startup.
// The zero value (Available=false) is the local-only answer.
func ProbeAWSIdentity(ctx context.Context, clients wsdeps.AWSClients, profile string) api.AWSIdentity {
	if clients.Err != nil {
		return api.AWSIdentity{}
	}
	idCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := sts.NewFromConfig(clients.Config).GetCallerIdentity(idCtx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return api.AWSIdentity{}
	}
	if profile == "" {
		profile = os.Getenv("AWS_PROFILE")
	}
	return api.AWSIdentity{
		Available: true,
		AccountID: aws.ToString(out.Account),
		ARN:       aws.ToString(out.Arn),
		Profile:   profile,
	}
}

// RoutePatterns returns every pattern BuildWorkspaceMux registers for d,
// as "METHOD /path". The hosted Lambda's tests walk it (ADR-032).
func RoutePatterns(d WorkspaceDeps) []string {
	rec := newRouteRecorder()
	registerWorkspaceRoutes(d, rec)
	return rec.patterns
}

// routeRecorder is an httputil.Router that registers on a ServeMux and
// remembers every pattern, so a test can walk the route table.
type routeRecorder struct {
	mux      *http.ServeMux
	patterns []string
}

func newRouteRecorder() *routeRecorder { return &routeRecorder{mux: http.NewServeMux()} }

func (r *routeRecorder) Handle(pattern string, h http.Handler) {
	r.patterns = append(r.patterns, pattern)
	r.mux.Handle(pattern, h)
}

func (r *routeRecorder) HandleFunc(pattern string, h func(http.ResponseWriter, *http.Request)) {
	r.patterns = append(r.patterns, pattern)
	r.mux.HandleFunc(pattern, h)
}

// splitPattern splits a ServeMux pattern into its method and path. A
// pattern with no method returns "".
func splitPattern(p string) (method, path string) {
	if m, rest, ok := strings.Cut(p, " "); ok {
		return m, strings.TrimSpace(rest)
	}
	return "", p
}
