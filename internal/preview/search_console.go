package preview

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/vesahyp/clavesa/internal/credentials"
	"github.com/vesahyp/clavesa/internal/graph"
	"github.com/vesahyp/clavesa/internal/runner"
	"github.com/vesahyp/clavesa/internal/sources"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// searchConsolePreviewScript runs the runner's own search_console module
// in preview mode (the last PREVIEW_DAYS days, no watermark), so preview
// and `pipeline run` read Google the same way. The descriptor arrives on
// stdin; the rows go to stdout as one JSON array.
const searchConsolePreviewScript = `
import datetime, json, sys
import search_console as g
d = json.load(sys.stdin)
limit = int(sys.argv[1])
def resolve(ref):
    if ref.startswith("arn:aws:secretsmanager:"):
        import boto3
        r = boto3.client("secretsmanager", region_name=ref.split(":")[3]).get_secret_value(SecretId=ref)
        return r.get("SecretString") or r["SecretBinary"].decode("utf-8")
    return g._default_resolver(ref)
try:
    rows, _ = g.fetch(d, None, datetime.datetime.now(datetime.timezone.utc).date(), resolve_secret=resolve, preview=True)
except Exception as e:
    print(str(e), file=sys.stderr)
    sys.exit(1)
print(json.dumps(rows[:limit], default=str))
`

// SearchConsoleSchema is the table a search-console source returns
// (runner/search_console.py COLUMNS).
var SearchConsoleSchema = []graph.Column{
	{Name: "date", Type: "date", Nullable: false},
	{Name: "grain", Type: "string", Nullable: false},
	{Name: "query", Type: "string", Nullable: true},
	{Name: "page", Type: "string", Nullable: true},
	{Name: "country", Type: "string", Nullable: true},
	{Name: "device", Type: "string", Nullable: true},
	{Name: "clicks", Type: "bigint", Nullable: false},
	{Name: "impressions", Type: "bigint", Nullable: false},
	{Name: "ctr", Type: "double", Nullable: false},
	{Name: "position", Type: "double", Nullable: false},
	{Name: "search_type", Type: "string", Nullable: false},
}

// searchConsoleFetcher is swapped by SetSearchConsoleFetcherForTest.
var searchConsoleFetcher = fetchSearchConsoleDocker

// SetSearchConsoleFetcherForTest replaces the docker fetch; the returned
// func restores it.
func SetSearchConsoleFetcherForTest(f func(ctx context.Context, workspaceRoot string, spec sources.Spec, limit int) ([]map[string]interface{}, error)) func() {
	old := searchConsoleFetcher
	searchConsoleFetcher = f
	return func() { searchConsoleFetcher = old }
}

// FetchSearchConsoleRows previews a kind=search-console source: up to
// limit rows of its last 7 days, fetched in a one-off runner container.
func FetchSearchConsoleRows(ctx context.Context, workspaceRoot string, spec sources.Spec, limit int) ([]map[string]interface{}, error) {
	return searchConsoleFetcher(ctx, workspaceRoot, spec, limit)
}

// SearchConsoleDockerArgs builds the docker run arguments (without the
// image's command) for a search-console fetch: the credentials dir
// mounted read-only at its host path, the env var of an env: secret, the
// host's AWS credentials for an arn: secret, and CLAVESA_GOOGLE_ENDPOINT.
func SearchConsoleDockerArgs(ctx context.Context, workspaceRoot string, descriptor map[string]any) ([]string, error) {
	args := []string{"run", "--rm", "-i", "--entrypoint", "python", "-w", "/var/task"}
	credsDir := filepath.Join(workspaceRoot, filepath.FromSlash(credentials.RelDir))
	if st, err := os.Stat(credsDir); err == nil && st.IsDir() {
		args = append(args, "-v", credsDir+":"+credsDir+":ro")
	}
	cred, _ := descriptor["credentials"].(map[string]any)
	secret, _ := cred["secret"].(string)
	switch {
	case strings.HasPrefix(secret, "env:"):
		name := strings.TrimPrefix(secret, "env:")
		v, ok := os.LookupEnv(name)
		if !ok {
			return nil, fmt.Errorf("credential references env var %q which is not set in the current shell", name)
		}
		args = append(args, "-e", name+"="+v)
	case strings.HasPrefix(secret, "arn:aws:secretsmanager:"):
		args = append(args, runner.AWSEnvDockerArgs(ctx, workspace.AWSConfigOptions(ctx, workspaceRoot)...)...)
	}
	if v := os.Getenv("CLAVESA_GOOGLE_ENDPOINT"); v != "" {
		args = append(args, "-e", "CLAVESA_GOOGLE_ENDPOINT="+v)
	}
	return args, nil
}

func fetchSearchConsoleDocker(ctx context.Context, workspaceRoot string, spec sources.Spec, limit int) ([]map[string]interface{}, error) {
	if spec.Credentials == "" {
		return nil, fmt.Errorf("source %q has no credentials", spec.Name)
	}
	cred, err := credentials.New(workspaceRoot).Get(spec.Credentials)
	if err != nil {
		return nil, fmt.Errorf("source %q references credential %q which is not registered", spec.Name, spec.Credentials)
	}
	descriptor := sources.SearchConsoleDescriptor(spec, credentials.LocalRunnerDescriptor(workspaceRoot, cred))
	args, err := SearchConsoleDockerArgs(ctx, workspaceRoot, descriptor)
	if err != nil {
		return nil, err
	}
	image := workspace.LocalRunnerImageTag(workspaceRoot)
	if _, err := workspace.Load(workspaceRoot); err == nil {
		ensured, err := workspace.EnsureLocalRunnerImage(workspaceRoot)
		if err != nil {
			return nil, fmt.Errorf("ensure runner image: %w", err)
		}
		image = ensured
	}
	if limit <= 0 {
		limit = previewMaxLimit
	}
	args = append(args, image, "-c", searchConsolePreviewScript, fmt.Sprint(limit))
	in, err := json.Marshal(descriptor)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = strings.NewReader(string(in))
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(stderr.String())
		if i := strings.LastIndex(msg, "\n"); i >= 0 {
			msg = msg[i+1:]
		}
		if msg == "" {
			return nil, fmt.Errorf("search console preview: %w", err)
		}
		return nil, errors.New(msg)
	}
	var rows []map[string]interface{}
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(out))), &rows); err != nil {
		return nil, fmt.Errorf("search console preview: parse rows: %w", err)
	}
	return rows, nil
}
