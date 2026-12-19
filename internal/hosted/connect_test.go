package hosted

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"

	"github.com/vesahyp/clavesa/internal/service"
)

func (m *memObjects) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objs, aws.ToString(in.Key))
	return &s3.DeleteObjectOutput{}, nil
}

// fakeParams is SSM with one parameter, or none.
type fakeParams struct{ value string }

func (f fakeParams) GetParameter(_ context.Context, in *ssm.GetParameterInput, _ ...func(*ssm.Options)) (*ssm.GetParameterOutput, error) {
	if f.value == "" {
		return nil, &ssmtypes.ParameterNotFound{}
	}
	return &ssm.GetParameterOutput{Parameter: &ssmtypes.Parameter{Name: in.Name, Value: aws.String(f.value)}}, nil
}

// fakeSecrets is Secrets Manager as the hosted connect sees it: it has
// CreateSecret only, so a call to PutSecretValue would not compile
// (ADR-044: the role cannot write over a secret).
type fakeSecrets struct {
	mu      sync.Mutex
	values  map[string]string
	tags    map[string][]smtypes.Tag
	creates int
	exists  int
}

var _ service.SecretCreator = (*fakeSecrets)(nil)

func newFakeSecrets() *fakeSecrets {
	return &fakeSecrets{values: map[string]string{}, tags: map[string][]smtypes.Tag{}}
}

func secretARN(name string) string {
	return "arn:aws:secretsmanager:eu-north-1:111122223333:secret:" + name + "-AbCdEf"
}

func (f *fakeSecrets) CreateSecret(_ context.Context, in *secretsmanager.CreateSecretInput, _ ...func(*secretsmanager.Options)) (*secretsmanager.CreateSecretOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := aws.ToString(in.Name)
	if _, ok := f.values[n]; ok {
		f.exists++
		return nil, &smtypes.ResourceExistsException{}
	}
	f.creates++
	f.values[n] = aws.ToString(in.SecretString)
	f.tags[n] = in.Tags
	return &secretsmanager.CreateSecretOutput{ARN: aws.String(secretARN(n))}, nil
}

const (
	testClientSecret = "test-client-secret-xyz"
	testRefresh      = "1//test-refresh-token-abc"
	testCode         = "4/test-auth-code-def"
	testUIDomain     = "ui.example.test"
)

// connectRig is a hosted server with the connect over in-memory fakes,
// driven through the Lambda's own entry (the guard, the route table).
type connectRig struct {
	t        *testing.T
	s        *Server
	data     *memObjects
	secrets  *fakeSecrets
	now      time.Time
	logs     []string
	exchange func(ctx context.Context, c service.GoogleClient, redirectURI, verifier, code string) (string, error)
	gotVerif string
}

func newConnectRig(t *testing.T) *connectRig {
	t.Helper()
	reg, err := ParseRegistry([]byte(testRegistry)) // web-traffic and smoke2
	if err != nil {
		t.Fatal(err)
	}
	r := &connectRig{t: t, data: newMemObjects(), secrets: newFakeSecrets(), now: time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)}
	op := &fakeOpener{ws: &Workspace{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })}}
	r.s = NewServer(reg, service.HostedWellKnown{}, newMemStore(), op)
	r.s.RequireViewer = true
	r.s.Now = func() time.Time { return r.now }
	r.s.Logf = func(format string, args ...any) { r.logs = append(r.logs, fmt.Sprintf(format, args...)) }
	r.exchange = func(_ context.Context, c service.GoogleClient, redirectURI, verifier, code string) (string, error) {
		if c.ID != "cid.apps.googleusercontent.com" || c.Secret != testClientSecret {
			return "", fmt.Errorf("wrong client")
		}
		if redirectURI != "https://"+testUIDomain+ConnectCallbackPath {
			return "", fmt.Errorf("redirect_uri %s", redirectURI)
		}
		if code != testCode {
			return "", fmt.Errorf("token exchange: status 400 (invalid_grant)")
		}
		r.gotVerif = verifier
		return testRefresh, nil
	}
	r.s.Connect = &GoogleConnect{
		Objects: r.data, Bucket: "data", Secrets: r.secrets,
		Params:    fakeParams{value: `{"client_id":"cid.apps.googleusercontent.com","client_secret":"` + testClientSecret + `"}`},
		Parameter: "/clavesa-ui/google-connect", UIDomain: testUIDomain,
		Exchange: func(ctx context.Context, c service.GoogleClient, redirectURI, verifier, code string) (string, error) {
			return r.exchange(ctx, c, redirectURI, verifier, code)
		},
	}
	return r
}

type person struct {
	sub, email, groups string
	authAgo            time.Duration
}

var (
	vesa  = person{sub: "sub-vesa", email: "vesa@example.test", groups: "[ws-smoke2]", authAgo: time.Minute}
	other = person{sub: "sub-other", email: "other@example.test", groups: "[all]", authAgo: time.Minute}
)

// call sends one request through Invoke; who nil sends no JWT.
func (r *connectRig) call(method, path, body string, who *person, headers map[string]string) (int, map[string]any) {
	r.t.Helper()
	raw, q, _ := strings.Cut(path, "?")
	ev := events.APIGatewayV2HTTPRequest{
		Version: "2.0", RawPath: raw, RawQueryString: q, Body: body, Headers: headers,
		RequestContext: events.APIGatewayV2HTTPRequestContext{
			HTTP: events.APIGatewayV2HTTPRequestContextHTTPDescription{Method: method, Path: raw},
		},
	}
	if who != nil {
		ev.RequestContext.Authorizer = &events.APIGatewayV2HTTPRequestContextAuthorizerDescription{
			JWT: &events.APIGatewayV2HTTPRequestContextAuthorizerJWTDescription{Claims: map[string]string{
				"sub": who.sub, "email": who.email, "cognito:groups": who.groups,
				"auth_time": strconv.FormatInt(r.now.Add(-who.authAgo).Unix(), 10),
			}},
		}
	}
	b, _ := json.Marshal(ev)
	out, err := r.s.Invoke(context.Background(), b)
	if err != nil {
		r.t.Fatal(err)
	}
	res := out.(events.APIGatewayV2HTTPResponse)
	var m map[string]any
	_ = json.Unmarshal([]byte(res.Body), &m)
	return res.StatusCode, m
}

var uiOrigin = map[string]string{"origin": "https://" + testUIDomain}

func (r *connectRig) start(who *person, ws, name string) (int, map[string]any) {
	return r.call(http.MethodPost, "/w/"+ws+"/api/connect/google/start", `{"name":"`+name+`"}`, who, uiOrigin)
}

// startOK starts a connect for vesa on smoke2 and returns its state.
func (r *connectRig) startOK(name string) string {
	r.t.Helper()
	code, body := r.start(&vesa, "smoke2", name)
	if code != http.StatusOK {
		r.t.Fatalf("start: %d %v", code, body)
	}
	u, err := url.Parse(body["auth_url"].(string))
	if err != nil {
		r.t.Fatal(err)
	}
	return u.Query().Get("state")
}

func (r *connectRig) callback(who *person, query string) (int, map[string]any) {
	return r.call(http.MethodGet, "/api/connect/google/callback?"+query, "", who, nil)
}

// noSecretsIn fails when s holds the token, the code, the client secret
// or the verifier.
func (r *connectRig) noSecretsIn(what, s string) {
	r.t.Helper()
	for _, secret := range []string{testRefresh, testCode, testClientSecret, r.gotVerif} {
		if secret != "" && strings.Contains(s, secret) {
			r.t.Errorf("%s holds a secret (%q): %s", what, secret, s)
		}
	}
}

func TestConnectStart(t *testing.T) {
	r := newConnectRig(t)
	state := r.startOK("gsc")
	data, ok := r.data.objs[pendingKey(state)]
	if !ok {
		t.Fatalf("no pending record at %s (%v)", pendingKey(state), r.data.keys(""))
	}
	var p connectPending
	if err := json.Unmarshal(data, &p); err != nil {
		t.Fatal(err)
	}
	if p.Workspace != "smoke2" || p.Credential != "gsc" || p.User != vesa.sub || p.Who != vesa.email ||
		len(p.Verifier) < 43 || !p.Created.Equal(r.now) {
		t.Errorf("pending record %+v", p)
	}
	// The consent URL: Google's, with the hosted redirect and PKCE.
	_, body := r.start(&vesa, "smoke2", "gsc")
	u, _ := url.Parse(body["auth_url"].(string))
	q := u.Query()
	if u.Host != "accounts.google.com" || q.Get("redirect_uri") != "https://"+testUIDomain+"/connect/google/callback" ||
		q.Get("code_challenge_method") != "S256" || q.Get("access_type") != "offline" || q.Get("client_id") != "cid.apps.googleusercontent.com" {
		t.Errorf("auth_url %s", u)
	}
	if strings.Contains(u.String(), testClientSecret) {
		t.Error("auth_url holds the client secret")
	}
	for _, l := range r.logs {
		r.noSecretsIn("log", l)
		if strings.Contains(l, p.Verifier) {
			t.Errorf("log holds the verifier: %s", l)
		}
	}
}

func TestConnectStart_Refusals(t *testing.T) {
	stale := vesa
	stale.authAgo = ConnectFreshSignIn + time.Second
	future := vesa
	future.authAgo = -10 * time.Minute
	noAuthTime := vesa
	for _, tc := range []struct {
		name    string
		method  string
		path    string
		body    string
		who     *person
		headers map[string]string
		want    int
		reauth  bool
		noTime  bool
	}{
		// RequireViewer answers 404 before the connect runs.
		{name: "no viewer", who: nil, want: http.StatusNotFound},
		{name: "no access to the workspace", path: "/w/web-traffic/api/connect/google/start", who: &vesa, want: http.StatusNotFound},
		{name: "unknown workspace", path: "/w/nope/api/connect/google/start", who: &other, want: http.StatusNotFound},
		{name: "no origin", who: &vesa, headers: map[string]string{}, want: http.StatusForbidden},
		{name: "other origin", who: &vesa, headers: map[string]string{"origin": "https://evil.example"}, want: http.StatusForbidden},
		{name: "http origin", who: &vesa, headers: map[string]string{"origin": "http://" + testUIDomain}, want: http.StatusForbidden},
		{name: "stale sign-in", who: &stale, want: http.StatusForbidden, reauth: true},
		{name: "sign-in in the future", who: &future, want: http.StatusForbidden, reauth: true},
		{name: "no auth_time", who: &noAuthTime, noTime: true, want: http.StatusForbidden, reauth: true},
		{name: "bad name", who: &vesa, body: `{"name":"../x"}`, want: http.StatusBadRequest},
		{name: "no body", who: &vesa, body: `nope`, want: http.StatusBadRequest},
		{name: "GET", method: http.MethodGet, who: &vesa, want: http.StatusMethodNotAllowed},
		{name: "PUT (the guard)", method: http.MethodPut, who: &vesa, want: http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newConnectRig(t)
			if tc.method == "" {
				tc.method = http.MethodPost
			}
			if tc.path == "" {
				tc.path = "/w/smoke2/api/connect/google/start"
			}
			if tc.body == "" {
				tc.body = `{"name":"gsc"}`
			}
			if tc.headers == nil {
				tc.headers = uiOrigin
			}
			var code int
			var body map[string]any
			if tc.noTime {
				// A token with no auth_time claim at all.
				b, _ := json.Marshal(events.APIGatewayV2HTTPRequest{
					Version: "2.0", RawPath: tc.path, Body: tc.body, Headers: tc.headers,
					RequestContext: events.APIGatewayV2HTTPRequestContext{
						HTTP: events.APIGatewayV2HTTPRequestContextHTTPDescription{Method: tc.method, Path: tc.path},
						Authorizer: &events.APIGatewayV2HTTPRequestContextAuthorizerDescription{
							JWT: &events.APIGatewayV2HTTPRequestContextAuthorizerJWTDescription{Claims: map[string]string{
								"sub": vesa.sub, "cognito:groups": vesa.groups}},
						},
					},
				})
				out, err := r.s.Invoke(context.Background(), b)
				if err != nil {
					t.Fatal(err)
				}
				res := out.(events.APIGatewayV2HTTPResponse)
				code = res.StatusCode
				_ = json.Unmarshal([]byte(res.Body), &body)
			} else {
				code, body = r.call(tc.method, tc.path, tc.body, tc.who, tc.headers)
			}
			if code != tc.want {
				t.Errorf("status %d, want %d (%v)", code, tc.want, body)
			}
			if tc.reauth && body["reauth"] != true {
				t.Errorf("no reauth flag: %v", body)
			}
			if keys := r.data.keys(connectPendingPrefix); len(keys) != 0 {
				t.Errorf("a refused start stored %v", keys)
			}
		})
	}
}

func TestConnect_NotConfigured(t *testing.T) {
	r := newConnectRig(t)
	if code, body := r.call(http.MethodGet, "/api/connect/google", "", &vesa, nil); code != 200 || body["configured"] != true {
		t.Errorf("configured: %d %v", code, body)
	}
	// The parameter is gone: the routes answer 404 "not configured".
	r.s.Connect.Params = fakeParams{}
	if code, body := r.start(&vesa, "smoke2", "gsc"); code != http.StatusNotFound || !strings.Contains(fmt.Sprint(body["error"]), "not configured") {
		t.Errorf("start without the parameter: %d %v", code, body)
	}
	// No connect at all (the Lambda has no GOOGLE_CONNECT_PARAMETER).
	r.s.Connect = nil
	if code, body := r.call(http.MethodGet, "/api/connect/google", "", &vesa, nil); code != 200 || body["configured"] != false {
		t.Errorf("configured: %d %v", code, body)
	}
	if code, _ := r.start(&vesa, "smoke2", "gsc"); code != http.StatusNotFound {
		t.Errorf("start: %d, want 404", code)
	}
	if code, _ := r.callback(&vesa, "state=abcdefghijklmnopqrstuvwx&code=x"); code != http.StatusNotFound {
		t.Errorf("callback: %d, want 404", code)
	}
}

func TestConnectCallback_Success(t *testing.T) {
	r := newConnectRig(t)
	state := r.startOK("gsc")
	var pending connectPending
	_ = json.Unmarshal(r.data.objs[pendingKey(state)], &pending)
	r.now = r.now.Add(3 * time.Minute)

	code, body := r.callback(&vesa, "state="+state+"&code="+url.QueryEscape(testCode)+"&scope=x")
	if code != http.StatusOK {
		t.Fatalf("callback: %d %v", code, body)
	}
	if r.gotVerif != pending.Verifier {
		t.Error("the exchange did not get the pending record's verifier")
	}
	name := "clavesa/connect/smoke2/gsc"
	var stored map[string]string
	if err := json.Unmarshal([]byte(r.secrets.values[name]), &stored); err != nil {
		t.Fatalf("secret %s: %v (%v)", name, err, r.secrets.values)
	}
	if stored["refresh_token"] != testRefresh || stored["client_id"] != "cid.apps.googleusercontent.com" || stored["client_secret"] != testClientSecret {
		t.Errorf("secret value %v", stored)
	}
	if len(r.secrets.tags[name]) != 2 {
		t.Errorf("tags %v", r.secrets.tags[name])
	}
	arn := secretARN(name)
	if body["secret_arn"] != arn || body["workspace"] != "smoke2" || body["credential"] != "gsc" {
		t.Errorf("answer %v", body)
	}
	cmds, _ := body["commands"].([]any)
	if len(cmds) != 2 || cmds[0] != "clavesa credential register gsc --kind google-oauth --secret "+arn ||
		!strings.HasPrefix(fmt.Sprint(cmds[1]), "clavesa source add gsc --kind search-console --site-url ") {
		t.Errorf("commands %v", cmds)
	}
	if _, ok := r.data.objs[pendingKey(state)]; ok {
		t.Error("the pending record is still there")
	}
	audit := string(r.data.objs["connect/audit/2026-12-16.jsonl"])
	var line ConnectAudit
	if err := json.Unmarshal([]byte(strings.TrimSpace(audit)), &line); err != nil {
		t.Fatalf("audit %q: %v", audit, err)
	}
	if line.Who != vesa.email || line.User != vesa.sub || line.Workspace != "smoke2" || line.Credential != "gsc" || line.SecretARN != arn || line.At == "" {
		t.Errorf("audit line %+v", line)
	}
	r.noSecretsIn("audit", audit)
	r.noSecretsIn("answer", fmt.Sprint(body))
	for _, l := range r.logs {
		r.noSecretsIn("log", l)
	}

	// The state is one-shot.
	if code, _ := r.callback(&vesa, "state="+state+"&code="+url.QueryEscape(testCode)); code != http.StatusBadRequest {
		t.Errorf("second callback: %d, want 400", code)
	}

	// A second connect of the same name is refused with 409: the hosted
	// connect never writes over a secret. The stored value stays, and
	// the refusal writes no audit line.
	before := r.secrets.values[name]
	auditBefore := string(r.data.objs["connect/audit/2026-12-16.jsonl"])
	state2 := r.startOK("gsc")
	code, body = r.callback(&vesa, "state="+state2+"&code="+url.QueryEscape(testCode))
	want := "a secret for credential gsc of workspace smoke2 exists; choose another name or delete it on the Mac"
	if code != http.StatusConflict || body["error"] != want {
		t.Fatalf("second connect: %d %v, want 409 %q", code, body, want)
	}
	if r.secrets.creates != 1 || r.secrets.exists != 1 || r.secrets.values[name] != before {
		t.Errorf("creates %d exists %d, want 1 and 1, value unchanged", r.secrets.creates, r.secrets.exists)
	}
	if got := string(r.data.objs["connect/audit/2026-12-16.jsonl"]); got != auditBefore {
		t.Errorf("the refusal wrote an audit line: %q", got)
	}
	if _, ok := r.data.objs[pendingKey(state2)]; ok {
		t.Error("the refused connect's pending record is still there")
	}
	r.noSecretsIn("409 answer", fmt.Sprint(body))
}

func TestConnectCallback_Refusals(t *testing.T) {
	t.Run("unknown state", func(t *testing.T) {
		r := newConnectRig(t)
		if code, _ := r.callback(&vesa, "state=abcdefghijklmnopqrstuvwxyz012345&code=x"); code != http.StatusBadRequest {
			t.Errorf("%d, want 400", code)
		}
	})
	t.Run("malformed state", func(t *testing.T) {
		r := newConnectRig(t)
		if code, _ := r.callback(&vesa, "state=../../summaries/x&code=x"); code != http.StatusBadRequest {
			t.Errorf("%d, want 400", code)
		}
	})
	t.Run("expired", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		r.now = r.now.Add(ConnectPendingTTL + time.Second)
		if code, _ := r.callback(&vesa, "state="+state+"&code="+testCode); code != http.StatusBadRequest {
			t.Errorf("%d, want 400", code)
		}
		r.noWrite(state)
	})
	t.Run("another person", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		if code, _ := r.callback(&other, "state="+state+"&code="+testCode); code != http.StatusForbidden {
			t.Errorf("%d, want 403", code)
		}
		r.noWrite(state)
	})
	t.Run("no viewer", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		if code, _ := r.callback(nil, "state="+state+"&code="+testCode); code != http.StatusForbidden {
			t.Errorf("%d, want 403", code)
		}
		if len(r.secrets.values) != 0 {
			t.Error("a secret was written")
		}
	})
	t.Run("access denied", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		if code, body := r.callback(&vesa, "state="+state+"&error=access_denied"); code != http.StatusBadRequest || !strings.Contains(fmt.Sprint(body["error"]), "denied") {
			t.Errorf("%d %v, want 400 denied", code, body)
		}
		r.noWrite(state)
	})
	t.Run("exchange error", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		code, body := r.callback(&vesa, "state="+state+"&code=wrong-code")
		if code != http.StatusBadGateway || !strings.Contains(fmt.Sprint(body["error"]), "invalid_grant") {
			t.Errorf("%d %v, want 502 invalid_grant", code, body)
		}
		r.noWrite(state)
		for _, l := range r.logs {
			if strings.Contains(l, "wrong-code") {
				t.Errorf("log holds the code: %s", l)
			}
		}
	})
	t.Run("HEAD", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		if code, _ := r.call(http.MethodHead, "/api/connect/google/callback?state="+state+"&code="+testCode, "", &vesa, nil); code != http.StatusMethodNotAllowed {
			t.Errorf("%d, want 405", code)
		}
		if _, ok := r.data.objs[pendingKey(state)]; !ok {
			t.Error("a HEAD used up the pending record")
		}
		if len(r.secrets.values) != 0 {
			t.Error("a HEAD wrote a secret")
		}
	})
	t.Run("no code", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		if code, _ := r.callback(&vesa, "state="+state); code != http.StatusBadRequest {
			t.Errorf("%d, want 400", code)
		}
		r.noWrite(state)
	})
	t.Run("audit fails", func(t *testing.T) {
		r := newConnectRig(t)
		state := r.startOK("gsc")
		r.s.Connect.Objects = failingPuts{r.data}
		code, body := r.callback(&vesa, "state="+state+"&code="+testCode)
		if code != http.StatusBadGateway || !strings.Contains(fmt.Sprint(body["error"]), "audit") {
			t.Errorf("%d %v, want 502 audit", code, body)
		}
		found := false
		for _, l := range r.logs {
			r.noSecretsIn("log", l)
			found = found || strings.HasPrefix(l, "CONNECT_AUDIT_FAILED")
		}
		if !found {
			t.Errorf("no CONNECT_AUDIT_FAILED line: %v", r.logs)
		}
	})
}

// noWrite: the pending record is gone and nothing was stored.
func (r *connectRig) noWrite(state string) {
	r.t.Helper()
	if _, ok := r.data.objs[pendingKey(state)]; ok {
		r.t.Error("the pending record is still there")
	}
	if len(r.secrets.values) != 0 {
		r.t.Errorf("secrets written: %v", r.secrets.values)
	}
	if keys := r.data.keys(connectAuditPrefix); len(keys) != 0 {
		r.t.Errorf("audit written: %v", keys)
	}
}

// failingPuts refuses every PutObject (the audit line).
type failingPuts struct{ *memObjects }

func (failingPuts) PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return nil, errors.New("access denied")
}

// TestConnect_RouteTable: the connect adds exactly one write to the
// hosted server: POST /w/<ws>/api/connect/google/start. Every other
// non-GET still answers the guard's 405, the callback included.
func TestConnect_RouteTable(t *testing.T) {
	r := newConnectRig(t)
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/connect/google/callback"},
		{http.MethodPost, "/api/connect/google"},
		{http.MethodPost, "/w/smoke2/api/connect/google"},
		{http.MethodPost, "/w/smoke2/api/pipeline/run"},
		{http.MethodDelete, "/w/smoke2/api/connect/google/start"},
	} {
		if code, _ := r.call(tc.method, tc.path, `{"name":"gsc"}`, &vesa, uiOrigin); code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: %d, want 405", tc.method, tc.path, code)
		}
	}
	if code, _ := r.start(&vesa, "smoke2", "gsc"); code != http.StatusOK {
		t.Errorf("start: %d", code)
	}
}

func TestViewerFromClaims_SubAndAuthTime(t *testing.T) {
	v := viewerFromClaims(map[string]string{"sub": "abc", "auth_time": "1765879200"})
	if v.Sub != "abc" || !v.AuthTime.Equal(time.Unix(1765879200, 0)) {
		t.Errorf("%+v", v)
	}
	if v := viewerFromClaims(map[string]string{"auth_time": "1.7658792e+09"}); v.AuthTime.Unix() != 1765879200 {
		t.Errorf("float form: %v", v.AuthTime)
	}
	if v := viewerFromClaims(map[string]string{"auth_time": "soon"}); !v.AuthTime.IsZero() {
		t.Errorf("not a number: %v", v.AuthTime)
	}
}
