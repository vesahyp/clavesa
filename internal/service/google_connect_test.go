package service

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
)

const testClientSecret = "client-secret-xyz"

// fakeGoogleToken is a token endpoint that checks the PKCE verifier
// against the challenge of the last started connect.
type fakeGoogleToken struct {
	mu        sync.Mutex
	challenge string
	forms     []url.Values
	fail      bool
}

func (f *fakeGoogleToken) serve(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		_ = r.ParseForm()
		f.mu.Lock()
		f.forms = append(f.forms, r.PostForm)
		challenge, fail := f.challenge, f.fail
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if fail {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Bad Request"}`))
			return
		}
		sum := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		if base64.RawURLEncoding.EncodeToString(sum[:]) != challenge {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"code_verifier mismatch"}`))
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"at-secret","refresh_token":"rt-secret","expires_in":3599}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("CLAVESA_GOOGLE_ENDPOINT", srv.URL)
	return srv
}

func startConnect(t *testing.T, svc *Service, f *fakeGoogleToken, req GoogleConnectRequest) GoogleConnectStart {
	t.Helper()
	start, err := svc.StartGoogleConnect(req)
	if err != nil {
		t.Fatalf("StartGoogleConnect: %v", err)
	}
	u, err := url.Parse(start.AuthURL)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.challenge = u.Query().Get("code_challenge")
	f.mu.Unlock()
	return start
}

func testClient() GoogleClient { return GoogleClient{ID: "cid.apps.googleusercontent.com", Secret: testClientSecret} }

func TestGoogleConnectFileStore(t *testing.T) {
	ws := t.TempDir()
	svc := New(ws)
	f := &fakeGoogleToken{}
	f.serve(t)
	start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient()})

	u, _ := url.Parse(start.AuthURL)
	q := u.Query()
	if u.Host != "accounts.google.com" || q.Get("state") != start.State || q.Get("code_challenge_method") != "S256" ||
		q.Get("scope") != GoogleScope || q.Get("access_type") != "offline" || q.Get("prompt") != "consent" ||
		q.Get("redirect_uri") != GoogleRedirectURI || q.Get("response_type") != "code" {
		t.Errorf("auth URL = %s", start.AuthURL)
	}
	if strings.Contains(start.AuthURL, testClientSecret) {
		t.Error("auth URL carries the client secret")
	}

	cred, err := svc.FinishGoogleConnect(context.Background(), start.State, "code-1")
	if err != nil {
		t.Fatalf("FinishGoogleConnect: %v", err)
	}
	if cred.Kind != "google-oauth" || cred.Secret != "file:.clavesa/credentials/gsc.secret" {
		t.Errorf("credential = %+v", cred)
	}
	form := f.forms[0]
	if form.Get("grant_type") != "authorization_code" || form.Get("code") != "code-1" ||
		form.Get("client_secret") != testClientSecret || form.Get("redirect_uri") != GoogleRedirectURI || form.Get("code_verifier") == "" {
		t.Errorf("token request form = %v", form)
	}
	p := filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")
	st, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Errorf("secret file mode = %v, want 0600", st.Mode().Perm())
	}
	data, _ := os.ReadFile(p)
	var secret map[string]string
	if err := json.Unmarshal(data, &secret); err != nil {
		t.Fatal(err)
	}
	if secret["refresh_token"] != "rt-secret" || secret["client_secret"] != testClientSecret || secret["client_id"] != testClient().ID || len(secret) != 3 {
		t.Errorf("secret JSON = %v", secret)
	}

	// The state is one-shot.
	if _, err := svc.FinishGoogleConnect(context.Background(), start.State, "code-1"); !errors.Is(err, ErrGoogleStateMismatch) {
		t.Errorf("second finish = %v, want ErrGoogleStateMismatch", err)
	}
	// Connecting again replaces the token and keeps one credential.
	start2 := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient()})
	if _, err := svc.FinishGoogleConnect(context.Background(), start2.State, "code-2"); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
}

func TestGoogleConnectRefusals(t *testing.T) {
	svc := New(t.TempDir())
	if _, err := svc.FinishGoogleConnect(context.Background(), "nope", "c"); !errors.Is(err, ErrGoogleStateMismatch) {
		t.Errorf("unknown state = %v", err)
	}
	if _, err := svc.StartGoogleConnect(GoogleConnectRequest{Name: "Bad Name", Client: testClient()}); err == nil {
		t.Error("bad name accepted")
	}
	if _, err := svc.StartGoogleConnect(GoogleConnectRequest{Name: "gsc", Store: "s3", Client: testClient()}); err == nil {
		t.Error("store s3 accepted")
	}
	if _, err := svc.AddCredential(CredentialSpec{Name: "hdr", Kind: "header", HeaderName: "A", Secret: "env:X"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.StartGoogleConnect(GoogleConnectRequest{Name: "hdr", Client: testClient()}); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("name of a header credential = %v", err)
	}
	// A connect from another workspace does not finish here.
	other := New(t.TempDir())
	start, err := other.StartGoogleConnect(GoogleConnectRequest{Name: "gsc", Client: testClient()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.FinishGoogleConnect(context.Background(), start.State, "c"); !errors.Is(err, ErrGoogleStateMismatch) {
		t.Errorf("other workspace's state = %v", err)
	}
}

func TestGoogleConnectTokenErrorHidesSecrets(t *testing.T) {
	ws := t.TempDir()
	svc := New(ws)
	f := &fakeGoogleToken{fail: true}
	f.serve(t)
	start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient()})
	_, err := svc.FinishGoogleConnect(context.Background(), start.State, "the-auth-code")
	if err == nil || !strings.Contains(err.Error(), "invalid_grant") {
		t.Fatalf("err = %v, want invalid_grant", err)
	}
	for _, s := range []string{"the-auth-code", testClientSecret, f.forms[0].Get("code_verifier")} {
		if strings.Contains(err.Error(), s) {
			t.Errorf("error %q leaks %q", err, s)
		}
	}
	if _, err := os.Stat(filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")); !os.IsNotExist(err) {
		t.Errorf("secret file written after a failed exchange (stat err %v)", err)
	}
}

// memSecrets is Secrets Manager in memory: create and put.
type memSecrets struct {
	values map[string]string
	puts   int
}

func (m *memSecrets) CreateSecret(_ context.Context, in *secretsmanager.CreateSecretInput, _ ...func(*secretsmanager.Options)) (*secretsmanager.CreateSecretOutput, error) {
	if _, ok := m.values[*in.Name]; ok {
		return nil, &smtypes.ResourceExistsException{}
	}
	m.values[*in.Name] = *in.SecretString
	arn := "arn:aws:secretsmanager:eu-north-1:1:secret:" + *in.Name
	return &secretsmanager.CreateSecretOutput{ARN: &arn}, nil
}

func (m *memSecrets) PutSecretValue(_ context.Context, in *secretsmanager.PutSecretValueInput, _ ...func(*secretsmanager.Options)) (*secretsmanager.PutSecretValueOutput, error) {
	m.puts++
	m.values[*in.SecretId] = *in.SecretString
	arn := "arn:aws:secretsmanager:eu-north-1:1:secret:" + *in.SecretId
	return &secretsmanager.PutSecretValueOutput{ARN: &arn}, nil
}

// The hosted connect creates only (ADR-044); the local connect may put a
// new version.
func TestCreateGoogleSecretNeverOverwrites(t *testing.T) {
	ctx := context.Background()
	m := &memSecrets{values: map[string]string{}}
	if _, err := CreateGoogleSecret(ctx, m, "clavesa/connect/ws/gsc", "d", "one", nil); err != nil {
		t.Fatal(err)
	}
	_, err := CreateGoogleSecret(ctx, m, "clavesa/connect/ws/gsc", "d", "two", nil)
	if !errors.Is(err, ErrSecretExists) {
		t.Fatalf("second create: %v, want ErrSecretExists", err)
	}
	if m.values["clavesa/connect/ws/gsc"] != "one" || m.puts != 0 {
		t.Errorf("value %q puts %d, want one and 0", m.values["clavesa/connect/ws/gsc"], m.puts)
	}
	if _, err := PutGoogleSecret(ctx, m, "clavesa/connect/ws/gsc", "d", "three", nil); err != nil {
		t.Fatal(err)
	}
	if m.values["clavesa/connect/ws/gsc"] != "three" || m.puts != 1 {
		t.Errorf("PutGoogleSecret: value %q puts %d, want three and 1", m.values["clavesa/connect/ws/gsc"], m.puts)
	}
}

func TestGoogleConnectAWSStore(t *testing.T) {
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "clavesa.json"), []byte(`{"name":"ws","cloud":"aws","version":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	svc := New(ws)
	f := &fakeGoogleToken{}
	f.serve(t)
	var gotName, gotValue string
	putGoogleSecretAWSHook = func(_ context.Context, name, value string) (string, error) {
		gotName, gotValue = name, value
		return "arn:aws:secretsmanager:eu-north-1:1:secret:" + name + "-AbCdEf", nil
	}
	t.Cleanup(func() { putGoogleSecretAWSHook = nil })
	start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Store: "aws", Client: testClient()})
	cred, err := svc.FinishGoogleConnect(context.Background(), start.State, "c")
	if err != nil {
		t.Fatalf("FinishGoogleConnect: %v", err)
	}
	if gotName != "clavesa/ws/gsc" || !strings.Contains(gotValue, "rt-secret") {
		t.Errorf("secret %q = %q", gotName, gotValue)
	}
	if cred.SecretBackend() != "arn" || !strings.HasSuffix(cred.Secret, "/gsc-AbCdEf") {
		t.Errorf("credential secret = %q", cred.Secret)
	}
}

func TestGoogleCallbackListener(t *testing.T) {
	old := googleCallbackAddr
	googleCallbackAddr = "127.0.0.1:0"
	t.Cleanup(func() { googleCallbackAddr = old })
	f := &fakeGoogleToken{}
	f.serve(t)
	svc := New(t.TempDir())

	t.Run("done", func(t *testing.T) {
		cb, err := svc.ListenGoogleCallback()
		if err != nil {
			t.Fatal(err)
		}
		redirect := "http://" + cb.Addr() + "/callback"
		start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient(), RedirectURI: redirect})
		go func() {
			resp, err := http.Get(redirect + "?state=" + url.QueryEscape(start.State) + "&code=abc")
			if err == nil {
				resp.Body.Close()
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cred, err := cb.Wait(ctx, start.State)
		if err != nil || cred.Name != "gsc" {
			t.Fatalf("Wait = %+v, %v", cred, err)
		}
	})
	t.Run("access_denied", func(t *testing.T) {
		cb, err := svc.ListenGoogleCallback()
		if err != nil {
			t.Fatal(err)
		}
		redirect := "http://" + cb.Addr() + "/callback"
		start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient(), RedirectURI: redirect})
		go func() {
			resp, err := http.Get(redirect + "?error=access_denied&state=" + url.QueryEscape(start.State))
			if err == nil {
				resp.Body.Close()
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := cb.Wait(ctx, start.State); !errors.Is(err, ErrGoogleAccessDenied) {
			t.Errorf("Wait = %v, want ErrGoogleAccessDenied", err)
		}
	})
	t.Run("stray callbacks are ignored", func(t *testing.T) {
		cb, err := svc.ListenGoogleCallback()
		if err != nil {
			t.Fatal(err)
		}
		redirect := "http://" + cb.Addr() + "/callback"
		start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient(), RedirectURI: redirect})
		// Before Wait and after it: a wrong state, no state, and Google's
		// error with a wrong state each get 400 and leave the connect open.
		stray := func(q string) {
			t.Helper()
			resp, err := http.Get(redirect + q)
			if err != nil {
				t.Errorf("GET %s: %v", q, err)
				return
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "Not this connect") {
				t.Errorf("GET %s: %d %q, want 400 Not this connect", q, resp.StatusCode, body)
			}
		}
		stray("?state=forged&code=abc")
		go func() {
			time.Sleep(50 * time.Millisecond)
			stray("?code=abc")
			stray("?error=access_denied&state=forged")
			resp, err := http.Get(redirect + "?state=" + url.QueryEscape(start.State) + "&code=abc")
			if err == nil {
				resp.Body.Close()
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cred, err := cb.Wait(ctx, start.State)
		if err != nil || cred.Name != "gsc" {
			t.Fatalf("Wait = %+v, %v; want the credential after the stray callbacks", cred, err)
		}
	})
	t.Run("only stray callbacks: timeout", func(t *testing.T) {
		cb, err := svc.ListenGoogleCallback()
		if err != nil {
			t.Fatal(err)
		}
		redirect := "http://" + cb.Addr() + "/callback"
		start := startConnect(t, svc, f, GoogleConnectRequest{Name: "gsc", Client: testClient(), RedirectURI: redirect})
		go func() {
			resp, err := http.Get(redirect + "?state=forged&code=abc")
			if err == nil {
				resp.Body.Close()
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if _, err := cb.Wait(ctx, start.State); !errors.Is(err, ErrGoogleTimeout) {
			t.Errorf("Wait = %v, want ErrGoogleTimeout", err)
		}
	})
	t.Run("timeout", func(t *testing.T) {
		cb, err := svc.ListenGoogleCallback()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if _, err := cb.Wait(ctx, "s"); !errors.Is(err, ErrGoogleTimeout) {
			t.Errorf("Wait = %v, want ErrGoogleTimeout", err)
		}
	})
	t.Run("port busy", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		googleCallbackAddr = ln.Addr().String()
		defer func() { googleCallbackAddr = "127.0.0.1:0" }()
		if _, err := svc.ListenGoogleCallback(); !errors.Is(err, ErrGooglePortBusy) {
			t.Errorf("ListenGoogleCallback = %v, want ErrGooglePortBusy", err)
		}
	})
}

func TestResolveGoogleClient(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "client.json")
	if err := os.WriteFile(file, []byte(`{"installed":{"client_id":"fid","client_secret":"fsec"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := ResolveGoogleClient(GoogleClientInput{ClientFile: file})
	if err != nil || c.ID != "fid" || c.Secret != "fsec" {
		t.Errorf("client file = %+v, %v", c, err)
	}
	t.Setenv("MY_GSC_SECRET", "envsec")
	t.Setenv("CLAVESA_GOOGLE_CLIENT_ID", "envid")
	t.Setenv("CLAVESA_GOOGLE_CLIENT_SECRET", "")
	c, err = ResolveGoogleClient(GoogleClientInput{ClientSecretEnv: "MY_GSC_SECRET"})
	if err != nil || c.ID != "envid" || c.Secret != "envsec" {
		t.Errorf("env = %+v, %v", c, err)
	}
	if _, err := ResolveGoogleClient(GoogleClientInput{ClientID: "x"}); err == nil || !strings.Contains(err.Error(), "client secret") {
		t.Errorf("missing secret = %v", err)
	}
	if _, err := ResolveGoogleClient(GoogleClientInput{ClientSecretEnv: "UNSET_VAR_FOR_TEST"}); err == nil {
		t.Error("unset secret env accepted")
	}
	for _, tc := range []struct{ name, body, want string }{
		{"other.json", `{"other":{}}`, "not a Desktop app client"},
		{"web.json", `{"web":{"client_id":"wid","client_secret":"wsec","redirect_uris":["http://127.0.0.1:53682/callback"]}}`, "is a Web application client; create a Desktop app client"},
		{"empty-installed.json", `{"installed":{"client_id":"fid"}}`, "no client_id or client_secret"},
	} {
		bad := filepath.Join(dir, tc.name)
		_ = os.WriteFile(bad, []byte(tc.body), 0o600)
		if c, err := ResolveGoogleClient(GoogleClientInput{ClientFile: bad}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %+v, %v; want an error with %q", tc.name, c, err, tc.want)
		}
	}
}
