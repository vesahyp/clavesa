package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"

	"github.com/vesahyp/clavesa/internal/credentials"
	"github.com/vesahyp/clavesa/internal/graph"
	"github.com/vesahyp/clavesa/internal/registry"
	"github.com/vesahyp/clavesa/internal/sources"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// The Google OAuth connect flow for a google-oauth credential
// (docs/ideas/search-console.md). The OAuth client is a Desktop app
// client: Google accepts a loopback redirect for it without registration.
// The redirect address is fixed, so the CLI and the local UI both take
// the callback on the same loopback listener (GoogleCallback).
const (
	GoogleCallbackAddr = "127.0.0.1:53682"
	GoogleRedirectURI  = "http://" + GoogleCallbackAddr + "/callback"
	GoogleScope        = "https://www.googleapis.com/auth/webmasters.readonly"
	// GoogleConnectTimeout is how long a connect waits for the consent.
	GoogleConnectTimeout = 5 * time.Minute

	googleAuthURL         = "https://accounts.google.com/o/oauth2/v2/auth"
	googleDefaultEndpoint = "https://oauth2.googleapis.com"
)

// Connect-flow errors. The CLI and the API map these to clean messages.
var (
	ErrGooglePortBusy      = errors.New("port 53682 on 127.0.0.1 is in use (another connect is running?); the connect takes Google's callback at http://127.0.0.1:53682/callback, so the port must be free")
	ErrGoogleAccessDenied  = errors.New("Google consent was denied (access_denied)")
	ErrGoogleStateMismatch = errors.New("the callback's state does not match a pending connect; start the connect again")
	ErrGoogleTimeout       = errors.New("no Google consent in time; start the connect again")
)

// GoogleClientInput says where the OAuth client comes from. The first
// non-empty source wins: ClientFile (Google's client JSON download of a
// Desktop app client, the "installed" key; a Web application client is
// refused), then
// ClientID / the secret in the env var ClientSecretEnv, then the env vars
// CLAVESA_GOOGLE_CLIENT_ID / CLAVESA_GOOGLE_CLIENT_SECRET.
type GoogleClientInput struct {
	ClientID        string `json:"client_id,omitempty"`
	ClientSecretEnv string `json:"client_secret_env,omitempty"`
	ClientFile      string `json:"client_file,omitempty"`
}

// GoogleClient is a resolved OAuth client.
type GoogleClient struct {
	ID     string
	Secret string
}

// ResolveGoogleClient resolves where the OAuth client comes from.
func ResolveGoogleClient(in GoogleClientInput) (GoogleClient, error) {
	if in.ClientFile != "" {
		data, err := os.ReadFile(in.ClientFile)
		if err != nil {
			return GoogleClient{}, fmt.Errorf("read client file: %w", err)
		}
		var doc map[string]struct {
			ClientID     string `json:"client_id"`
			ClientSecret string `json:"client_secret"`
		}
		if err := json.Unmarshal(data, &doc); err != nil {
			return GoogleClient{}, fmt.Errorf("client file %s is not Google's client JSON: %v", in.ClientFile, err)
		}
		if c, ok := doc["installed"]; ok {
			if c.ClientID == "" || c.ClientSecret == "" {
				return GoogleClient{}, fmt.Errorf("client file %s: the \"installed\" client has no client_id or client_secret", in.ClientFile)
			}
			return GoogleClient{ID: c.ClientID, Secret: c.ClientSecret}, nil
		}
		if _, ok := doc["web"]; ok {
			return GoogleClient{}, fmt.Errorf("client file %s is a Web application client; create a Desktop app client (Google Cloud console, Credentials, Create OAuth client ID, Desktop app) and download its JSON", in.ClientFile)
		}
		return GoogleClient{}, fmt.Errorf("client file %s is not a Desktop app client (no \"installed\" key); create a Desktop app client and download its JSON", in.ClientFile)
	}
	c := GoogleClient{ID: in.ClientID}
	if c.ID == "" {
		c.ID = os.Getenv("CLAVESA_GOOGLE_CLIENT_ID")
	}
	if in.ClientSecretEnv != "" {
		c.Secret = os.Getenv(in.ClientSecretEnv)
		if c.Secret == "" {
			return GoogleClient{}, fmt.Errorf("environment variable %s is not set", in.ClientSecretEnv)
		}
	} else {
		c.Secret = os.Getenv("CLAVESA_GOOGLE_CLIENT_SECRET")
	}
	if c.ID == "" {
		return GoogleClient{}, fmt.Errorf("no Google OAuth client ID: pass --client-id or --client-file, or set CLAVESA_GOOGLE_CLIENT_ID")
	}
	if c.Secret == "" {
		return GoogleClient{}, fmt.Errorf("no Google OAuth client secret: pass --client-secret-env VAR or --client-file, or set CLAVESA_GOOGLE_CLIENT_SECRET")
	}
	return c, nil
}

// GoogleConnectRequest starts one connect.
type GoogleConnectRequest struct {
	Name        string
	Store       string // "file" (default) or "aws"
	Client      GoogleClient
	RedirectURI string // default GoogleRedirectURI
}

// GoogleConnectStart is what the caller sends the user to.
type GoogleConnectStart struct {
	AuthURL string `json:"auth_url"`
	State   string `json:"state"`
}

type pendingGoogleConnect struct {
	workspace   string
	name        string
	store       string
	client      GoogleClient
	verifier    string
	redirectURI string
	created     time.Time
}

// pendingGoogle holds the connects that wait for their callback, by
// state. Package level: the Service of `clavesa ui` may be built per
// request, and one loopback port means one process-wide flow anyway.
var (
	pendingGoogleMu sync.Mutex
	pendingGoogle   = map[string]*pendingGoogleConnect{}
)

// GoogleConnectWait is how long a connect waits for its callback:
// GoogleConnectTimeout, or CLAVESA_GOOGLE_CONNECT_TIMEOUT (a Go duration,
// for the tests of the timeout path).
func GoogleConnectWait() time.Duration {
	if v := os.Getenv("CLAVESA_GOOGLE_CONNECT_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return GoogleConnectTimeout
}

// googleTokenEndpoint is <base>/token; CLAVESA_GOOGLE_ENDPOINT overrides
// the base (the fake Google of the tests, same convention as the runner).
func googleTokenEndpoint() string {
	base := os.Getenv("CLAVESA_GOOGLE_ENDPOINT")
	if base == "" {
		base = googleDefaultEndpoint
	}
	return strings.TrimRight(base, "/") + "/token"
}

func randomURLToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// StartGoogleConnect creates the consent URL (PKCE S256, a random state,
// offline access, prompt=consent so Google returns a refresh token) and
// records the pending connect. The credential name is checked now so a
// bad name fails before the browser opens.
func (s *Service) StartGoogleConnect(req GoogleConnectRequest) (GoogleConnectStart, error) {
	if err := registry.ValidName(req.Name); err != nil {
		return GoogleConnectStart{}, err
	}
	switch req.Store {
	case "":
		req.Store = "file"
	case "file", "aws":
	default:
		return GoogleConnectStart{}, fmt.Errorf("unsupported store %q (file or aws)", req.Store)
	}
	if req.Client.ID == "" || req.Client.Secret == "" {
		return GoogleConnectStart{}, fmt.Errorf("a Google OAuth client ID and secret are required")
	}
	if existing, err := s.GetCredential(req.Name); err == nil && existing.Kind != credentials.KindGoogleOAuth {
		return GoogleConnectStart{}, fmt.Errorf("credential %q already exists with kind %s; pick another name", req.Name, existing.Kind)
	}
	if req.RedirectURI == "" {
		req.RedirectURI = GoogleRedirectURI
	}
	auth, err := NewGoogleAuth(req.Client, req.RedirectURI)
	if err != nil {
		return GoogleConnectStart{}, err
	}
	state, verifier := auth.State, auth.Verifier

	pendingGoogleMu.Lock()
	now := time.Now()
	for k, p := range pendingGoogle {
		if now.Sub(p.created) > 2*GoogleConnectTimeout {
			delete(pendingGoogle, k)
		}
	}
	pendingGoogle[state] = &pendingGoogleConnect{
		workspace: s.workspace, name: req.Name, store: req.Store,
		client: req.Client, verifier: verifier, redirectURI: req.RedirectURI,
		created: now,
	}
	pendingGoogleMu.Unlock()
	return GoogleConnectStart{AuthURL: auth.URL, State: state}, nil
}

// GoogleAuth is one consent request: the address to send the user to,
// its state and the PKCE verifier the code exchange needs. The local
// connect keeps it in memory, the hosted one (ADR-044) in a pending
// record.
type GoogleAuth struct {
	URL      string
	State    string
	Verifier string
}

// NewGoogleAuth makes the consent URL: PKCE S256, a random state,
// offline access and prompt=consent, so Google returns a refresh token.
func NewGoogleAuth(client GoogleClient, redirectURI string) (GoogleAuth, error) {
	state, err := randomURLToken(24)
	if err != nil {
		return GoogleAuth{}, err
	}
	verifier, err := randomURLToken(48)
	if err != nil {
		return GoogleAuth{}, err
	}
	sum := sha256.Sum256([]byte(verifier))
	q := url.Values{}
	q.Set("client_id", client.ID)
	q.Set("redirect_uri", redirectURI)
	q.Set("response_type", "code")
	q.Set("scope", GoogleScope)
	q.Set("access_type", "offline")
	q.Set("prompt", "consent")
	q.Set("state", state)
	q.Set("code_challenge", base64.RawURLEncoding.EncodeToString(sum[:]))
	q.Set("code_challenge_method", "S256")
	return GoogleAuth{URL: googleAuthURL + "?" + q.Encode(), State: state, Verifier: verifier}, nil
}

// GoogleSecretValue is the JSON a google-oauth secret holds.
func GoogleSecretValue(client GoogleClient, refreshToken string) (string, error) {
	b, err := json.Marshal(map[string]string{
		"client_id":     client.ID,
		"client_secret": client.Secret,
		"refresh_token": refreshToken,
	})
	return string(b), err
}

// CancelGoogleConnect drops a pending connect (timeout, closed listener).
func CancelGoogleConnect(state string) {
	pendingGoogleMu.Lock()
	delete(pendingGoogle, state)
	pendingGoogleMu.Unlock()
}

// FinishGoogleConnect exchanges the code for a refresh token and stores
// the credential. The state is one-shot. Errors never carry the code,
// the tokens or the client secret.
func (s *Service) FinishGoogleConnect(ctx context.Context, state, code string) (CredentialSpec, error) {
	pendingGoogleMu.Lock()
	p, ok := pendingGoogle[state]
	if ok {
		delete(pendingGoogle, state)
	}
	pendingGoogleMu.Unlock()
	if !ok || p.workspace != s.workspace {
		return CredentialSpec{}, ErrGoogleStateMismatch
	}
	if code == "" {
		return CredentialSpec{}, fmt.Errorf("the callback carried no authorization code")
	}
	refresh, err := exchangeGoogleCode(ctx, p, code)
	if err != nil {
		return CredentialSpec{}, err
	}
	secretJSON, err := GoogleSecretValue(p.client, refresh)
	if err != nil {
		return CredentialSpec{}, err
	}
	var ref string
	switch p.store {
	case "aws":
		ref, err = s.putGoogleSecretAWS(ctx, p.name, secretJSON)
	default:
		ref, err = s.writeGoogleSecretFile(p.name, []byte(secretJSON))
	}
	if err != nil {
		return CredentialSpec{}, err
	}
	spec := CredentialSpec{Name: p.name, Kind: credentials.KindGoogleOAuth, Secret: ref}
	store := s.credentialStore()
	if _, err := store.Get(p.name); err == nil {
		err = store.Update(spec)
		if err != nil {
			return CredentialSpec{}, err
		}
	} else if err := store.Add(spec); err != nil {
		return CredentialSpec{}, err
	}
	return store.Get(p.name)
}

func exchangeGoogleCode(ctx context.Context, p *pendingGoogleConnect, code string) (string, error) {
	return ExchangeGoogleCode(ctx, p.client, p.redirectURI, p.verifier, code)
}

// ExchangeGoogleCode trades an authorization code for a refresh token at
// Google's token endpoint (CLAVESA_GOOGLE_ENDPOINT in tests). Its errors
// never carry the code, the verifier, a token or the client secret.
func ExchangeGoogleCode(ctx context.Context, client GoogleClient, redirectURI, verifier, code string) (string, error) {
	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", redirectURI)
	form.Set("client_id", client.ID)
	form.Set("client_secret", client.Secret)
	form.Set("code_verifier", verifier)
	endpoint := googleTokenEndpoint()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	hc := &http.Client{Timeout: 30 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		// The url.Error names only the endpoint, which carries no secret.
		return "", fmt.Errorf("token exchange: POST %s failed", endpoint)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var tok struct {
		RefreshToken     string `json:"refresh_token"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	_ = json.Unmarshal(body, &tok)
	if resp.StatusCode != http.StatusOK {
		msg := tok.Error
		if tok.ErrorDescription != "" {
			msg += ": " + tok.ErrorDescription
		}
		if msg == "" {
			msg = "no error detail"
		}
		return "", fmt.Errorf("token exchange: status %d (%s)", resp.StatusCode, msg)
	}
	if tok.RefreshToken == "" {
		return "", fmt.Errorf("token exchange: Google returned no refresh token; remove the app's access at https://myaccount.google.com/permissions and connect again")
	}
	return tok.RefreshToken, nil
}

// googleSecretRelPath is the workspace-relative path of a file-stored
// google-oauth secret: gitignored by credentials.SecretFileGlob, and
// resolved to an absolute path for the runner by
// credentials.LocalRunnerDescriptor.
func googleSecretRelPath(name string) string {
	return filepath.ToSlash(filepath.Join(credentials.RelDir, name+".secret"))
}

func (s *Service) writeGoogleSecretFile(name string, data []byte) (string, error) {
	rel := googleSecretRelPath(name)
	abs := filepath.Join(s.workspace, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return "", err
	}
	f, err := os.OpenFile(abs, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("write secret file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return "", fmt.Errorf("write secret file: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	// An older file keeps its mode through O_TRUNC.
	if err := os.Chmod(abs, 0o600); err != nil {
		return "", err
	}
	return "file:" + rel, nil
}

// putGoogleSecretAWSHook replaces the Secrets Manager write in tests.
var putGoogleSecretAWSHook func(ctx context.Context, secretName, value string) (string, error)

// putGoogleSecretAWS creates or updates the Secrets Manager secret
// clavesa/<workspace>/<name> and returns its ARN.
func (s *Service) putGoogleSecretAWS(ctx context.Context, name, value string) (string, error) {
	m, err := s.loadManifest()
	if err != nil {
		return "", err
	}
	secretName := "clavesa/" + m.Name + "/" + name
	if putGoogleSecretAWSHook != nil {
		return putGoogleSecretAWSHook(ctx, secretName, value)
	}
	cfg, err := workspace.LoadAWSConfig(ctx, s.workspace)
	if err != nil {
		return "", fmt.Errorf("load AWS config: %w", err)
	}
	return PutGoogleSecret(ctx, secretsmanager.NewFromConfig(cfg), secretName, "clavesa google-oauth credential "+name, value, nil)
}

// SecretCreator is the part of the Secrets Manager client the hosted
// connect writes with (ADR-044): create only. No read, no new version.
type SecretCreator interface {
	CreateSecret(ctx context.Context, in *secretsmanager.CreateSecretInput, opts ...func(*secretsmanager.Options)) (*secretsmanager.CreateSecretOutput, error)
}

// SecretWriter is the part of the Secrets Manager client the local
// connect writes with: create, or put a new version. No read.
type SecretWriter interface {
	SecretCreator
	PutSecretValue(ctx context.Context, in *secretsmanager.PutSecretValueInput, opts ...func(*secretsmanager.Options)) (*secretsmanager.PutSecretValueOutput, error)
}

// ErrSecretExists: CreateGoogleSecret found a secret with the name.
var ErrSecretExists = errors.New("the secret exists")

// CreateGoogleSecret creates the secret secretName and returns its ARN.
// It never writes over a secret: when the name exists it returns
// ErrSecretExists.
func CreateGoogleSecret(ctx context.Context, sm SecretCreator, secretName, description, value string, tags []smtypes.Tag) (string, error) {
	created, err := sm.CreateSecret(ctx, &secretsmanager.CreateSecretInput{
		Name:         &secretName,
		Description:  &description,
		SecretString: &value,
		Tags:         tags,
	})
	if err == nil {
		return *created.ARN, nil
	}
	var exists *smtypes.ResourceExistsException
	if errors.As(err, &exists) {
		return "", fmt.Errorf("create secret %s: %w", secretName, ErrSecretExists)
	}
	return "", fmt.Errorf("create secret %s: %w", secretName, err)
}

// PutGoogleSecret creates the secret secretName, or puts a new version
// when it exists, and returns its ARN. tags go on a new secret only. The
// local connect uses it: it runs with the user's own AWS credentials.
func PutGoogleSecret(ctx context.Context, sm SecretWriter, secretName, description, value string, tags []smtypes.Tag) (string, error) {
	arn, err := CreateGoogleSecret(ctx, sm, secretName, description, value, tags)
	if err == nil {
		return arn, nil
	}
	if !errors.Is(err, ErrSecretExists) {
		return "", err
	}
	put, err := sm.PutSecretValue(ctx, &secretsmanager.PutSecretValueInput{
		SecretId:     &secretName,
		SecretString: &value,
	})
	if err != nil {
		return "", fmt.Errorf("put secret %s: %w", secretName, err)
	}
	return *put.ARN, nil
}

// GoogleCallback is the loopback listener that takes Google's redirect.
// One process holds it at a time: the port is fixed.
type GoogleCallback struct {
	ln     net.Listener
	srv    *http.Server
	result chan googleCallbackResult
	once   sync.Once

	mu    sync.Mutex
	state string // the state Wait waits for; "" before Wait
}

type googleCallbackResult struct {
	cred CredentialSpec
	err  error
}

// googleCallbackAddr is GoogleCallbackAddr; tests listen on port 0.
var googleCallbackAddr = GoogleCallbackAddr

// ListenGoogleCallback binds the loopback callback address.
func (s *Service) ListenGoogleCallback() (*GoogleCallback, error) {
	ln, err := net.Listen("tcp", googleCallbackAddr)
	if err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			return nil, ErrGooglePortBusy
		}
		return nil, fmt.Errorf("listen on %s: %w", googleCallbackAddr, err)
	}
	cb := &GoogleCallback{ln: ln, result: make(chan googleCallbackResult, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /callback", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		state := q.Get("state")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// A request without the state of this connect (a stray or
		// replayed GET, another page probing the port) does not end the
		// connect: it gets 400 and the listener waits on.
		if !cb.expects(state) {
			writeGoogleNotThisConnect(w)
			return
		}
		var res googleCallbackResult
		switch {
		case q.Get("error") == "access_denied":
			CancelGoogleConnect(state)
			res.err = ErrGoogleAccessDenied
		case q.Get("error") != "":
			CancelGoogleConnect(state)
			res.err = fmt.Errorf("Google answered with error %q", q.Get("error"))
		default:
			res.cred, res.err = s.FinishGoogleConnect(r.Context(), state, q.Get("code"))
			if errors.Is(res.err, ErrGoogleStateMismatch) {
				// Another request with the same state finished it first.
				writeGoogleNotThisConnect(w)
				return
			}
		}
		if res.err != nil {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprintf(w, "<!doctype html><title>clavesa</title><h1>Connect failed</h1><p>%s</p>", html.EscapeString(res.err.Error()))
		} else {
			fmt.Fprintf(w, "<!doctype html><title>clavesa</title><h1>Connected</h1><p>Credential %s is ready. You can close this tab.</p>", html.EscapeString(res.cred.Name))
		}
		cb.once.Do(func() { cb.result <- res })
	})
	cb.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = cb.srv.Serve(ln) }()
	return cb, nil
}

func writeGoogleNotThisConnect(w http.ResponseWriter) {
	w.WriteHeader(http.StatusBadRequest)
	fmt.Fprint(w, "<!doctype html><title>clavesa</title><h1>Not this connect</h1><p>This address does not belong to the connect that is waiting. The connect goes on; finish it in the tab that Google opened.</p>")
}

// expects says whether a callback with state belongs to this listener's
// connect: state is a pending connect and, once Wait runs, the one it
// waits for.
func (c *GoogleCallback) expects(state string) bool {
	if state == "" {
		return false
	}
	c.mu.Lock()
	want := c.state
	c.mu.Unlock()
	if want != "" && state != want {
		return false
	}
	pendingGoogleMu.Lock()
	_, ok := pendingGoogle[state]
	pendingGoogleMu.Unlock()
	return ok
}

// Addr is the bound address (tests listen on port 0).
func (c *GoogleCallback) Addr() string { return c.ln.Addr().String() }

// Wait blocks until the callback with state finishes the connect (with
// the credential or Google's error) or ctx ends (ErrGoogleTimeout), then
// closes the listener. A callback with another state or none is answered
// 400 and ignored. state is dropped from the pending connects when the
// wait ends without its callback.
func (c *GoogleCallback) Wait(ctx context.Context, state string) (CredentialSpec, error) {
	c.mu.Lock()
	c.state = state
	c.mu.Unlock()
	defer c.Close()
	select {
	case res := <-c.result:
		return res.cred, res.err
	case <-ctx.Done():
		CancelGoogleConnect(state)
		return CredentialSpec{}, ErrGoogleTimeout
	}
}

// Close stops the listener.
func (c *GoogleCallback) Close() {
	shut, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = c.srv.Shutdown(shut)
}

// GoogleConnectStatus is the state of a connect the UI started.
type GoogleConnectStatus struct {
	Status     string `json:"status"` // pending | done | error
	Credential string `json:"credential,omitempty"`
	Error      string `json:"error,omitempty"`
}

var (
	googleStatusMu sync.Mutex
	googleStatus   = map[string]*GoogleConnectStatus{}
)

// StartGoogleConnectLoopback is the UI's connect: it binds the loopback
// callback, starts the connect and waits for the callback in the
// background (up to GoogleConnectTimeout). GoogleConnectState reports
// how it ended. The CLI does the same steps in the foreground.
func (s *Service) StartGoogleConnectLoopback(name, store string, in GoogleClientInput) (GoogleConnectStart, error) {
	client, err := ResolveGoogleClient(in)
	if err != nil {
		return GoogleConnectStart{}, err
	}
	cb, err := s.ListenGoogleCallback()
	if err != nil {
		return GoogleConnectStart{}, err
	}
	start, err := s.StartGoogleConnect(GoogleConnectRequest{Name: name, Store: store, Client: client})
	if err != nil {
		cb.Close()
		return GoogleConnectStart{}, err
	}
	googleStatusMu.Lock()
	googleStatus[start.State] = &GoogleConnectStatus{Status: "pending"}
	googleStatusMu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), GoogleConnectWait())
		defer cancel()
		cred, err := cb.Wait(ctx, start.State)
		st := &GoogleConnectStatus{Status: "done", Credential: cred.Name}
		if err != nil {
			st = &GoogleConnectStatus{Status: "error", Error: err.Error()}
		}
		googleStatusMu.Lock()
		googleStatus[start.State] = st
		googleStatusMu.Unlock()
	}()
	return start, nil
}

// GoogleConnectState returns the state of a connect the UI started.
func (s *Service) GoogleConnectState(state string) (GoogleConnectStatus, bool) {
	googleStatusMu.Lock()
	defer googleStatusMu.Unlock()
	st, ok := googleStatus[state]
	if !ok {
		return GoogleConnectStatus{}, false
	}
	return *st, true
}

// searchConsoleSecretARNs returns the Secrets Manager ARNs of the
// credentials the enabled transforms' search-console sources use, sorted
// and deduplicated: the runner role may read these and nothing wider.
func (s *Service) searchConsoleSecretARNs(g *graph.PipelineGraph) []string {
	store := sources.New(s.workspace)
	credStore := credentials.New(s.workspace)
	seen := map[string]bool{}
	var out []string
	for _, n := range g.Nodes {
		if n.Type != "transform" || !nodeEnabled(n) {
			continue
		}
		srcInputs, _ := n.Config["source_inputs"].(map[string]interface{})
		for _, raw := range srcInputs {
			name := sourceInputName(raw)
			if name == "" {
				continue
			}
			spec, err := store.Get(name)
			if err != nil || spec.Kind != sources.KindSearchConsole || spec.Credentials == "" {
				continue
			}
			cred, err := credStore.Get(spec.Credentials)
			if err != nil || cred.SecretBackend() != "arn" || seen[cred.Secret] {
				continue
			}
			seen[cred.Secret] = true
			out = append(out, cred.Secret)
		}
	}
	sort.Strings(out)
	return out
}
