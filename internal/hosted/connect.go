package hosted

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"

	"github.com/vesahyp/clavesa/internal/httputil"
	"github.com/vesahyp/clavesa/internal/registry"
	"github.com/vesahyp/clavesa/internal/service"
)

// The Google connect of the hosted UI (ADR-044): the one write the hosted
// service makes. A signed-in viewer of a workspace starts a Google
// consent; the callback stores the refresh token in Secrets Manager under
// clavesa/connect/<workspace>/<credential>. The Lambda role can create
// those secrets, cannot write over one, and cannot read them.
//
// The routes, all behind the Cognito JWT authorizer:
//
//	GET  /api/connect/google             {"configured": bool}
//	POST /w/<ws>/api/connect/google/start {"name"} -> {"auth_url"}
//	GET  /api/connect/google/callback?state=&code=   the result
//
// Google redirects the browser to https://<ui_domain>/connect/google/callback,
// which is an SPA page (CloudFront serves index.html for it). The page
// calls the callback route above with the same Bearer id token as every
// other API call, so the callback knows the signed-in person without a
// cookie, and a cross-site request cannot reach it: it cannot add the
// header.

const (
	// ConnectFreshSignIn is how old a sign-in may be to start a connect.
	ConnectFreshSignIn = 5 * time.Minute
	// ConnectPendingTTL is how long a started connect waits for its
	// callback.
	ConnectPendingTTL = 10 * time.Minute
	// ConnectCallbackPath is the redirect URI's path on the UI domain:
	// the SPA page that forwards the callback to the API.
	ConnectCallbackPath = "/connect/google/callback"
	// ConnectSecretPrefix starts the name of every secret a connect
	// writes; the Lambda role may write only under it.
	ConnectSecretPrefix = "clavesa/connect/"

	connectPendingPrefix = "connect/pending/"
	connectAuditPrefix   = "connect/audit/"
)

// ErrConnectNotConfigured: there is no SSM parameter with the Google
// OAuth client. The routes answer 404 and the UI hides the button.
var ErrConnectNotConfigured = errors.New("Google connect not configured")

// ConnectObjectClient is the data bucket as the connect uses it: the
// pending records and the audit lines.
type ConnectObjectClient interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, opts ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

// ParameterReader reads the OAuth client's SSM parameter.
type ParameterReader interface {
	GetParameter(ctx context.Context, in *ssm.GetParameterInput, opts ...func(*ssm.Options)) (*ssm.GetParameterOutput, error)
}

// GoogleConnect is the connect's configuration. A nil *GoogleConnect on
// the Server means not configured.
type GoogleConnect struct {
	Objects ConnectObjectClient
	Bucket  string
	// Secrets creates the secret; it cannot write over one (ADR-044).
	Secrets service.SecretCreator
	Params  ParameterReader
	// Parameter is the SSM name of {"client_id","client_secret"}, read
	// at every request so a changed client needs no deploy.
	Parameter string
	// UIDomain is the hosted UI's host name: the required Origin and
	// the redirect URI's host.
	UIDomain string
	// Exchange trades the code for a refresh token; nil is
	// service.ExchangeGoogleCode.
	Exchange func(ctx context.Context, client service.GoogleClient, redirectURI, verifier, code string) (string, error)
}

func (g *GoogleConnect) origin() string      { return "https://" + g.UIDomain }
func (g *GoogleConnect) redirectURI() string { return g.origin() + ConnectCallbackPath }

func (g *GoogleConnect) exchange(ctx context.Context, c service.GoogleClient, verifier, code string) (string, error) {
	if g.Exchange != nil {
		return g.Exchange(ctx, c, g.redirectURI(), verifier, code)
	}
	return service.ExchangeGoogleCode(ctx, c, g.redirectURI(), verifier, code)
}

// client reads the OAuth client from SSM. A missing parameter is
// ErrConnectNotConfigured.
func (g *GoogleConnect) client(ctx context.Context) (service.GoogleClient, error) {
	if g.Parameter == "" || g.Params == nil {
		return service.GoogleClient{}, ErrConnectNotConfigured
	}
	out, err := g.Params.GetParameter(ctx, &ssm.GetParameterInput{
		Name: aws.String(g.Parameter), WithDecryption: aws.Bool(true),
	})
	if err != nil {
		var nf *ssmtypes.ParameterNotFound
		if errors.As(err, &nf) {
			return service.GoogleClient{}, ErrConnectNotConfigured
		}
		return service.GoogleClient{}, fmt.Errorf("read the Google client parameter: %w", err)
	}
	var v struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
	}
	if out.Parameter == nil || json.Unmarshal([]byte(aws.ToString(out.Parameter.Value)), &v) != nil ||
		v.ClientID == "" || v.ClientSecret == "" {
		// Never echo the value: it holds the client secret.
		return service.GoogleClient{}, fmt.Errorf("the Google client parameter %s is not {\"client_id\",\"client_secret\"}", g.Parameter)
	}
	return service.GoogleClient{ID: v.ClientID, Secret: v.ClientSecret}, nil
}

// connectPending is the record of a started connect,
// connect/pending/<state>.json. It holds the PKCE verifier, so only the
// Lambda reads it, and the callback deletes it.
type connectPending struct {
	Workspace  string    `json:"ws"`
	Credential string    `json:"credential"`
	User       string    `json:"user"`
	Who        string    `json:"who"`
	Verifier   string    `json:"verifier"`
	Created    time.Time `json:"created"`
}

// ConnectAudit is one line of connect/audit/<YYYY-MM-DD>.jsonl. It
// never holds the token, the code or the client secret.
type ConnectAudit struct {
	At         string `json:"at"`
	Who        string `json:"who"`
	User       string `json:"user"`
	Workspace  string `json:"ws"`
	Credential string `json:"credential"`
	SecretARN  string `json:"secret_arn"`
}

// ConnectResult is the callback's answer: what the SPA page shows.
type ConnectResult struct {
	Workspace  string   `json:"workspace"`
	Credential string   `json:"credential"`
	SecretARN  string   `json:"secret_arn"`
	Commands   []string `json:"commands"`
}

// ConnectCommands are the two lines to run on the Mac (ADR-044 point 5).
func ConnectCommands(name, arn string) []string {
	return []string{
		"clavesa credential register " + name + " --kind google-oauth --secret " + arn,
		"clavesa source add " + name + " --kind search-console --site-url <property> --credentials " + name,
	}
}

// ConnectSecretName is the Secrets Manager name of a workspace's
// credential.
func ConnectSecretName(ws, credential string) string {
	return ConnectSecretPrefix + ws + "/" + credential
}

// stateRE is the shape of a state the start makes (24 random bytes,
// base64url): anything else never reaches an object key.
var stateRE = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)

func pendingKey(state string) string { return connectPendingPrefix + state + ".json" }

// writeReauth answers a start whose sign-in is too old. 403 and not 401:
// a 401 signs the SPA out at once; this lets the page say why first.
func writeReauth(w http.ResponseWriter) {
	httputil.WriteJSON(w, http.StatusForbidden, map[string]any{
		"error":  fmt.Sprintf("sign in again to connect Google: the sign-in must be less than %d minutes old", int(ConnectFreshSignIn/time.Minute)),
		"reauth": true,
	})
}

// serveConnectConfig answers GET /api/connect/google.
func (s *Server) serveConnectConfig(w http.ResponseWriter, r *http.Request) {
	httputil.WriteJSON(w, http.StatusOK, map[string]bool{"configured": s.Connect != nil && s.Connect.Parameter != ""})
}

// serveConnectStart answers POST /w/<ws>/api/connect/google/start. The
// caller has checked that the workspace is in the registry.
func (s *Server) serveConnectStart(w http.ResponseWriter, r *http.Request, ws string) {
	g := s.Connect
	if g == nil {
		httputil.WriteError(w, http.StatusNotFound, ErrConnectNotConfigured.Error())
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		httputil.WriteError(w, http.StatusMethodNotAllowed, "use POST")
		return
	}
	v := viewerFrom(r.Context())
	if v == nil || v.Sub == "" {
		httputil.WriteError(w, http.StatusForbidden, "a signed-in person is required")
		return
	}
	if !v.Sees(ws) {
		httputil.WriteError(w, http.StatusNotFound, "unknown workspace: "+ws)
		return
	}
	if g.UIDomain == "" || r.Header.Get("Origin") != g.origin() {
		httputil.WriteError(w, http.StatusForbidden, "the request must come from the hosted UI's own page")
		return
	}
	now := s.now()
	if v.AuthTime.IsZero() || now.Sub(v.AuthTime) > ConnectFreshSignIn || v.AuthTime.After(now.Add(time.Minute)) {
		writeReauth(w)
		return
	}
	var body struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
		httputil.WriteError(w, http.StatusBadRequest, "the body must be {\"name\": \"<credential name>\"}")
		return
	}
	if err := registry.ValidName(body.Name); err != nil {
		httputil.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	client, err := g.client(r.Context())
	if errors.Is(err, ErrConnectNotConfigured) {
		httputil.WriteError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.Logf("connect start ws=%s: %v", ws, err)
		httputil.WriteError(w, http.StatusBadGateway, "could not read the Google client")
		return
	}
	auth, err := service.NewGoogleAuth(client, g.redirectURI())
	if err != nil {
		httputil.WriteError(w, http.StatusInternalServerError, "could not start the connect")
		return
	}
	rec, _ := json.Marshal(connectPending{
		Workspace: ws, Credential: body.Name, User: v.Sub, Who: v.Who,
		Verifier: auth.Verifier, Created: now.UTC(),
	})
	if _, err := g.Objects.PutObject(r.Context(), &s3.PutObjectInput{
		Bucket: aws.String(g.Bucket), Key: aws.String(pendingKey(auth.State)),
		Body: bytes.NewReader(rec), ContentType: aws.String("application/json"),
		IfNoneMatch: aws.String("*"),
	}); err != nil {
		s.Logf("connect start ws=%s: store the pending record: %v", ws, err)
		httputil.WriteError(w, http.StatusBadGateway, "could not store the pending connect")
		return
	}
	s.Logf("connect start ws=%s credential=%s who=%s", ws, body.Name, v.Who)
	httputil.WriteJSON(w, http.StatusOK, map[string]string{"auth_url": auth.URL})
}

// takePending reads and deletes the pending record of state: one
// callback per start, whatever the outcome. (nil, nil) when there is
// none.
func (g *GoogleConnect) takePending(ctx context.Context, state string) (*connectPending, error) {
	out, err := g.Objects.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(g.Bucket), Key: aws.String(pendingKey(state))})
	if err != nil {
		var nsk *s3types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, nil
		}
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(out.Body, 8192))
	out.Body.Close()
	if err != nil {
		return nil, err
	}
	if _, err := g.Objects.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(g.Bucket), Key: aws.String(pendingKey(state))}); err != nil {
		// Fail closed: a record that stays could be used twice.
		return nil, fmt.Errorf("delete the pending record: %w", err)
	}
	var p connectPending
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("the pending record does not parse")
	}
	return &p, nil
}

// serveConnectCallback answers GET /api/connect/google/callback, which
// the SPA page at ConnectCallbackPath calls with Google's state and code.
func (s *Server) serveConnectCallback(w http.ResponseWriter, r *http.Request) {
	g := s.Connect
	if g == nil {
		httputil.WriteError(w, http.StatusNotFound, ErrConnectNotConfigured.Error())
		return
	}
	// GET only: a HEAD passes the guard too, and must not finish a
	// connect.
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		httputil.WriteError(w, http.StatusMethodNotAllowed, "use GET")
		return
	}
	v := viewerFrom(r.Context())
	if v == nil || v.Sub == "" {
		httputil.WriteError(w, http.StatusForbidden, "a signed-in person is required")
		return
	}
	q := r.URL.Query()
	state := q.Get("state")
	if !stateRE.MatchString(state) {
		httputil.WriteError(w, http.StatusBadRequest, service.ErrGoogleStateMismatch.Error())
		return
	}
	p, err := g.takePending(r.Context(), state)
	if err != nil {
		s.Logf("connect callback: %v", err)
		httputil.WriteError(w, http.StatusBadGateway, "could not read the pending connect")
		return
	}
	if p == nil {
		httputil.WriteError(w, http.StatusBadRequest, service.ErrGoogleStateMismatch.Error())
		return
	}
	if s.now().Sub(p.Created) > ConnectPendingTTL {
		httputil.WriteError(w, http.StatusBadRequest, "the connect expired; start it again")
		return
	}
	if p.User != v.Sub {
		s.Logf("connect callback ws=%s credential=%s: refused, started by another person (who=%s)", p.Workspace, p.Credential, v.Who)
		httputil.WriteError(w, http.StatusForbidden, "this connect was started by another person")
		return
	}
	if !v.Sees(p.Workspace) {
		httputil.WriteError(w, http.StatusForbidden, "no access to workspace "+p.Workspace)
		return
	}
	switch e := q.Get("error"); {
	case e == "access_denied":
		httputil.WriteError(w, http.StatusBadRequest, service.ErrGoogleAccessDenied.Error())
		return
	case e != "":
		httputil.WriteError(w, http.StatusBadRequest, fmt.Sprintf("Google answered with error %q", e))
		return
	}
	code := q.Get("code")
	if code == "" {
		httputil.WriteError(w, http.StatusBadRequest, "the callback carried no authorization code")
		return
	}
	client, err := g.client(r.Context())
	if errors.Is(err, ErrConnectNotConfigured) {
		httputil.WriteError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.Logf("connect callback ws=%s: %v", p.Workspace, err)
		httputil.WriteError(w, http.StatusBadGateway, "could not read the Google client")
		return
	}
	refresh, err := g.exchange(r.Context(), client, p.Verifier, code)
	if err != nil {
		// ExchangeGoogleCode's errors carry no code, token or secret.
		s.Logf("connect callback ws=%s credential=%s: %v", p.Workspace, p.Credential, err)
		httputil.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	value, err := service.GoogleSecretValue(client, refresh)
	if err != nil {
		httputil.WriteError(w, http.StatusInternalServerError, "could not build the secret")
		return
	}
	name := ConnectSecretName(p.Workspace, p.Credential)
	// Create only: a connect never writes over a secret, so it cannot
	// replace a token another person stored. A refusal writes no audit
	// line: nothing was stored.
	arn, err := service.CreateGoogleSecret(r.Context(), g.Secrets, name,
		"clavesa google-oauth credential "+p.Credential+" of workspace "+p.Workspace+" (hosted connect, ADR-044)",
		value, []smtypes.Tag{
			{Key: aws.String("clavesa:workspace"), Value: aws.String(p.Workspace)},
			{Key: aws.String("clavesa:credential"), Value: aws.String(p.Credential)},
		})
	if errors.Is(err, service.ErrSecretExists) {
		s.Logf("connect callback ws=%s credential=%s: refused, the secret %s exists (who=%s)", p.Workspace, p.Credential, name, v.Who)
		httputil.WriteError(w, http.StatusConflict, fmt.Sprintf(
			"a secret for credential %s of workspace %s exists; choose another name or delete it on the Mac",
			p.Credential, p.Workspace))
		return
	}
	if err != nil {
		s.Logf("connect callback ws=%s credential=%s: %v", p.Workspace, p.Credential, err)
		httputil.WriteError(w, http.StatusBadGateway, "could not store the secret "+name)
		return
	}
	line := ConnectAudit{
		At: s.now().UTC().Format(time.RFC3339), Who: v.Who, User: v.Sub,
		Workspace: p.Workspace, Credential: p.Credential, SecretARN: arn,
	}
	if err := g.audit(r.Context(), line); err != nil {
		s.Logf("CONNECT_AUDIT_FAILED ws=%s credential=%s arn=%s who=%s: %v", p.Workspace, p.Credential, arn, v.Who, err)
		httputil.WriteError(w, http.StatusBadGateway, "the secret is stored but its audit line is not; connect again")
		return
	}
	s.Logf("connect done ws=%s credential=%s arn=%s who=%s", p.Workspace, p.Credential, arn, v.Who)
	httputil.WriteJSON(w, http.StatusOK, ConnectResult{
		Workspace: p.Workspace, Credential: p.Credential, SecretARN: arn,
		Commands: ConnectCommands(p.Credential, arn),
	})
}

// audit appends one line to the day's audit object. S3 has no append:
// read, add, and write over the version read; another Lambda may have
// written in between, so read again on a conflict.
func (g *GoogleConnect) audit(ctx context.Context, line ConnectAudit) error {
	b, err := json.Marshal(line)
	if err != nil {
		return err
	}
	key := connectAuditPrefix + line.At[:10] + ".jsonl"
	for attempt := 0; attempt < 5; attempt++ {
		var prev []byte
		etag := ""
		out, err := g.Objects.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(g.Bucket), Key: aws.String(key)})
		if err == nil {
			prev, err = io.ReadAll(out.Body)
			out.Body.Close()
			if err != nil {
				return err
			}
			etag = aws.ToString(out.ETag)
		} else {
			var nsk *s3types.NoSuchKey
			if !errors.As(err, &nsk) {
				return err
			}
		}
		if len(prev) > 0 && !bytes.HasSuffix(prev, []byte("\n")) {
			prev = append(prev, '\n')
		}
		in := &s3.PutObjectInput{
			Bucket: aws.String(g.Bucket), Key: aws.String(key),
			Body:        bytes.NewReader(append(append(prev, b...), '\n')),
			ContentType: aws.String("application/x-ndjson"),
		}
		if etag == "" {
			in.IfNoneMatch = aws.String("*")
		} else {
			in.IfMatch = aws.String(etag)
		}
		_, err = g.Objects.PutObject(ctx, in)
		if isPreconditionFailed(err) {
			continue
		}
		return err
	}
	return errors.New("the audit line: too many writes at once")
}

// isConnectStart reports whether rest (the path after /w/<ws>) is the
// connect start.
func isConnectStart(rest string) bool {
	return rest == "/api/connect/google/start"
}
