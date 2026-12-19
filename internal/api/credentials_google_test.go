package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakeGoogleRegistry struct {
	CredentialRegistry
	got     GoogleConnectRequest
	busy    bool
	pending map[string]GoogleConnectStatus
}

func (f *fakeGoogleRegistry) StartGoogleConnect(req GoogleConnectRequest) (GoogleConnectStart, error) {
	f.got = req
	if f.busy {
		return GoogleConnectStart{}, fmt.Errorf("%w: port 53682 is in use", ErrGooglePortBusy)
	}
	return GoogleConnectStart{AuthURL: "https://accounts.google.com/o/oauth2/v2/auth?state=s1", State: "s1"}, nil
}

func (f *fakeGoogleRegistry) GoogleConnectStatus(state string) (GoogleConnectStatus, bool) {
	st, ok := f.pending[state]
	return st, ok
}

// fakeDeleteRegistry deletes any name; arn is the secret it leaves.
type fakeDeleteRegistry struct {
	CredentialRegistry
	arn string
}

func (f *fakeDeleteRegistry) DeleteCredential(string, bool) (string, error) { return f.arn, nil }

// A delete that leaves a Secrets Manager secret answers 200 with its ARN
// (the UI's toast shows it); one that leaves nothing answers 204.
func TestDeleteCredentialLeftSecret(t *testing.T) {
	t.Parallel()
	arn := "arn:aws:secretsmanager:eu-north-1:1:secret:clavesa/ws/gsc-AbCdEf"
	for _, tc := range []struct {
		arn  string
		code int
		body string
	}{
		{arn, 200, `{"left_secret_arn":"` + arn + `"}`},
		{"", 204, ""},
	} {
		mux := http.NewServeMux()
		NewCredentialsHandler(&fakeDeleteRegistry{arn: tc.arn}).RegisterRoutes(mux)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("DELETE", "/credentials/gsc", nil))
		if w.Code != tc.code || strings.TrimSpace(w.Body.String()) != tc.body {
			t.Errorf("left %q: %d %s, want %d %s", tc.arn, w.Code, w.Body, tc.code, tc.body)
		}
	}
}

func TestGoogleConnectRoutes(t *testing.T) {
	t.Parallel()
	f := &fakeGoogleRegistry{pending: map[string]GoogleConnectStatus{"s1": {Status: "done", Credential: "gsc"}}}
	mux := http.NewServeMux()
	NewCredentialsHandler(f).RegisterRoutes(mux)

	do := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}

	w := do("POST", "/credentials/google/start", `{"name":"gsc","store":"aws","client_file":"/tmp/c.json"}`)
	var start GoogleConnectStart
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &start) != nil || start.State != "s1" || start.AuthURL == "" {
		t.Fatalf("start = %d %s", w.Code, w.Body)
	}
	if f.got.Name != "gsc" || f.got.Store != "aws" || f.got.ClientFile != "/tmp/c.json" {
		t.Errorf("request = %+v", f.got)
	}
	if w := do("POST", "/credentials/google/start", `{}`); w.Code != 400 {
		t.Errorf("start without name = %d", w.Code)
	}
	f.busy = true
	if w := do("POST", "/credentials/google/start", `{"name":"gsc"}`); w.Code != 409 {
		t.Errorf("start with port busy = %d, want 409", w.Code)
	}

	w = do("GET", "/credentials/google/status?state=s1", "")
	var st GoogleConnectStatus
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &st) != nil || st.Status != "done" || st.Credential != "gsc" {
		t.Errorf("status = %d %s", w.Code, w.Body)
	}
	if w := do("GET", "/credentials/google/status?state=nope", ""); w.Code != 404 {
		t.Errorf("unknown state = %d", w.Code)
	}
}
