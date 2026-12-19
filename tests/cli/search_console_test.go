//go:build integration

package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// snapshotFiles maps every file under root (relative path) to its content,
// so a test can prove a failed command wrote nothing.
func snapshotFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	m := map[string]string{}
	err := filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		b, rerr := os.ReadFile(p)
		if rerr != nil {
			return rerr
		}
		rel, _ := filepath.Rel(root, p)
		m[rel] = string(b)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return m
}

func assertSameFiles(t *testing.T, before, after map[string]string) {
	t.Helper()
	for k, v := range after {
		old, ok := before[k]
		if !ok {
			t.Errorf("failed command left a new file: %s", k)
		} else if old != v {
			t.Errorf("failed command changed file: %s", k)
		}
	}
	for k := range before {
		if _, ok := after[k]; !ok {
			t.Errorf("failed command removed file: %s", k)
		}
	}
}

// expectCleanFailure runs the binary, wants a non-zero exit, a message
// containing want, no stack trace, and an unchanged workspace.
func expectCleanFailure(t *testing.T, ws, want string, args ...string) {
	t.Helper()
	before := snapshotFiles(t, ws)
	out := runFails(t, append(args, "--workspace", ws)...)
	if !strings.Contains(out, want) {
		t.Errorf("clavesa %s: output lacks %q:\n%s", strings.Join(args, " "), want, out)
	}
	if strings.Contains(out, "goroutine ") || strings.Contains(out, "panic:") {
		t.Errorf("clavesa %s: output looks like a crash:\n%s", strings.Join(args, " "), out)
	}
	assertSameFiles(t, before, snapshotFiles(t, ws))
}

func TestSearchConsoleSourceRegisterShowList(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	t.Setenv("GSC_TEST_SECRET", `{"client_id":"id","client_secret":"cs","refresh_token":"rt"}`)
	run(t, "credential", "register", "gsc", "--kind", "google-oauth",
		"--secret", "env:GSC_TEST_SECRET", "--workspace", ws)
	run(t, "source", "add", "search", "--kind", "search-console",
		"--site-url", "sc-domain:example.com", "--credentials", "gsc", "--workspace", ws)

	var spec map[string]any
	out := run(t, "source", "show", "search", "--json", "--workspace", ws)
	if err := json.Unmarshal([]byte(out), &spec); err != nil {
		t.Fatalf("source show --json: %v\n%s", err, out)
	}
	if spec["site_url"] != "sc-domain:example.com" {
		t.Errorf("site_url = %v", spec["site_url"])
	}
	if spec["search_type"] != "web" {
		t.Errorf("search_type = %v, want web", spec["search_type"])
	}
	if sf, _ := spec["start_from"].(string); sf != "all" && sf != "" {
		t.Errorf("start_from = %v, want all (or empty default)", spec["start_from"])
	}
	if spec["kind"] != "search-console" {
		t.Errorf("kind = %v", spec["kind"])
	}

	list := run(t, "source", "list", "--workspace", ws)
	if !strings.Contains(list, "search") || !strings.Contains(list, "search-console") {
		t.Errorf("source list lacks the source:\n%s", list)
	}

	// An explicit type and start date round-trip.
	run(t, "source", "add", "images", "--kind", "search-console",
		"--site-url", "https://www.example.com/", "--credentials", "gsc",
		"--search-type", "image", "--start-from", "2026-01-15", "--workspace", ws)
	out = run(t, "source", "show", "images", "--json", "--workspace", ws)
	spec = nil
	if err := json.Unmarshal([]byte(out), &spec); err != nil {
		t.Fatalf("source show --json: %v\n%s", err, out)
	}
	if spec["search_type"] != "image" || spec["start_from"] != "2026-01-15" {
		t.Errorf("search_type/start_from = %v/%v", spec["search_type"], spec["start_from"])
	}
}

func TestSearchConsoleSourceErrors(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	t.Setenv("GSC_TEST_SECRET", `{"client_id":"id","client_secret":"cs","refresh_token":"rt"}`)
	t.Setenv("GSC_TEST_TOKEN", "tok")
	run(t, "credential", "register", "gsc", "--kind", "google-oauth",
		"--secret", "env:GSC_TEST_SECRET", "--workspace", ws)
	run(t, "credential", "register", "hdr", "--kind", "header", "--header", "Authorization",
		"--secret", "env:GSC_TEST_TOKEN", "--workspace", ws)

	sc := []string{"source", "add", "s", "--kind", "search-console"}
	with := func(extra ...string) []string {
		return append(append([]string{}, sc...), extra...)
	}

	expectCleanFailure(t, ws, "site_url", with("--credentials", "gsc")...)
	expectCleanFailure(t, ws, "site", with("--site-url", "example.com", "--credentials", "gsc")...)
	expectCleanFailure(t, ws, "site", with("--site-url", "ftp://example.com", "--credentials", "gsc")...)
	expectCleanFailure(t, ws, "google-oauth", with("--site-url", "sc-domain:example.com", "--credentials", "hdr")...)
	expectCleanFailure(t, ws, "search_type", with("--site-url", "sc-domain:example.com", "--credentials", "gsc", "--search-type", "bogus")...)
	expectCleanFailure(t, ws, "start_from", with("--site-url", "sc-domain:example.com", "--credentials", "gsc", "--start-from", "yesterday")...)

	// A google-oauth credential cannot authenticate an http source.
	expectCleanFailure(t, ws, "google-oauth",
		"source", "add", "h", "--from", "https://example.com/data.json", "--format", "json", "--credentials", "gsc")
}

// gsc connect tests share the fixed loopback port 53682: no t.Parallel.

const gscRefreshToken = "refresh-token-SECRET-123"
const gscClientSecret = "client-secret-SECRET-456"

func fakeGoogleToken(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"access_token":"at","refresh_token":%q,"expires_in":3600,"token_type":"Bearer"}`, gscRefreshToken)
	}))
	t.Cleanup(srv.Close)
	return srv
}

type connectRun struct {
	cmd    *exec.Cmd
	lines  chan string
	stdout *strings.Builder
	stderr *strings.Builder
	done   chan error
	state  string
}

// startConnect starts `credential connect-google --no-browser` and waits
// for the consent URL on stdout.
func startConnect(t *testing.T, ws, endpoint string, extraEnv ...string) *connectRun {
	t.Helper()
	cmd := exec.Command(binPath, "credential", "connect-google", "gsc", "--no-browser",
		"--client-id", "test-client-id", "--client-secret-env", "GSC_CLIENT_SECRET",
		"--workspace", ws)
	cmd.Env = append(os.Environ(), "GSC_CLIENT_SECRET="+gscClientSecret,
		"CLAVESA_GOOGLE_ENDPOINT="+endpoint)
	cmd.Env = append(cmd.Env, extraEnv...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	r := &connectRun{cmd: cmd, lines: make(chan string, 64), stdout: &strings.Builder{}, stderr: &strings.Builder{}, done: make(chan error, 1)}
	errPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
		}
	})
	errDone := make(chan struct{})
	go func() {
		io.Copy(r.stderr, errPipe)
		close(errDone)
	}()
	outDone := make(chan struct{})
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			r.stdout.WriteString(sc.Text() + "\n")
			r.lines <- sc.Text()
		}
		close(outDone)
	}()
	go func() {
		<-outDone
		<-errDone
		r.done <- cmd.Wait()
	}()

	stateRe := regexp.MustCompile(`[?&]state=([^&\s]+)`)
	deadline := time.After(30 * time.Second)
	for r.state == "" {
		select {
		case l := <-r.lines:
			if m := stateRe.FindStringSubmatch(l); m != nil {
				r.state = m[1]
			}
		case <-deadline:
			t.Fatalf("no consent URL printed; stdout:\n%s", r.stdout.String())
		}
	}
	return r
}

// wait returns the exit error (nil on exit 0) and all output.
func (r *connectRun) wait(t *testing.T, d time.Duration) (error, string) {
	t.Helper()
	select {
	case err := <-r.done:
		// Drain buffered lines are already in stdout; the done signal
		// comes after both pipes closed.
		return err, r.stdout.String() + r.stderr.String()
	case <-time.After(d):
		r.cmd.Process.Kill()
		t.Fatalf("connect-google did not exit in %s; output:\n%s%s", d, r.stdout.String(), r.stderr.String())
		return nil, ""
	}
}

func callback(t *testing.T, query string) {
	t.Helper()
	var resp *http.Response
	var err error
	for i := 0; i < 20; i++ {
		resp, err = http.Get("http://127.0.0.1:53682/callback?" + query)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("callback: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// callbackStatus is callback that returns the status and the body.
func callbackStatus(t *testing.T, query string) (int, string) {
	t.Helper()
	var resp *http.Response
	var err error
	for i := 0; i < 20; i++ {
		resp, err = http.Get("http://127.0.0.1:53682/callback?" + query)
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("callback: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func assertNoSecrets(t *testing.T, out string) {
	t.Helper()
	for _, s := range []string{gscRefreshToken, gscClientSecret} {
		if strings.Contains(out, s) {
			t.Errorf("output leaks %q:\n%s", s, out)
		}
	}
}

func TestConnectGoogleEndToEnd(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	srv := fakeGoogleToken(t)
	r := startConnect(t, ws, srv.URL)
	callback(t, "code=x&state="+r.state)
	err, out := r.wait(t, 30*time.Second)
	if err != nil {
		t.Fatalf("connect-google failed: %v\n%s", err, out)
	}
	assertNoSecrets(t, out)

	show := run(t, "credential", "show", "gsc", "--workspace", ws)
	if !strings.Contains(show, "google-oauth") {
		t.Errorf("credential show lacks kind google-oauth:\n%s", show)
	}
	assertNoSecrets(t, show)

	var secretPath string
	filepath.Walk(filepath.Join(ws, ".clavesa", "credentials"), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(p, ".secret") {
			secretPath = p
		}
		return nil
	})
	if secretPath == "" {
		t.Fatalf("no .secret file under .clavesa/credentials: %v", snapshotFiles(t, ws))
	}
	info, err2 := os.Stat(secretPath)
	if err2 != nil {
		t.Fatal(err2)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("secret mode = %v, want 0600", info.Mode().Perm())
	}
	b, _ := os.ReadFile(secretPath)
	var sec map[string]string
	if err := json.Unmarshal(b, &sec); err != nil {
		t.Fatalf("secret file is not JSON: %v", err)
	}
	if sec["refresh_token"] != gscRefreshToken {
		t.Errorf("secret refresh_token = %q", sec["refresh_token"])
	}

	// The credential works for a source add.
	run(t, "source", "add", "search", "--kind", "search-console",
		"--site-url", "sc-domain:example.com", "--credentials", "gsc", "--workspace", ws)
}

func TestConnectGoogleWrongState(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	srv := fakeGoogleToken(t)
	r := startConnect(t, ws, srv.URL)
	secret := filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")
	// Stray callbacks (a wrong state, no state, Google's error with a
	// wrong state) get 400 and do not end the connect.
	for _, q := range []string{"code=x&state=not-the-state", "code=x", "error=access_denied&state=not-the-state"} {
		code, body := callbackStatus(t, q)
		if code != http.StatusBadRequest || !strings.Contains(body, "Not this connect") {
			t.Errorf("callback %s: %d %q, want 400 Not this connect", q, code, body)
		}
	}
	select {
	case err := <-r.done:
		t.Fatalf("connect-google ended on a stray callback (%v):\n%s%s", err, r.stdout.String(), r.stderr.String())
	case <-time.After(time.Second):
	}
	if _, serr := os.Stat(secret); serr == nil {
		t.Errorf("secret file written on a wrong state")
	}
	// The callback with the right state still finishes it.
	callback(t, "code=x&state="+r.state)
	err, out := r.wait(t, 30*time.Second)
	if err != nil {
		t.Fatalf("connect-google failed after stray callbacks: %v\n%s", err, out)
	}
	assertNoSecrets(t, out)
	if strings.Contains(out, "goroutine ") || strings.Contains(out, "panic:") {
		t.Errorf("crash output:\n%s", out)
	}
	if _, serr := os.Stat(secret); serr != nil {
		t.Errorf("no secret file after the right callback: %v", serr)
	}
}

func TestConnectGoogleAccessDenied(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	srv := fakeGoogleToken(t)
	r := startConnect(t, ws, srv.URL)
	callback(t, "error=access_denied&state="+r.state)
	err, out := r.wait(t, 30*time.Second)
	if err == nil {
		t.Fatalf("want a failure for access_denied:\n%s", out)
	}
	assertNoSecrets(t, out)
	if !strings.Contains(out, "access_denied") && !strings.Contains(strings.ToLower(out), "denied") {
		t.Errorf("message does not say access was denied:\n%s", out)
	}
	if strings.Contains(out, "goroutine ") || strings.Contains(out, "panic:") {
		t.Errorf("crash output:\n%s", out)
	}
	if _, serr := os.Stat(filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")); serr == nil {
		t.Errorf("secret file written despite denial")
	}
}

func TestConnectGoogleTimeout(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	srv := fakeGoogleToken(t)
	r := startConnect(t, ws, srv.URL, "CLAVESA_GOOGLE_CONNECT_TIMEOUT=1s")
	err, out := r.wait(t, 30*time.Second)
	if err == nil {
		t.Fatalf("want a failure on timeout:\n%s", out)
	}
	assertNoSecrets(t, out)
	if strings.Contains(out, "goroutine ") || strings.Contains(out, "panic:") {
		t.Errorf("crash output:\n%s", out)
	}
	if _, serr := os.Stat(filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")); serr == nil {
		t.Errorf("secret file written despite timeout")
	}
}
