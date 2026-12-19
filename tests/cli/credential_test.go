//go:build integration

package integration

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// `credential add` is `credential register` (as `source add` is to
// `source register`): the hosted connect page and the docs print
// `clavesa credential register`, and `add` must work too.
func TestCredentialAddAlias(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	t.Setenv("GSC_TEST_SECRET", `{"client_id":"id","client_secret":"cs","refresh_token":"rt"}`)
	out := run(t, "credential", "add", "gsc", "--kind", "google-oauth",
		"--secret", "env:GSC_TEST_SECRET", "--workspace", ws)
	if !strings.Contains(out, "Registered credential gsc (google-oauth, env backend)") {
		t.Errorf("credential add: %q", out)
	}
	if show := run(t, "credential", "show", "gsc", "--workspace", ws); !strings.Contains(show, "google-oauth") {
		t.Errorf("credential show after add:\n%s", show)
	}
}

// A delete removes the registry entry only. A Secrets Manager secret
// stays in AWS, so the command names it, and the command that deletes
// it, on stderr. A credential with no AWS secret prints nothing there.
func TestCredentialDeletePrintsLeftSecret(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	arn := "arn:aws:secretsmanager:eu-north-1:111122223333:secret:clavesa/test-ws/gsc-AbCdEf"
	run(t, "credential", "register", "gsc", "--kind", "google-oauth", "--secret", arn, "--workspace", ws)
	run(t, "credential", "register", "hdr", "--kind", "header", "--header", "Authorization",
		"--secret", "env:SOME_KEY", "--workspace", ws)

	del := func(name string) (string, string) {
		t.Helper()
		cmd := exec.Command(binPath, "credential", "delete", name, "--workspace", ws)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("credential delete %s: %v\nstderr: %s", name, err, stderr.String())
		}
		return stdout.String(), stderr.String()
	}

	stdout, stderr := del("gsc")
	if !strings.Contains(stdout, "Deleted credential: gsc") {
		t.Errorf("stdout %q", stdout)
	}
	want := "The secret " + arn + " stays in Secrets Manager. Delete it with: aws secretsmanager delete-secret --secret-id " + arn
	if strings.TrimSpace(stderr) != want {
		t.Errorf("stderr %q, want %q", stderr, want)
	}

	if _, stderr := del("hdr"); stderr != "" {
		t.Errorf("delete of an env: credential printed on stderr: %q", stderr)
	}
}
