package cli

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/service"
)

// fakeRunEndPublish swaps the run-end publish for the test.
func fakeRunEndPublish(t *testing.T, res *service.PublishResult, err error) *int {
	t.Helper()
	calls := 0
	prev := runEndPublish
	runEndPublish = func(context.Context, *cobra.Command, string) (*service.PublishResult, error) {
		calls++
		return res, err
	}
	t.Cleanup(func() { runEndPublish = prev })
	return &calls
}

// TestRunEndPublish: a publish that fails or is incomplete fails a run that
// succeeded, and never hides the error of one that failed; success is one
// line; nothing to publish prints nothing; the flag and the env var turn it
// off.
func TestRunEndPublish(t *testing.T) {
	t.Setenv(noPublishEnv, "")
	const published = "Hosted: published summary to s3://b/summaries/w.json\n"
	runFailed := errors.New("node daily failed")
	ok := &service.PublishResult{URI: "s3://b/summaries/w.json"}
	partial := &service.PublishResult{URI: ok.URI, Incomplete: []string{"dataset a left out", "dataset b: boom"}}
	for _, c := range []struct {
		name       string
		res        *service.PublishResult
		pubErr     error
		runErr     error
		wantErr    []string // parts of the returned error; none = no error
		wantStderr []string
	}{
		{name: "complete", res: ok, wantStderr: []string{published}},
		{name: "complete, run failed", res: ok, runErr: runFailed, wantErr: []string{"node daily failed"}, wantStderr: []string{published}},
		{name: "not hosted"},
		{name: "failed", pubErr: errors.New("assume role: AccessDenied\n  (more detail)"),
			wantErr: []string{"tables are written", "summary not published: assume role: AccessDenied (more detail)"}},
		{name: "incomplete", res: partial, wantErr: []string{"incomplete", "2 parts", "dataset a left out", "dataset b: boom"}, wantStderr: []string{published}},
		{name: "incomplete, run failed", res: partial, runErr: runFailed, wantErr: []string{"node daily failed"},
			wantStderr: []string{published, "dataset b: boom"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var stderr bytes.Buffer
			calls := fakeRunEndPublish(t, c.res, c.pubErr)
			err := publishAfterLocalRun(nil, "/ws", false, c.runErr, &stderr)
			if *calls != 1 || (err != nil) != (len(c.wantErr) > 0) || (stderr.Len() > 0) != (len(c.wantStderr) > 0) {
				t.Fatalf("calls=%d err=%v stderr=%q", *calls, err, stderr.String())
			}
			for _, w := range c.wantErr {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
			for _, w := range c.wantStderr {
				if !strings.Contains(stderr.String(), w) {
					t.Errorf("stderr %q lacks %q", stderr.String(), w)
				}
			}
			if c.runErr != nil && !errors.Is(err, c.runErr) {
				t.Errorf("error %v is not the run's own", err)
			}
		})
	}

	var stderr bytes.Buffer
	calls := fakeRunEndPublish(t, nil, errors.New("x"))
	err := publishAfterLocalRun(nil, "/ws", true, nil, &stderr)
	t.Setenv(noPublishEnv, "1")
	err = errors.Join(err, publishAfterLocalRun(nil, "/ws", false, nil, &stderr))
	if *calls != 0 || stderr.Len() != 0 || err != nil {
		t.Errorf("--no-publish / %s=1: calls=%d err=%v stderr=%q", noPublishEnv, *calls, err, stderr.String())
	}
	t.Setenv(noPublishEnv, "0")
	if err := publishAfterLocalRun(nil, "/ws", false, nil, &stderr); *calls != 1 || err == nil {
		t.Errorf("%s=0 must keep the publish on", noPublishEnv)
	}
}
