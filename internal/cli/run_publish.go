package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/service"
)

// noPublishEnv turns the run-end publish off, like --no-publish.
const noPublishEnv = "CLAVESA_NO_PUBLISH"

// runEndPublish publishes the workspace summary at the end of a local run
// (ADR-032 section 2). (nil, nil) means there was nothing to publish.
// Tests swap it for a fake.
var runEndPublish = func(ctx context.Context, cmd *cobra.Command, ws string) (*service.PublishResult, error) {
	svc, _, err := newService(cmd)
	if err != nil {
		return nil, err
	}
	return svc.PublishAfterRun(ctx)
}

// publishOff reports whether --no-publish or CLAVESA_NO_PUBLISH turns the
// run-end publish off.
func publishOff(flag bool) bool {
	if flag {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv(noPublishEnv))) {
	case "", "0", "false", "no":
		return false
	}
	return true
}

// publishAfterLocalRun runs the run-end publish and returns what the
// command ends with: the run's own error (the publish's is then printed),
// else an error for a publish that failed or is incomplete, so a nightly job
// sees it. Stdout (the --json document) is untouched.
func publishAfterLocalRun(cmd *cobra.Command, ws string, noPublish bool, runErr error, stderr io.Writer) error {
	if publishOff(noPublish) {
		return runErr
	}
	ctx := context.Background()
	if cmd != nil && cmd.Context() != nil {
		ctx = cmd.Context()
	}
	res, err := runEndPublish(ctx, cmd, ws)
	if err != nil {
		err = fmt.Errorf("hosted: summary not published: %s", oneLine(err.Error()))
	} else if res != nil {
		fmt.Fprintf(stderr, "Hosted: published summary to %s\n", res.URI)
		if err = res.Err(); err != nil {
			err = fmt.Errorf("hosted: %w", err)
		}
	}
	if runErr != nil {
		if err != nil {
			fmt.Fprintln(stderr, err)
		}
		return runErr
	}
	if err != nil {
		return fmt.Errorf("the pipeline's tables are written, but the publish failed: %w", err)
	}
	return nil
}
