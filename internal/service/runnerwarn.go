package service

import (
	"bytes"
	"io"
	"strings"
	"sync"
)

// Runner warnings a user must see in the CLI output, not only in the
// run's _bundle.log: the nightly jobs keep the CLI output (cronrun keeps
// the last 40 lines of a job's log, which the podbay app's Nightly tab
// shows), and nobody opens the bundle log of a run that succeeded. A line
// of the runner's stderr that carries one of these markers is collected
// and printed once to the CLI's stderr when the container exits, so it
// stands just above the run's summary at the end of the output.
var echoedRunnerWarnings = []string{
	// clavesa_bots.flag_bots ran without session= and event= (ADR-043):
	// the run succeeds, and the site's datacenter scanners count as people.
	"WARNING clavesa_bots",
}

// warningEcho is an io.Writer over the runner's stderr that collects each
// distinct complete line holding an echoedRunnerWarnings marker; Close
// writes them to out, once each, in the order seen. Other lines are
// dropped. Safe for concurrent writes.
type warningEcho struct {
	mu    sync.Mutex
	out   io.Writer
	buf   []byte
	lines []string
	seen  map[string]bool
}

func newWarningEcho(out io.Writer) *warningEcho { return &warningEcho{out: out} }

func (w *warningEcho) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.echo(string(w.buf[:i]))
		w.buf = w.buf[i+1:]
	}
	// A runner that never ends a line must not grow the buffer forever.
	if len(w.buf) > 64*1024 {
		w.buf = w.buf[:0]
	}
	return len(p), nil
}

// Close takes a last line that had no newline, then writes the collected
// warnings to out. Errors writing to the CLI's stderr are not the run's
// problem.
func (w *warningEcho) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.buf) > 0 {
		w.echo(string(w.buf))
		w.buf = w.buf[:0]
	}
	for _, line := range w.lines {
		_, _ = io.WriteString(w.out, line+"\n")
	}
	w.lines = nil
	return nil
}

func (w *warningEcho) echo(line string) {
	line = strings.TrimRight(line, "\r")
	for _, m := range echoedRunnerWarnings {
		if strings.Contains(line, m) {
			if w.seen == nil {
				w.seen = map[string]bool{}
			}
			if !w.seen[line] {
				w.seen[line] = true
				w.lines = append(w.lines, line)
			}
			return
		}
	}
}
