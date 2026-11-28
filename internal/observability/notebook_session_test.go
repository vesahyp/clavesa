package observability

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestNotebookSpawnRespawnsIdleExitedWorker: the warm server exits by
// itself after CLAVESA_QUERY_SERVER_IDLE_SECONDS. A notebook opened after
// that must start a new worker and a new REPL without an error, not POST
// to the dead port the map still holds.
func TestNotebookSpawnRespawnsIdleExitedWorker(t *testing.T) {
	// A port that refuses connections: listen, note the port, close.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repl/spawn" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"repl_id": "r1", "session_id": "s1"})
	}))
	defer live.Close()
	livePort := live.Listener.Addr().(*net.TCPAddr).Port

	p := NewPersistentQueryRunner("/tmp/ws")
	spawns := 0
	p.spawnFn = func(ctx context.Context, warehouse string) (string, int, error) {
		spawns++
		return "", livePort, nil // empty container id: evict runs no docker stop
	}
	// The worker the map holds from before the idle exit.
	old := &warmWorker{port: deadPort, state: workerReady}
	old.once.Do(func() {})
	p.workers["/wh"] = old

	r := &notebookSessionRunner{warm: p, httpC: http.DefaultClient, sessions: map[string]*notebookSession{}}
	sess, err := r.getOrSpawn(context.Background(), "nb1", "/wh")
	if err != nil {
		t.Fatalf("getOrSpawn after idle exit: %v", err)
	}
	if sess.replID != "r1" {
		t.Errorf("replID = %q, want r1", sess.replID)
	}
	if spawns != 1 {
		t.Errorf("spawns = %d, want 1", spawns)
	}
	if got := p.WarmWorkerBaseURL("/wh"); got == "" || p.workers["/wh"] == old {
		t.Errorf("dead worker still tracked (base %q)", got)
	}
}

// TestNotebookSpawnStartsMissingWorker: no worker tracked at all (evicted
// by a pipeline run, or never warmed) starts one instead of failing.
func TestNotebookSpawnStartsMissingWorker(t *testing.T) {
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"repl_id": "r2", "session_id": "s2"})
	}))
	defer live.Close()
	p := NewPersistentQueryRunner("/tmp/ws")
	p.spawnFn = func(ctx context.Context, warehouse string) (string, int, error) {
		return "", live.Listener.Addr().(*net.TCPAddr).Port, nil
	}
	r := &notebookSessionRunner{warm: p, httpC: http.DefaultClient, sessions: map[string]*notebookSession{}}
	if _, err := r.getOrSpawn(context.Background(), "nb", "/wh"); err != nil {
		t.Fatalf("getOrSpawn with no worker: %v", err)
	}
}
