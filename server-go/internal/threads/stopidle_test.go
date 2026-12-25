package threads

import (
	"database/sql"
	"strings"
	"testing"
)

// TestG181StopIdle: a stop Go starts itself with Node idle is served as a
// client's: a Node-less turn stops in Go (broadcasts, registry, gate), a
// thread with no generation gets the reset; a claimed send, Node awake or
// no thread is not served (the caller asks Node). Node is never woken.
func TestG181StopIdle(t *testing.T) {
	r := newLocalHubRig(t)
	runner := &nodeLessCtlRunner{ctlRunner: ctlRunner{log: r.log, live: map[string]bool{"tu1": true}}, stopped: map[string]bool{}}
	r.svc.ctl.Runner = runner
	gen := r.svc.ctl.Gen
	gen.NodeSet("th1")
	if !gen.GoOwn("th1", "tu1") {
		t.Fatal("GoOwn")
	}
	c := r.dial()
	if got := read(t, c); !strings.HasPrefix(got, `{"type":"generating_snapshot"`) {
		t.Fatal(got)
	}
	if !r.svc.StopIdle("th1") {
		t.Fatal("Node-less turn: not served")
	}
	for _, want := range []string{
		`{"type":"thread_generating","data":{"id":"th1","isGenerating":false},"timestamp":"`,
		`{"type":"generation_stopped","data":{"threadId":"th1"},"timestamp":"`,
	} {
		if got := read(t, c); !strings.HasPrefix(got, want) {
			t.Fatalf("got %s\nwant %s…", got, want)
		}
	}
	if got := strings.Join(r.log.snapshot(), ","); got != "hold tu1,stop-local tu1,release tu1" {
		t.Fatalf("log %s", got)
	}
	if gen.Busy("th1") {
		t.Fatal("registry entry kept")
	}

	// No generation: the reset broadcast.
	if !r.svc.StopIdle("th2") {
		t.Fatal("no generation: not served")
	}
	if got := read(t, c); !strings.HasPrefix(got, `{"type":"thread_generating","data":{"id":"th2","isGenerating":false,"reason":"reset"}`) {
		t.Fatal(got)
	}

	// A claimed send: Node's.
	if _, ok := r.svc.ClaimIdle("th3"); !ok {
		t.Fatal("claim")
	}
	if r.svc.StopIdle("th3") {
		t.Fatal("claimed send served in Go")
	}
	if r.svc.StopIdle("") {
		t.Fatal("no thread served")
	}
	if d := r.demanded.Load(); d != nil {
		t.Fatalf("Node asked for: %v", d)
	}

	// Node awake: Node's.
	r.idle.Store(false)
	if r.svc.StopIdle("th2") {
		t.Fatal("Node awake: served in Go")
	}
	var nilSvc *Service
	if nilSvc.StopIdle("th1") {
		t.Fatal("nil service")
	}
}

// With Node up a Node-less turn is still Go's alone (G236): Node holds
// nothing to stop, so asking it left the turn running to its end.
func TestStopIdleNodeLessTurnWithNodeUp(t *testing.T) {
	h := newCtlHarness(t)
	db := idleStopDB(t)
	h.svc.ctl.DB = func() *sql.DB { return db }
	runner := &nodeLessCtlRunner{ctlRunner: ctlRunner{log: h.log, live: map[string]bool{"u1": true}}, stopped: map[string]bool{}}
	h.svc.ctl.Runner = runner
	h.own(t)
	if !h.svc.StopIdle("th1") {
		t.Fatal("not served")
	}
	if h.gen.Busy("th1") {
		t.Fatal("the thread is still busy")
	}
	h.log.waitFor(t, "release u1")
}
