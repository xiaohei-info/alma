package server

import (
	"context"
	"database/sql"
	"testing"

	"github.com/yetone/alma/server-go/internal/genreg"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/personal"
	"github.com/yetone/alma/server-go/internal/threads"
)

// With Node up (a plugin is on, an ACP model), a lane's turn is Node's to
// stop. The stop used to end at Go's no, so the turn ran on and kept its
// lane busy for as long as its tools took.
func TestRoomLaneStopAsksNode(t *testing.T) {
	db, _ := openBotsServerTestDB(t)
	var asked []string
	s := &Server{db: db}
	s.Personal = &personal.Service{Node: &personal.NodeHost{Call: func(_ context.Context, body any, _ bool) (any, error) {
		o, _ := jsonx.AsObject(body)
		asked = append(asked, o.Val("op").(string)+" "+o.Val("threadId").(string))
		return nil, nil
	}}}
	s.Threads = threads.New(func() string { return "" }, "", nil, nil, nil)
	gen := &genreg.Registry{}
	s.Threads.EnableControls(&threads.Controls{Gen: gen, DB: func() *sql.DB { return db }})
	idle := false
	s.Threads.LocalHub = func() bool { return idle }
	h := &serverBotHost{s: s}

	gen.NodeSet("lane")
	h.StopGeneration("lane")
	if len(asked) != 1 || asked[0] != "stopGeneration lane" {
		t.Fatalf("Node was asked %q, want stopGeneration lane", asked)
	}
	// Go serves what it can alone, as before.
	gen.NodeDelete("lane")
	idle = true
	h.StopGeneration("lane")
	if len(asked) != 1 {
		t.Fatalf("Node was asked %q with nothing of its own to stop", asked)
	}
}
