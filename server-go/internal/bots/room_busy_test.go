package bots

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// newBusyFixture is a room with one member whose first turn, on "first",
// runs and does not hear its stop.
func newBusyFixture(t *testing.T) *groupFixture {
	t.Helper()
	g := newGroupFixture(t)
	roomLaneBusyWait, roomPreemptWait = 20*time.Millisecond, 20*time.Millisecond
	for _, id := range []string{DefaultBotID, g.des.ID} {
		if _, err := g.orch.RemoveMember(g.ctx, g.room.ThreadID, id); err != nil {
			t.Fatal(err)
		}
	}
	g.host.mu.Lock()
	g.host.stuck = true
	g.host.mu.Unlock()
	g.owner(t, "first")
	g.waitTurns(t, 1)
	return g
}

func (g *groupFixture) refused() int {
	g.host.mu.Lock()
	defer g.host.mu.Unlock()
	return g.host.refused
}

func (g *groupFixture) waitRefused(t *testing.T, n int) {
	t.Helper()
	waitForCondition(t, 5*time.Second, func() bool { return g.refused() >= n })
}

// notices is what the room itself said.
func (g *groupFixture) notices() []string {
	g.host.mu.Lock()
	defer g.host.mu.Unlock()
	var out []string
	for _, p := range g.host.posted {
		if p.source == "room-system" {
			out = append(out, p.text)
		}
	}
	return out
}

// The owner speaks while a bot runs a long tool, and the turn takes its time
// to stop. The run that finds the lane busy is tried again once the lane is
// free, with no new message; the old turn's draft is not taken for its reply.
func TestRoomBusyLaneIsTriedAgain(t *testing.T) {
	g := newBusyFixture(t)
	g.owner(t, "second")
	g.waitRefused(t, 3) // more than one run found it busy
	if !g.host.finishLane(g.room.ThreadID, g.dev.ID, "a stale draft") {
		t.Fatal("the first turn is gone")
	}
	g.waitTurns(t, 2)
	if text := g.turns()[1].UserText; !strings.Contains(text, "second") {
		t.Fatalf("the unread was lost:\n%s", text)
	}
	g.host.finishLane(g.room.ThreadID, g.dev.ID, "answer")
	waitForCondition(t, 2*time.Second, func() bool { return len(g.posts()) > 0 })
	g.settle(t)
	time.Sleep(50 * time.Millisecond) // no retry is left over
	if got := postTexts(g.posts()); !slices.Equal(got, []string{"answer"}) || len(g.turns()) != 2 {
		t.Fatalf("posts %q after %d turns, want the answer once, after 2", got, len(g.turns()))
	}
}

// A run waiting for its busy lane has shown the bot nothing yet: stopped
// there, it leaves its messages unread.
func TestRoomBusyWaitStoppedKeepsUnread(t *testing.T) {
	g := newBusyFixture(t)
	roomLaneBusyWait = 5 * time.Second
	g.owner(t, "second")
	g.waitRefused(t, 1)
	g.owner(t, "third")
	g.host.finishLane(g.room.ThreadID, g.dev.ID, "a stale draft")
	g.waitTurns(t, 2)
	if text := g.turns()[1].UserText; !strings.Contains(text, "second") || !strings.Contains(text, "third") {
		t.Fatalf("the unread was lost:\n%s", text)
	}
}

// A lane that never frees up: the tries end, the room says so once, and the
// next message starts over with everything unread.
func TestRoomBusyLaneGivesUpWithANotice(t *testing.T) {
	g := newBusyFixture(t)
	g.owner(t, "second")
	waitForCondition(t, 10*time.Second, func() bool { return len(g.notices()) > 0 })
	g.settle(t)
	n := g.refused()
	time.Sleep(50 * time.Millisecond)
	if got := g.notices(); len(got) != 1 || !strings.Contains(got[0], g.dev.Name) || g.refused() != n {
		t.Fatalf("notices %q, refused %d then %d", got, n, g.refused())
	}
	g.host.finishLane(g.room.ThreadID, g.dev.ID, "a stale draft")
	g.owner(t, "third")
	g.waitTurns(t, 2)
	if text := g.turns()[1].UserText; !strings.Contains(text, "second") || !strings.Contains(text, "third") {
		t.Fatalf("the unread was lost:\n%s", text)
	}
}

// Pausing the room, removing the bot or pressing Stop drops the retry.
func TestRoomBusyRetryIsCancelled(t *testing.T) {
	for name, cancel := range map[string]func(*groupFixture){
		"pause":  func(g *groupFixture) { _, _ = g.orch.PauseRoom(g.ctx, g.room.ThreadID, "") },
		"remove": func(g *groupFixture) { _, _ = g.orch.RemoveMember(g.ctx, g.room.ThreadID, g.dev.ID) },
		"stop":   func(g *groupFixture) { g.orch.StopRoom(g.room.ThreadID) },
	} {
		t.Run(name, func(t *testing.T) {
			g := newBusyFixture(t)
			roomBusyRetry = 100 * time.Millisecond
			g.owner(t, "second")
			g.waitRefused(t, 1)
			g.settle(t) // the run gave up; its retry is waiting
			cancel(g)
			n := g.refused()
			time.Sleep(250 * time.Millisecond)
			if g.refused() != n || len(g.turns()) != 1 {
				t.Fatalf("ran again after it was cancelled: refused %d then %d, %d turns", n, g.refused(), len(g.turns()))
			}
		})
	}
}
