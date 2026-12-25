package server

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/genreg"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/msgtree"
	"github.com/yetone/alma/server-go/internal/startup"
	"github.com/yetone/alma/server-go/internal/threads"
	"github.com/yetone/alma/server-go/internal/threadshttp"
)

// laneTurnHost is the server's host whose lane turns answer at once.
type laneTurnHost struct {
	*serverBotHost
	turns chan bots.StartBotTurnOpts
}

func (h *laneTurnHost) StartBotTurn(ctx context.Context, opts bots.StartBotTurnOpts) error {
	h.turns <- opts
	go endLaneTurn(h.s, opts.ThreadID)
	return nil
}

func (h *laneTurnHost) NotifyRoomReply(context.Context, string, string) {}

// endLaneTurn is a turn of lane ending with the reply "the answer".
func endLaneTurn(s *Server, lane string) {
	id := lane + "--answer"
	_, _ = s.db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES (?, ?, ?, 'z', 'x', 'x')`,
		id, lane, `{"id":"answer","role":"assistant","parts":[{"type":"text","text":"the answer"}]}`)
	s.Bots.ObserveThreadEvent(fmt.Appendf(nil, `{"type":"generation_completed","data":{"threadId":%q,"assistantMessageId":%q}}`, lane, id))
}

type laneRecovery struct {
	s          *Server
	host       *laneTurnHost
	room, lane string
}

// newLaneRecovery is a server just started again: a chat, and a room
// member's lane, were in the middle of a turn when the app quit.
func newLaneRecovery(t *testing.T) *laneRecovery {
	t.Helper()
	ctx := context.Background()
	db, dir := openBotsServerTestDB(t)
	t.Setenv("ALMA_USER_DATA_DIR", dir)
	s := &Server{cfg: Config{DataDir: dir}, db: db}
	s.Threads = threads.New(func() string { return "" }, "", nil, nil, nil)
	s.Threads.EnableControls(&threads.Controls{Gen: &genreg.Registry{}, DB: s.DB})
	s.Threads.LocalHub = func() bool { return true }
	host := &laneTurnHost{serverBotHost: &serverBotHost{s: s, ths: &threadshttp.Service{DB: s.DB}}, turns: make(chan bots.StartBotTurnOpts, 8)}
	reg := bots.NewRegistry(s.DB, dir)
	if _, err := reg.EnsureDefaultBot(ctx, ""); err != nil {
		t.Fatal(err)
	}
	s.Bots = bots.NewOrchestrator(reg)
	s.Bots.Attach(host)
	room, err := s.Bots.CreateRoom(ctx, bots.CreateRoomInput{Title: "Launch", MemberBotIDs: []string{bots.DefaultBotID}})
	if err != nil {
		t.Fatal(err)
	}
	lane, err := host.CreateRoomLane(ctx, room.ThreadID, bots.DefaultBotID, "Room lane", "p:m")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	if _, err := db.Exec(`UPDATE chat_threads SET model = 'p:m'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO chat_threads (id, title, model, created_at, updated_at) VALUES ('chat', 'Chat', 'p:m', ?, ?)`, now, now); err != nil {
		t.Fatal(err)
	}
	if err := msgtree.Insert(ctx, db, msgtree.Request{ThreadID: room.ThreadID, Role: "user", AppendToActivePath: true, ParentFromPath: true,
		Row: msgtree.Row{ID: "ask", SlotID: "ask", Message: `{"id":"ask","role":"user","parts":[{"type":"text","text":"how is it going?"}]}`}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"chat", lane} {
		if _, err := db.Exec(`INSERT INTO chat_messages (id, thread_id, message, timestamp, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
			id+"--cut", id, g51Interrupted, now, now, now); err != nil {
			t.Fatal(err)
		}
		s.bootResets = append(s.bootResets, startup.Reset{ID: id, UpdatedAt: &now})
	}
	return &laneRecovery{s: s, host: host, room: room.ThreadID, lane: lane}
}

func (l *laneRecovery) roomReplies(t *testing.T) (n int) {
	t.Helper()
	if err := l.s.db.QueryRow(`SELECT count(*) FROM chat_messages WHERE thread_id = ? AND message LIKE '%the answer%'`, l.room).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A member the restart cut off is woken by its room and answers there, once;
// it is not resumed as a chat, whose reply nobody would post.
func TestRestartWakesTheRoomLane(t *testing.T) {
	defer func(d time.Duration) { recoveryDelay = d }(recoveryDelay)
	recoveryDelay = time.Millisecond
	l := newLaneRecovery(t)
	chats, lanes, err := l.s.recoveryPick(t.Context(), l.s.db)
	if err != nil {
		t.Fatal(err)
	}
	if len(chats) != 1 || chats[0].id != "chat" || len(lanes) != 1 || lanes[0].id != l.lane {
		t.Fatalf("chats %+v, lanes %+v", chats, lanes)
	}
	l.s.recoverLanes(t.Context(), l.s.db)
	select {
	case turn := <-l.host.turns:
		if turn.ThreadID != l.lane || turn.RoomThreadID != l.room || !turn.Recovery {
			t.Fatalf("turn %+v", turn)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the lane was not woken")
	}
	for deadline := time.Now().Add(5 * time.Second); l.roomReplies(t) == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the reply did not reach the room")
		}
	}
	// Woken already: the room has its answer.
	l.s.Bots.WakeInterrupted(l.room, bots.DefaultBotID)
	time.Sleep(700 * time.Millisecond) // past the wake's debounce
	if n := l.roomReplies(t); n != 1 || len(l.host.turns) != 0 {
		t.Fatalf("%d replies, %d more turns", n, len(l.host.turns))
	}
}

// A paused room stays quiet after a restart.
func TestRestartLeavesAPausedRoomQuiet(t *testing.T) {
	defer func(d time.Duration) { recoveryDelay = d }(recoveryDelay)
	recoveryDelay = time.Millisecond
	l := newLaneRecovery(t)
	if _, err := l.s.Bots.PauseRoom(t.Context(), l.room, ""); err != nil {
		t.Fatal(err)
	}
	l.s.recoverLanes(t.Context(), l.s.db)
	time.Sleep(800 * time.Millisecond) // past the delay and the wake's debounce
	if len(l.host.turns) != 0 || l.roomReplies(t) != 0 {
		t.Fatal("a paused room's bot ran")
	}
}

// The turn is marked as the startup recovery's, so the crash-loop guard
// counts it like a chat's.
func TestRecoveredLaneTurnIsMarked(t *testing.T) {
	l := newLaneRecovery(t)
	frames := make(chan string, 1)
	l.s.Threads.IdleBuild = func(context.Context, threads.IdleSend) (string, func(), func(), string) {
		return "", nil, nil, "unused"
	}
	l.s.Threads.UserSave = func(context.Context, *jsonx.Object, func(context.Context, string, any) error, func(string, string, string)) *jsonx.Object {
		return nil
	}
	l.s.Threads.OnEntry = func(_ string, frame []byte, _ bool) {
		select {
		case frames <- string(frame):
		default:
		}
	}
	if err := l.host.serverBotHost.StartBotTurn(t.Context(), bots.StartBotTurnOpts{ThreadID: l.lane, Model: "p:m", BotID: bots.DefaultBotID,
		RoomThreadID: l.room, Source: "bot-room", UserText: "[hi]", Recovery: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-frames:
		if !strings.Contains(f, `"userMessageMetadata":{"isRecoveryInjected":true}`) {
			t.Fatalf("frame %s", f)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no turn")
	}
}
