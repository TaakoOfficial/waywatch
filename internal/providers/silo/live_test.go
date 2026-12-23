package silo

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

func event(id string, seq int64, paused bool, withSession bool) json.RawMessage {
	d := map[string]any{"session_id": id, "seq": seq}
	if withSession {
		d["session"] = map[string]any{"session_id": id, "media_item_id": "m1", "is_paused": paused, "position_seconds": 12}
	}
	b, _ := json.Marshal(d)
	return b
}

func row(id string, seq int64, state providers.PlayState) liveSession {
	return liveSession{seq: seq, s: providers.Session{ID: id, State: state}}
}

func states(l *liveSessions) map[string]providers.PlayState {
	out := map[string]providers.PlayState{}
	for _, e := range l.list {
		out[e.s.ID] = e.s.State
	}
	return out
}

func TestLiveAppliesLifecycleEvents(t *testing.T) {
	var l liveSessions
	now := time.Now()
	if l.apply("session.started", event("a", 1, false, true), now) {
		t.Fatal("applied without a list")
	}
	l.replace([]liveSession{row("a", 5, providers.StatePlaying)}, now)

	if !l.apply("session.paused", event("a", 6, true, true), now) || states(&l)["a"] != providers.StatePaused {
		t.Fatalf("pause: %v", states(&l))
	}
	if !l.apply("session.resumed", event("a", 4, false, true), now) || states(&l)["a"] != providers.StatePaused {
		t.Fatal("an older event replaced a newer state")
	}
	if !l.apply("session.started", event("b", 7, false, true), now) || states(&l)["b"] != providers.StatePlaying {
		t.Fatal("start")
	}
	if !l.apply("session.stopped", event("a", 8, false, false), now) || len(l.list) != 1 {
		t.Fatalf("stop: %v", states(&l))
	}
	if !l.apply("session.resumed", event("a", 7, false, true), now) || len(l.list) != 1 {
		t.Fatal("a late event revived a stopped session")
	}
	for name, ok := range map[string]bool{
		"replaced":        l.apply("sessions.replaced", json.RawMessage("null"), now),
		"no data":         l.apply("session.started", nil, now),
		"no session":      l.apply("session.started", event("c", 9, false, false), now),
		"no sequence":     l.apply("session.stopped", event("b", 0, false, false), now),
		"unknown kind":    l.apply("session.moved", event("b", 10, false, true), now),
		"not even object": l.apply("session.paused", json.RawMessage(`"x"`), now),
	} {
		if ok {
			t.Errorf("%s: want a fetch", name)
		}
	}
}

func TestLiveMergesAListWithNewerEvents(t *testing.T) {
	var l liveSessions
	asked := time.Now()
	l.replace([]liveSession{row("stays", 1, providers.StatePlaying), row("stops", 2, providers.StatePlaying), row("missed", 3, providers.StatePlaying)}, asked)
	during := asked.Add(time.Second)
	l.apply("session.paused", event("stays", 10, true, true), during)
	l.apply("session.stopped", event("stops", 11, false, false), during)
	l.apply("session.started", event("new", 12, false, true), during)
	// The list was built before the events; "missed" ended without one.
	l.replace([]liveSession{row("stays", 1, providers.StatePlaying), row("stops", 2, providers.StatePlaying)}, asked)
	got := states(&l)
	if len(got) != 2 || got["stays"] != providers.StatePaused || got["new"] != providers.StatePlaying {
		t.Fatalf("merged = %v", got)
	}
	// A later list is the truth again.
	l.replace([]liveSession{row("stays", 13, providers.StatePlaying)}, during.Add(time.Second))
	if got := states(&l); len(got) != 1 || got["stays"] != providers.StatePlaying {
		t.Fatalf("later list = %v", got)
	}
	// Without sequence numbers the time decides.
	l.replace([]liveSession{row("stops", 0, providers.StatePlaying)}, during.Add(time.Second))
	if len(l.list) != 1 {
		t.Fatal("a session listed after its stop must show")
	}
}
