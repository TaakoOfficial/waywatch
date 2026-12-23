package sessions

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/database"
	"github.com/TaakoOfficial/waywatch/internal/events"
	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/servers"
)

type cacheProvider struct {
	userListProvider
	list      []providers.Session
	positions bool
	fetches   int
}

func (p *cacheProvider) Sessions(context.Context) ([]providers.Session, error) {
	p.fetches++
	return append([]providers.Session(nil), p.list...), nil
}
func (p *cacheProvider) CachedSessions() ([]providers.Session, bool) {
	return append([]providers.Session(nil), p.list...), true
}
func (p *cacheProvider) PushesPositions() bool { return p.positions }

func newFollowWorker(t *testing.T, p providers.Provider) *worker {
	t.Helper()
	ctx := context.Background()
	db, err := database.Open(ctx, filepath.Join(t.TempDir(), "f.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	res, err := db.W.Exec(`INSERT INTO servers(name,provider,url,credential_enc,created_at,updated_at) VALUES('s','plex','http://h',x'00',0,0)`)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := res.LastInsertId()
	tr := NewTracker(servers.NewStore(db, nil), NewStore(db), events.NewHub(), slog.New(slog.NewTextHandler(io.Discard, nil)), DefaultConfig(), 10*time.Second, 1)
	return &worker{t: tr, id: id, srv: &servers.Server{ID: id, Name: "s"}, prov: p, machine: NewMachine(id, DefaultConfig())}
}

func about(d, want time.Duration) bool { return d > want-2*time.Second && d <= want }

func TestCachedListsPostponeFetches(t *testing.T) {
	a := sess("a", "i1", 1000, providers.StatePlaying)
	b := sess("b", "i2", 1000, providers.StatePlaying)
	a.PositionAt, b.PositionAt = t0, t0
	p := &cacheProvider{list: []providers.Session{a, b}, positions: true}
	w := newFollowWorker(t, p)
	ctx := context.Background()

	if d := w.poll(ctx); d != 10*time.Second {
		t.Fatalf("without events the base rate applies, got %s", d)
	}
	w.realtime, w.following = true, true
	if d := w.poll(ctx); d != 30*time.Second {
		t.Fatalf("while following = %s", d)
	}
	// Position reports flow: the list is only fetched once a minute.
	w.lastFetch = time.Now().Add(-40 * time.Second)
	if d, ok := w.applyPushed(ctx, nil); !ok || !about(d, 20*time.Second) {
		t.Fatalf("next fetch in %s, want about 20s", d)
	}
	// Events without positions leave the fetch for positions where it was.
	p.positions = false
	w.lastFetch = time.Now().Add(-25 * time.Second)
	if d, _ := w.applyPushed(ctx, nil); !about(d, 5*time.Second) {
		t.Fatalf("next fetch in %s, want about 5s", d)
	}
	// Nor do they delay a fetch another event asked for.
	w.fetchDue = time.Now().Add(time.Second)
	if d, _ := w.applyPushed(ctx, nil); d > time.Second {
		t.Fatalf("a due fetch moved to %s", d)
	}
	// An unreachable server is not shown as online because of old events.
	w.failures = 1
	if _, ok := w.applyPushed(ctx, nil); ok {
		t.Fatal("cached list applied while the server does not answer")
	}
	if p.fetches != 2 {
		t.Fatalf("%d fetches, want 2", p.fetches)
	}
}

// Repeating an old report must not count as time without progress.
func TestCachedListIsNotAStall(t *testing.T) {
	m := NewMachine(1, DefaultConfig())
	s := sess("a", "i1", 1000, providers.StatePlaying)
	s.PositionAt = t0
	m.Observe(t0, []providers.Session{s})
	for i := 1; i <= 6; i++ {
		ch := m.Observe(t0.Add(time.Duration(i)*10*time.Second), []providers.Session{s})
		if len(ch) != 1 || !ch[0].Quiet || len(ch[0].Events) != 0 {
			t.Fatalf("observation %d: %+v", i, ch)
		}
	}
	s.PositionMS, s.PositionAt = 61_000, t0.Add(60*time.Second)
	ch := m.Observe(t0.Add(61*time.Second), []providers.Session{s})
	if ch[0].Quiet || ch[0].Play.WatchedMS != 60_000 {
		t.Fatalf("watched = %d", ch[0].Play.WatchedMS)
	}
}

func TestFetchGapFollowsTheServer(t *testing.T) {
	for took, want := range map[time.Duration]time.Duration{
		0: minFetchGap, 20 * time.Millisecond: minFetchGap, 200 * time.Millisecond: 4 * time.Second, 3 * time.Second: maxFetchGap,
	} {
		if got := fetchGap(took); got != want {
			t.Errorf("fetchGap(%s) = %s, want %s", took, got, want)
		}
	}
}
