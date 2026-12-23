package plex

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

func liveProvider(t *testing.T) (*fakePlex, *Provider, *time.Time) {
	t.Helper()
	f, srv := newFakePlex(t)
	p := newTestProvider(t, srv, testToken)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	if _, ok := p.CachedSessions(); ok {
		t.Fatal("a list is offered before the first fetch")
	}
	if _, err := p.Sessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	return f, p, &now
}

func cached(t *testing.T, p *Provider, id string) providers.Session {
	t.Helper()
	list, ok := p.CachedSessions()
	if !ok {
		t.Fatal("no cached list")
	}
	return sessionByID(t, list, id)
}

func ms(v int64) *int64 { return &v }

func TestLivePositionNeedsNoFetch(t *testing.T) {
	f, p, now := liveProvider(t)
	before := cached(t, p, "sess-direct-1")
	*now = now.Add(20 * time.Second)
	if got := p.live.playing("11", "3001", "playing", "", ms(140_000), *now); got != applied {
		t.Fatalf("position report = %v, want applied", got)
	}
	s := cached(t, p, "sess-direct-1")
	if s.PositionMS != 140_000 || !s.PositionAt.Equal(*now) || s.State != providers.StatePlaying {
		t.Fatalf("session = %+v", s)
	}
	if s.Source != before.Source || s.UserName != before.UserName {
		t.Fatal("details of the session changed")
	}
	// Others keep their report time, so it does not look like a stall.
	if o := cached(t, p, "sess-music-3"); o.PositionAt.Equal(*now) {
		t.Fatal("a session without news got a new report time")
	}
	if p.live.flush() != stateChanged || p.live.flush() != applied {
		t.Fatal("a position must be passed on with one flush")
	}
	if got := p.live.playing("11", "3001", "paused", "", ms(141_000), *now); got != stateChanged {
		t.Fatalf("pause = %v, want stateChanged", got)
	}
	if s := cached(t, p, "sess-direct-1"); s.State != providers.StatePaused {
		t.Fatalf("state = %v", s.State)
	}
	if n := f.count("/status/sessions"); n != 1 {
		t.Fatalf("%d fetches, want 1", n)
	}
}

func TestLiveAsksWhenTheListCannotTell(t *testing.T) {
	_, p, now := liveProvider(t)
	at := *now
	for name, got := range map[string]need{
		"another item":    p.live.playing("11", "3999", "playing", "", ms(0), at),
		"unknown session": p.live.playing("77", "3001", "playing", "", ms(0), at),
		"no position":     p.live.playing("11", "3001", "playing", "", nil, at),
		"unknown state":   p.live.playing("11", "3001", "dreaming", "", ms(5), at),
	} {
		if got != needFetch {
			t.Errorf("%s = %v, want needFetch", name, got)
		}
	}
	// A session Plex never lists must not cause a fetch per report.
	if got := p.live.playing("77", "3001", "playing", "", ms(1), at.Add(time.Second)); got != applied {
		t.Fatalf("repeat = %v, want applied", got)
	}
	if got := p.live.playing("77", "3001", "playing", "", ms(1), at.Add(unlistedRetry)); got != needFetch {
		t.Fatalf("later repeat = %v, want needFetch", got)
	}
}

func TestLiveFollowsTranscodes(t *testing.T) {
	_, p, now := liveProvider(t)
	old := cached(t, p, "sess-transcode-2")
	speed, progress := flexFloat(0.8), flexFloat(33)
	p.live.transcode(&transcodeDTO{Key: "/transcode/sessions/abc", Speed: &speed, Progress: &progress})
	got := cached(t, p, "sess-transcode-2")
	if *got.Transcode.Speed != 0.8 || *got.Transcode.Progress != 33 || got.Transcode.HWAccel != old.Transcode.HWAccel {
		t.Fatalf("transcode = %+v", got.Transcode)
	}
	if *old.Transcode.Speed != 2.4 {
		t.Fatal("a list handed out earlier was changed")
	}
	at := now.Add(time.Second)
	if n := p.live.playing("12", "4001", "playing", "abc", ms(601_000), at); n != applied {
		t.Fatalf("first report = %v", n)
	}
	if n := p.live.playing("12", "4001", "playing", "xyz", ms(602_000), at); n != needFetch {
		t.Fatalf("new transcode = %v, want needFetch", n)
	}
	// A new transcode is read once more when it has settled, direct play not.
	at = now.Add(settleAfter)
	if n := p.live.playing("12", "4001", "playing", "xyz", ms(610_000), at); n != needFetch {
		t.Fatalf("settled transcode = %v, want needFetch", n)
	}
	if n := p.live.playing("11", "3001", "playing", "", ms(130_000), at); n != applied {
		t.Fatalf("settled direct play = %v, want applied", n)
	}
	*now = at
	if _, err := p.Sessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := p.live.playing("12", "4001", "playing", "xyz", ms(620_000), at.Add(10*time.Second)); n != applied {
		t.Fatalf("after settling = %v, want applied", n)
	}
}

// A report that arrives while the list is on its way is newer than the list.
func TestLiveKeepsReportsDuringAFetch(t *testing.T) {
	f, p, now := liveProvider(t)
	*now = now.Add(5 * time.Second)
	body := fixture(t, "sessions.synthesized.json")
	f.routes["/status/sessions"] = func(w http.ResponseWriter, r *http.Request) {
		*now = now.Add(time.Second)
		p.live.playing("11", "3001", "paused", "", ms(150_000), *now)
		*now = now.Add(time.Second)
		_, _ = w.Write(body)
	}
	if _, err := p.Sessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := cached(t, p, "sess-direct-1"); s.State != providers.StatePaused || s.PositionMS != 150_000 {
		t.Fatalf("session = %v at %d", s.State, s.PositionMS)
	}
}

func TestLiveChecksAStoppedSessionStillListed(t *testing.T) {
	_, p, now := liveProvider(t)
	p.live.stop("11", *now)
	if _, err := p.Sessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.live.flush() != needFetch {
		t.Fatal("a stopped session that is still listed must be checked again")
	}
	p.live.playing("11", "3001", "playing", "", ms(1), *now) // it went on
	if _, err := p.Sessions(context.Background()); err != nil {
		t.Fatal(err)
	}
	if p.live.flush() == needFetch {
		t.Fatal("a session that went on is not a leftover")
	}
}

func TestSourceMediaCaching(t *testing.T) {
	f, p, now := liveProvider(t)
	const item = "/library/metadata/4001"
	base := f.count(item)
	for range 3 {
		*now = now.Add(20 * time.Minute)
		if _, err := p.Sessions(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if n := f.count(item) - base; n != 0 {
		t.Fatalf("source read %d more times within its lifetime", n)
	}
	// A failing item is not asked for with every list.
	f.forbidden["/library/metadata/9"] = true
	for range 3 {
		if m, _ := p.sourceMedia(context.Background(), "9", sourceTTL); m != nil {
			t.Fatal("media from a failure")
		}
	}
	if n := f.count("/library/metadata/9"); n != 1 {
		t.Fatalf("failing item asked %d times", n)
	}
}

func BenchmarkLivePlaying(b *testing.B) {
	var l liveSessions
	now := time.Now()
	list := make([]*liveSession, 1000)
	for i := range list {
		list[i] = &liveSession{key: fmt.Sprint(i), ratingKey: "1"}
	}
	l.replace(list, now, now)
	for i := 0; b.Loop(); i++ {
		l.playing(fmt.Sprint(i%1000), "1", "playing", "", ms(int64(i)), now)
	}
}
