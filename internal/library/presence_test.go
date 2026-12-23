package library

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

type presenceLister struct {
	*incrLister
	gone   map[string]bool
	asked  int
	broken bool
}

func (f *presenceLister) SupportsPresence() bool { return true }
func (f *presenceLister) PresentItems(_ context.Context, ids []string) (map[string]bool, error) {
	f.asked++
	if f.broken {
		return nil, errors.New("database is locked")
	}
	out := map[string]bool{}
	for _, id := range ids {
		if !f.gone[id] {
			out[id] = true
		}
	}
	return out, nil
}

// newPresenceHarness has a baseline of n movies and quick passes turned off.
func newPresenceHarness(t *testing.T, n int) (*harness, *presenceLister) {
	t.Helper()
	h, il := newIncrHarness(t)
	pl := &presenceLister{incrLister: il, gone: map[string]bool{}}
	h.src.prov[h.id] = pl
	h.svc.opts.IncrementalInterval = -1
	h.svc.opts.Interval = -1
	h.svc.opts.PageSize = 500
	items := make([]providers.LibraryItem, n)
	for i := range items {
		items[i] = movie(fmt.Sprintf("m%05d", i), fmt.Sprintf("Movie %d", i), 2000, 100)
	}
	h.fake.set("movies", items...)
	h.run()
	if st := h.state(); st.BaselineAt == nil || h.count(`SELECT COUNT(*) FROM library_items WHERE item_type='movie'`) < int64(n) {
		t.Fatalf("no complete baseline: %+v", st)
	}
	h.now = h.now.Add(time.Minute)
	h.svc.runDue(h.ctx) // notes the server; the first check waits an interval
	if pl.asked != 0 {
		t.Fatal("checked right after the start")
	}
	return h, pl
}

func (h *harness) check() {
	h.now = h.now.Add(h.svc.opts.RemovalInterval)
	h.svc.runDue(h.ctx)
}

func (h *harness) removed() int64 {
	return h.count(`SELECT COUNT(*) FROM library_items WHERE removed_at IS NOT NULL`)
}

func TestRemovalCheckNeedsTwoMisses(t *testing.T) {
	h, pl := newPresenceHarness(t, 1200)
	gen := h.state().Generation
	pl.gone["m00003"], pl.gone["m00700"] = true, true
	h.check()
	if pl.asked != 3 {
		t.Fatalf("asked %d times for 1200 items, want 3", pl.asked)
	}
	if h.removed() != 0 {
		t.Fatal("removed after one check")
	}
	delete(pl.gone, "m00700") // it was only briefly absent
	h.check()
	if n := h.count(`SELECT COUNT(*) FROM library_items WHERE removed_at IS NOT NULL AND remote_id='m00003'`); n != 1 || h.removed() != 1 {
		t.Fatalf("removed %d items", h.removed())
	}
	if n := h.count(`SELECT COUNT(*) FROM library_item_events WHERE kind='removed'`); n != 1 {
		t.Fatalf("%d removal events, want 1", n)
	}
	// Absent again: counts from the start. The removed item is not recorded twice.
	pl.gone["m00700"] = true
	h.check()
	if h.removed() != 1 {
		t.Fatal("misses that were not in a row were added up")
	}
	h.check()
	if h.removed() != 2 || h.count(`SELECT COUNT(*) FROM library_item_events WHERE kind='removed'`) != 2 {
		t.Fatal("second item not removed once")
	}
	if n := h.count(`SELECT COUNT(*) FROM library_items WHERE missing_syncs<>0`); n != 0 || h.state().Generation != gen {
		t.Fatal("a removal check changed the state of the complete pass")
	}
}

func TestRemovalCheckIgnoresMassLoss(t *testing.T) {
	h, pl := newPresenceHarness(t, 1200)
	for i := range 200 {
		pl.gone[fmt.Sprintf("m%05d", i)] = true
	}
	for range 4 {
		h.check()
	}
	if pl.asked != 12 {
		t.Fatalf("asked %d times, want 12", pl.asked)
	}
	if h.removed() != 0 {
		t.Fatalf("removed %d items although a sixth of the library vanished at once", h.removed())
	}
}

func TestRemovalCheckErrorMeansNothing(t *testing.T) {
	h, pl := newPresenceHarness(t, 600)
	pl.gone["m00001"] = true
	h.check()
	pl.broken = true
	h.check()
	h.now = h.now.Add(time.Minute)
	asked := pl.asked
	h.svc.runDue(h.ctx)
	if h.removed() != 0 || pl.asked != asked {
		t.Fatal("a failed check removed items or was retried at once")
	}
	if h.state().LastError != "" {
		t.Fatal("a failed check marked the sync as failed")
	}
	pl.broken = false
	h.check()
	if h.removed() != 1 {
		t.Fatal("not removed once the server answered again")
	}
}

func TestRemovalCheckLeavesItemsSeenMeanwhile(t *testing.T) {
	h, pl := newPresenceHarness(t, 10)
	pl.gone["m00001"] = true
	h.check()
	if _, err := h.db.W.Exec(`UPDATE library_items SET last_seen_at=? WHERE remote_id='m00001'`, h.now.Add(24*time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	h.check()
	if h.removed() != 0 {
		t.Fatal("removed an item that a sync listed after the check began")
	}
}

func TestRemovalCheckCanBeTurnedOff(t *testing.T) {
	h, pl := newPresenceHarness(t, 10)
	h.svc.opts.RemovalInterval = -1
	h.now = h.now.Add(48 * time.Hour)
	h.svc.runDue(h.ctx)
	if pl.asked != 0 {
		t.Fatal("checked although turned off")
	}
}

func TestRemovalCheckReadsOnlyAnIndex(t *testing.T) {
	h := newHarness(t)
	var a, b, c int
	var plan string
	if err := h.db.R.QueryRow(`EXPLAIN QUERY PLAN `+presenceBatchSQL, 1, "", 500).Scan(&a, &b, &c, &plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "COVERING INDEX") || !strings.Contains(plan, "remote_id>?") {
		t.Fatalf("plan: %s", plan)
	}
}
