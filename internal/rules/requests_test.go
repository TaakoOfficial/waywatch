package rules

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

// fakeSilo serves a request log, oldest first in log, pageSize entries a page.
type fakeSilo struct {
	*fakeCtl
	log      []providers.LoggedRequest
	pageSize int
	calls    int
	fail     error
	failAt   int // the call that fails, 0 for every one
}

func (f *fakeSilo) RequestLog(_ context.Context, from, to time.Time, cursor string) (providers.RequestLogPage, error) {
	f.calls++
	if f.fail != nil && (f.failAt == 0 || f.failAt == f.calls) {
		return providers.RequestLogPage{}, f.fail
	}
	var in []providers.LoggedRequest
	for _, q := range slices.Backward(f.log) {
		if !q.Time.Before(from) && q.Time.Before(to) {
			in = append(in, q)
		}
	}
	start, _ := strconv.Atoi(cursor)
	end := min(start+f.pageSize, len(in))
	page := providers.RequestLogPage{Requests: in[start:end]}
	if end < len(in) {
		page.Next = strconv.Itoa(end)
	}
	return page, nil
}

type siloLive struct {
	*fakeLive
	silo *fakeSilo
}

func (l siloLive) Provider(id int64) (providers.Provider, error) {
	if id == 1 {
		return l.silo, nil
	}
	return l.ctl, nil
}

// requests adds n requests of a user, one every gap, ending at the given time.
func (f *fakeSilo) requests(user string, n int, gap time.Duration, last time.Time) {
	for i := range n {
		f.log = append(f.log, providers.LoggedRequest{Time: last.Add(-time.Duration(i) * gap), UserID: user})
	}
	slices.SortStableFunc(f.log, func(a, b providers.LoggedRequest) int { return a.Time.Compare(b.Time) })
}

func siloHarness(t *testing.T) (*harness, *fakeSilo) {
	h := newHarness(t)
	silo := &fakeSilo{fakeCtl: h.live.ctl, pageSize: 200}
	h.e.live = siloLive{h.live, silo}
	if _, err := h.db.W.Exec(`INSERT INTO media_users(id,server_id,remote_id,name,first_seen_at,last_seen_at) VALUES(1,1,'11','keith',0,0),(2,1,'12','ann',0,0)`); err != nil {
		t.Fatal(err)
	}
	return h, silo
}

func requestRule(limit, window int) RuleInput {
	off := false
	return RuleInput{Condition: CondManyRequests, Params: Params{"max_requests": limit, "window_minutes": window},
		Actions: []Action{{Kind: ActNotify, ChannelIDs: []int64{1}}}, DryRun: &off}
}

// counted returns what the engine would evaluate for a window.
func (h *harness) counted(window int) map[string]int {
	h.e.refreshRequests(h.ctx, h.now, *h.e.rules.Load())
	out := map[string]int{}
	for _, a := range h.e.requestUses[window] {
		out[a.UserName] = a.Count
	}
	return out
}

func TestManyRequests(t *testing.T) {
	h, silo := siloHarness(t)
	silo.requests("11", 300, time.Second, h.now.Add(-5*time.Minute))
	silo.requests("12", 20, time.Second, h.now.Add(-5*time.Minute))
	silo.requests("", 500, time.Second, h.now.Add(-5*time.Minute)) // nobody, or Waywatch itself
	silo.requests("12", 900, time.Second, h.now.Add(-2*time.Hour)) // before the window

	h.e.readRequestLogs(h.ctx, 0)
	if silo.calls != 0 {
		t.Fatal("the log is read without a rule that needs it")
	}
	in := requestRule(100, 60)
	r := h.rule(in, nil)

	res, err := h.e.TestNow(h.ctx, r, h.admin)
	if err != nil || len(res.Matches) != 1 || res.Matches[0].Value != 300 || res.Scanned != 320 || res.Truncated {
		t.Fatalf("test now: %+v %v", res, err)
	}

	h.e.evaluate(h.ctx, h.now)
	if len(h.notifier.notices) != 0 {
		t.Fatal("fired before the log was read")
	}
	h.e.readRequestLogs(h.ctx, 0)
	h.e.evaluate(h.ctx, h.now)
	h.now = h.now.Add(time.Minute)
	h.e.readRequestLogs(h.ctx, 0)
	h.e.evaluate(h.ctx, h.now) // same episode: no second notice
	if len(h.notifier.notices) != 1 {
		t.Fatalf("notices = %+v", h.notifier.notices)
	}
	if s := h.notifier.notices[0].Summary; !strings.HasPrefix(s, "keith on Home made 300 API requests in the last 1h 00m (more than 100)") {
		t.Fatalf("summary = %q", s)
	}

	in.Exceptions = Exceptions{Users: []string{"keith"}}
	if res, err = h.e.TestNow(h.ctx, h.rule(in, nil), h.admin); err != nil || len(res.Matches) != 0 {
		t.Fatalf("exception: %+v %v", res, err)
	}
}

// Every request counts once, however the reading is split up.
func TestRequestLogIsReadOnce(t *testing.T) {
	h, silo := siloHarness(t)
	silo.pageSize = 7 // 50 calls cover 350 requests
	h.rule(requestRule(10, 60), nil)
	silo.requests("11", 1000, 3*time.Second, h.now.Add(-time.Minute))

	h.e.readRequestLogs(h.ctx, 0)
	if got := h.counted(60)["keith"]; got != 350 || silo.calls != requestsPages {
		t.Fatalf("first run counted %d with %d calls", got, silo.calls)
	}
	want := func(label string) {
		t.Helper()
		from, to := requestSpan(h.now, time.Hour)
		n := 0
		for _, q := range silo.log {
			if !q.Time.Before(from) && q.Time.Before(to) {
				n++
			}
		}
		if got := h.counted(60)["keith"]; got != n {
			t.Fatalf("%s: counted %d, want %d", label, got, n)
		}
	}
	step := func() {
		h.now = h.now.Add(time.Minute)
		silo.requests("11", 12, 5*time.Second, h.now.Add(-time.Second))
		h.e.readRequestLogs(h.ctx, 0)
	}
	step()
	step()
	step()
	want("after filling the hour")

	// A failed run neither loses nor repeats anything.
	silo.fail = &providers.Error{Kind: providers.ErrUnreachable}
	for silo.failAt = range 3 { // every call, then only the first, then only the second
		silo.calls = 0
		step()
	}
	silo.fail = nil
	step()
	want("after failures")

	// A longer window reads back what was dropped.
	h.now = h.now.Add(30 * time.Minute)
	h.e.readRequestLogs(h.ctx, 0)
	want("after a pause")
	h.rule(requestRule(10, 120), nil)
	for range 5 {
		h.e.readRequestLogs(h.ctx, 0)
	}
	if got := h.counted(120)["keith"]; got != len(silo.log)-pending(h, silo) {
		t.Fatalf("longer window counted %d of %d", got, len(silo.log))
	}

	// Counts age out when the server can no longer be read.
	h.now = h.now.Add(3 * time.Hour)
	if got := h.counted(120); len(got) != 0 {
		t.Fatalf("old counts stay: %v", got)
	}
}

// pending are requests too new to be counted.
func pending(h *harness, silo *fakeSilo) (n int) {
	_, to := requestSpan(h.now, time.Hour)
	for _, q := range silo.log {
		if !q.Time.Before(to) {
			n++
		}
	}
	return n
}

func TestRequestTestExplainsWhatIsMissing(t *testing.T) {
	h, silo := siloHarness(t)
	note := func(in RuleInput) string {
		t.Helper()
		res, err := h.e.TestNow(h.ctx, h.rule(in, nil), h.admin)
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(res.Notes, " ")
	}
	in := requestRule(10, 60)
	silo.fail = &providers.Error{Kind: providers.ErrUnauthorized, StatusCode: 403, Hint: "Needs an unscoped key."}
	if n := note(in); !strings.Contains(n, "Home: the request log could not be read completely. Needs an unscoped key.") {
		t.Fatal(n)
	}
	in.Filters.ServerIDs = []int64{2} // not a Silo server
	if n := note(in); !strings.Contains(n, "It needs a Silo server") {
		t.Fatal(n)
	}
}
