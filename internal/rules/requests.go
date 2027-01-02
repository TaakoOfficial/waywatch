package rules

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/database"
	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/servers"
)

// CondManyRequests matches accounts that call the media server's API more
// often than an app used by a person does, such as a script copying the
// catalog. It counts the entries of the server's own request log.
const CondManyRequests ConditionKind = "many_requests"

const (
	requestsEvery = time.Minute
	// requestsSettle leaves out the newest requests: a server logs a request
	// when it is over, so their number can still change.
	requestsSettle = 30 * time.Second
	// requestsPages bounds the calls per server and run. With Silo's 200
	// entries a page that is 10,000 requests a minute.
	requestsPages = 50
	requestsPause = 200 * time.Millisecond
)

func init() {
	Register(ConditionDef{
		Kind: CondManyRequests, Name: "Unusually many API requests", Category: "server", Available: true, Subject: "user",
		Description: "One account made more requests to the media server's API within the window than the given number, which can mean a script is reading the library. Silo only: other servers do not log who makes their requests.",
		Params: []ParamDef{
			{Key: "max_requests", Label: "Maximum requests", Type: ParamInt, Min: 10, Max: 10_000_000, Default: 5000.0, Unit: "requests",
				Description: "The rule fires when an account made more requests than this within the window. Use Test now to see what is normal on your server."},
			{Key: "window_minutes", Label: "Window", Type: ParamInt, Min: 5, Max: 1440, Default: 60.0, Unit: "minutes",
				Description: "How far back requests are counted (at most 24 hours)."},
		},
		Filters: []string{FilterServers, FilterUsers}, Exceptions: []string{ExceptUsers},
		Actions: []ActionKind{ActNotify}, Replay: ReplayNone, DefaultCooldownSeconds: 6 * 3600,
		Note:     "Silo needs an unscoped administrator API key for this. Artwork, video segments and Waywatch's own status checks are not counted. A high number is a reason to look, not proof of abuse.",
		Evaluate: evalManyRequests,
	})
}

func evalManyRequests(r *Rule, w *World) []Match {
	limit := r.Params.Int("max_requests")
	var out []Match
	for _, a := range w.Requests[r.Params.Int("window_minutes")] {
		if a.Count <= limit || !r.counts(a.Session) {
			continue
		}
		key, label, _ := subjectOf(a.Session, false, w)
		out = append(out, Match{SubjectKey: key, Subject: label, ServerID: a.ServerID,
			Value: float64(a.Count), Threshold: float64(limit), Unit: "requests",
			Summary:  fmt.Sprintf("%s made %d API requests in the last %s (more than %d). For review only: some apps simply ask a lot.", label, a.Count, windowText(r), limit),
			Sessions: []Session{}, Targets: []Session{}})
	}
	return out
}

// requestCounts are requests per minute (unix minutes) and user id.
type requestCounts map[int64]map[string]int

func (c requestCounts) add(at time.Time, user string, n int) {
	m := at.Unix() / 60
	if c[m] == nil {
		c[m] = map[string]int{}
	}
	c[m][user] += n
}

// since sums the requests per user from the given whole minute on.
func (c requestCounts) since(from time.Time) map[string]int {
	out := map[string]int{}
	for m, users := range c {
		if m < from.Unix()/60 {
			continue
		}
		for u, n := range users {
			out[u] += n
		}
	}
	return out
}

// requestSpan is the newest whole minutes that can be counted at now.
func requestSpan(now time.Time, window time.Duration) (from, to time.Time) {
	to = now.Add(-requestsSettle).Truncate(time.Minute)
	return to.Add(-window), to
}

// requestLog is what was read of one server's log: everything in [lo, hi).
type requestLog struct {
	lo, hi  time.Time
	counts  requestCounts
	failing bool
}

// requestLogs is shared by the reader goroutine, which alone changes it, and
// the evaluation loop. Nothing is stored: after a restart it is read again.
type requestLogs struct {
	mu       sync.Mutex
	byServer map[int64]*requestLog
	version  int // grows with every run
}

// readRequests counts the requests in [from, to), newest first, with at most
// budget calls. at is how far back it got: from when everything was read.
func readRequests(ctx context.Context, rd providers.RequestLogReader, from, to time.Time, budget int, pause time.Duration) (counts requestCounts, at time.Time, used int, err error) {
	counts, at = requestCounts{}, to
	if !from.Before(to) {
		return counts, from, 0, nil
	}
	cursor := ""
	for used < budget {
		if used > 0 && pause > 0 {
			select {
			case <-ctx.Done():
				return counts, at, used, ctx.Err()
			case <-time.After(pause):
			}
		}
		page, err := rd.RequestLog(ctx, from, to, cursor)
		used++
		if err != nil {
			return counts, at, used, err
		}
		for _, q := range page.Requests {
			if q.Time.Before(from) {
				return counts, from, used, nil
			}
			if !q.Time.Before(to) {
				continue
			}
			at = q.Time
			if q.UserID != "" {
				counts.add(q.Time, q.UserID, 1)
			}
		}
		if page.Next == "" {
			return counts, from, used, nil
		}
		cursor = page.Next
	}
	return counts, at, used, nil
}

// requestLoop reads the request logs while a rule needs them. It has its own
// goroutine, so a slow media server never delays the evaluation.
func (e *Engine) requestLoop(ctx context.Context) {
	tick := time.NewTicker(requestsEvery)
	defer tick.Stop()
	for {
		e.readRequestLogs(ctx, requestsPause)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// requestReader returns the log reader of a server that can be asked now.
func (e *Engine) requestReader(sv *servers.Server) providers.RequestLogReader {
	if !sv.Enabled || sv.Status == "offline" || sv.Capabilities[providers.CapActivityLog].Support == providers.SupportUnavailable {
		return nil
	}
	p, err := e.live.Provider(sv.ID)
	if err != nil {
		return nil
	}
	rd, _ := p.(providers.RequestLogReader)
	return rd
}

func (e *Engine) readRequestLogs(ctx context.Context, pause time.Duration) {
	var rules []*Rule
	for _, r := range *e.rules.Load() {
		if r.Enabled && r.Condition == CondManyRequests {
			rules = append(rules, r)
		}
	}
	e.requests.mu.Lock()
	idle := len(rules) == 0 && len(e.requests.byServer) == 0
	e.requests.mu.Unlock()
	if idle {
		return
	}
	list, err := e.servers.List(ctx)
	if err != nil {
		return // refreshServers reports it
	}
	needed := map[int64]bool{}
	for _, sv := range list {
		var window time.Duration
		for _, r := range rules {
			if r.serverAllowed(sv.ID) {
				window = max(window, minutesParam(r, "window_minutes"))
			}
		}
		if window == 0 || !sv.Enabled {
			continue
		}
		needed[sv.ID] = true
		if rd := e.requestReader(sv); rd != nil {
			e.readRequestLog(ctx, sv, rd, window, pause)
		}
	}
	e.requests.mu.Lock()
	defer e.requests.mu.Unlock()
	maps.DeleteFunc(e.requests.byServer, func(id int64, _ *requestLog) bool { return !needed[id] })
	e.requests.version++
}

// readRequestLog reads what is new since the last run, then uses the calls
// left to go further back until the window is covered.
func (e *Engine) readRequestLog(ctx context.Context, sv *servers.Server, rd providers.RequestLogReader, window, pause time.Duration) {
	from, to := requestSpan(e.now(), window)
	e.requests.mu.Lock()
	l := e.requests.byServer[sv.ID]
	if l == nil || l.hi.Before(from) {
		l = &requestLog{lo: to, hi: to, counts: requestCounts{}}
		e.requests.byServer[sv.ID] = l
	}
	e.requests.mu.Unlock()

	counts, at, used, err := readRequests(ctx, rd, l.hi, to, requestsPages, pause)
	if err == nil {
		if at.After(l.hi) {
			// shortcut: requests beyond the cap are never counted, read Silo's database instead when a server gets there
			e.log.Warn("rules: too many API requests to count them all", "server", sv.Name, "counted_from", at)
		}
		e.requests.merge(l, counts, l.lo, to, from)
		counts, at, _, err = readRequests(ctx, rd, from, l.lo, requestsPages-used, pause)
		// What was read before an error counts; the next run continues there.
		e.requests.merge(l, counts, minTime(at, l.lo), l.hi, from)
	}
	if err != nil && ctx.Err() == nil && !l.failing {
		e.log.Warn("rules: read the request log", "server", sv.Name, "err", err)
	}
	l.failing = err != nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (q *requestLogs) merge(l *requestLog, counts requestCounts, lo, hi, keep time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for m, users := range counts {
		for u, n := range users {
			l.counts.add(time.Unix(m*60, 0), u, n)
		}
	}
	maps.DeleteFunc(l.counts, func(m int64, _ map[string]int) bool { return m < keep.Unix()/60 })
	if lo.Before(keep) {
		lo = keep // dropped above, so a longer window has to read it again
	}
	l.lo, l.hi = lo, hi
}

// requestUsers names the users of one server's counts.
func requestUsers(ctx context.Context, db *database.DB, serverID int64, serverName string, counts map[string]int) ([]Attempts, error) {
	rows, err := db.R.QueryContext(ctx, `SELECT remote_id,name FROM media_users WHERE server_id=?`, serverID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		names[id] = name
	}
	out := make([]Attempts, 0, len(counts))
	for _, id := range slices.Sorted(maps.Keys(counts)) {
		name := names[id]
		if name == "" {
			name = "user " + id
		}
		out = append(out, Attempts{Session: Session{ServerID: serverID, ServerName: serverName, UserID: id, UserName: name}, Count: counts[id]})
	}
	return out, rows.Err()
}

// refreshRequests sums the counts for the window of every enabled rule that
// needs them, once after every run of the reader.
func (e *Engine) refreshRequests(ctx context.Context, now time.Time, rules []*Rule) {
	next := map[int][]Attempts{}
	for _, r := range rules {
		if r.Enabled && r.Condition == CondManyRequests {
			next[r.Params.Int("window_minutes")] = nil
		}
	}
	if len(next) == 0 {
		e.requestUses = nil
		return
	}
	// The minute is part of the key so that counts also end when a server
	// can no longer be read.
	e.requests.mu.Lock()
	key := fmt.Sprint(e.requests.version, now.Unix()/60, slices.Sorted(maps.Keys(next)))
	if key == e.requestsKey {
		e.requests.mu.Unlock()
		return
	}
	type sums struct {
		window int
		server int64
		counts map[string]int
	}
	var all []sums
	for window := range next {
		from, _ := requestSpan(now, time.Duration(window)*time.Minute)
		for id, l := range e.requests.byServer {
			all = append(all, sums{window, id, l.counts.since(from)})
		}
	}
	e.requests.mu.Unlock()
	for _, s := range all {
		sv := e.srv[s.server]
		if sv == nil {
			continue
		}
		list, err := requestUsers(ctx, e.db, s.server, sv.Name, s.counts)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Warn("rules: name the users of API requests", "err", err)
			}
			return
		}
		next[s.window] = append(next[s.window], list...)
	}
	e.requestUses, e.requestsKey = next, key
}

// testRequestsWorld reads the log for one test, because a rule that is not
// saved yet has no counts.
func (e *Engine) testRequestsWorld(ctx context.Context, r *Rule, list []*servers.Server, w *World, res *TestResult) error {
	window := r.Params.Int("window_minutes")
	from, to := requestSpan(e.now(), minutesParam(r, "window_minutes"))
	w.Requests = map[int][]Attempts{}
	res.Scanned = 0
	res.Notes[0] = "Evaluated against the requests logged within the window. The cooldown is not applied in a test."
	asked := false
	for _, sv := range list {
		if !r.serverAllowed(sv.ID) {
			continue
		}
		rd := e.requestReader(sv)
		if rd == nil {
			continue
		}
		asked = true
		tctx, cancel := context.WithTimeout(ctx, e.opts.ActionTimeout)
		counts, at, _, err := readRequests(tctx, rd, from, to, requestsPages, 0)
		cancel()
		if err != nil {
			note := sv.Name + ": the request log could not be read completely."
			var pe *providers.Error
			if errors.As(err, &pe) && pe.Hint != "" {
				note += " " + pe.Hint
			}
			res.Notes = append(res.Notes, note)
		} else if at.After(from) {
			res.Truncated = true
			res.Notes = append(res.Notes, fmt.Sprintf("%s: too many requests for one test. Only those of the last %s were counted.", sv.Name, minutes(to.Sub(at))))
		}
		uses, err := requestUsers(ctx, e.db, sv.ID, sv.Name, counts.since(from))
		if err != nil {
			return err
		}
		for _, a := range uses {
			res.Scanned += a.Count
		}
		w.Requests[window] = append(w.Requests[window], uses...)
	}
	if !asked {
		res.Notes = append(res.Notes, "No server of this rule can be asked. It needs a Silo server that is online, with an unscoped administrator API key.")
	}
	return nil
}
