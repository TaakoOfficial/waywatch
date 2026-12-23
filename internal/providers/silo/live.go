package silo

import (
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

// liveSession is one session with the sequence number of its last lifecycle
// change. Silo's rule for merging lists and events: the higher number wins.
type liveSession struct {
	seq int64
	s   providers.Session
	at  time.Time // when an event last changed it; zero from a list
}

type stoppedSession struct {
	seq int64
	at  time.Time
}

// stoppedFor bounds how long a stop overrides a list that still has the
// session.
const stoppedFor = 2 * time.Minute

// liveSessions is the provider's copy of the admin session list.
type liveSessions struct {
	mu      sync.Mutex
	loaded  bool
	list    []liveSession
	stopped map[string]stoppedSession
}

// replace stores a complete list requested at asked, keeping what events
// reported while it was on its way.
func (l *liveSessions) replace(list []liveSession, asked time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	list = slices.DeleteFunc(list, func(e liveSession) bool {
		st, ok := l.stopped[e.s.ID]
		return ok && (e.seq > 0 && e.seq <= st.seq || e.seq == 0 && !st.at.Before(asked))
	})
	for _, o := range l.list {
		if o.at.IsZero() || o.at.Before(asked) {
			continue
		}
		i := slices.IndexFunc(list, func(e liveSession) bool { return e.s.ID == o.s.ID })
		switch {
		case i < 0:
			list = append(list, o)
		case o.seq > list[i].seq:
			list[i] = o
		}
	}
	for id, st := range l.stopped {
		if asked.Sub(st.at) >= stoppedFor {
			delete(l.stopped, id)
		}
	}
	l.list, l.loaded = list, true
}

// apply applies one session.* event and reports whether the cached list now
// reflects it. False asks for a fetch.
func (l *liveSessions) apply(event string, data json.RawMessage, now time.Time) bool {
	var d lifecycleEvent
	if json.Unmarshal(data, &d) != nil || d.SessionID == "" || d.Seq <= 0 {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.loaded {
		return false
	}
	i := slices.IndexFunc(l.list, func(e liveSession) bool { return e.s.ID == d.SessionID })
	if i >= 0 && d.Seq <= l.list[i].seq {
		return true // the list was already newer
	}
	if st, ok := l.stopped[d.SessionID]; ok && d.Seq <= st.seq {
		return true
	}
	switch event {
	case "session.stopped":
		if l.stopped == nil {
			l.stopped = map[string]stoppedSession{}
		}
		l.stopped[d.SessionID] = stoppedSession{seq: d.Seq, at: now}
		if i >= 0 {
			l.list = slices.Delete(l.list, i, i+1)
		}
		return true
	case "session.started", "session.paused", "session.resumed":
		if d.Session == nil || d.Session.SessionID != d.SessionID {
			return false
		}
		e := liveSession{seq: d.Seq, s: mapSession(*d.Session), at: now}
		if i >= 0 {
			l.list[i] = e
		} else {
			l.list = append(l.list, e)
		}
		return true
	}
	return false
}

// CachedSessions implements providers.SessionCache.
func (p *Provider) CachedSessions() ([]providers.Session, bool) {
	p.live.mu.Lock()
	defer p.live.mu.Unlock()
	out := make([]providers.Session, len(p.live.list))
	for i, e := range p.live.list {
		out[i] = e.s
	}
	return out, p.live.loaded
}

// PushesPositions implements providers.SessionCache: Silo reports positions
// only in the session list.
func (p *Provider) PushesPositions() bool { return false }
