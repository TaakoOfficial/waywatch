package plex

import (
	"path"
	"sync"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

const (
	// settleAfter: a new session is read once more this long after it was
	// first listed, when Plex has decided how to deliver it. Direct play is
	// left alone: a later change to a transcode is announced.
	settleAfter = 10 * time.Second
	// unlistedRetry limits fetches for a session Plex announces but does not
	// list.
	unlistedRetry = 10 * time.Second
	// lingerFor is how long a stopped session that Plex still lists is
	// checked again with every flush.
	lingerFor = time.Minute
)

// need is what a notification asks of the consumer; larger wins.
type need int

const (
	applied      need = iota // stored; passed on with the next flush
	stateChanged             // stored; worth passing on now
	needFetch                // cannot be answered from the cached list
)

// liveSession is one row of the last fetched list plus what the notifications
// said since.
type liveSession struct {
	key, ratingKey string
	transcodeID    string // last path segment of TranscodeSession.key
	announced      string // transcodeSession of the last notification
	heard          bool   // announced is set
	first, fetched time.Time
	s              providers.Session
}

func newLiveSession(m *metadataDTO, s providers.Session) *liveSession {
	l := &liveSession{key: string(m.SessionKey), ratingKey: string(m.RatingKey), s: s}
	if m.TranscodeSession != nil && m.TranscodeSession.Key != "" {
		l.transcodeID = path.Base(m.TranscodeSession.Key)
	}
	return l
}

// liveSessions is the provider's copy of /status/sessions. The pointers inside
// a stored Session are shared with lists already handed out and are never
// written through, only replaced.
type liveSessions struct {
	mu       sync.Mutex
	loaded   bool
	list     []*liveSession
	dirty    bool                 // positions arrived since the last flush
	unlisted map[string]time.Time // announced session -> when it was last asked for
	stopped  map[string]time.Time // session announced as stopped -> when
	linger   bool                 // the last list still held a stopped session
}

// replace stores a list requested at asked and received at read. Reports that
// arrived in between are newer than the list and are kept.
func (l *liveSessions) replace(list []*liveSession, asked, read time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	old := make(map[string]*liveSession, len(l.list))
	for _, e := range l.list {
		old[e.key] = e
	}
	l.linger = false
	for k, at := range l.stopped {
		if read.Sub(at) >= lingerFor {
			delete(l.stopped, k)
		}
	}
	for _, e := range list {
		if _, ok := l.stopped[e.key]; ok {
			l.linger = true
		}
		e.first, e.fetched = read, read
		if o := old[e.key]; o != nil && o.ratingKey == e.ratingKey {
			e.first, e.announced, e.heard = o.first, o.announced, o.heard
			if o.s.PositionAt.After(asked) {
				e.s.State, e.s.PositionMS, e.s.PositionAt = o.s.State, o.s.PositionMS, o.s.PositionAt
			}
		}
		delete(l.unlisted, e.key)
	}
	for k, at := range l.unlisted {
		if read.Sub(at) >= unlistedRetry {
			delete(l.unlisted, k)
		}
	}
	l.list, l.loaded = list, true
}

func (l *liveSessions) find(key string) *liveSession {
	for _, e := range l.list {
		if e.key == key {
			return e
		}
	}
	return nil
}

// playing applies one "playing" notification that is not a stop.
func (l *liveSessions) playing(key, ratingKey, state, transcode string, pos *int64, now time.Time) need {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := mapState(state)
	if !l.loaded || key == "" || pos == nil || st == providers.StateUnknown {
		return needFetch // not the message we know: the list decides
	}
	delete(l.stopped, key)
	e := l.find(key)
	if e == nil || (ratingKey != "" && ratingKey != e.ratingKey) {
		if at, ok := l.unlisted[key]; ok && now.Sub(at) < unlistedRetry {
			return applied
		}
		if l.unlisted == nil {
			l.unlisted = map[string]time.Time{}
		}
		l.unlisted[key] = now
		return needFetch
	}
	changed := e.s.State != st
	e.s.State, e.s.PositionMS, e.s.PositionAt = st, *pos, now
	l.dirty = true

	switched := e.heard && e.announced != transcode
	e.announced, e.heard = transcode, true
	settle := e.s.Method != providers.MethodDirectPlay && now.Sub(e.first) >= settleAfter && e.fetched.Sub(e.first) < settleAfter
	switch {
	case switched || settle:
		return needFetch
	case changed:
		return stateChanged
	}
	return applied
}

// transcode applies the speed and progress of a transcodeSession notification.
func (l *liveSessions) transcode(t *transcodeDTO) {
	if t.Key == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	id := path.Base(t.Key)
	for _, e := range l.list {
		if e.transcodeID != id || e.s.Transcode == nil {
			continue
		}
		ti := *e.s.Transcode
		ti.Speed, ti.Progress = transcodeRate(t)
		e.s.Transcode = &ti
		l.dirty = true
	}
}

// stop records a stop. The list is fetched to confirm it: Plex can keep a
// session listed for a moment, or continue it after a change of quality.
func (l *liveSessions) stop(key string, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped == nil {
		l.stopped = map[string]time.Time{}
	}
	l.stopped[key] = now
}

// flush returns what the periodic flush should ask of the consumer.
func (l *liveSessions) flush() need {
	l.mu.Lock()
	defer l.mu.Unlock()
	d := l.dirty
	l.dirty = false
	switch {
	case l.linger:
		l.linger = false
		return needFetch
	case d:
		return stateChanged
	}
	return applied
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

// PushesPositions implements providers.SessionCache.
func (p *Provider) PushesPositions() bool { return true }
