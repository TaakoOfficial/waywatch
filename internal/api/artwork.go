package api

import (
	"container/list"
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

// artwork keeps recently shown posters in memory, so a media server renders
// each one once instead of once per browser. The zero value is ready to use.
type artwork struct {
	mu      sync.Mutex
	entries map[artKey]*list.Element
	order   list.List // of *artEntry, most recently used first
	size    int
	loading map[artKey]*artLoad
}

// artKey includes the provider instance: it is replaced when a server's
// address or key changes, which leaves its old artwork unreachable.
type artKey struct {
	from     providers.ImageFetcher
	id, kind string
	width    int
}

type artEntry struct {
	key     artKey
	data    []byte
	ctype   string
	err     error // an item without artwork, or a failure
	expires time.Time
}

// artLoad is one request in progress that others wait for.
type artLoad struct {
	done  chan struct{}
	entry *artEntry
}

const (
	artMaxBytes   = 32 << 20 // all entries together
	artMaxImage   = 2 << 20  // larger images are served but not kept
	artLimit      = 10 << 20 // no image is read past this
	artOverhead   = 512      // counted per entry, so failures are bounded too
	artTTL        = 6 * time.Hour
	artMissingTTL = 5 * time.Minute
	artFailedTTL  = 10 * time.Second
	artTimeout    = 30 * time.Second
)

// get returns an image from memory or from the media server.
func (a *artwork) get(ctx context.Context, k artKey) ([]byte, string, error) {
	a.mu.Lock()
	if el, ok := a.entries[k]; ok {
		e := el.Value.(*artEntry)
		if time.Now().Before(e.expires) {
			a.order.MoveToFront(el)
			a.mu.Unlock()
			return e.data, e.ctype, e.err
		}
		a.remove(el)
	}
	l := a.loading[k]
	if l == nil {
		l = &artLoad{done: make(chan struct{})}
		if a.loading == nil {
			a.loading = map[artKey]*artLoad{}
		}
		a.loading[k] = l
		// Not tied to this request: others may be waiting for the result.
		go a.load(context.WithoutCancel(ctx), k, l)
	}
	a.mu.Unlock()
	select {
	case <-l.done:
		return l.entry.data, l.entry.ctype, l.entry.err
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}
}

func (a *artwork) load(ctx context.Context, k artKey, l *artLoad) {
	ctx, cancel := context.WithTimeout(ctx, artTimeout)
	defer cancel()
	e := &artEntry{key: k}
	body, ctype, err := k.from.Image(ctx, k.id, k.kind, k.width)
	if err == nil {
		e.ctype = ctype
		e.data, err = io.ReadAll(io.LimitReader(body, artLimit+1))
		body.Close()
		if err == nil && len(e.data) > artLimit {
			err = errors.New("image too large")
		}
	}
	ttl := artTTL
	if err != nil {
		e.data, e.err, ttl = nil, err, artFailedTTL
		if providers.KindOf(err) == providers.ErrNotFound {
			ttl = artMissingTTL
		}
	}
	e.expires = time.Now().Add(ttl)

	l.entry = e
	defer close(l.done) // after the lock is released
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.loading, k)
	if len(e.data) > artMaxImage {
		return
	}
	if a.entries == nil {
		a.entries = map[artKey]*list.Element{}
	}
	a.entries[k] = a.order.PushFront(e)
	a.size += len(e.data) + artOverhead
	for a.size > artMaxBytes {
		a.remove(a.order.Back())
	}
}

func (a *artwork) remove(el *list.Element) {
	e := a.order.Remove(el).(*artEntry)
	delete(a.entries, e.key)
	a.size -= len(e.data) + artOverhead
}
