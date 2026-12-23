package plex

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/providers/httpx"
)

const (
	wsPath      = "/:/websockets/notifications"
	wsReadLimit = 4 << 20
	// maxConn bounds one connection so a silently dead socket is replaced.
	maxConn = 6 * time.Hour
)

// notification is the community-documented envelope of a websocket message.
// The reference documents the endpoint but not its payload.
type notification struct {
	NotificationContainer struct {
		Type                         string `json:"type"`
		PlaySessionStateNotification []struct {
			SessionKey       flexString `json:"sessionKey"`
			RatingKey        flexString `json:"ratingKey"`
			State            string     `json:"state"`
			ViewOffset       *flexInt   `json:"viewOffset"`
			TranscodeSession string     `json:"transcodeSession"`
		} `json:"PlaySessionStateNotification"`
		// Sent with type "transcodeSession.start", ".update" and ".end".
		TranscodeSession []transcodeDTO `json:"TranscodeSession"`
	} `json:"NotificationContainer"`
}

// Stream opens GET /:/websockets/notifications with the token in the
// X-Plex-Token header (never in the URL). It emits EventConnected once the
// socket is open. Players report their position every few seconds and Plex
// repeats each report as a "playing" notification, so notifications about
// known sessions are applied to the cached list (see liveSessions): state
// changes are passed on at once, positions every flushEvery. An event without
// Cached asks the consumer to fetch Sessions: a stop, a session not listed
// yet, or another item or transcode. Every other notification type (library
// scans, activities) is ignored.
//
// Stream returns nil when the server closes the socket normally or the
// connection reaches maxConn, so the caller reconnects.
func (p *Provider) Stream(ctx context.Context, emit func(providers.Event)) error {
	const op = "WS " + wsPath
	ctx, cancel := context.WithTimeout(ctx, maxConn)
	defer cancel()
	hdr := http.Header{}
	hdr.Set("User-Agent", p.c.UserAgent)
	hdr.Set("Accept", "application/json")
	req, _ := http.NewRequest(http.MethodGet, "http://x/", nil)
	p.c.Auth(req)
	for k, v := range req.Header {
		hdr[k] = v
	}
	conn, resp, err := websocket.Dial(ctx, wsURL(p.cfg.BaseURL)+wsPath, &websocket.DialOptions{HTTPClient: p.cfg.HTTP, HTTPHeader: hdr})
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			if serr := httpx.CheckStatus(op, resp); serr != nil {
				return plexErr(serr)
			}
			return &providers.Error{Kind: providers.ErrProtocol, Op: op, StatusCode: resp.StatusCode, Err: errors.New("server did not upgrade to a websocket")}
		}
		return httpx.Classify(op, err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(wsReadLimit)
	emit(providers.Event{Kind: providers.EventConnected, At: time.Now()})

	// Position reports are passed on together, off the read loop.
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		t := time.NewTicker(p.flushEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if need := p.live.flush(); need != applied {
					emit(providers.Event{Kind: providers.EventSessionsChanged, Cached: need != needFetch, At: time.Now()})
				}
			}
		}
	})
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return streamEnd(ctx, op, err)
		}
		var n notification
		if json.Unmarshal(data, &n) != nil {
			continue
		}
		now := p.now()
		if strings.HasPrefix(n.NotificationContainer.Type, "transcodeSession.") {
			for i := range n.NotificationContainer.TranscodeSession {
				p.live.transcode(&n.NotificationContainer.TranscodeSession[i])
			}
			continue
		}
		if n.NotificationContainer.Type != "playing" {
			continue
		}
		kind, need := providers.EventSessionsChanged, applied
		for _, s := range n.NotificationContainer.PlaySessionStateNotification {
			if strings.EqualFold(s.State, "stopped") {
				kind, need = providers.EventPlaybackStopped, needFetch
				p.live.stop(string(s.SessionKey), now)
				continue
			}
			var pos *int64
			if s.ViewOffset != nil {
				v := int64(*s.ViewOffset)
				pos = &v
			}
			need = max(need, p.live.playing(string(s.SessionKey), string(s.RatingKey), s.State, s.TranscodeSession, pos, now))
		}
		if need != applied {
			emit(providers.Event{Kind: kind, Cached: need == stateChanged, At: time.Now()})
		}
	}
}

func streamEnd(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil // our lifetime bound: reconnect
		}
		return ctx.Err()
	}
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		return nil
	case -1:
		return httpx.Classify(op, err)
	}
	return &providers.Error{Kind: providers.ErrProtocol, Op: op, Err: err}
}

func wsURL(base string) string {
	switch {
	case strings.HasPrefix(base, "https://"):
		return "wss://" + strings.TrimPrefix(base, "https://")
	case strings.HasPrefix(base, "http://"):
		return "ws://" + strings.TrimPrefix(base, "http://")
	}
	return base
}
