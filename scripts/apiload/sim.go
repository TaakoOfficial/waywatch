package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

const reportEvery = 10 * time.Second // how often a player reports its position

// stream is one simulated playback.
type stream struct {
	n         int // unique per server: session key, item id and user
	started   time.Time
	paused    bool
	base      time.Duration // position at since
	since     time.Time
	reported  time.Duration // last position the player sent to the server
	reportAt  time.Time
	nextTime  time.Time
	transcode bool
	seq       int
}

func (x *stream) pos(now time.Time) time.Duration {
	if x.paused {
		return x.base
	}
	return x.base + now.Sub(x.since)
}

func (x *stream) state() string {
	if x.paused {
		return "paused"
	}
	return "playing"
}

type change struct {
	id   string
	want string // playing, paused or gone
	at   time.Time
}

type seenSession struct {
	state        string
	position     int64
	at, observed time.Time
}

// sim is one simulated media server.
type sim struct {
	kind, name, url string
	streams         int
	serverID        int64

	mu       sync.Mutex
	list     []*stream
	next     int
	subs     map[chan []byte]bool
	requests map[string]int
	bytes    int64
	pending  []change
	delays   []time.Duration
	changes  int
	drift    time.Duration
}

func newSim(kind, name string, streams int) *sim {
	s := &sim{kind: kind, name: name, streams: streams, subs: map[chan []byte]bool{}, requests: map[string]int{}}
	for range streams {
		s.add(time.Now(), time.Duration(rand.Int64N(int64(30*time.Minute))))
	}
	return s
}

func (s *sim) add(now time.Time, pos time.Duration) *stream {
	s.next++
	x := &stream{n: s.next, started: now, base: pos, since: now, reported: pos, reportAt: now, transcode: s.next%2 == 0, seq: 1,
		nextTime: now.Add(time.Duration(rand.Int64N(int64(reportEvery))))}
	s.list = append(s.list, x)
	return x
}

func (s *sim) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests, s.bytes, s.pending, s.delays, s.changes, s.drift = map[string]int{}, 0, nil, nil, 0, 0
}

func (s *sim) posterIDs(n int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, x := range s.list[:min(n, len(s.list))] {
		out = append(out, itemID(x))
	}
	return out
}

func itemID(x *stream) string { return strconv.Itoa(1000 + x.n) }
func (s *sim) id(x *stream) string {
	return fmt.Sprintf("%s-session-%d", s.kind, x.n)
}

// play advances the simulation: progress reports, and on a server with
// streams a pause or resume every 4 s and a stop plus a start every 10 s.
func (s *sim) play(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	lastToggle, lastChurn := time.Now(), time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now := time.Now()
		s.mu.Lock()
		if len(s.list) > 0 && now.Sub(lastToggle) >= 4*time.Second {
			lastToggle = now
			x := s.list[rand.IntN(len(s.list))]
			x.base, x.since, x.paused = x.pos(now), now, !x.paused
			s.report(x, now)
			s.changed(change{s.id(x), x.state(), now})
			ev := "session.resumed"
			if x.paused {
				ev = "session.paused"
			}
			s.notify(x, x.state(), ev)
		}
		if len(s.list) > 0 && now.Sub(lastChurn) >= 10*time.Second {
			lastChurn = now
			i := rand.IntN(len(s.list))
			old := s.list[i]
			s.list = slices.Delete(s.list, i, i+1)
			old.seq++
			s.changed(change{s.id(old), "gone", now})
			s.notify(old, "stopped", "session.stopped")
			x := s.add(now, 0)
			s.changed(change{s.id(x), "playing", now})
			s.notify(x, "playing", "session.started")
		}
		for _, x := range s.list {
			if now.Before(x.nextTime) {
				continue
			}
			s.report(x, now)
			if s.kind == "plex" { // Silo does not push positions
				s.notify(x, x.state(), "")
			}
		}
		s.mu.Unlock()
	}
}

func (s *sim) report(x *stream, now time.Time) {
	x.reported, x.reportAt, x.nextTime = x.pos(now), now, now.Add(reportEvery)
}

// changed records a change Waywatch should show. A newer one for the same
// session replaces it.
func (s *sim) changed(c change) {
	s.pending = slices.DeleteFunc(s.pending, func(p change) bool { return p.id == c.id })
	s.pending = append(s.pending, c)
	s.changes++
}

func (s *sim) check(seen map[string]seenSession) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = slices.DeleteFunc(s.pending, func(c change) bool {
		got, ok := seen[c.id]
		if (c.want == "gone" && !ok) || (ok && got.state == c.want) {
			s.delays = append(s.delays, now.Sub(c.at))
			return true
		}
		return false
	})
	for _, x := range s.list {
		got, ok := seen[s.id(x)]
		if !ok || got.state != x.state() || now.Sub(x.started) < 5*time.Second {
			continue
		}
		// What the progress bar shows: the position plus the time since.
		shown := time.Duration(got.position) * time.Millisecond
		if got.state == "playing" {
			from := got.observed
			if !got.at.IsZero() {
				from = got.at
			}
			shown += now.Sub(from)
		}
		s.drift = max(s.drift, (shown - x.pos(now)).Abs())
	}
}

func (s *sim) notify(x *stream, state, event string) {
	x.seq++
	var v any
	if s.kind == "plex" {
		p := map[string]any{"sessionKey": strconv.Itoa(x.n), "clientIdentifier": "client-" + strconv.Itoa(x.n), "guid": "", "ratingKey": itemID(x),
			"url": "", "key": "/library/metadata/" + itemID(x), "viewOffset": x.reported.Milliseconds(), "playQueueItemID": x.n, "state": state}
		if x.transcode {
			p["transcodeSession"] = "tc" + strconv.Itoa(x.n)
		}
		v = map[string]any{"NotificationContainer": map[string]any{"type": "playing", "size": 1, "PlaySessionStateNotification": []any{p}}}
	} else {
		d := map[string]any{"session_id": s.id(x), "seq": x.seq, "at": time.Now().UTC(), "state": state}
		if state != "stopped" {
			d["session"] = s.silo(x)
		} else {
			d["end_reason"] = "stopped"
		}
		v = map[string]any{"type": "event", "channel": "sessions", "event": event, "timestamp": time.Now().UTC(), "data": d}
	}
	b, _ := json.Marshal(v)
	for c := range s.subs {
		select {
		case c <- b:
		default:
		}
	}
}

// ---------------------------------------------------------------- HTTP

func (s *sim) listen(ctx context.Context) error {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s.url = "http://" + l.Addr().String()
	srv := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(l) }()
	go func() { <-ctx.Done(); _ = srv.Close() }()
	return nil
}

func (s *sim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	kind, body := "other", any(nil)
	s.mu.Lock()
	switch p := r.URL.Path; {
	case strings.HasSuffix(p, "/websockets/notifications") || strings.HasSuffix(p, "/events/ws"):
		s.requests["socket"]++
		s.mu.Unlock()
		s.socket(w, r)
		return
	case s.kind == "plex":
		kind, body = s.plexBody(p)
	default:
		kind, body = s.siloBody(p, r)
	}
	s.requests[kind]++
	if kind == "image" {
		s.mu.Unlock()
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(make([]byte, 30<<10))
		return
	}
	b, _ := json.Marshal(body)
	s.bytes += int64(len(b))
	delay := time.Millisecond
	if kind == "sessions" { // a longer list takes the server longer
		delay += time.Duration(len(s.list)) * 500 * time.Microsecond
	}
	s.mu.Unlock()
	if body == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	time.Sleep(delay)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func (s *sim) socket(w http.ResponseWriter, r *http.Request) {
	opts := &websocket.AcceptOptions{}
	if s.kind == "silo" {
		opts.Subprotocols = []string{"silo.events.v2"}
	}
	c, err := websocket.Accept(w, r, opts)
	if err != nil {
		return
	}
	defer c.CloseNow()
	ctx := c.CloseRead(r.Context())
	ch := make(chan []byte, 256)
	s.mu.Lock()
	s.subs[ch] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()
	if s.kind == "silo" {
		for _, m := range []string{`{"type":"hello","schema_version":1,"required_action":"none"}`,
			`{"type":"subscribed","channels":["sessions"]}`, `{"type":"snapshot","channel":"sessions","data":null}`} {
			if c.Write(ctx, websocket.MessageText, []byte(m)) != nil {
				return
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case b := <-ch:
			if c.Write(ctx, websocket.MessageText, b) != nil {
				return
			}
		}
	}
}

type obj = map[string]any

func container(rows ...any) obj {
	return obj{"MediaContainer": obj{"size": len(rows), "Metadata": rows}}
}

func (s *sim) plexBody(p string) (string, any) {
	switch {
	case p == "/":
		return "identity", obj{"MediaContainer": obj{"eventStream": true, "friendlyName": s.name, "machineIdentifier": fmt.Sprintf("%040x", len(s.name)+s.streams*100),
			"myPlexSubscription": true, "platform": "Linux", "version": "1.43.6.9999-abcdef012"}}
	case p == "/identity":
		return "identity", obj{"MediaContainer": obj{"machineIdentifier": fmt.Sprintf("%040x", len(s.name)+s.streams*100), "version": "1.43.6.9999-abcdef012"}}
	case p == "/status/sessions":
		rows := []any{}
		for _, x := range s.list {
			rows = append(rows, s.plex(x, true))
		}
		return "sessions", container(rows...)
	case strings.HasPrefix(p, "/photo/"), strings.Contains(p, "/thumb/"):
		return "image", nil
	case strings.HasPrefix(p, "/library/metadata/"):
		id := strings.TrimPrefix(p, "/library/metadata/")
		for _, x := range s.list {
			if itemID(x) == id {
				return "item", container(s.plex(x, false))
			}
		}
		return "item", container()
	case p == "/library/sections/all":
		return "library", obj{"MediaContainer": obj{"size": 0, "Directory": []any{}}}
	case strings.HasPrefix(p, "/status/sessions/history"):
		return "history", container()
	}
	return "other", nil
}

func (s *sim) plex(x *stream, live bool) obj {
	decision, codec, height := "directplay", "hevc", 2160
	if x.transcode && live {
		decision, codec, height = "transcode", "h264", 1080
	}
	m := obj{"ratingKey": itemID(x), "key": "/library/metadata/" + itemID(x), "type": "movie", "title": "Synthetic Film " + itemID(x), "year": 2024,
		"duration": int64(2 * time.Hour / time.Millisecond), "thumb": "/library/metadata/" + itemID(x) + "/thumb/1", "summary": strings.Repeat("Synthetic plot. ", 60),
		"Media": []any{obj{"id": itemID(x), "container": "mkv", "videoCodec": codec, "audioCodec": "aac", "audioChannels": 2, "bitrate": 9000, "width": height * 16 / 9, "height": height, "selected": true,
			"Part": []any{obj{"id": itemID(x), "container": "mkv", "decision": decision, "selected": true, "Stream": []any{
				obj{"streamType": 1, "codec": codec, "bitrate": 8700, "decision": strings.TrimPrefix(decision, "directplay")},
				obj{"streamType": 2, "codec": "aac", "channels": 2, "bitrate": 256, "selected": true, "decision": strings.TrimPrefix(decision, "directplay")}}}}}}}
	if !live {
		return m
	}
	n := strconv.Itoa(x.n)
	m["sessionKey"], m["viewOffset"] = n, x.reported.Milliseconds()
	m["User"] = obj{"id": n, "title": "viewer-" + n}
	m["Player"] = obj{"address": "192.0.2.10", "machineIdentifier": "client-" + n, "product": "Synthetic Player", "state": x.state(), "title": "Device " + n, "version": "1", "local": true}
	m["Session"] = obj{"id": s.id(x), "bandwidth": 9500, "location": "lan"}
	if x.transcode {
		m["TranscodeSession"] = obj{"key": "/transcode/sessions/tc" + n, "progress": 12.5, "speed": 2.4, "sourceVideoCodec": "hevc", "sourceAudioCodec": "aac",
			"videoDecision": "transcode", "audioDecision": "transcode", "container": "mkv", "videoCodec": "h264", "audioCodec": "aac", "width": 1920, "height": 1080}
	}
	return m
}

func (s *sim) siloBody(p string, r *http.Request) (string, any) {
	p = strings.TrimPrefix(p, "/api/v2")
	allowed := obj{"allowed": true, "available": true, "lifecycle_events": true, "transcode_hw_accel": true, "actions": []string{"stop", "message"}, "channels": []string{"sessions"}}
	switch p {
	case "/system/info":
		return "identity", obj{"server_version": "1a2b3c4d", "api_major": 2, "contract_digest": strings.Repeat("0f", 32), "links": obj{"openapi": "/api/v2/openapi.json"}}
	case "/system/identity":
		return "identity", obj{"server_id": fmt.Sprintf("00000000-0000-4000-8000-%012d", len(s.name)+s.streams*100)}
	case "/admin/sessions/capabilities", "/admin/sessions/command-capabilities", "/events/capabilities":
		return "identity", allowed
	case "/events/ws-ticket":
		return "ticket", obj{"ticket": "ticket", "expires_in": 30, "max_connection_seconds": 14400, "protocol": "silo.events.v2"}
	case "/admin/sessions":
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		from, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
		if limit < 1 {
			limit = 50
		}
		from = min(from, len(s.list))
		to := min(from+limit, len(s.list))
		rows := []any{}
		for _, x := range s.list[from:to] {
			rows = append(rows, s.silo(x))
		}
		page := obj{"has_more": to < len(s.list)}
		if to < len(s.list) {
			page["next_cursor"] = strconv.Itoa(to)
		}
		return "sessions", obj{"items": rows, "page": page}
	case "/admin/catalog/items":
		id := r.URL.Query().Get("content_ids")
		rows := []any{}
		if id != "" {
			rows = append(rows, obj{"content_id": id, "type": "movie", "title": "Synthetic Film " + id, "poster_url": "/api/v2/images/" + id + "?sig=x"})
		}
		return "item", obj{"items": rows}
	}
	if strings.HasPrefix(p, "/images/") {
		return "image", nil
	}
	return "other", obj{"items": []any{}}
}

func (s *sim) silo(x *stream) obj {
	n := strconv.Itoa(x.n)
	m := obj{"session_id": s.id(x), "user_id": n, "username": "viewer-" + n, "media_file_id": itemID(x), "media_item_id": itemID(x), "media_title": "Synthetic Film " + itemID(x),
		"media_type": "movie", "play_method": "direct", "effective_play_method": "direct", "video_decision": "direct", "audio_decision": "direct", "file_duration": 7200,
		"started_at": x.started.UTC(), "updated_at": x.reportAt.UTC(), "position_seconds": x.reported.Seconds(), "position_updated_at": x.reportAt.UTC(), "is_paused": x.paused,
		"client_ip": "192.0.2.10", "stream_location": "local", "client_name": "Synthetic Player", "client_version": "1", "device_id": "client-" + n, "device_platform": "tv",
		"stream_bitrate_kbps": 18500, "source_container": "mkv", "source_bitrate_kbps": 18500, "source_video_codec": "hevc", "source_video_height": 2160, "source_audio_codec": "eac3",
		"source_audio_channels": 6, "client_user_agent": "SyntheticPlayer/1", "subtitle": nil, "lifecycle_seq": x.seq}
	if x.transcode {
		m["play_method"], m["effective_play_method"], m["video_decision"], m["audio_decision"] = "transcode", "transcode", "transcode", "transcode"
		m["target_video_codec"], m["target_audio_codec"], m["target_resolution"] = "h264", "aac", "1080p"
	}
	return m
}
