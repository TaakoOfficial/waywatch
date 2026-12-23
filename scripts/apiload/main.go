// Command apiload counts the requests Waywatch makes to media servers while
// people are watching (docs/performance.md, "Requests to media servers").
//
// It runs a real Waywatch process against SYNTHETIC Plex and Silo servers in
// this process. The servers simulate streams that report progress, start,
// stop, pause and resume, push the same notifications the real ones do, and
// count every request by endpoint. At the same time the tool reads Waywatch's
// own session list and compares it with what the simulated servers are really
// playing, so fewer requests that come from missing changes would show.
//
// The servers are not Plex or Silo; results say how often Waywatch asks, not
// how a real server copes.
//
// Usage:
//
//	go run ./scripts/apiload -duration 90s
//	go run ./scripts/apiload -waywatch ./older-waywatch.exe -duration 90s
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	bin := flag.String("waywatch", "", "Waywatch binary to test (default: build ./cmd/waywatch)")
	duration := flag.Duration("duration", 90*time.Second, "measured time")
	settle := flag.Duration("settle", 20*time.Second, "wait after adding the servers before counting")
	small := flag.Int("small", 5, "streams on each small server")
	large := flag.Int("large", 200, "streams on each large server")
	viewers := flag.Int("viewers", 10, "browsers that load the posters of the large servers")
	flag.Parse()
	if err := run(*bin, *duration, *settle, *small, *large, *viewers); err != nil {
		log.Fatal(err)
	}
}

func run(bin string, duration, settle time.Duration, small, large, viewers int) error {
	tmp, err := os.MkdirTemp("", "waywatch-apiload-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if bin == "" {
		bin = filepath.Join(tmp, "apiload-waywatch")
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		build := exec.Command("go", "build", "-trimpath", "-o", bin, "./cmd/waywatch")
		build.Stderr = os.Stderr
		if err := build.Run(); err != nil {
			return fmt.Errorf("build waywatch: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sims []*sim
	for _, c := range []struct {
		kind, name string
		streams    int
	}{{"plex", "Plex idle", 0}, {"plex", "Plex small", small}, {"plex", "Plex large", large},
		{"silo", "Silo idle", 0}, {"silo", "Silo small", small}, {"silo", "Silo large", large}} {
		s := newSim(c.kind, c.name, c.streams)
		if err := s.listen(ctx); err != nil {
			return err
		}
		go s.play(ctx)
		sims = append(sims, s)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	addr := l.Addr().String()
	l.Close()
	logf, err := os.Create(filepath.Join(tmp, "waywatch.log"))
	if err != nil {
		return err
	}
	defer logf.Close()
	cmd := exec.Command(bin, "--listen", addr, "--data-dir", filepath.Join(tmp, "data"))
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "WAYWATCH_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		_ = cmd.Process.Kill() // our own child, by PID
		_ = cmd.Wait()
	}()

	jar, _ := cookiejar.New(nil)
	api := &client{base: "http://" + addr, http: &http.Client{Jar: jar, Timeout: 30 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 64}}}
	if err := api.setup(); err != nil {
		return err
	}
	for _, s := range sims {
		var out struct {
			ID int64 `json:"id"`
		}
		if err := api.send("POST", "/api/v1/servers", map[string]any{"provider": s.kind, "name": s.name, "url": s.url,
			"api_key": "apiload-fixture-key", "enabled": true}, &out); err != nil {
			return fmt.Errorf("add %s: %w", s.name, err)
		}
		s.serverID = out.ID
	}

	log.Printf("settling %s", settle)
	time.Sleep(settle)
	for _, s := range sims {
		s.reset()
	}
	log.Printf("measuring %s", duration)
	stop := time.Now().Add(duration)
	var wg sync.WaitGroup
	for _, s := range sims {
		if s.name != "Plex large" && s.name != "Silo large" {
			continue
		}
		items := s.posterIDs(24)
		for range viewers {
			wg.Go(func() {
				for _, id := range items {
					_ = api.send("GET", fmt.Sprintf("/api/v1/images/%d/%s?w=300", s.serverID, id), nil, nil)
				}
			})
		}
	}
	var slowest time.Duration
	for time.Now().Before(stop) {
		began := time.Now()
		if err := compare(api, sims); err != nil {
			return err
		}
		slowest = max(slowest, time.Since(began))
		time.Sleep(250 * time.Millisecond)
	}
	wg.Wait()
	report(sims, duration)
	fmt.Printf("\nslowest answer to /api/v1/sessions: %s\n", slowest.Round(time.Millisecond))
	return nil
}

// compare reads Waywatch's sessions and checks them against the simulation.
func compare(api *client, sims []*sim) error {
	var out struct {
		Servers []struct {
			ServerID int64     `json:"server_id"`
			Observed time.Time `json:"observed_at"`
			Sessions []struct {
				ID       string    `json:"id"`
				State    string    `json:"state"`
				Position int64     `json:"position_ms"`
				At       time.Time `json:"position_at"`
			} `json:"sessions"`
		} `json:"servers"`
	}
	if err := api.send("GET", "/api/v1/sessions", nil, &out); err != nil {
		return err
	}
	for _, sv := range out.Servers {
		i := slices.IndexFunc(sims, func(s *sim) bool { return s.serverID == sv.ServerID })
		if i < 0 {
			continue
		}
		seen := map[string]seenSession{}
		for _, x := range sv.Sessions {
			seen[x.ID] = seenSession{state: x.State, position: x.Position, at: x.At, observed: sv.Observed}
		}
		sims[i].check(seen)
	}
	return nil
}

func report(sims []*sim, d time.Duration) {
	min := d.Minutes()
	fmt.Printf("\n| server | streams | session list requests/min | all requests/min | MiB/min | poster requests | changes made | seen after, median | slowest | missed | bar off by, worst |\n")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, s := range sims {
		s.mu.Lock()
		var all, lists, images int
		for k, n := range s.requests {
			switch {
			case k == "sessions":
				lists += n
			case k == "image":
				images += n
				continue
			}
			all += n
		}
		slices.Sort(s.delays)
		med, max := "-", "-"
		if n := len(s.delays); n > 0 {
			med, max = s.delays[n/2].Round(10*time.Millisecond).String(), s.delays[n-1].Round(10*time.Millisecond).String()
		}
		missed := 0
		for _, c := range s.pending {
			if time.Since(c.at) > 15*time.Second {
				missed++
			}
		}
		fmt.Printf("| %s | %d | %.1f | %.1f | %.2f | %d | %d | %s | %s | %d | %.1f s |\n", s.name, s.streams, float64(lists)/min, float64(all)/min,
			float64(s.bytes)/(1<<20)/min, images, s.changes, med, max, missed, s.drift.Seconds())
		s.mu.Unlock()
	}
	fmt.Println("\nrequests by kind:")
	for _, s := range sims {
		s.mu.Lock()
		b, _ := json.Marshal(s.requests)
		s.mu.Unlock()
		fmt.Printf("  %-11s %s\n", s.name, b)
	}
}

// ---------------------------------------------------------------- API client

type client struct {
	base, csrf string
	http       *http.Client
}

func (c *client) setup() error {
	deadline := time.Now().Add(60 * time.Second)
	for c.send("GET", "/api/v1/health", nil, nil) != nil {
		if time.Now().After(deadline) {
			return fmt.Errorf("waywatch did not become healthy")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := c.send("POST", "/api/v1/setup/admin", map[string]string{"username": "apiload", "password": "apiload-password-1234"}, nil); err != nil {
		return err
	}
	var me struct {
		CSRF string `json:"csrf_token"`
	}
	err := c.send("GET", "/api/v1/auth/me", nil, &me)
	c.csrf = me.CSRF
	return err
}

func (c *client) send(method, path string, body, out any) error {
	b, _ := json.Marshal(body)
	req, err := http.NewRequest(method, c.base+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-CSRF-Token", c.csrf)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		m, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s %s: HTTP %d %s", method, path, resp.StatusCode, m)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}
