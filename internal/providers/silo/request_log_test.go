package silo

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

func TestRequestLog(t *testing.T) {
	f, srv := newFakeSilo(t)
	p := newTestProvider(t, srv, testKey)
	ua := userAgent(p.cfg)
	entry := func(user, agent, path, status, extra string) string {
		return `{"id":"1","timestamp":"2026-12-14T20:00:30.5Z","user_id":"` + user + `","user_agent":"` + agent + `","method":"GET","path":"` + path + `","status_code":` + status + extra + `}`
	}
	var query map[string][]string
	f.routes["/api/v2/admin/logs/audit"] = func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"items":[` +
			entry("2", "Mozilla/5.0", "/api/v2/catalog/items", "200", "") + "," +
			entry("1", ua, "/api/v2/admin/sessions", "200", "") + "," + // Waywatch itself
			entry("2", ua, "/api/v2/admin/sessions", "403", "") + "," + // someone using its name
			entry("2", ua, "/api/v2/catalog/items", "200", "") + "," +
			entry("2", "Mozilla/5.0", "/api/v2/catalog/items", "200", `,"impersonator_user_id":"9"`) +
			`],"page":{"has_more":true,"next_cursor":"c2"}}`))
	}
	from := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	page, err := p.RequestLog(context.Background(), from, from.Add(time.Minute), "c1")
	if err != nil {
		t.Fatal(err)
	}
	if query["from"][0] != "2026-12-14T20:00:00Z" || query["to"][0] != "2026-12-14T20:00:59.999999Z" || query["cursor"][0] != "c1" || query["limit"][0] != "200" {
		t.Fatalf("query = %v", query)
	}
	var users []string
	for _, r := range page.Requests {
		users = append(users, r.UserID)
	}
	if page.Next != "c2" || len(users) != 5 || users[0] != "2" || users[1] != "" || users[2] != "2" || users[3] != "2" || users[4] != "9" {
		t.Fatalf("page = %+v", page)
	}
	if !page.Requests[0].Time.Equal(from.Add(30*time.Second + 500*time.Millisecond)) {
		t.Fatalf("time = %v", page.Requests[0].Time)
	}

	f.forbidden["/api/v2/admin/logs/audit"] = true
	if _, err := p.RequestLog(context.Background(), from, from.Add(time.Minute), ""); providers.KindOf(err) != providers.ErrUnauthorized {
		t.Fatalf("scoped key: %v", err)
	}
}
