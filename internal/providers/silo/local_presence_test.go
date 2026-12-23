package silo

import (
	"context"
	"database/sql/driver"
	"errors"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/providers/localdb"
)

func TestPresentItemsAsksTheDatabaseOnly(t *testing.T) {
	var _ providers.ItemPresenceChecker = (*Provider)(nil)
	fail := false
	f := &fakePG{handler: func(q string, args []driver.NamedValue) fakeReply {
		if r, ok := schemaReply(q, args, ""); ok {
			return r
		}
		if fail {
			return fakeReply{err: errors.New("connection lost")}
		}
		if q != presenceSQL || strings.Join(args[0].Value.([]string), ",") != "a,b,c" {
			return fakeReply{err: errors.New("unexpected statement")}
		}
		return fakeReply{cols: []string{"id"}, rows: [][]driver.Value{{"a"}, {"c"}}}
	}}
	api, _ := apiItemsProvider(t)
	if api.SupportsPresence() {
		t.Fatal("supported without a local database")
	}
	if _, err := api.PresentItems(context.Background(), []string{"a"}); err == nil {
		t.Fatal("answered without a local database")
	}
	p := localProvider(t, f, api)
	got, err := p.PresentItems(context.Background(), []string{"a", "b", "c"})
	if err != nil || !maps.Equal(got, map[string]bool{"a": true, "c": true}) || !p.SupportsPresence() {
		t.Fatalf("present = %v, %v", got, err)
	}
	fail = true
	if got, err := p.PresentItems(context.Background(), []string{"a"}); err == nil || got != nil {
		t.Fatalf("a failed read answered %v, %v", got, err)
	}
}

// TestPresenceSQL runs the statement on PostgreSQL against rows given in the
// statement itself, so it reads and writes no table.
func TestPresenceSQL(t *testing.T) {
	dsn := os.Getenv("WAYWATCH_SILO_TEST_DSN")
	if dsn == "" {
		t.Skip("WAYWATCH_SILO_TEST_DSN is not set")
	}
	db, err := localdb.OpenPostgres(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctes := `WITH media_items(content_id, type) AS (VALUES ('m1','movie'),('m-disabled','movie'),('m-orphan','movie'),('s1','series'),('other','extra')),
		episodes(content_id, series_id) AS (VALUES ('e1','s1'),('e-disabled','s1'),('e-noseries','zz')),
		media_folders(id, enabled) AS (VALUES (1,true),(2,false)),
		media_item_libraries(content_id, media_folder_id) AS (VALUES ('m1',1),('m1',2),('m-disabled',2),('s1',1),('other',1)),
		episode_libraries(episode_id, media_folder_id) AS (VALUES ('e1',1),('e-disabled',2),('e-noseries',1)) `
	rows, err := db.Query(ctes+presenceSQL, []string{"m1", "m-disabled", "m-orphan", "s1", "other", "e1", "e-disabled", "e-noseries", "never"})
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		if got[id] {
			t.Errorf("%s listed twice", id)
		}
		got[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := map[string]bool{"m1": true, "s1": true, "e1": true}; !maps.Equal(got, want) {
		t.Fatalf("present = %v, want %v", got, want)
	}
}
