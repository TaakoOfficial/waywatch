package plex

import (
	"context"
	"maps"
	"path/filepath"
	"testing"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

func TestPresentItems(t *testing.T) {
	var _ providers.ItemPresenceChecker = (*Provider)(nil)
	p := localProvider(t, buildPlexDB(t, plexSchema))
	// 23 is soft-deleted, 99 does not exist.
	got, err := p.PresentItems(context.Background(), []string{"10", "20", "22", "23", "99", "not-a-number"})
	if err != nil || !maps.Equal(got, map[string]bool{"10": true, "20": true, "22": true}) || !p.SupportsPresence() {
		t.Fatalf("present = %v, %v", got, err)
	}
}

func TestPresentItemsNeverGuesses(t *testing.T) {
	missing := localProvider(t, filepath.Join(t.TempDir(), "absent.db"))
	if got, err := missing.PresentItems(context.Background(), []string{"10"}); err == nil {
		t.Fatalf("an unreadable database answered %v", got)
	}
	if localProvider(t, "").SupportsPresence() {
		t.Fatal("supported without a local database")
	}
}
