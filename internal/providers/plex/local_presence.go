package plex

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// SupportsPresence implements providers.ItemPresenceChecker: ids can only be
// looked up in Plex's own database.
func (p *Provider) SupportsPresence() bool { return strings.TrimSpace(p.cfg.LocalDB) != "" }

// PresentItems implements providers.ItemPresenceChecker. Plex keeps a deleted
// item for a while and marks it, which LibraryItems leaves out as well.
func (p *Provider) PresentItems(ctx context.Context, ids []string) (map[string]bool, error) {
	nums := make([]int64, 0, len(ids))
	for _, id := range ids {
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			nums = append(nums, n)
		}
	}
	if len(nums) == 0 {
		return map[string]bool{}, nil
	}
	return readLocalPinned(p, ctx, "presence", validateSections, func(ctx context.Context, db *sql.DB) (map[string]bool, error) {
		in, args := inList(nums)
		rows, err := db.QueryContext(ctx, `SELECT mi.id FROM metadata_items mi CROSS JOIN library_sections ls ON ls.id = mi.library_section_id
			WHERE mi.id IN `+in+deletedFilter(ctx, db, "metadata_items", "mi"), args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		out := make(map[string]bool, len(nums))
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return nil, err
			}
			out[strconv.FormatInt(id, 10)] = true
		}
		return out, rows.Err()
	})
}
