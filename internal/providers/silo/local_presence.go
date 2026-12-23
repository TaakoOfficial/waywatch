package silo

import (
	"context"
	"database/sql"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/providers/localdb"
)

// presenceSQL keeps the ids the catalog listing would still contain: the item
// row exists and belongs to at least one enabled library (see catalogBranch).
// Each step is a lateral LIMIT 1 probe, so PostgreSQL looks every id up by key;
// with plain joins it reads the whole items table for each batch.
const presenceSQL = `SELECT w.id FROM unnest($1::text[]) AS w(id)
	CROSS JOIN LATERAL (SELECT 1 FROM media_items p WHERE p.content_id = w.id AND p.type IN ('movie', 'series') LIMIT 1) p
	CROSS JOIN LATERAL (SELECT 1 FROM media_item_libraries l JOIN media_folders f ON f.id = l.media_folder_id AND f.enabled
		WHERE l.content_id = w.id LIMIT 1) m
UNION ALL
SELECT w.id FROM unnest($1::text[]) AS w(id)
	CROSS JOIN LATERAL (SELECT p.series_id FROM episodes p WHERE p.content_id = w.id LIMIT 1) p
	CROSS JOIN LATERAL (SELECT 1 FROM media_items s WHERE s.content_id = p.series_id AND s.type = 'series' LIMIT 1) s
	CROSS JOIN LATERAL (SELECT 1 FROM episode_libraries l JOIN media_folders f ON f.id = l.media_folder_id AND f.enabled
		WHERE l.episode_id = w.id LIMIT 1) m`

// SupportsPresence implements providers.ItemPresenceChecker: ids can only be
// looked up in Silo's own database.
func (p *Provider) SupportsPresence() bool { return p.local != nil }

// PresentItems implements providers.ItemPresenceChecker.
func (p *Provider) PresentItems(ctx context.Context, ids []string) (out map[string]bool, err error) {
	if p.local == nil {
		return nil, localdb.ErrUnavailable
	}
	started := time.Now()
	defer func() {
		providers.ObserveResult(p.cfg.Observer, "other", providers.OperationSourceLocalDB, started, err)
	}()
	err = p.local.use(ctx, "recent", recentSchema, func(db *sql.DB) error {
		rows, err := db.QueryContext(ctx, presenceSQL, ids)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = make(map[string]bool, len(ids))
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out[id] = true
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
