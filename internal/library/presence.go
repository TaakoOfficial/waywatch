package library

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/providers"
	"github.com/TaakoOfficial/waywatch/internal/servers"
)

// Removal checks find deleted items between complete passes. A quick pass
// cannot see a deletion, so a check asks the server's own database, batch by
// batch, which of the tracked ids still exist. It reads ids only: nothing is
// listed, and memory use does not depend on library size.
//
// An item is marked removed when two checks in a row do not find it. A check
// that misses a large share of the library proves more likely that a drive or
// a library is unavailable than that everything was deleted, so it is ignored
// and left to the complete pass.
const (
	presenceBatch       = 500
	presencePause       = 50 * time.Millisecond
	presenceBatchesTurn = 100 // batches before another server gets its turn
	presenceMassMinimum = 100 // fewer missing items than this are never a mass loss
	presenceMassShare   = 20  // more than 1/20 (5%) of the checked items is one
)

// presenceState is the progress of a server's removal checks. It lives in
// memory only: a restart costs one more check before a removal is recorded.
type presenceState struct {
	running   bool
	startedAt int64
	after     string  // last remote id asked for
	checked   int     // tracked items asked for so far
	missing   []int64 // present items the server did not have

	last     time.Time // when the last check ended
	failed   time.Time // when it failed; zero after a success
	suspects map[int64]bool
}

func supportsPresence(prov any) bool {
	pc, ok := prov.(providers.ItemPresenceChecker)
	return ok && pc.SupportsPresence()
}

// presenceDue reports whether a removal check should run (or go on) now. It
// needs a baseline and stays out of the way of a pass in progress.
func (s *Service) presenceDue(st *SyncState) bool {
	if s.opts.RemovalInterval < 0 || st.Running || st.incrRunning || st.BaselineAt == nil || s.prov == nil {
		return false
	}
	prov, err := s.prov.Provider(st.ServerID)
	if err != nil || !supportsPresence(prov) {
		return false
	}
	p := s.presence[st.ServerID]
	if p == nil {
		// The first check waits one interval, so a restart loop stays cheap.
		s.presence[st.ServerID] = &presenceState{last: s.now()}
		return false
	}
	now := s.now()
	if !p.failed.IsZero() && now.Sub(p.failed) < s.opts.RetryAfter {
		return false
	}
	return p.running || now.Sub(p.last) >= s.opts.RemovalInterval
}

// checkPresence runs (or goes on with) one removal check of a server.
func (s *Service) checkPresence(ctx context.Context, sv *servers.Server) error {
	prov, err := s.prov.Provider(sv.ID)
	if err != nil {
		return err
	}
	checker, ok := prov.(providers.ItemPresenceChecker)
	if !ok {
		return nil
	}
	p := s.presence[sv.ID]
	if !p.running {
		p.running, p.startedAt, p.after, p.checked, p.missing = true, s.now().UnixMilli(), "", 0, nil
	}
	for n := 0; ; n++ {
		if n == presenceBatchesTurn {
			return errYield
		}
		done, err := s.presenceStep(ctx, sv.ID, checker, p)
		if err != nil {
			if ctx.Err() == nil {
				p.running, p.missing, p.failed = false, nil, s.now()
			}
			return err
		}
		if done {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(presencePause):
		}
	}
	missing := p.missing
	p.running, p.missing, p.failed, p.last = false, nil, time.Time{}, s.now()
	if len(missing) > presenceMassMinimum && len(missing) > p.checked/presenceMassShare {
		p.suspects = nil
		s.log.Warn("library removal check ignored: too many items are missing at once; the complete sync decides",
			"server_id", sv.ID, "missing", len(missing), "checked", p.checked)
		return nil
	}
	suspects := make(map[int64]bool)
	var gone []int64
	for _, id := range missing {
		if p.suspects[id] {
			gone = append(gone, id)
		} else {
			suspects[id] = true
		}
	}
	p.suspects = suspects
	for len(gone) > 0 {
		n := min(len(gone), presenceBatch)
		if err := s.db.Tx(ctx, func(tx *sql.Tx) error {
			return markRemoved(ctx, tx, gone[:n], p.startedAt, s.now().UnixMilli(), true)
		}); err != nil {
			return err
		}
		gone = gone[n:]
	}
	return nil
}

// presenceStep asks the server for one batch of tracked ids. It walks the
// (server_id, remote_id) index alone; which of the ids the server lacks are
// already marked removed is looked up only for those.
func (s *Service) presenceStep(ctx context.Context, serverID int64, checker providers.ItemPresenceChecker, p *presenceState) (done bool, err error) {
	rows, err := s.db.R.QueryContext(ctx, presenceBatchSQL, serverID, p.after, presenceBatch)
	if err != nil {
		return false, err
	}
	var ids []int64
	var remote []string
	for rows.Next() {
		var id int64
		var r string
		if err := rows.Scan(&id, &r); err != nil {
			rows.Close()
			return false, err
		}
		ids, remote = append(ids, id), append(remote, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	if len(ids) == 0 {
		return true, nil
	}
	release, ok := s.prov.Acquire(ctx)
	if !ok {
		return false, ctx.Err()
	}
	cctx, cancel := context.WithTimeout(ctx, s.opts.PageTimeout)
	present, err := checker.PresentItems(cctx, remote)
	cancel()
	release()
	if err != nil {
		return false, err
	}
	var absent []int64
	for i, r := range remote {
		if !present[r] {
			absent = append(absent, ids[i])
		}
	}
	p.checked += len(ids)
	if len(absent) > 0 {
		still, err := s.stillTracked(ctx, absent)
		if err != nil {
			return false, err
		}
		p.checked -= len(absent) - len(still) // removed before; not part of the library
		p.missing = append(p.missing, still...)
	}
	p.after = remote[len(remote)-1]
	return len(ids) < presenceBatch, nil
}

const presenceBatchSQL = `SELECT id, remote_id FROM library_items WHERE server_id=? AND remote_id>? ORDER BY remote_id LIMIT ?`

// stillTracked returns those of ids that are not marked removed yet.
func (s *Service) stillTracked(ctx context.Context, ids []int64) ([]int64, error) {
	list, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.R.QueryContext(ctx, `SELECT i.id FROM json_each(?) j CROSS JOIN library_items i ON i.id=j.value WHERE i.removed_at IS NULL`, string(list))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// markRemoved marks items removed and records it. Items listed at or after
// notSeenSince (Unix ms) are left alone. record is false before a server has
// a baseline.
func markRemoved(ctx context.Context, tx *sql.Tx, ids []int64, notSeenSince, now int64, record bool) error {
	for _, id := range ids {
		if record {
			if _, err := tx.ExecContext(ctx, `INSERT INTO library_item_events(server_id,item_id,ts,kind,library_remote_id,item_type,title,
				parent_title,season_number,episode_number,year) SELECT server_id,id,?,'removed',library_remote_id,item_type,title,parent_title,
				season_number,episode_number,year FROM library_items WHERE id=? AND removed_at IS NULL AND last_seen_at<?`, now, id, notSeenSince); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE library_items SET removed_at=? WHERE id=? AND removed_at IS NULL AND last_seen_at<?`,
			now, id, notSeenSince); err != nil {
			return err
		}
	}
	return nil
}
