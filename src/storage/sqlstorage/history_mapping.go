package sqlstorage

import (
	"context"
	"errors"
	"math"
	"strings"

	"go.mau.fi/whatsmeow/store"
)

// BindHistoryMappings never reassigns an existing PN or LID. The provider cache
// can contain rolled-back pairs, so verify the SQL source used by chat reads.
// Both columns are unique. A concurrent winner must be the exact same pair.
func (h *SQLMaintenanceHistoryStore) BindHistoryMappings(ctx context.Context, checked, missing []store.LIDMapping) error {
	tx, err := h.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Acquire the session writer before checking or changing mappings. A rejected
	// binding rolls back this transaction and stays pending in the history job.
	if _, err = tx.ExecContext(ctx, "UPDATE gows_maintenance_state SET revision=revision WHERE id=1"); err != nil {
		return err
	}
	batch := func(rows []store.LIDMapping, insert bool) error {
		for len(rows) > 0 {
			n := min(len(rows), 200)
			args := make([]any, 0, n*2)
			for _, m := range rows[:n] {
				args = append(args, m.LID.User, m.PN.User)
			}
			values := strings.TrimSuffix(strings.Repeat("(?,?),", n), ",")
			if insert {
				if _, err := tx.ExecContext(ctx, tx.Rebind("INSERT INTO whatsmeow_lid_map(lid,pn) VALUES "+values+" ON CONFLICT DO NOTHING"), args...); err != nil {
					return err
				}
			} else {
				var matched int
				stmt := "WITH expected(lid,pn) AS (VALUES " + values + ") SELECT COUNT(*) FROM expected JOIN whatsmeow_lid_map USING(lid,pn)"
				if err := tx.GetContext(ctx, &matched, tx.Rebind(stmt), args...); err != nil {
					return err
				}
				if matched != n {
					return errors.New("durable history mapping mismatch")
				}
			}
			rows = rows[n:]
		}
		return nil
	}
	if err = batch(missing, true); err != nil {
		return err
	}
	if err = batch(checked, false); err != nil {
		return err
	}
	// One reconciliation for the entire batch instead of a separate full
	// transaction for every contact. Preserve the provider-derived activity IDs.
	if err = reconcileMaintenanceIdentities(ctx, tx, 0, math.MaxInt64); err != nil {
		return err
	}
	return tx.Commit()
}
