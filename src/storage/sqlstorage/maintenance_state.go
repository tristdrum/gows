package sqlstorage

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

const maintenanceRetention = 48 * time.Hour
const maintenanceMaxJobs = 128

type SQLMaintenanceHistoryStore struct {
	db *sqlx.DB
	mu sync.Mutex
	// A failed ledger write cannot be represented durably in that same failed
	// database. Keep a process-local failure fence as well; restart changes epoch.
	fault bool
}

// PersistenceUncertain covers failed ledger writes which the database itself
// may be unable to record. A process-local failure outlives the failed event.
func (h *SQLMaintenanceHistoryStore) PersistenceUncertain() bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.fault
}

type maintenanceState struct {
	Epoch            string       `json:"epoch"`
	Since            int64        `json:"since"`
	Connected        bool         `json:"connected"`
	Offline          bool         `json:"offline"`
	Pending          int          `json:"pending"`
	Fault            string       `json:"fault,omitempty"`
	StorageGapBefore int64        `json:"storage_gap_before,omitempty"`
	ReactionGap      *reactionGap `json:"reaction_gap,omitempty"`
}

// Additive side tables deliberately leave gows_migrations at its existing
// version, so the previous image can still open and snapshot the same database.
func (c *GContainer) NewMaintenanceHistoryStorage(ctx context.Context) (*SQLMaintenanceHistoryStore, error) {
	h := &SQLMaintenanceHistoryStore{db: c.db}
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS gows_maintenance_state(id INTEGER PRIMARY KEY,data TEXT NOT NULL,revision BIGINT NOT NULL DEFAULT 0,untracked BOOLEAN NOT NULL DEFAULT FALSE)`,
		`CREATE TABLE IF NOT EXISTS gows_maintenance_activity(id TEXT PRIMARY KEY,provider_jid TEXT NOT NULL,jid TEXT NOT NULL,timestamp BIGINT NOT NULL,from_me BOOLEAN NOT NULL,identity_known BOOLEAN NOT NULL,deleted BOOLEAN NOT NULL DEFAULT FALSE,revision BIGINT NOT NULL DEFAULT 0)`,
		`CREATE INDEX IF NOT EXISTS gows_maintenance_activity_order ON gows_maintenance_activity(timestamp,jid,id)`,
		`CREATE TABLE IF NOT EXISTS gows_maintenance_writes(id TEXT NOT NULL,jid TEXT NOT NULL,timestamp TIMESTAMP NOT NULL,depth INTEGER NOT NULL,PRIMARY KEY(id,jid,timestamp))`,
		`CREATE TABLE IF NOT EXISTS gows_reaction_faults(id TEXT PRIMARY KEY)`,
		`CREATE TABLE IF NOT EXISTS gows_reaction_clock_conflicts(id TEXT PRIMARY KEY)`,
		`CREATE TABLE IF NOT EXISTS gows_reaction_revoked(id TEXT PRIMARY KEY)`,
		`CREATE TABLE IF NOT EXISTS gows_maintenance_history_jobs(id TEXT PRIMARY KEY,notification BYTEA NOT NULL,stored BOOLEAN NOT NULL DEFAULT FALSE,acked BOOLEAN NOT NULL DEFAULT FALSE,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '',created BIGINT NOT NULL)`,
	} {
		if _, err := c.db.ExecContext(ctx, q); err != nil {
			return nil, err
		}
	}
	if err := c.installMaintenanceClock(ctx); err != nil {
		return nil, err
	}
	if err := c.installMaintenanceTriggers(ctx); err != nil {
		return nil, err
	}

	initial, _ := json.Marshal(maintenanceState{Epoch: uuid.NewString(), Since: time.Now().Unix() + 1})
	inserted, err := c.db.ExecContext(ctx, `INSERT INTO gows_maintenance_state(id,data) VALUES(1,$1) ON CONFLICT(id) DO NOTHING`, string(initial))
	if err != nil {
		return nil, err
	}
	count, err := inserted.RowsAffected()
	if err != nil {
		return nil, err
	}
	needsSeed := count > 0
	err = h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		if _, err := tx.ExecContext(ctx, `UPDATE gows_maintenance_history_jobs SET last_error='history_attempt_interrupted' WHERE acked=FALSE AND attempts>0 AND last_error=''`); err != nil {
			return err
		}
		var interrupted int
		if err := tx.GetContext(ctx, &interrupted, `SELECT COUNT(*) FROM gows_maintenance_writes`); err != nil {
			return err
		}
		if interrupted > 0 {
			s.Pending++
			needsSeed = true
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM gows_maintenance_writes`); err != nil {
			return err
		}
		// Remove stale metadata accidentally imported by a previous private reader.
		if _, err := tx.ExecContext(ctx, `DELETE FROM gows_maintenance_activity WHERE NOT `+maintenanceChatSQL("provider_jid")+` OR NOT `+maintenanceChatSQL("jid")); err != nil {
			return err
		}
		// A previous image may have replayed an already deleted message.
		// Keep the denial after short-lived activity metadata is pruned.
		if _, err := tx.ExecContext(ctx, `INSERT INTO gows_reaction_revoked(id)
			SELECT id FROM gows_maintenance_activity WHERE deleted=TRUE ON CONFLICT(id) DO NOTHING`); err != nil {
			return err
		}
		var untracked bool
		if err := tx.GetContext(ctx, &untracked, `SELECT untracked FROM gows_maintenance_state WHERE id=1`); err != nil {
			return err
		}
		if untracked {
			needsSeed = true
			s.Fault = "untracked_mutation"
			s.Since = time.Now().Unix() + 1
		}
		if _, err := tx.ExecContext(ctx, `UPDATE gows_maintenance_state SET untracked=FALSE WHERE id=1`); err != nil {
			return err
		}
		s.Epoch = uuid.NewString()
		s.Connected = false
		s.Offline = false
		if s.Pending > 0 {
			needsSeed = true
			s.recordFault("storage_interrupted")
		}
		s.Pending = 0
		return nil
	})
	if err != nil {
		return nil, err
	}
	if needsSeed {
		if err = h.Seed(ctx); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (h *SQLMaintenanceHistoryStore) change(ctx context.Context, fn func(*sqlx.Tx, *maintenanceState) error) (result error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	defer func() {
		if result != nil {
			h.fault = true
		}
	}()
	// A FULL commit after the ordinary message writes makes those prior WAL
	// commits durable before a history receipt is allowed onto the network.
	conn, err := h.db.Connx(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	sqlite := h.db.DriverName() == "sqlite3" || h.db.DriverName() == "sqlite"
	if sqlite {
		if _, err = conn.ExecContext(ctx, `PRAGMA synchronous=FULL`); err != nil {
			return err
		}
	}
	tx, err := conn.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE gows_maintenance_state SET revision=revision+1 WHERE id=1`); err != nil {
		return err
	}
	var raw string
	if err = tx.GetContext(ctx, &raw, `SELECT data FROM gows_maintenance_state WHERE id=1`); err != nil {
		return err
	}
	var s maintenanceState
	if err = json.Unmarshal([]byte(raw), &s); err != nil {
		return err
	}
	// Preserve pre-upgrade evidence before another fault can replace it.
	s.preserveLegacyGap()
	if err = fn(tx, &s); err != nil {
		return err
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE gows_maintenance_state SET data=$1 WHERE id=1`, string(data)); err != nil {
		return err
	}
	return tx.Commit()
}
func (h *SQLMaintenanceHistoryStore) Connect(ctx context.Context) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		s.Epoch = uuid.NewString()
		s.Connected = true
		s.Offline = false
		return nil
	})
}
func (h *SQLMaintenanceHistoryStore) Disconnect(ctx context.Context) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		s.Epoch = uuid.NewString()
		s.Connected = false
		s.Offline = false
		return nil
	})
}
func (h *SQLMaintenanceHistoryStore) OfflineComplete(ctx context.Context) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error { s.Offline = true; return nil })
}
func (h *SQLMaintenanceHistoryStore) Begin(ctx context.Context) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error { s.Pending++; return nil })
}
func (h *SQLMaintenanceHistoryStore) Finish(ctx context.Context, storeErr error) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		if s.Pending < 1 {
			return errors.New("maintenance storage registration missing")
		}
		s.Pending--
		if storeErr != nil {
			return recordWriteFailure(ctx, tx, s, "", storeErr)
		}
		return nil
	})
}
func (h *SQLMaintenanceHistoryStore) InvalidateRestore(ctx context.Context) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		s.Since = time.Now().Unix() + 1
		s.Epoch = uuid.NewString()
		s.Offline = false
		s.Fault = "snapshot_restored"
		return nil
	})
}
func (h *SQLMaintenanceHistoryStore) Fail(ctx context.Context, reason string) error {
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		s.recordFault(reason)
		return nil
	})
}

// Keep the last storage gap independent of unrelated coverage diagnostics.
func (s *maintenanceState) recordFault(reason string) {
	s.Fault = reason
	s.Since = time.Now().Unix() + 1
	if reason == "storage_failed" || reason == "storage_interrupted" || s.unregisteredHistory() {
		s.StorageGapBefore = max(s.StorageGapBefore, s.Since)
		s.ReactionGap = nil
	}
}
