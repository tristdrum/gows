package sqlstorage

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/devlikeapro/gows/storage"
)

// Additive installation keeps the previous image able to open a version 009 DB.
// No content, contacts or plaintext attempt credentials belong in this table.
func (c *GContainer) installStatusReceipts() error {
	_, err := c.db.Exec(`CREATE TABLE IF NOT EXISTS gows_status_receipts(
 id TEXT PRIMARY KEY NOT NULL,
 binding_digest TEXT NOT NULL,
 expected_batches INTEGER NOT NULL CHECK(expected_batches>0),
 accepted_batches INTEGER NOT NULL DEFAULT 0,
 accepted_at_ms BIGINT NOT NULL DEFAULT 0,
 expires_at_ms BIGINT NOT NULL,
 CHECK((accepted_batches=0 AND accepted_at_ms=0) OR
 (accepted_batches=expected_batches AND accepted_at_ms>0 AND accepted_at_ms<expires_at_ms))
 )`)
	if err != nil {
		return err
	}
	_, err = c.db.Exec("CREATE INDEX IF NOT EXISTS gows_status_receipt_expiry ON gows_status_receipts(expires_at_ms)")
	return err
}

func (s *SQLStatusHistoryStore) CheckReceiptID(ctx context.Context, id string) error {
	var found bool
	if err := s.db.GetContext(ctx, &found, "SELECT EXISTS(SELECT 1 FROM gows_status_receipts WHERE id=$1 AND expires_at_ms>$2)", id, s.now().UnixMilli()); err != nil {
		return err
	}
	if found {
		return storage.ErrStatusReceiptConflict
	}
	return nil
}

func (s *SQLStatusHistoryStore) ReserveReceipt(ctx context.Context, id, digest string, expected uint32) (result error) {
	if expected == 0 || len(digest) != 64 || id == "" {
		return storage.ErrStatusInvalid
	}
	tx, finish, err := s.beginDurable(ctx)
	if err != nil {
		return err
	}
	defer finishStatusPolicy(finish, &result)
	now := s.now()
	res, err := tx.ExecContext(ctx, `INSERT INTO gows_status_receipts(id,binding_digest,expected_batches,expires_at_ms)
 VALUES ($1,$2,$3,$4) ON CONFLICT(id) DO NOTHING`, id, digest, expected, now.Add(30*24*time.Hour).UnixMilli())
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil || count != 1 {
		return storage.ErrStatusReceiptConflict
	}
	return tx.Commit()
}

func (s *SQLStatusHistoryStore) AcceptReceipt(ctx context.Context, id, digest string, accepted uint32) (receipt *storage.StatusReceipt, result error) {
	tx, finish, err := s.beginDurable(ctx)
	if err != nil {
		return nil, err
	}
	defer finishStatusPolicy(finish, &result)
	now := s.now().UnixMilli()
	var expiry int64
	err = tx.QueryRowContext(ctx, `UPDATE gows_status_receipts SET accepted_batches=$1, accepted_at_ms=$2
 WHERE id=$3 AND binding_digest=$4 AND accepted_at_ms=0 AND expected_batches=$1 AND expires_at_ms>$2 RETURNING expires_at_ms`, accepted, now, id, digest).Scan(&expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, storage.ErrStatusReceiptConflict
	}
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &storage.StatusReceipt{ExpectedBatches: accepted, AcceptedBatches: accepted, AcceptedAtMS: now, ExpiresAtMS: expiry}, nil
}

func (s *SQLStatusHistoryStore) GetReceipt(ctx context.Context, id, digest string) (*storage.StatusReceipt, error) {
	var r storage.StatusReceipt
	var stored string
	err := s.db.QueryRowContext(ctx, `SELECT binding_digest,expected_batches,accepted_batches,accepted_at_ms,expires_at_ms
 FROM gows_status_receipts WHERE id=$1 AND expires_at_ms>$2`, id, s.now().UnixMilli()).Scan(&stored, &r.ExpectedBatches, &r.AcceptedBatches, &r.AcceptedAtMS, &r.ExpiresAtMS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if stored != digest {
		return nil, storage.ErrStatusReceiptConflict
	}
	return &r, nil
}
