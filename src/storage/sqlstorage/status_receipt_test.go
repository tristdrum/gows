package sqlstorage

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
)

func TestStatusReceiptLifecycle(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, messages *SqlMessageStore) {
		st, now, _ := statusFixture(t, messages)
		ctx := context.Background()
		db := messages.db
		// Reconstruct a populated pre-receipt database and run the idempotent upgrade.
		require.NoError(t, st.Restart(ctx))
		var originalVersion int
		require.NoError(t, db.Get(&originalVersion, "SELECT version FROM gows_migrations"))
		var policy string
		require.NoError(t, db.Get(&policy, "SELECT data FROM gows_status_capture WHERE id=1"))
		_, err := db.Exec("DROP TABLE gows_status_receipts")
		require.NoError(t, err)
		c := &GContainer{db: db, dialect: db.DriverName()}
		require.NoError(t, c.installStatusReceipts())
		var preserved string
		require.NoError(t, db.Get(&preserved, "SELECT data FROM gows_status_capture WHERE id=1"))
		require.Equal(t, policy, preserved)
		var version int
		require.NoError(t, db.Get(&version, "SELECT version FROM gows_migrations"))
		require.Equal(t, originalVersion, version)
		if db.DriverName() == "sqlite3" {
			db.SetMaxOpenConns(1)
			for _, op := range []string{"INSERT", "UPDATE"} {
				_, err = db.Exec("CREATE TRIGGER receipt_full_" + op + " BEFORE " + op + " ON gows_status_receipts WHEN (SELECT synchronous FROM pragma_synchronous)<>2 BEGIN SELECT RAISE(ABORT,'receipt requires full'); END")
				require.NoError(t, err)
			}
		}
		const id = "TestMessage1"
		digest := strings.Repeat("a", 64)
		other := strings.Repeat("b", 64)
		receipt, err := st.GetReceipt(ctx, id, digest)
		require.NoError(t, err)
		require.Nil(t, receipt)
		require.NoError(t, st.CheckReceiptID(ctx, id))
		require.Error(t, st.ReserveReceipt(ctx, id, digest, 0))
		require.NoError(t, st.ReserveReceipt(ctx, id, digest, 2))
		expiry := now.Add(30 * 24 * time.Hour).UnixMilli()
		require.Error(t, st.CheckReceiptID(ctx, id))
		require.Error(t, st.ReserveReceipt(ctx, id, digest, 2))
		require.Error(t, st.ReserveReceipt(ctx, id, other, 2))
		_, err = st.GetReceipt(ctx, id, other)
		require.Error(t, err)
		_, err = st.AcceptReceipt(ctx, id, other, 2)
		require.Error(t, err)
		_, err = st.AcceptReceipt(ctx, id, digest, 1)
		require.Error(t, err)
		require.NoError(t, st.Restart(ctx))
		receipt, err = st.GetReceipt(ctx, id, digest)
		require.NoError(t, err)
		require.Equal(t, &storage.StatusReceipt{ExpectedBatches: 2, ExpiresAtMS: expiry}, receipt)
		*now = now.Add(time.Minute)
		accepted, err := st.AcceptReceipt(ctx, id, digest, 2)
		require.NoError(t, err)
		require.Equal(t, &storage.StatusReceipt{ExpectedBatches: 2, AcceptedBatches: 2, AcceptedAtMS: now.UnixMilli(), ExpiresAtMS: expiry}, accepted)
		require.NoError(t, c.installStatusReceipts())
		require.NoError(t, st.InvalidateRestore(ctx))
		require.NoError(t, st.Restart(ctx))
		*now = now.Add(time.Hour)
		receipt, err = st.GetReceipt(ctx, id, digest)
		require.NoError(t, err)
		require.Equal(t, accepted, receipt)
		_, err = st.AcceptReceipt(ctx, id, digest, 2)
		require.Error(t, err)
		require.Error(t, st.CheckReceiptID(ctx, id))
		if db.DriverName() == "sqlite3" {
			var mode int
			require.NoError(t, db.Get(&mode, "PRAGMA synchronous"))
			require.Equal(t, 1, mode)
		}
		*now = time.UnixMilli(expiry)
		receipt, err = st.GetReceipt(ctx, id, digest)
		require.NoError(t, err)
		require.Nil(t, receipt)
		require.NoError(t, st.Prune(ctx))
		var count int
		require.NoError(t, db.Get(&count, "SELECT count(*) FROM gows_status_receipts"))
		require.Zero(t, count)
	})
}

func TestStatusReceiptConcurrentReservation(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, messages *SqlMessageStore) {
		st, _, _ := statusFixture(t, messages)
		_, err := messages.db.Exec("DELETE FROM gows_status_receipts")
		require.NoError(t, err)
		results := make(chan error, 8)
		for i := 0; i < cap(results); i++ {
			go func() { results <- st.ReserveReceipt(context.Background(), "concurrent", strings.Repeat("a", 64), 1) }()
		}
		winners := 0
		for i := 0; i < cap(results); i++ {
			if <-results == nil {
				winners++
			}
		}
		require.Equal(t, 1, winners)
	})
}
