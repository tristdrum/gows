package sqlstorage

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"google.golang.org/protobuf/proto"
)

func TestReactionChronologyNotificationBudget(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
	require.NoError(t, s.UpsertOneMessage(m))
	// Four valid envelopes stay just inside 8 MiB. A fifth must refuse
	// the entire queue even though every individual job fits.
	body, err := proto.Marshal(&waHistorySync.HistorySync{
		SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(), NctSalt: make([]byte, 1900*1024),
	})
	require.NoError(t, err)
	var b bytes.Buffer
	w, err := zlib.NewWriterLevel(&b, zlib.NoCompression)
	require.NoError(t, err)
	_, err = w.Write(body)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	raw, err := proto.Marshal(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(), InitialHistBootstrapInlinePayload: b.Bytes()})
	require.NoError(t, err)
	require.Less(t, len(raw)*4, 8<<20)
	require.Greater(t, len(raw)*5, 8<<20)
	for i := 0; i < 5; i++ {
		_, err = h.db.Exec(`INSERT INTO gows_maintenance_history_jobs(id,notification,created,attempts,last_error) VALUES($1,$2,$3,5,'history_store_failed')`, fmt.Sprint(i), raw, m.Info.Timestamp.Unix()-1)
		require.NoError(t, err)
		if i >= 3 {
			require.Equal(t, i == 3, chronologySummary(t, s, session, m).OwnKnown)
		}
	}
	require.NoError(t, h.HistoryStored(context.Background(), "4"))
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
}

func TestReactionChronologyRevokedReplay(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	live := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("live")})
	live.Info.Timestamp = now.Add(-time.Minute)
	require.NoError(t, s.UpsertOneMessage(live))
	for _, legacy := range []bool{true, false} {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("revoked")})
		m.Info.Timestamp = now
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, h.Observe(ctx, m, m.Info.Chat.String()))
		if !legacy {
			require.NoError(t, h.Revoke(ctx, m.Info.ID))
		}
		require.NoError(t, s.DeleteMessage(m.Info.ID))
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, h.Observe(ctx, m, m.Info.Chat.String()))
		_, err := s.GetMessageReactions(ctx, session, m.Info.Chat, m.Info.ID, 0, 1)
		require.ErrorIs(t, err, storage.ErrNotFound)
		// Filter before ordering and pagination, including with no gaps.
		rows, err := s.GetMessagesWithReactions(ctx, session, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: 1}, false)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, live.Info.ID, rows[0].Info.ID)
		require.True(t, rows[0].MinReactions.OwnKnown)
	}
}

func TestReactionChronologyMaintenanceReadCount(t *testing.T) {
	c := newReadStateTestContainer(t)
	ctx := context.Background()
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	s := c.NewMessageStorage()
	session := reactionSession
	session.CheckMaintenance = true
	failedReactionJob(t, h, "terminal", 1_699_999_999, true)
	for range 25 {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, s.UpsertOneMessage(standalone(m, peer, "👍", m.Info.Timestamp.UnixMilli()+1)))
	}
	var dbs []struct {
		Seq        int
		Name, File string
	}
	require.NoError(t, s.db.Select(&dbs, "PRAGMA database_list"))
	var queries atomic.Int64
	name := fmt.Sprintf("reaction-chronology-%d", time.Now().UnixNano())
	sql.Register(name, indexCountingDriver{&sqlite3.SQLiteDriver{}, &queries})
	db, err := sql.Open(name, dbs[0].File)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	s.EntityRepository.db = sqlx.NewDb(db, "sqlite3")
	for _, limit := range []uint64{1, 25} {
		queries.Store(0)
		rows, err := s.GetMessagesWithReactions(ctx, session, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: limit}, false)
		require.NoError(t, err)
		require.Len(t, rows, int(limit))
		require.EqualValues(t, 6, queries.Load(), "ledger, notifications, originals, groups, faults, actions")
	}

	// Rejection must precede the payload query, even if the first row
	// would otherwise decode successfully.
	for i := 0; i < 4; i++ {
		_, err = h.db.Exec(`INSERT INTO gows_maintenance_history_jobs(id,notification,created,attempts,last_error)
			VALUES($1,zeroblob(2097152),1699999999,5,'history_store_failed')`, fmt.Sprint(i))
		require.NoError(t, err)
	}
	queries.Store(0)
	rows, err := s.GetMessagesWithReactions(ctx, session, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: 25}, false)
	require.NoError(t, err)
	require.Len(t, rows, 25)
	require.EqualValues(t, 5, queries.Load(), "skip the notification query when the aggregate budget is exceeded")
	for _, row := range rows {
		require.False(t, row.MinReactions.OwnKnown)
	}
}
