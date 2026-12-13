package sqlstorage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

var reactionPageOrder = storage.Sort{Field: "timestamp", Order: storage.SortDesc}

func reactionPageForChat(t *testing.T, s *SqlMessageStore, chat types.JID) []*storage.StoredMessage {
	t.Helper()
	page, err := s.GetMessagesWithReactions(context.Background(), reactionSession, storage.MessageFilter{Jid: &chat}, reactionPageOrder, storage.Pagination{Limit: 100}, false)
	require.NoError(t, err)
	return page
}

func TestReactionsPageRejectsMismatchedOriginalIdentity(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		for _, field := range []string{"id", "jid", "from_me"} {
			m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("original")})
			require.NoError(t, s.UpsertOneMessage(snapshot(m, peer, "👋", m.Info.Timestamp.UnixMilli()+1)))
			jid := m.Info.Chat
			var value any
			switch field {
			case "id":
				value = uuid.NewString()
			case "jid":
				jid = types.NewJID(uuid.NewString(), types.GroupServer)
				value = jid.String()
			case "from_me":
				value = false
			}
			_, err := s.db.Exec("UPDATE gows_messages SET "+field+"=$1 WHERE id=$2", value, m.Info.ID)
			require.NoError(t, err)
			page := reactionPageForChat(t, s, jid)
			require.Len(t, page, 1)
			require.Equal(t, storage.UnavailableReactions(), page[0].MinReactions)
		}
	})
}

// Interleave a real writer once the originals have been read and before
// group metadata or standalone actions are selected.
type reactionSnapshotDriver struct {
	driver.Driver
	write func()
}
type reactionSnapshotConn struct {
	indexCountingConn
	write func()
}

func (d reactionSnapshotDriver) Open(name string) (driver.Conn, error) {
	c, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return reactionSnapshotConn{indexCountingConn{c, new(atomic.Int64)}, d.write}, nil
}
func (c reactionSnapshotConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "FROM gows_groups") {
		c.write()
	}
	return c.indexCountingConn.QueryContext(ctx, q, args)
}

func TestReactionsPageSeesOneSnapshotAndRetainsPrivateHistory(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("original")})
		at := m.Info.Timestamp.UnixMilli() + 1
		require.NoError(t, s.UpsertOneMessage(snapshot(m, peer, "👋", at)))
		require.NoError(t, s.UpsertOneMessage(m)) // retained inside MinReactionHistory only
		var base driver.Driver = &pq.Driver{}
		dsn := os.Getenv("GOWS_TEST_POSTGRES_DSN")
		if s.db.DriverName() == "sqlite3" {
			base = &sqlite3.SQLiteDriver{}
			var dbs []struct {
				Seq        int
				Name, File string
			}
			require.NoError(t, s.db.Select(&dbs, "PRAGMA database_list"))
			dsn = dbs[0].File
		}
		written := false
		interleave := sync.OnceFunc(func() {
			require.NoError(t, s.UpsertOneMessage(standalone(m, peer, "", at+2)))
			written = true
		})
		name := fmt.Sprintf("reaction-snapshot-%d", time.Now().UnixNano())
		sql.Register(name, reactionSnapshotDriver{base, interleave})
		db, err := sql.Open(name, dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		reader := (&GContainer{db: sqlx.NewDb(db, s.db.DriverName())}).NewMessageStorage()
		page := reactionPageForChat(t, reader, m.Info.Chat)
		require.True(t, written)
		require.Len(t, page, 1)
		require.Equal(t, map[string]int{"👋": 1}, page[0].MinReactions.Counts)
		require.Empty(t, reactionPageForChat(t, reader, m.Info.Chat)[0].MinReactions.Counts)
	})
}

func TestReactionsPageEvidenceSaturation(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("saturated")})
		other := duplicateMessage(m, m.Message.Message, storage.StatusRead)
		other.Info.ID = uuid.NewString()
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, s.UpsertOneMessage(other))
		at := m.Info.Timestamp.UnixMilli() + 1
		require.NoError(t, s.UpsertOneMessage(standalone(other, peer, "🌿", at)))
		tx, err := s.db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		stmt, err := tx.Prepare("INSERT INTO gows_messages (id,jid,from_me,timestamp,is_real,data) VALUES ($1,$2,false,$3,false,$4)")
		require.NoError(t, err)
		defer stmt.Close()
		for i := range maxReactionEvidence {
			e := standalone(m, peer, "🧩", at+int64(i))
			data, err := messageMapper.Marshal(e)
			require.NoError(t, err)
			_, err = stmt.Exec(e.Info.ID, e.Info.Chat, e.Info.Timestamp, string(data))
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
		// All targets on a full page must share one evidence budget.
		for range 98 {
			extra := duplicateMessage(m, m.Message.Message, storage.StatusRead)
			extra.Info.ID = uuid.NewString()
			require.NoError(t, s.UpsertOneMessage(extra))
		}
		page, err := s.GetMessagesWithReactions(context.Background(), reactionSession, storage.MessageFilter{Jid: &m.Info.Chat}, reactionPageOrder, storage.Pagination{Limit: 100}, false)
		require.NoError(t, err)
		require.Len(t, page, 100)
		for _, item := range page {
			require.Equal(t, "partial", item.MinReactions.Coverage)
			require.False(t, item.MinReactions.OwnKnown)
			require.Empty(t, item.MinReactions.Counts)
		}
		r := readDetail(t, s, other)
		require.Equal(t, "available_synced_history", r.Coverage)
		require.Equal(t, map[string]int{"🌿": 1}, r.Counts)
		// Exact detail at the limit is complete. One more embedded removal
		// consumes the same budget as a standalone frame.
		require.True(t, readDetail(t, s, m).OwnKnown)
		require.NoError(t, s.UpsertOneMessage(snapshot(m, peer, "", at+maxReactionEvidence)))
		over := readDetail(t, s, m)
		require.Equal(t, "partial", over.Coverage)
		require.Empty(t, over.Counts)
	})
}

func TestReactionsPageMatchesFilteredHistoryAndCancellation(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		ctx := context.Background()
		pn := types.NewJID("27770000123", types.DefaultUserServer)
		lid := types.NewJID("5527123", types.HiddenUserServer)
		_, err := s.db.Exec("INSERT INTO whatsmeow_lid_map(lid,pn) VALUES($1,$2) ON CONFLICT(lid) DO UPDATE SET pn=excluded.pn", lid.User, pn.User)
		require.NoError(t, err)
		base := time.Now().UTC().Truncate(time.Second)
		for i := 0; i < 6; i++ {
			m := editOriginal(&waE2E.Message{Conversation: proto.String(fmt.Sprintf("filter fixture %d", i))})
			m.Info.Timestamp = base.Add(time.Duration(i) * time.Second)
			m.Info.IsGroup = false
			m.Info.Chat = pn
			if i%2 == 0 {
				m.Info.Chat = lid
			}
			require.NoError(t, s.UpsertOneMessage(m))
			require.NoError(t, s.UpsertOneMessage(standalone(m, pn, "👍", m.Info.Timestamp.UnixMilli()+1)))
		}
		// Alias resolution and selection must use the same transaction, even
		// with a one-connection pool.
		s.db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		from, to := base.Add(time.Second), base.Add(5*time.Second)
		status := storage.StatusRead
		filters := storage.MessageFilter{Jid: &lid, TimestampGte: &from, TimestampLte: &to, FromMe: proto.Bool(true), Status: &status}
		pagination := storage.Pagination{Limit: 2, Offset: 1}
		for _, ordering := range []storage.SortOrder{storage.SortAsc, storage.SortDesc} {
			order := storage.Sort{Field: "timestamp", Order: ordering}
			expected, err := s.GetAllMessagesContext(ctx, filters, order, pagination, true)
			require.NoError(t, err)
			require.Len(t, expected, 2)
			got, err := s.GetMessagesWithReactions(ctx, reactionSession, filters, order, pagination, true)
			require.NoError(t, err)
			require.Len(t, got, 2)
			// RawBytes is valid only until the next Scan. The decoded rows
			// must own their distinct identities and bodies after commit.
			require.NotEqual(t, got[0].Info.ID, got[1].Info.ID)
			require.NotEqual(t, got[0].Message.Message.GetConversation(), got[1].Message.Message.GetConversation())
			for _, item := range got {
				require.Equal(t, 1, item.MinReactions.Total)
				item.MinReactions = nil
			}
			require.Equal(t, expected, got)
		}
		cancel()
		_, err = s.GetMessagesWithReactions(ctx, reactionSession, filters, reactionPageOrder, pagination, true)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestReactionsPageRejectsUnboundedSelection(t *testing.T) {
	s := newReadStateTestContainer(t).NewMessageStorage()
	for _, limit := range []uint64{0, 101} {
		_, err := s.GetMessagesWithReactions(context.Background(), reactionSession, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: limit}, false)
		require.Error(t, err)
	}
}

func TestReactionHistoryDiscardsPartialArraysAtBudget(t *testing.T) {
	history := reactionHistory{limit: 1}
	// The overflow element has an invalid field. Stop before decoding it.
	require.NoError(t, json.Unmarshal([]byte(`[{"Text":"👍"},{"Text":true}]`), &history))
	require.True(t, history.overflow)
	require.Nil(t, history.records)
	m := editOriginal(&waE2E.Message{Conversation: proto.String("embedded")})
	src := snapshot(m, peer, "👍", m.Info.Timestamp.UnixMilli()+1)
	synced, overflow := limitedSyncedEvidence(src, 0)
	require.True(t, overflow)
	require.Nil(t, synced)
}

func TestReactionsPrivateHistorySaturation(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("saturated private evidence")})
		require.NoError(t, s.UpsertOneMessage(m))
		data, err := messageMapper.Marshal(m)
		require.NoError(t, err)
		data = rewriteStoredProtoJSON(t, data, func(fields map[string]json.RawMessage) {
			fields["MinReactionHistory"] = json.RawMessage("[" + strings.Repeat("{},", maxReactionEvidence) + "{}]")
		})
		_, err = s.db.Exec("UPDATE gows_messages SET data=$1 WHERE id=$2", string(data), m.Info.ID)
		require.NoError(t, err)
		require.NoError(t, s.UpsertOneMessage(standalone(m, peer, "🌿", m.Info.Timestamp.UnixMilli()+1)))
		page := reactionPageForChat(t, s, m.Info.Chat)
		require.Len(t, page, 1)
		require.Equal(t, "partial", page[0].MinReactions.Coverage)
		require.Empty(t, page[0].MinReactions.Counts)
		require.False(t, page[0].MinReactions.OwnKnown)
	})
}
