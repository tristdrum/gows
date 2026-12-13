package sqlstorage

import (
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
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func TestReactionsExplicitAliasesAndEditSnapshot(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("original")})
		at := orig.Info.Timestamp.UnixMilli() + 5
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, peer, "🧡", at)))
		lid := types.NewJID("90080", types.HiddenUserServer)
		add := standalone(orig, lid, "🩵", at+2)
		add.Info.SenderAlt = peer
		require.NoError(t, s.UpsertOneMessage(add))
		require.Equal(t, map[string]int{"🩵": 1}, readDetail(t, s, orig).Counts)
		edit := editEvent(orig, &waE2E.Message{Conversation: proto.String("edited")}, at+4, true)
		edit.SourceWebMsg = snapshot(orig, peer, "", at+3).SourceWebMsg
		edit.SourceWebMsg.Message = edit.RawMessage
		require.NoError(t, s.UpsertOneMessage(edit))
		require.Zero(t, readDetail(t, s, orig).Total)
		stale := editEvent(orig, &waE2E.Message{Conversation: proto.String("stale")}, at+2, true)
		stale.SourceWebMsg = snapshot(orig, peer, "🫶", at+7).SourceWebMsg
		stale.SourceWebMsg.Message = stale.RawMessage
		require.NoError(t, s.UpsertOneMessage(stale))
		require.Equal(t, map[string]int{"🫶": 1}, readDetail(t, s, orig).Counts)
		m, err := s.GetMessage(orig.Info.ID)
		require.NoError(t, err)
		require.Equal(t, "edited", m.Message.Message.GetConversation())
	})
}

func TestReactionsRejectUnsupportedAndCrossChat(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		for _, change := range []func(*storage.StoredMessage){
			func(m *storage.StoredMessage) { m.IsViewOnceV2 = true },
			func(m *storage.StoredMessage) {
				m.Message.Message = &waE2E.Message{ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)}}
			},
			func(m *storage.StoredMessage) {
				m.Info.Chat = types.NewJID("111", types.NewsletterServer)
				m.Info.IsGroup = false
			},
			func(m *storage.StoredMessage) { m.Info.Chat = types.NewJID("111", types.BroadcastServer) },
			func(m *storage.StoredMessage) { m.Info.Sender = types.EmptyJID },
			func(m *storage.StoredMessage) { m.Info.IsFromMe = false },
			func(m *storage.StoredMessage) { m.Info.IsNewsletterStatus = true },
			func(m *storage.StoredMessage) {
				m.Message.Message = &waE2E.Message{LocationMessage: &waE2E.LocationMessage{}}
			},
		} {
			orig := editOriginal(&waE2E.Message{Conversation: proto.String("private")})
			change(orig)
			require.NoError(t, s.UpsertOneMessage(orig))
			_, err := s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 0, 1)
			require.ErrorIs(t, err, storage.ErrNotFound)
			require.NoError(t, s.AddReactionSummaries(context.Background(), reactionSession, []*storage.StoredMessage{orig}))
			require.Equal(t, "unavailable", orig.MinReactions.Coverage)
		}
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("self")})
		orig.Info.Chat = reactionSession.Owner
		orig.Info.IsGroup = false
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(standalone(orig, reactionSession.Owner, "🌿", orig.Info.Timestamp.UnixMilli()+10)))
		require.Equal(t, "🌿", *readDetail(t, s, orig).MyReaction)
		other := standalone(orig, peer, "🫣", orig.Info.Timestamp.UnixMilli()+11)
		other.Info.Chat = peer
		require.NoError(t, s.UpsertOneMessage(other))
		require.NotContains(t, readDetail(t, s, orig).Counts, "🫣")
	})
}

func TestReactionsLookupUsesIndexAndRetainedRows(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("retained")})
		action := standalone(orig, peer, "📚", orig.Info.Timestamp.UnixMilli()+2)
		_, err := s.db.Exec("DROP INDEX gows_reaction_target_idx")
		require.NoError(t, err)
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(action))
		container := GContainer{db: s.db, dialect: s.db.DriverName()}
		require.NoError(t, container.installReactionIndex())
		require.NoError(t, container.installReactionIndex())
		require.Equal(t, 1, readDetail(t, s, orig).Total)
		query, args := reactionEventsQuery(s.db.DriverName(), []string{orig.Info.ID})
		tx, err := s.db.Beginx()
		require.NoError(t, err)
		defer tx.Rollback()
		if s.db.DriverName() == "postgres" {
			_, err = tx.Exec("SET LOCAL enable_seqscan=off")
			require.NoError(t, err)
			var lines []string
			require.NoError(t, tx.Select(&lines, "EXPLAIN "+tx.Rebind(query), args...))
			require.Contains(t, fmt.Sprint(lines), "gows_reaction_target_idx")
		} else {
			var plan []struct{ Detail string }
			require.NoError(t, tx.Unsafe().Select(&plan, "EXPLAIN QUERY PLAN "+query, args...))
			require.Contains(t, fmt.Sprint(plan), "SEARCH gows_messages USING INDEX gows_reaction_target_idx")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = s.GetMessageReactions(ctx, reactionSession, orig.Info.Chat, orig.Info.ID, 0, 5)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestReactionsSQLRoundTripsBounded(t *testing.T) {
	c := newReadStateTestContainer(t)
	s := c.NewMessageStorage()
	var messages []*storage.StoredMessage
	for i := 0; i < 100; i++ {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("indexed")})
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(standalone(orig, peer, "🙌", orig.Info.Timestamp.UnixMilli()+1)))
		messages = append(messages, orig)
	}
	var databases []struct {
		Seq        int
		Name, File string
	}
	require.NoError(t, s.db.Select(&databases, "PRAGMA database_list"))
	var queries atomic.Int64
	driverName := "reaction-counting-" + fmt.Sprint(time.Now().UnixNano())
	sql.Register(driverName, indexCountingDriver{&sqlite3.SQLiteDriver{}, &queries})
	db, err := sql.Open(driverName, databases[0].File)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	s.EntityRepository.db = sqlx.NewDb(db, "sqlite3")
	for _, limit := range []int{1, 25, 100} {
		queries.Store(0)
		require.NoError(t, s.AddReactionSummaries(context.Background(), reactionSession, messages[:limit]))
		require.Equal(t, int64(2), queries.Load())
		for _, m := range messages[:limit] {
			require.Equal(t, 1, m.MinReactions.Total)
		}
	}
}

func TestReactionsNamesStayDeviceScoped(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("contact fixture")})
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, peer, "📚", orig.Info.Timestamp.UnixMilli()+1)))
		session := reactionSession
		session.Owner.Device = 89
		container := sqlstore.NewWithDB(s.db.DB, s.db.DriverName(), waLog.Noop)
		for i, name := range []string{"Different device", "Local contact"} {
			device := container.NewDevice()
			owner := session.Owner
			owner.Device -= uint16(1 - i)
			device.ID = &owner
			device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
			require.NoError(t, device.Save(context.Background()))
			t.Cleanup(func() {
				_, err := s.db.Exec("DELETE FROM whatsmeow_device WHERE jid=$1", owner.String())
				require.NoError(t, err)
			})
			_, err := s.db.Exec("INSERT INTO whatsmeow_contacts(our_jid,their_jid,full_name) VALUES($1,$2,$3)", owner.String(), peer.String(), name)
			require.NoError(t, err)
			m, err := s.GetMessageReactions(context.Background(), session, orig.Info.Chat, orig.Info.ID, 0, 10)
			require.NoError(t, err)
			if i == 0 {
				require.Nil(t, m.MinReactions.Actors[0].Name)
			} else {
				require.Equal(t, &name, m.MinReactions.Actors[0].Name)
			}
		}
	})
}

func TestReactionsIncompleteActorCannotSupplyOwnState(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("fixture")})
		require.NoError(t, s.UpsertOneMessage(orig))
		m := standalone(orig, reactionSession.Owner, "👍", orig.Info.Timestamp.UnixMilli()+1)
		m.Info.Sender = types.EmptyJID
		require.NoError(t, s.UpsertOneMessage(m))
		r := readDetail(t, s, orig)
		require.False(t, r.OwnKnown)
		require.Equal(t, "partial", r.Coverage)
		require.Nil(t, r.MyReaction)
	})
}
