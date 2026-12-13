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
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func TestReactionsExplicitAliasesAndEditSnapshot(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("original")})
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
				m.Message.Message = &waE2E.Message{PtvMessage: &waE2E.VideoMessage{ViewOnce: proto.Bool(true)}}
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
			orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("private")})
			change(orig)
			require.NoError(t, s.UpsertOneMessage(orig))
			_, err := s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 0, 1)
			require.ErrorIs(t, err, storage.ErrNotFound)
			page := reactionPageForChat(t, s, orig.Info.Chat)
			require.NotEmpty(t, page)
			require.Equal(t, "unavailable", page[0].MinReactions.Coverage)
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
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("retained")})
		action := standalone(orig, peer, "📚", orig.Info.Timestamp.UnixMilli()+2)
		_, err := s.db.Exec("DROP INDEX gows_reaction_frame_target_idx")
		require.NoError(t, err)
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(action))
		container := GContainer{db: s.db, dialect: s.db.DriverName()}
		require.NoError(t, container.installReactionIndex())
		require.NoError(t, container.installReactionIndex())
		require.Equal(t, 1, readDetail(t, s, orig).Total)
		query, args := reactionEventsQuery(s.db.DriverName(), []string{orig.Info.ID}, maxReactionEvidence)
		tx, err := s.db.Beginx()
		require.NoError(t, err)
		defer tx.Rollback()
		if s.db.DriverName() == "postgres" {
			_, err = tx.Exec("SET LOCAL enable_seqscan=off")
			require.NoError(t, err)
			var lines []string
			require.NoError(t, tx.Select(&lines, "EXPLAIN "+tx.Rebind(query), args...))
			require.Contains(t, fmt.Sprint(lines), "gows_reaction_frame_target_idx")
		} else {
			var plan []struct{ Detail string }
			require.NoError(t, tx.Unsafe().Select(&plan, "EXPLAIN QUERY PLAN "+query, args...))
			require.Contains(t, fmt.Sprint(plan), "SEARCH gows_messages USING INDEX gows_reaction_frame_target_idx")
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
	for i := 0; i < 100; i++ {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("indexed")})
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(standalone(orig, peer, "🙌", orig.Info.Timestamp.UnixMilli()+1)))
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
		messages, err := s.GetMessagesWithReactions(context.Background(), reactionSession, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: uint64(limit)}, false)
		require.NoError(t, err)
		require.Len(t, messages, limit)
		require.Equal(t, int64(3), queries.Load(), "originals, group metadata and reaction evidence")
		for _, m := range messages {
			require.Equal(t, 1, m.MinReactions.Total)
		}
	}
}

func TestReactionsOnlyUseProviderNamesAndStayDeviceScoped(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("contact fixture")})
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, peer, "📚", orig.Info.Timestamp.UnixMilli()+1)))
		session := reactionSession
		session.Owner.Device = 89
		container := sqlstore.NewWithDB(s.db.DB, s.db.DriverName(), waLog.Noop)
		for i, name := range []string{"Different device", "Provider display name"} {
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
			readName := func() *string {
				m, err := s.GetMessageReactions(context.Background(), session, orig.Info.Chat, orig.Info.ID, 0, 10)
				require.NoError(t, err)
				require.Len(t, m.MinReactions.Actors, 1)
				return m.MinReactions.Actors[0].Name
			}
			_, err := s.db.Exec("INSERT INTO whatsmeow_contacts(our_jid,their_jid,full_name,first_name) VALUES($1,$2,'private full label','private first label')", owner.String(), peer.String())
			require.NoError(t, err)
			require.Nil(t, readName(), "chats:read must not reveal saved address-book labels")
			_, err = s.db.Exec("UPDATE whatsmeow_contacts SET push_name=$1 WHERE our_jid=$2 AND their_jid=$3", name, owner.String(), peer.String())
			require.NoError(t, err)
			if i == 0 {
				require.Nil(t, readName())
			} else {
				require.Equal(t, &name, readName())
				event := standalone(orig, peer, "📖", orig.Info.Timestamp.UnixMilli()+2)
				event.Info.PushName = "Reaction display name"
				require.NoError(t, s.UpsertOneMessage(event))
				require.Equal(t, &event.Info.PushName, readName())
			}
		}
	})
}

func TestReactionsIncompleteActorCannotSupplyOwnState(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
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

func TestReactionsMaintenanceFreshness(t *testing.T) {
	c := newMaintenanceTestContainer(t)
	ctx := context.Background()
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	s := c.NewMessageStorage()
	session := reactionSession
	session.CheckMaintenance = true
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	insert := func(stamp time.Time) *storage.StoredMessage {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
		m.Info.Timestamp = stamp
		writes, err := h.BeginMessage(ctx, m.Message)
		require.NoError(t, err)
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, h.FinishMessage(ctx, writes, nil))
		return m
	}
	known := func(m *storage.StoredMessage) bool {
		msg, err := s.GetMessageReactions(ctx, session, m.Info.Chat, m.Info.ID, 0, 1)
		require.NoError(t, err)
		return msg.MinReactions.OwnKnown
	}
	stamp := time.Now().UTC().Truncate(time.Second)
	old := insert(stamp.Add(-10 * time.Minute))
	require.True(t, known(old))
	require.NoError(t, h.Fail(ctx, "storage_failed"))
	require.False(t, known(old))
	fresh := insert(stamp.Add(time.Minute))
	require.True(t, known(fresh), "old storage faults must not hide later originals")
	require.NoError(t, h.Begin(ctx))
	require.False(t, known(fresh))
	require.NoError(t, h.Finish(ctx, nil))
	require.True(t, known(fresh))
	require.NoError(t, h.Disconnect(ctx))
	require.False(t, known(fresh))
	require.NoError(t, h.Connect(ctx))
	require.False(t, known(fresh))
	require.NoError(t, h.OfflineComplete(ctx))
	require.True(t, known(fresh))
	require.NoError(t, s.UpsertOneMessage(standalone(fresh, peer, "👍", stamp.Add(time.Minute).UnixMilli()+1)))
	require.True(t, known(fresh), "ordinary maintenance tracking does not establish reaction coverage")
	require.NoError(t, h.Fail(ctx, "untracked_mutation"))
	require.False(t, known(old), "a later unrelated fault cannot erase the earlier storage gap")
	require.True(t, known(fresh))
}

func TestReactionsUncertainAddOnsSuppressStaleEvidence(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		for _, mutate := range []func(*waWeb.MessageAddOn){
			func(a *waWeb.MessageAddOn) {
				a.AddOnContextInfo = &waWeb.MessageAddOnContextInfo{MessageAddOnDurationInSecs: proto.Uint32(60)}
			},
			func(a *waWeb.MessageAddOn) {
				a.MessageAddOn.MessageContextInfo = &waE2E.MessageContextInfo{MessageAddOnDurationInSecs: proto.Uint32(1)}
			},
			func(a *waWeb.MessageAddOn) {
				a.AddOnContextInfo = &waWeb.MessageAddOnContextInfo{MessageAddOnExpiryType: waE2E.MessageContextInfo_STATIC.Enum()}
			},
			func(a *waWeb.MessageAddOn) { a.MessageAddOn.ReactionMessage.Text = nil },
			func(a *waWeb.MessageAddOn) { a.MessageAddOn.ReactionMessage.Text = proto.String(" ") },
			func(a *waWeb.MessageAddOn) { a.MessageAddOn.EncReactionMessage = &waE2E.EncReactionMessage{} },
		} {
			orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
			at := orig.Info.Timestamp.UnixMilli() + 1
			m := snapshot(orig, peer, "😁", at)
			r := standalone(orig, peer, "👍", at+1)
			add := &waWeb.MessageAddOn{MessageAddOnType: waWeb.MessageAddOn_REACTION.Enum(), MessageAddOn: r.Message.Message, MessageAddOnKey: reactionKey(orig.Info.Chat, r.Info.ID, false, peer)}
			mutate(add)
			m.SourceWebMsg.MessageAddOns = []*waWeb.MessageAddOn{add}
			require.NoError(t, s.UpsertOneMessage(m))
			require.NoError(t, s.UpsertOneMessage(orig))
			page := readDetail(t, s, orig)
			require.Equal(t, "partial", page.Coverage)
			require.Empty(t, page.Actors)
			require.False(t, page.OwnKnown)
		}
	})
}
