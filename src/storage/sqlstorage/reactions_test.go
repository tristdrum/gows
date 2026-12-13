package sqlstorage

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/devlikeapro/gows/storage"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

var reactionSession = storage.ReactionSession{
	Owner: types.NewJID("27760000010", types.DefaultUserServer),
	LID:   types.NewJID("80001", types.HiddenUserServer),
}
var peer = types.NewJID("27760000020", types.DefaultUserServer)

func groupReactionOriginal(t *testing.T, s *SqlMessageStore, content *waE2E.Message) *storage.StoredMessage {
	t.Helper()
	orig := editOriginal(content)
	container := GContainer{db: s.db}
	require.NoError(t, container.NewGroupStorage().UpsertOneGroup(&types.GroupInfo{JID: orig.Info.Chat}))
	return orig
}

func reactionKey(chat types.JID, id string, mine bool, participant types.JID) *waCommon.MessageKey {
	key := &waCommon.MessageKey{ID: &id, FromMe: &mine, RemoteJID: proto.String(chat.String())}
	if !participant.IsEmpty() {
		key.Participant = proto.String(participant.String())
	}
	return key
}

func standalone(original *storage.StoredMessage, actor types.JID, text string, ms int64) *storage.StoredMessage {
	mine := actor == reactionSession.Owner || actor == reactionSession.LID
	remote := original.Info.Chat
	participant := types.EmptyJID
	if original.Info.IsGroup && original.Info.Sender != actor {
		participant = original.Info.Sender
	} else if !original.Info.IsGroup && !mine {
		remote = reactionSession.Owner
	}
	r := &waE2E.ReactionMessage{Key: reactionKey(remote, original.Info.ID, original.Info.Sender == actor, participant),
		Text: &text, SenderTimestampMS: &ms}
	msg := integrityMessage(&waE2E.Message{ReactionMessage: r}, storage.StatusServerAck)
	msg.Info.Chat, msg.Info.Sender = original.Info.Chat, actor
	msg.Info.IsGroup, msg.Info.IsFromMe = original.Info.IsGroup, mine
	return msg
}

func snapshot(original *storage.StoredMessage, actor types.JID, text string, ms int64) *storage.StoredMessage {
	sync := duplicateMessage(original, original.Message.Message, storage.StatusServerAck)
	key := reactionKey(original.Info.Chat, uuid.NewString(), actor == reactionSession.Owner, actor)
	sync.SourceWebMsg = &waWeb.WebMessageInfo{
		Key:       reactionKey(original.Info.Chat, original.Info.ID, original.Info.IsFromMe, original.Info.Sender),
		Message:   original.Message.Message,
		Reactions: []*waWeb.Reaction{{Key: key, Text: &text, SenderTimestampMS: &ms}},
	}
	return sync
}

func readDetail(t *testing.T, s *SqlMessageStore, original *storage.StoredMessage) *storage.ReactionSummary {
	t.Helper()
	msg, err := s.GetMessageReactions(context.Background(), reactionSession, original.Info.Chat, original.Info.ID, 0, 100)
	require.NoError(t, err)
	require.Equal(t, original.Info.ID, msg.Info.ID)
	require.True(t, msg.MinReactions.ChatVerified)
	return msg.MinReactions
}

func TestReactionsStorageReplayAndPaging(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("original")})
		at := orig.Info.Timestamp.UnixMilli() + 1
		add := standalone(orig, peer, "💛", at)
		add.Info.PushName = "Friend"
		require.NoError(t, s.UpsertOneMessage(add)) // retained before the original
		require.NoError(t, s.UpsertOneMessage(orig))
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, reactionSession.Owner, "🎉", at+1)))
		first, err := s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 0, 1)
		require.NoError(t, err)
		summary := first.MinReactions
		require.Equal(t, 2, summary.Total)
		require.Equal(t, map[string]int{"💛": 1, "🎉": 1}, summary.Counts)
		require.Equal(t, "🎉", *summary.MyReaction)
		require.Equal(t, "available_synced_history", summary.Coverage)
		require.True(t, summary.OwnKnown)
		require.Len(t, summary.Actors, 1)
		require.Equal(t, 1, *summary.NextOffset)
		second, err := s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 1, 1)
		require.NoError(t, err)
		require.Equal(t, summary.Revision, second.MinReactions.Revision)
		require.NotEqual(t, summary.Actors[0].ActorID, second.MinReactions.Actors[0].ActorID)
		require.Nil(t, second.MinReactions.NextOffset)
		require.NoError(t, s.UpsertOneMessage(standalone(orig, peer, "🙂", at+5)))
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, reactionSession.Owner, "", at+6)))
		require.NoError(t, s.UpsertOneMessage(orig)) // plain duplicate
		require.NoError(t, s.UpsertOneMessage(editEvent(orig, &waE2E.Message{Conversation: proto.String("edited")}, at+7, true)))
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, reactionSession.Owner, "🎉", at+1)))
		require.NoError(t, s.UpsertOneMessage(add))
		require.NoError(t, s.UpdateMessageStatus(orig.Info.ID, storage.StatusPlayed))
		result := readDetail(t, s, orig)
		require.Equal(t, map[string]int{"🙂": 1}, result.Counts)
		require.Nil(t, result.MyReaction)
		require.NotEqual(t, summary.Revision, result.Revision)
		require.Equal(t, "Friend", *result.Actors[0].Name)
		removed := standalone(orig, peer, "", at+9)
		require.NoError(t, s.UpsertOneMessage(removed))
		require.NoError(t, s.UpsertOneMessage(duplicateMessage(removed, nil, storage.StatusRead)))
		require.NoError(t, s.UpsertOneMessage(add))
		require.Empty(t, readDetail(t, s, orig).Actors)
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, peer, "✅", at+10))) // older body, newer evidence
		require.Equal(t, map[string]int{"✅": 1}, readDetail(t, s, orig).Counts)
		rows, err := s.GetChatMessages(orig.Info.Chat, storage.MessageFilter{}, storage.Pagination{Limit: 10}, false)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, "edited", rows[0].Message.Message.GetConversation())
		require.Nil(t, rows[0].MinReactions)
		require.NoError(t, s.AddReactionSummaries(context.Background(), reactionSession, rows))
		require.Equal(t, 1, rows[0].MinReactions.Total)
		raw, err := json.Marshal(rows[0])
		require.NoError(t, err)
		require.NotContains(t, string(raw), "actor_id")
		require.NotContains(t, string(raw), "MinReactionHistory")
		require.NoError(t, s.DeleteMessage(orig.Info.ID))
		_, err = s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 0, 1)
		require.ErrorIs(t, err, storage.ErrNotFound)
	})
}

func TestReactionsDirectionAndAliases(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		lid := types.NewJID("80002", types.HiddenUserServer)
		_, err := s.db.Exec("INSERT INTO whatsmeow_lid_map(lid,pn) VALUES ($1,$2) ON CONFLICT (lid) DO UPDATE SET pn=excluded.pn", lid.User, peer.User)
		require.NoError(t, err)
		for _, group := range []bool{false, true} {
			for _, mine := range []bool{false, true} {
				orig := groupReactionOriginal(t, s, &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true)}})
				if !group {
					orig.Info.IsGroup, orig.Info.Chat = false, peer
				}
				if !mine {
					orig.Info.IsFromMe, orig.Info.Sender = false, peer
				}
				require.NoError(t, s.UpsertOneMessage(orig))
				at := orig.Info.Timestamp.UnixMilli() + 1
				require.NoError(t, s.UpsertOneMessage(standalone(orig, peer, "🧑🏾‍🔧", at)))
				replacement := standalone(orig, peer, "😄", at+2)
				replacement.Info.Sender = lid
				if !group {
					replacement.Info.Chat = lid
				}
				require.NoError(t, s.UpsertOneMessage(replacement))
				require.NoError(t, s.UpsertOneMessage(standalone(orig, reactionSession.Owner, "🟢", at+3)))
				r := readDetail(t, s, orig)
				require.Equal(t, map[string]int{"😄": 1, "🟢": 1}, r.Counts)
				require.True(t, r.OwnKnown)
				require.Equal(t, "available_synced_history", r.Coverage)
				if !group {
					detail, err := s.GetMessageReactions(context.Background(), reactionSession, lid, orig.Info.ID, 0, 10)
					require.NoError(t, err)
					require.True(t, detail.MinReactions.ChatVerified)
				}
				_, err = s.GetMessageReactions(context.Background(), reactionSession, reactionSession.Owner, orig.Info.ID, 0, 10)
				require.ErrorIs(t, err, storage.ErrNotFound)
				bad := standalone(orig, peer, "😈", at+5)
				bad.Message.Message.ReactionMessage.Key.FromMe = proto.Bool(mine)
				require.NoError(t, s.UpsertOneMessage(bad))
				require.NotContains(t, readDetail(t, s, orig).Counts, "😈")
			}
		}
	})
}

func TestReactionsAddOnAndEncryption(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{StickerMessage: &waE2E.StickerMessage{}})
		at := orig.Info.Timestamp.UnixMilli() + 1
		synced := snapshot(orig, peer, "🌷", at)
		action := standalone(orig, peer, "🌹", at+1)
		synced.SourceWebMsg.MessageAddOns = []*waWeb.MessageAddOn{{
			MessageAddOnType: waWeb.MessageAddOn_REACTION.Enum(), MessageAddOn: action.Message.Message,
			MessageAddOnKey: reactionKey(orig.Info.Chat, action.Info.ID, false, peer),
		}}
		require.NoError(t, s.UpsertOneMessage(synced))
		require.Equal(t, map[string]int{"🌹": 1}, readDetail(t, s, orig).Counts)
		require.NoError(t, s.UpsertOneMessage(standalone(orig, reactionSession.Owner, "✅", at+2)))
		enc := standalone(orig, peer, "", at+3)
		enc.Message.Message = &waE2E.Message{EncReactionMessage: &waE2E.EncReactionMessage{TargetMessageKey: enc.Message.Message.ReactionMessage.Key}}
		require.NoError(t, s.UpsertOneMessage(enc))
		r := readDetail(t, s, orig)
		require.Equal(t, "partial", r.Coverage)
		require.False(t, r.OwnKnown)
		require.NotContains(t, r.Counts, "🌹")
		require.Nil(t, r.MyReaction)
		require.Empty(t, r.Actors)
	})
}

func TestReactionsConcurrentSnapshots(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("ordinary")})
		require.NoError(t, s.UpsertOneMessage(orig))
		var group sync.WaitGroup
		results := make(chan error, 12)
		for i := range 12 {
			group.Add(1)
			go func() {
				defer group.Done()
				value := "👍"
				if i == 11 {
					value = ""
				}
				results <- s.UpsertOneMessage(snapshot(orig, peer, value, orig.Info.Timestamp.UnixMilli()+int64(i)))
			}()
		}
		group.Wait()
		close(results)
		for err := range results {
			require.NoError(t, err)
		}
		r := readDetail(t, s, orig)
		require.Equal(t, "available_synced_history", r.Coverage)
		require.Zero(t, r.Total)
	})
}
