package sqlstorage

import (
	"context"
	"testing"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestReactionsHistoryCannotMoveToAnotherOriginal(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("original")})
		at := orig.Info.Timestamp.UnixMilli() + 1
		require.NoError(t, s.UpsertOneMessage(snapshot(orig, reactionSession.Owner, "💚", at)))
		require.NoError(t, s.UpsertOneMessage(orig))
		require.Equal(t, 1, readDetail(t, s, orig).Total)
		other := duplicateMessage(orig, &waE2E.Message{Conversation: proto.String("other")}, storage.StatusRead)
		other.Info.IsFromMe = false
		other.Info.Sender = peer
		require.NoError(t, s.UpsertOneMessage(other))
		result := readDetail(t, s, other)
		require.Empty(t, result.Actors)
		require.Nil(t, result.MyReaction)
	})
}

func TestReactionsLegacyClassifiedActionsUseVerifiedContent(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("legacy")})
		require.NoError(t, s.UpsertOneMessage(orig))
		for i, text := range []string{"👍", ""} {
			action := standalone(orig, peer, text, orig.Info.Timestamp.UnixMilli()+int64(i)+1)
			require.NoError(t, s.UpsertOneMessage(action))
			// Migration 003 defaulted old rows to real. Structured content
			// still establishes the target even when the index bit is stale.
			_, err := s.db.Exec("UPDATE gows_messages SET is_real=true WHERE id=$1", action.Info.ID)
			require.NoError(t, err)
			page := readDetail(t, s, orig)
			require.Equal(t, 1-i, page.Total)
			require.Equal(t, "available_synced_history", page.Coverage)
		}
	})
}

func TestReactionsExcludeKnownCommunityAnnouncements(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("group")})
		require.NoError(t, s.UpsertOneMessage(orig))
		c := GContainer{db: s.db}
		g := &types.GroupInfo{JID: orig.Info.Chat}
		g.IsAnnounce = true
		require.NoError(t, c.NewGroupStorage().UpsertOneGroup(g))
		require.True(t, readDetail(t, s, orig).OwnKnown, "admin-only groups are still ordinary groups")
		g.IsDefaultSubGroup = true
		require.NoError(t, c.NewGroupStorage().UpsertOneGroup(g))
		_, err := s.GetMessageReactions(context.Background(), reactionSession, orig.Info.Chat, orig.Info.ID, 0, 1)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.NoError(t, s.AddReactionSummaries(context.Background(), reactionSession, []*storage.StoredMessage{orig}))
		require.Equal(t, "unavailable", orig.MinReactions.Coverage)
	})
}

func TestReactionsLinkedDeviceAndDirectAliasPerspectives(t *testing.T) {
	forMessageDatabases(t, func(t *testing.T, s *SqlMessageStore) {
		orig := editOriginal(&waE2E.Message{Conversation: proto.String("synthetic group")})
		at := orig.Info.Timestamp.UnixMilli() + 1
		peerLID := types.NewJID("92501", types.HiddenUserServer)
		require.NoError(t, s.UpsertOneMessage(orig))
		remote := standalone(orig, peerLID, "🙌", at)
		remote.Info.SenderAlt = peer
		remote.Message.Message.ReactionMessage.Key.Participant = proto.String(reactionSession.LID.String())
		require.NoError(t, s.UpsertOneMessage(remote))
		desktop := standalone(orig, reactionSession.LID, "👋", at+1)
		desktop.Message.Message.ReactionMessage.Key.FromMe = proto.Bool(true)
		desktop.Message.Message.ReactionMessage.Key.Participant = nil
		require.NoError(t, s.UpsertOneMessage(desktop))
		require.Equal(t, map[string]int{"🙌": 1, "👋": 1}, readDetail(t, s, orig).Counts)
		require.NoError(t, s.UpsertOneMessage(standalone(orig, reactionSession.Owner, "", at+2)))
		r := readDetail(t, s, orig)
		require.Equal(t, map[string]int{"🙌": 1}, r.Counts)
		require.True(t, r.OwnKnown)
		require.Nil(t, r.MyReaction)
		require.Equal(t, peer.String(), r.Actors[0].ActorID)

		incoming := editOriginal(&waE2E.Message{Conversation: proto.String("other device")})
		incoming.Info.Sender, incoming.Info.SenderAlt = peerLID, peer
		incoming.Info.IsFromMe = false
		require.NoError(t, s.UpsertOneMessage(incoming))
		require.NoError(t, s.UpsertOneMessage(standalone(incoming, reactionSession.Owner, "🫶", at+3)))
		require.Equal(t, map[string]int{"🫶": 1}, readDetail(t, s, incoming).Counts)

		dm := editOriginal(&waE2E.Message{Conversation: proto.String("synthetic direct")})
		dm.Info.Chat, dm.Info.IsGroup = peer, false
		require.NoError(t, s.UpsertOneMessage(dm))
		reply := standalone(dm, peerLID, "❤️", at+4)
		reply.Info.Chat, reply.Info.SenderAlt = peerLID, peer
		reply.Message.Message.ReactionMessage.Key.RemoteJID = proto.String(reactionSession.LID.String())
		require.NoError(t, s.UpsertOneMessage(reply))
		require.Equal(t, map[string]int{"❤️": 1}, readDetail(t, s, dm).Counts)
	})
}
