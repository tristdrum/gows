package sqlstorage

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
)

func TestReactionSnapshotRevokedWithoutStandalone(t *testing.T) {
	for _, kind := range []string{"snapshot", "add-on", "retained", "failed", "batched"} {
		t.Run(kind, func(t *testing.T) {
			s, h, session := reactionChronologyFixture(t)
			ctx := context.Background()
			m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
			at := m.Info.Timestamp.UnixMilli() + 10
			src := snapshot(m, peer, "👍", at)
			key := src.SourceWebMsg.Reactions[0].Key
			if kind == "add-on" {
				src.SourceWebMsg.Reactions = nil
				action := standalone(m, peer, "👍", at)
				src.SourceWebMsg.MessageAddOns = []*waWeb.MessageAddOn{{
					MessageAddOnType: waWeb.MessageAddOn_REACTION.Enum(), MessageAddOnKey: key, MessageAddOn: action.Message.Message,
				}}
			} else if kind == "batched" {
				for i := range 550 {
					r := snapshot(m, peer, "👍", at-1).SourceWebMsg.Reactions[0]
					r.Key.ID = proto.String(fmt.Sprintf("earlier-%d", i))
					src.SourceWebMsg.Reactions = append(src.SourceWebMsg.Reactions, r)
				}
			}
			require.NoError(t, s.UpsertOneMessage(src))
			if kind == "retained" {
				require.NoError(t, s.UpsertOneMessage(m))
			}
			before := chronologySummary(t, s, session, m)
			require.True(t, before.OwnKnown)
			require.Equal(t, 1, before.Total)
			_, err := s.GetMessage(key.GetID())
			require.ErrorIs(t, err, storage.ErrNotFound)
			if kind == "failed" {
				_, err = s.db.Exec("INSERT INTO gows_reaction_faults(id) VALUES($1)", key.GetID())
				require.NoError(t, err)
			} else {
				require.NoError(t, h.Revoke(ctx, key.GetID()))
			}
			assertSuppressed := func() {
				t.Helper()
				detail := chronologySummary(t, s, session, m)
				require.False(t, detail.OwnKnown)
				require.Equal(t, "partial", detail.Coverage)
				require.Empty(t, detail.Actors)
				require.Zero(t, detail.Total)
				rows, err := s.GetMessagesWithReactions(ctx, session, storage.MessageFilter{Jid: &m.Info.Chat}, reactionPageOrder, storage.Pagination{Limit: 10}, false)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Equal(t, "partial", rows[0].MinReactions.Coverage)
				require.Zero(t, rows[0].MinReactions.Total)
			}
			assertSuppressed()
			require.NoError(t, s.UpsertOneMessage(m))
			assertSuppressed()
			got, err := s.GetMessage(m.Info.ID)
			require.NoError(t, err)
			raw, err := json.Marshal(got)
			require.NoError(t, err)
			require.NotContains(t, string(raw), key.GetID(), "private evidence must not leak through ordinary history")
			require.NoError(t, s.UpsertOneMessage(src))
			assertSuppressed()
		})
	}
}

func TestReactionSnapshotLegacyPrivateEvidence(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("legacy")})
	at := m.Info.Timestamp.UnixMilli() + 1
	legacy := snapshot(m, session.Owner, "👍", at)
	require.NoError(t, s.UpsertOneMessage(m))
	// Older writers discarded the action ID in MinReactionHistory.
	raw, err := messageMapper.Marshal(m)
	require.NoError(t, err)
	row, err := jsonObject(raw)
	require.NoError(t, err)
	row["MinReactionHistory"], err = json.Marshal([]map[string]any{{
		"Chat": m.Info.Chat.String(), "Sender": session.Owner.String(), "Mine": true, "Text": "👍", "At": at,
	}})
	require.NoError(t, err)
	raw, err = json.Marshal(row)
	require.NoError(t, err)
	_, err = s.db.Exec("UPDATE gows_messages SET data=$1 WHERE id=$2", string(raw), m.Info.ID)
	require.NoError(t, err)
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
	other := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fresh")})
	require.NoError(t, s.UpsertOneMessage(snapshot(other, session.Owner, "👍", at)))
	require.NoError(t, s.UpsertOneMessage(other))
	require.NoError(t, h.Revoke(context.Background(), legacy.SourceWebMsg.Reactions[0].Key.GetID()))
	got := chronologySummary(t, s, session, m)
	require.False(t, got.OwnKnown)
	require.Nil(t, got.MyReaction)
	require.Zero(t, got.Total)
	unaffected := chronologySummary(t, s, session, other)
	require.True(t, unaffected.OwnKnown)
	require.Equal(t, 1, unaffected.Total)
}
