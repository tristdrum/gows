package sqlstorage

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func TestReactionRevocationSurvivesPrune(t *testing.T) {
	ctx := context.Background()
	c := newMaintenanceTestContainer(t)
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	ms := c.NewMessageStorage()
	insert := func() *storage.StoredMessage {
		m := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
		m.Info.Timestamp = time.Now().UTC().Truncate(time.Second).Add(-maintenanceRetention - time.Hour)
		writes, err := h.BeginMessage(ctx, m.Message)
		require.NoError(t, err)
		require.NoError(t, ms.UpsertOneMessage(m))
		require.NoError(t, h.FinishMessage(ctx, writes, nil))
		return m
	}
	original, other, old, deleted := insert(), insert(), insert(), insert()
	// Simulate a deleted activity that the previous image replayed into history.
	require.NoError(t, ms.DeleteMessage(old.Info.ID))
	require.NoError(t, ms.UpsertOneMessage(old))
	h, err = c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	// Ordinary deletions after the upgrade also cannot reappear on pruning.
	require.NoError(t, ms.DeleteMessage(deleted.Info.ID))
	require.NoError(t, ms.UpsertOneMessage(deleted))
	action := standalone(other, reactionSession.Owner, "✅", other.Info.Timestamp.UnixMilli()+1)
	for _, m := range []*storage.StoredMessage{original, action} {
		require.NoError(t, h.Revoke(ctx, m.Info.ID))
		require.NoError(t, h.Revoke(ctx, m.Info.ID))
	}
	require.NoError(t, ms.DeleteMessage(original.Info.ID))
	require.NoError(t, h.Prune(ctx))
	var count int
	require.NoError(t, ms.db.Get(&count, "SELECT COUNT(*) FROM gows_maintenance_activity"))
	require.Zero(t, count)
	require.NoError(t, ms.UpsertOneMessage(original))
	require.NoError(t, ms.UpsertOneMessage(action))
	h, err = c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	session := reactionSession
	session.CheckMaintenance = true
	for _, m := range []*storage.StoredMessage{original, old, deleted} {
		_, err := ms.GetMessageReactions(ctx, session, m.Info.Chat, m.Info.ID, 0, 10)
		require.ErrorIs(t, err, storage.ErrNotFound, "retained revoked originals must remain invisible")
	}
	result := chronologySummary(t, ms, session, other)
	require.Zero(t, result.Total)
	require.Nil(t, result.MyReaction)
	var ids []string
	require.NoError(t, ms.db.Select(&ids, "SELECT id FROM gows_reaction_revoked"))
	require.ElementsMatch(t, []string{original.Info.ID, old.Info.ID, deleted.Info.ID, action.Info.ID}, ids)
}

func TestReactionFaultsUnrecordedHistory(t *testing.T) {
	for _, reason := range []string{"history_registration_failed", "history_queue_full"} {
		t.Run(reason, func(t *testing.T) {
			ctx := context.Background()
			ms, h, session := reactionChronologyFixture(t)
			m := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
			require.NoError(t, ms.UpsertOneMessage(m))
			known := func() bool { return chronologySummary(t, ms, session, m).OwnKnown }
			require.NoError(t, h.Begin(ctx))
			require.NoError(t, h.Finish(ctx, ErrMetadataWrite))
			require.True(t, known())
			if reason == "history_queue_full" {
				tx, err := ms.db.Beginx()
				require.NoError(t, err)
				defer tx.Rollback()
				for i := 0; i < maintenanceMaxJobs; i++ {
					_, err = tx.Exec("INSERT INTO gows_maintenance_history_jobs(id,notification,stored,created) VALUES($1,$2,TRUE,$3)", fmt.Sprintf("fixture-%d", i), []byte{1}, time.Now().Unix())
					require.NoError(t, err)
				}
				require.NoError(t, tx.Commit())
				require.NoError(t, h.RegisterHistory(ctx, "overflow", []byte{1}))
			} else {
				require.NoError(t, h.Fail(ctx, reason))
			}
			require.False(t, known(), "an unregistered history batch may contain actions on this message")
			require.NoError(t, h.Fail(ctx, "activity_unknown"))
			require.False(t, known(), "a later diagnostic cannot erase the registration gap")
			// Legacy writers did not advance storage_gap_before for these failures.
			floor := m.Info.Timestamp.Unix() + 1
			legacy := maintenanceState{Epoch: "fixture", Connected: true, Offline: true, Fault: reason, Since: floor, StorageGapBefore: floor - 100}
			raw, err := json.Marshal(legacy)
			require.NoError(t, err)
			_, err = ms.db.Exec("UPDATE gows_maintenance_state SET data=$1 WHERE id=1", string(raw))
			require.NoError(t, err)
			require.False(t, known())
			require.NoError(t, h.Prune(ctx))
			require.NoError(t, h.Fail(ctx, "activity_unknown"))
			require.False(t, known())
			var state string
			require.NoError(t, ms.db.Get(&state, "SELECT data FROM gows_maintenance_state WHERE id=1"))
			var got maintenanceState
			require.NoError(t, json.Unmarshal([]byte(state), &got))
			require.Equal(t, floor, got.StorageGapBefore)
		})
	}
}

func TestReactionRevocationDeletesLatestAction(t *testing.T) {
	for _, name := range []string{"owner", "peer"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ms, h, session := reactionChronologyFixture(t)
			actor := session.Owner
			if name == "peer" {
				actor = peer
			}
			original := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
			other := groupReactionOriginal(t, ms, original.Message.Message)
			require.NoError(t, ms.UpsertOneMessage(original))
			require.NoError(t, ms.UpsertOneMessage(other))
			at := original.Info.Timestamp.UnixMilli() + 1
			add := standalone(original, actor, "👍", at)
			remove := standalone(original, actor, "", at+1)
			require.NoError(t, ms.UpsertOneMessage(add))
			require.Equal(t, 1, chronologySummary(t, ms, session, original).Total)
			require.NoError(t, ms.UpsertOneMessage(remove))
			require.Zero(t, chronologySummary(t, ms, session, original).Total)
			require.NoError(t, h.Revoke(ctx, remove.Info.ID))
			require.NoError(t, ms.DeleteMessage(remove.Info.ID))
			require.NoError(t, h.Revoke(ctx, remove.Info.ID))
			require.NoError(t, h.Prune(ctx))
			result := chronologySummary(t, ms, session, original)
			require.Zero(t, result.Total, "revoking a removal cannot resurrect an older reaction")
			require.Nil(t, result.MyReaction)
			require.False(t, result.OwnKnown)
			require.Empty(t, result.Actors)
			require.True(t, chronologySummary(t, ms, session, other).OwnKnown)
			var affected []string
			require.NoError(t, ms.db.Select(&affected, "SELECT id FROM gows_reaction_faults"))
			require.Equal(t, []string{original.Info.ID}, affected)
		})
	}
}

func TestReactionRevocationOnlyFollowsStandaloneKey(t *testing.T) {
	ctx := context.Background()
	ms, h, session := reactionChronologyFixture(t)
	target := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	other := groupReactionOriginal(t, ms, target.Message.Message)
	quoted := groupReactionOriginal(t, ms, target.Message.Message)
	quoted.RawMessage = standalone(other, peer, "👍", other.Info.Timestamp.UnixMilli()+1).Message.Message
	encrypted := standalone(target, peer, "", target.Info.Timestamp.UnixMilli()+1)
	encrypted.Message.Message = &waE2E.Message{EncReactionMessage: &waE2E.EncReactionMessage{
		TargetMessageKey: encrypted.Message.Message.GetReactionMessage().GetKey(),
	}}
	for _, m := range []*storage.StoredMessage{quoted, encrypted} {
		require.NoError(t, ms.UpsertOneMessage(m))
		require.NoError(t, h.Revoke(ctx, m.Info.ID))
		require.NoError(t, ms.DeleteMessage(m.Info.ID))
	}
	// The original need not have arrived yet. Only the indexed unwrapped
	// action key can identify it, never a raw-message copy.
	require.NoError(t, ms.UpsertOneMessage(target))
	require.NoError(t, ms.UpsertOneMessage(other))
	require.False(t, chronologySummary(t, ms, session, target).OwnKnown)
	require.True(t, chronologySummary(t, ms, session, other).OwnKnown)
}

func TestReactionRemovalArrivesBetweenRevokeAndDelete(t *testing.T) {
	ctx := context.Background()
	ms, h, session := reactionChronologyFixture(t)
	original := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	other := groupReactionOriginal(t, ms, original.Message.Message)
	at := original.Info.Timestamp.UnixMilli() + 1
	add := standalone(original, session.Owner, "👍", at)
	remove := standalone(original, session.Owner, "", at+1)
	for _, m := range []*storage.StoredMessage{original, other, add} {
		require.NoError(t, ms.UpsertOneMessage(m))
	}
	require.Equal(t, 1, chronologySummary(t, ms, session, original).Total)
	require.NoError(t, h.Revoke(ctx, remove.Info.ID))
	// The original may be unknown until after the revoke has committed.
	require.NoError(t, ms.UpsertOneMessage(remove))
	require.NoError(t, ms.DeleteMessage(remove.Info.ID))
	require.NoError(t, h.Prune(ctx))
	got := chronologySummary(t, ms, session, original)
	require.Zero(t, got.Total, "an earlier positive must not return")
	require.False(t, got.OwnKnown)
	require.Nil(t, got.MyReaction)
	require.True(t, chronologySummary(t, ms, session, other).OwnKnown)
}
