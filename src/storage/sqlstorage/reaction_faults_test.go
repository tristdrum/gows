package sqlstorage

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
)

func TestReactionFaultsScopedAcrossRestart(t *testing.T) {
	ctx := context.Background()
	c := newMaintenanceTestContainer(t)
	ms := c.NewMessageStorage()
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	session := reactionSession
	session.CheckMaintenance = true
	known := func(m *storage.StoredMessage) bool {
		got, err := ms.GetMessageReactions(ctx, session, m.Info.Chat, m.Info.ID, 0, 1)
		require.NoError(t, err)
		return got.MinReactions.OwnKnown
	}
	now := time.Now().UTC().Truncate(time.Second)
	insert := func(stamp time.Time) *storage.StoredMessage {
		m := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
		m.Info.Timestamp = stamp
		writes, err := h.BeginMessage(ctx, m.Message)
		require.NoError(t, err)
		require.NoError(t, ms.UpsertOneMessage(m))
		require.NoError(t, h.FinishMessage(ctx, writes, nil))
		require.True(t, known(m))
		return m
	}
	fail := func(event *storage.StoredMessage) {
		writes, err := h.BeginMessage(ctx, event.Message)
		require.NoError(t, err)
		require.NoError(t, h.FinishMessage(ctx, writes, errors.New("fixture")))
	}
	other := insert(now.Add(-time.Minute))
	target := insert(now.Add(time.Minute))
	action := standalone(target, reactionSession.Owner, "", target.Info.Timestamp.UnixMilli()+1)
	fail(action)
	require.True(t, known(other), "failed removal cannot change unrelated originals")
	require.False(t, known(target), "failed removal stays unknown even under clock skew")
	var raw string
	require.NoError(t, ms.db.Get(&raw, "SELECT data FROM gows_maintenance_state WHERE id=1"))
	var old struct {
		Fault            string
		Since            int64
		StorageGapBefore int64 `json:"storage_gap_before"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &old))
	require.Equal(t, "storage_failed", old.Fault)
	require.Greater(t, old.Since, now.Unix())
	require.Equal(t, old.Since, old.StorageGapBefore, "rollback retains broad barrier")
	fail(action)
	require.NoError(t, h.Fail(ctx, "activity_unknown"))
	require.NoError(t, h.Prune(ctx))
	h, err = c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	require.False(t, known(target))
	require.True(t, known(other))
}

func TestReactionFaultsLegacyAndRollback(t *testing.T) {
	ms, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	old := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	newer := groupReactionOriginal(t, ms, old.Message.Message)
	newer.Info.Timestamp = old.Info.Timestamp.Add(time.Minute)
	require.NoError(t, ms.UpsertOneMessage(old))
	require.NoError(t, ms.UpsertOneMessage(newer))
	known := func(m *storage.StoredMessage) bool { return chronologySummary(t, ms, session, m).OwnKnown }
	// A pre-upgrade row lacks storage_gap_before. An unrelated change must
	// capture its original cutoff, not promote every future scoped error.
	floor := old.Info.Timestamp.Unix() + 1
	legacy := maintenanceState{Epoch: "fixture", Since: floor, Fault: "storage_failed", Connected: true, Offline: true}
	put := func(s maintenanceState) {
		raw, err := json.Marshal(s)
		require.NoError(t, err)
		_, err = h.db.Exec("UPDATE gows_maintenance_state SET data=$1 WHERE id=1", string(raw))
		require.NoError(t, err)
	}
	put(legacy)
	require.False(t, known(old))
	require.True(t, known(newer))
	require.NoError(t, h.Begin(ctx))
	require.NoError(t, h.Finish(ctx, ErrMetadataWrite))
	require.NoError(t, h.Fail(ctx, "activity_unknown"))
	require.False(t, known(old))
	require.True(t, known(newer))
	var raw string
	require.NoError(t, h.db.Get(&raw, "SELECT data FROM gows_maintenance_state WHERE id=1"))
	var state maintenanceState
	require.NoError(t, json.Unmarshal([]byte(raw), &state))
	require.Greater(t, state.StorageGapBefore, floor)
	require.Equal(t, floor, state.reactionGapBefore())
	require.NotNil(t, state.ReactionGap)
	// A mismatched proof and an old writer stripping unknown fields both
	// bring back the full barrier. Later metadata cannot narrow that gap.
	state.ReactionGap.Broad--
	put(state)
	require.False(t, known(newer))
	state.ReactionGap = nil
	put(state)
	require.False(t, known(newer))
	require.NoError(t, h.Begin(ctx))
	require.NoError(t, h.Finish(ctx, ErrMetadataWrite))
	require.False(t, known(newer))
}

func TestReactionFaultsEmbeddedAndUnclassified(t *testing.T) {
	ms, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	insert := func() *storage.StoredMessage {
		m := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
		require.NoError(t, ms.UpsertOneMessage(m))
		return m
	}
	other := insert()
	affected := []string{}
	for _, kind := range []string{"embedded", "add-on", "edit", "encrypted", "ordinary"} {
		target := insert()
		affected = append(affected, target.Info.ID)
		at := target.Info.Timestamp.UnixMilli() + 1
		action := standalone(target, peer, "", at)
		event := snapshot(target, peer, "", at)
		switch kind {
		case "add-on":
			event.SourceWebMsg.Reactions = nil
			event.SourceWebMsg.MessageAddOns = []*waWeb.MessageAddOn{{MessageAddOnType: waWeb.MessageAddOn_REACTION.Enum(), MessageAddOn: action.Message.Message}}
		case "edit":
			edit := editEvent(target, target.Message.Message, at, true)
			edit.SourceWebMsg = event.SourceWebMsg
			event = edit
		case "encrypted":
			event = action
			event.Message.Message = &waE2E.Message{EncReactionMessage: &waE2E.EncReactionMessage{TargetMessageKey: action.Message.Message.GetReactionMessage().GetKey()}}
		case "ordinary":
			event = target
		}
		writes, err := h.BeginMessage(ctx, event.Message)
		require.NoError(t, err)
		require.NoError(t, h.FinishMessage(ctx, writes, errors.New("fixture")))
		require.False(t, chronologySummary(t, ms, session, target).OwnKnown, kind)
		require.True(t, chronologySummary(t, ms, session, other).OwnKnown, kind)
	}
	var ids []string
	require.NoError(t, ms.db.Select(&ids, "SELECT id FROM gows_reaction_faults"))
	require.ElementsMatch(t, affected, ids)
	page, err := ms.GetMessagesWithReactions(ctx, session, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: 10}, false)
	require.NoError(t, err)
	require.Len(t, page, len(affected)+1)
	for _, msg := range page {
		require.Equal(t, msg.Info.ID == other.Info.ID, msg.MinReactions.OwnKnown)
	}
	unidentified := standalone(other, peer, "", other.Info.Timestamp.UnixMilli()+1)
	unidentified.Message.Message.ReactionMessage.Key = nil
	require.NoError(t, h.FailMessage(ctx, unidentified.Message))
	require.False(t, chronologySummary(t, ms, session, other).OwnKnown, "unknown loss restores the broad barrier")
}

func TestReactionFaultsLedgerFailureRollsBackRegistration(t *testing.T) {
	ctx := context.Background()
	c := newMaintenanceTestContainer(t)
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	ms := c.NewMessageStorage()
	orig := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	require.NoError(t, ms.UpsertOneMessage(orig))
	action := standalone(orig, peer, "", orig.Info.Timestamp.UnixMilli()+1)
	writes, err := h.BeginMessage(ctx, action.Message)
	require.NoError(t, err)
	_, err = ms.db.Exec("DROP TABLE gows_reaction_faults")
	require.NoError(t, err)
	require.Error(t, h.FinishMessage(ctx, writes, errors.New("fixture")))
	require.True(t, h.PersistenceUncertain())
	var pending int
	require.NoError(t, ms.db.Get(&pending, "SELECT COUNT(*) FROM gows_maintenance_writes"))
	require.Equal(t, 1, pending)
	h, err = c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	session := reactionSession
	session.CheckMaintenance = true
	require.False(t, chronologySummary(t, ms, session, orig).OwnKnown)
}

func TestReactionFaultsRevokeOfAction(t *testing.T) {
	ms, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	original := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	require.NoError(t, ms.UpsertOneMessage(original))
	action := standalone(original, session.Owner, "✅", original.Info.Timestamp.UnixMilli()+1)
	revoke := integrityMessage(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: reactionKey(original.Info.Chat, action.Info.ID, true, session.Owner),
	}}, storage.StatusServerAck)
	revoke.Info.Chat = original.Info.Chat
	require.NoError(t, h.FailMessage(ctx, revoke.Message))
	require.True(t, chronologySummary(t, ms, session, original).OwnKnown)
	require.NoError(t, ms.UpsertOneMessage(action))
	result := chronologySummary(t, ms, session, original)
	require.False(t, result.OwnKnown)
	require.Nil(t, result.MyReaction)
}
