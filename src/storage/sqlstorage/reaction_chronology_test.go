package sqlstorage

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func reactionChronologyFixture(t *testing.T) (*SqlMessageStore, *SQLMaintenanceHistoryStore, storage.ReactionSession) {
	t.Helper()
	c := newMaintenanceTestContainer(t)
	ctx := context.Background()
	h, err := c.NewMaintenanceHistoryStorage(ctx)
	require.NoError(t, err)
	require.NoError(t, h.Connect(ctx))
	require.NoError(t, h.OfflineComplete(ctx))
	session := reactionSession
	session.CheckMaintenance = true
	return c.NewMessageStorage(), h, session
}

func failedReactionJob(t *testing.T, h *SQLMaintenanceHistoryStore, id string, second int64, inline bool) {
	t.Helper()
	ctx := context.Background()
	n := &waE2E.HistorySyncNotification{OldestMsgInChunkTimestampSec: proto.Int64(second - 3600)}
	if inline {
		n.SyncType = waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum()
		data, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum()})
		require.NoError(t, err)
		var b bytes.Buffer
		writer := zlib.NewWriter(&b)
		_, err = writer.Write(data)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		n.InitialHistBootstrapInlinePayload = b.Bytes()
	} else {
		n.SyncType = waE2E.HistorySyncType_NON_BLOCKING_DATA.Enum()
		n.DirectPath, n.FileLength = proto.String("/fixture"), proto.Uint64(200)
		n.FileSHA256, n.FileEncSHA256, n.MediaKey = make([]byte, 32), make([]byte, 32), make([]byte, 32)
	}
	raw, err := proto.Marshal(n)
	require.NoError(t, err)
	require.NoError(t, h.RegisterHistory(ctx, id, raw))
	_, err = h.db.Exec("UPDATE gows_maintenance_history_jobs SET created=$1 WHERE id=$2", second, id)
	require.NoError(t, err)
	for range 5 {
		require.NoError(t, h.HistoryAttempt(ctx, id))
		require.NoError(t, h.HistoryFailed(ctx, id, "history_store_failed"))
	}
}

func chronologySummary(t *testing.T, s *SqlMessageStore, session storage.ReactionSession, m *storage.StoredMessage) *storage.ReactionSummary {
	t.Helper()
	msg, err := s.GetMessageReactions(context.Background(), session, m.Info.Chat, m.Info.ID, 0, 10)
	require.NoError(t, err)
	return msg.MinReactions
}

func TestReactionChronologyInclusiveAndPage(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	floor := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	failedReactionJob(t, h, "latest", floor.Unix(), true)
	failedReactionJob(t, h, "older", floor.Unix()-90, false)
	expected := make(map[string]bool)
	for _, delta := range []time.Duration{-time.Second, 0, 900 * time.Millisecond, time.Second} {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
		m.Info.Timestamp = floor.Add(delta)
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, s.UpsertOneMessage(standalone(m, session.Owner, "👍", floor.Add(time.Minute).UnixMilli())))
		r := chronologySummary(t, s, session, m)
		expected[m.Info.ID] = delta >= time.Second
		require.Equal(t, expected[m.Info.ID], r.OwnKnown, "delta=%s", delta)
		if r.OwnKnown {
			require.Equal(t, "available_synced_history", r.Coverage)
			require.Equal(t, "👍", *r.MyReaction)
		} else {
			require.Equal(t, "partial", r.Coverage)
			require.Nil(t, r.MyReaction)
		}
	}
	rows, err := s.GetMessagesWithReactions(ctx, session, storage.MessageFilter{}, reactionPageOrder, storage.Pagination{Limit: 10}, false)
	require.NoError(t, err)
	require.Len(t, rows, len(expected))
	for _, m := range rows {
		require.Equal(t, expected[m.Info.ID], m.MinReactions.OwnKnown)
	}
	page, err := h.Page(ctx, storage.MaintenanceQuery{From: floor.Unix(), To: floor.Unix() + 2, Limit: 10})
	require.NoError(t, err)
	require.False(t, page.Coverage.Complete)
	require.Contains(t, page.Coverage.Errors, "history_retries_exhausted")
}

func TestReactionChronologyPendingUnknownAndInvalid(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	ctx := context.Background()
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
	require.NoError(t, s.UpsertOneMessage(m))
	failedReactionJob(t, h, "terminal", m.Info.Timestamp.Unix()-1, true)
	known := func() bool { return chronologySummary(t, s, session, m).OwnKnown }
	require.True(t, known())
	require.NoError(t, h.Begin(ctx))
	require.False(t, known())
	require.NoError(t, h.Finish(ctx, nil))
	require.True(t, known())
	require.NoError(t, h.Disconnect(ctx))
	require.False(t, known())
	require.NoError(t, h.Connect(ctx))
	require.False(t, known())
	require.NoError(t, h.OfflineComplete(ctx))
	session.Unsettled = true
	require.False(t, known())
	session.Unsettled = false
	for _, tc := range []struct {
		field string
		value any
	}{
		{"attempts", 4}, {"attempts", 6}, {"last_error", ""}, {"last_error", "history_attempt_interrupted"},
		{"last_error", "history_download_failed"}, {"last_error", "unrecognized"}, {"acked", true},
		{"created", -1}, {"created", 0}, {"created", 1}, {"created", time.Now().Unix() + 100},
		{"notification", []byte{}}, {"notification", []byte{0xff}}, {"notification", []byte{0x10, 0x01}},
		{"notification", make([]byte, 2*1024*1024+1)}, {"id", ""},
	} {
		failedReactionJob(t, h, "second", m.Info.Timestamp.Unix()-90, false)
		_, err := s.db.Exec("UPDATE gows_maintenance_history_jobs SET "+tc.field+"=$1 WHERE id='second'", tc.value)
		require.NoError(t, err)
		require.False(t, known(), tc.field)
		_, err = s.db.Exec("DELETE FROM gows_maintenance_history_jobs WHERE id<>'terminal'")
		require.NoError(t, err)
	}
	require.NoError(t, h.RegisterHistory(ctx, "queued", []byte{0xff}))
	require.False(t, known())
	require.NoError(t, h.HistoryStored(ctx, "queued"))
	require.True(t, known(), "a missing receipt alone cannot lose reaction evidence")
}

func TestReactionChronologyEditsAndDuplicateConflict(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	floor := int64(1_700_000_000)
	failedReactionJob(t, h, "terminal", floor, true)
	for _, delta := range []int64{-1, 1} {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
		m.Info.Timestamp = time.Unix(floor+delta, 0).UTC()
		edit := editEvent(m, &waE2E.Message{Conversation: proto.String("edited")}, (floor+10)*1000, true)
		require.NoError(t, s.UpsertOneMessage(m))
		require.NoError(t, s.UpsertOneMessage(edit))
		require.Equal(t, delta > 0, chronologySummary(t, s, session, m).OwnKnown)
	}
	for _, reverse := range []bool{false, true} {
		m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
		dup := duplicateMessage(m, m.Message.Message, storage.StatusRead)
		dup.Info.Timestamp = time.Unix(floor+1, 0).UTC()
		first, second := m, dup
		if reverse {
			first, second = second, first
		}
		for _, item := range []*storage.StoredMessage{first, second, dup, dup} {
			require.NoError(t, s.UpsertOneMessage(item))
		}
		require.NoError(t, s.UpdateMessageStatus(dup.Info.ID, storage.StatusPlayed))
		require.False(t, chronologySummary(t, s, session, dup).OwnKnown)
		require.NoError(t, s.UpsertOneMessage(editEvent(dup, &waE2E.Message{Conversation: proto.String("edited")}, (floor+40)*1000, true)))
		require.NoError(t, s.UpsertOneMessage(dup))
		require.False(t, chronologySummary(t, s, session, dup).OwnKnown)
		item, err := s.GetMessage(dup.Info.ID)
		require.NoError(t, err)
		exposed, err := json.Marshal(item)
		require.NoError(t, err)
		require.NotContains(t, string(exposed), "MinReactionTime")
	}
}

func TestReactionChronologyRequiresOriginalEvidence(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	failedReactionJob(t, h, "terminal", 1_699_999_999, true)
	for name, change := range map[string]func(*storage.StoredMessage){
		"valid":               func(*storage.StoredMessage) {},
		"source-id":           func(m *storage.StoredMessage) { m.SourceWebMsg.Key.ID = proto.String("another") },
		"source-direction":    func(m *storage.StoredMessage) { m.SourceWebMsg.Key.FromMe = proto.Bool(false) },
		"source-chat":         func(m *storage.StoredMessage) { m.SourceWebMsg.Key.RemoteJID = proto.String(peer.String()) },
		"source-sender":       func(m *storage.StoredMessage) { m.SourceWebMsg.Key.Participant = proto.String(peer.String()) },
		"source-time":         func(m *storage.StoredMessage) { m.SourceWebMsg.MessageTimestamp = proto.Uint64(1_699_999_998) },
		"unknown-source-time": func(m *storage.StoredMessage) { m.SourceWebMsg.MessageTimestamp = nil },
		"future": func(m *storage.StoredMessage) {
			m.Info.Timestamp = time.Now().UTC().Add(48 * time.Hour)
			m.SourceWebMsg.MessageTimestamp = proto.Uint64(uint64(m.Info.Timestamp.Unix()))
		},
		"index":       func(*storage.StoredMessage) {},
		"legacy-edit": func(m *storage.StoredMessage) { m.IsEdit = true },
		"missing-edit-time": func(m *storage.StoredMessage) {
			m.IsEdit = true
			m.MinEdit = &storage.MessageEditMetadata{Version: 1, EditedAtMS: m.Info.Timestamp.UnixMilli() + 1}
		},
		"stale-edit-time": func(m *storage.StoredMessage) {
			m.IsEdit = true
			m.MinEdit = &storage.MessageEditMetadata{Version: 1, OriginalTimestampMS: m.Info.Timestamp.UnixMilli() - 1000, EditedAtMS: m.Info.Timestamp.UnixMilli() + 1}
		},
		"unknown-edit": func(m *storage.StoredMessage) { m.Info.Edit = types.EditAttributeMessageEdit },
	} {
		t.Run(name, func(t *testing.T) {
			m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
			m.SourceWebMsg = snapshot(m, peer, "👍", m.Info.Timestamp.UnixMilli()+1).SourceWebMsg
			m.SourceWebMsg.Reactions = nil
			m.SourceWebMsg.MessageTimestamp = proto.Uint64(uint64(m.Info.Timestamp.Unix()))
			require.NoError(t, s.UpsertOneMessage(m))
			change(m)
			raw, err := messageMapper.Marshal(m)
			require.NoError(t, err)
			indexed := m.Info.Timestamp
			if name == "index" {
				indexed = indexed.Add(-time.Minute)
			}
			_, err = s.db.Exec("UPDATE gows_messages SET data=$1,timestamp=$2 WHERE id=$3", string(raw), indexed, m.Info.ID)
			require.NoError(t, err)
			require.Equal(t, name == "valid", chronologySummary(t, s, session, m).OwnKnown)
		})
	}
}

func TestReactionChronologyPrivateEvidenceAndAliases(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	failedReactionJob(t, h, "terminal", 1_699_999_999, true)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("MinReactionTimeConflict")})
	m.SourceWebMsg = snapshot(m, peer, "👍", m.Info.Timestamp.UnixMilli()+1).SourceWebMsg
	m.SourceWebMsg.MessageTimestamp = proto.Uint64(uint64(m.Info.Timestamp.Unix()))
	m.SourceWebMsg.Key.Participant = proto.String(session.LID.String())
	require.NoError(t, s.UpsertOneMessage(m))
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
	m.Info.SenderAlt = session.LID
	m.SourceWebMsg.Key.Participant = proto.String(session.Owner.String())
	require.NoError(t, s.UpsertOneMessage(m))
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
	// A pre-upgrade replay may have advanced both body and index. Retained
	// first-seen activity can contradict that time, never prove freshness.
	_, err := s.db.Exec(`INSERT INTO gows_maintenance_activity(id,provider_jid,jid,timestamp,from_me,identity_known)
		VALUES($1,$2,$2,$3,TRUE,TRUE)`, m.Info.ID, m.Info.Chat.String(), m.Info.Timestamp.Unix()-5)
	require.NoError(t, err)
	require.False(t, chronologySummary(t, s, session, m).OwnKnown)
}

func TestReactionChronologyRejectsMalformedEnvelope(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	failedReactionJob(t, h, "terminal", 1_699_999_999, true)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
	require.NoError(t, s.UpsertOneMessage(m))
	for _, n := range []*waE2E.HistorySyncNotification{
		{SyncType: waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(), InitialHistBootstrapInlinePayload: []byte("not compressed")},
		{SyncType: waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(), DirectPath: proto.String("/fixture")},
		{SyncType: waE2E.HistorySyncType_NON_BLOCKING_DATA.Enum(), InitialHistBootstrapInlinePayload: []byte{1}, DirectPath: proto.String("/fixture")},
	} {
		raw, err := proto.Marshal(n)
		require.NoError(t, err)
		_, err = s.db.Exec("UPDATE gows_maintenance_history_jobs SET notification=$1", raw)
		require.NoError(t, err)
		require.False(t, chronologySummary(t, s, session, m).OwnKnown)
	}
}

func TestReactionChronologyClockAndLegacyGap(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	failedReactionJob(t, h, "terminal", now.Add(-time.Hour).Unix(), true)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
	m.Info.Timestamp = now.Add(-time.Minute)
	require.NoError(t, s.UpsertOneMessage(m))
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
	future := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("fixture")})
	future.Info.Timestamp = now.Add(30 * time.Second)
	require.NoError(t, s.UpsertOneMessage(future))
	require.False(t, chronologySummary(t, s, session, future).OwnKnown, "future timestamps cannot clear an exhausted job")
	require.NoError(t, h.Fail(context.Background(), "storage_failed"))
	require.NoError(t, h.Fail(context.Background(), "activity_unknown"))
	require.False(t, chronologySummary(t, s, session, m).OwnKnown, "an older job cannot supersede a newer storage gap")
}

func TestReactionChronologyRejectsFutureDatedInlineAndStaleCache(t *testing.T) {
	s, h, session := reactionChronologyFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	created := now.Add(-time.Hour).Unix()
	failedReactionJob(t, h, "test", created, true)
	m := groupReactionOriginal(t, s, &waE2E.Message{Conversation: proto.String("test")})
	m.Info.Timestamp = time.Unix(created+1, 0).In(time.FixedZone("fixture", 2*60*60))
	require.NoError(t, s.UpsertOneMessage(m))
	require.True(t, chronologySummary(t, s, session, m).OwnKnown)
	for _, delta := range []int64{2, 0} {
		b := new(bytes.Buffer)
		z := zlib.NewWriter(b)
		payload, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(), Conversations: []*waHistorySync.Conversation{{
			ID: proto.String("123@s.whatsapp.net"), Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
				Key: &waCommon.MessageKey{ID: proto.String("stanza")}, MessageTimestamp: proto.Uint64(uint64(created + delta)),
			}}},
		}}})
		require.NoError(t, err)
		_, err = z.Write(payload)
		require.NoError(t, err)
		require.NoError(t, z.Close())
		n := &waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(), InitialHistBootstrapInlinePayload: b.Bytes()}
		encoded, err := proto.Marshal(n)
		require.NoError(t, err)
		_, err = s.db.Exec("UPDATE gows_maintenance_history_jobs SET notification=$1", encoded)
		require.NoError(t, err)
		for range 2 {
			require.Equal(t, delta == 0, chronologySummary(t, s, session, m).OwnKnown)
		}
	}
}

func TestReactionLegacyClockConflictSurvivesPruneAndRestart(t *testing.T) {
	ctx := context.Background()
	c := newMaintenanceTestContainer(t)
	ms := c.NewMessageStorage()
	start := func() *SQLMaintenanceHistoryStore {
		h, err := c.NewMaintenanceHistoryStorage(ctx)
		require.NoError(t, err)
		require.NoError(t, h.Connect(ctx))
		require.NoError(t, h.OfflineComplete(ctx))
		return h
	}
	h := start()
	session := reactionSession
	session.CheckMaintenance = true
	original := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("fixture")})
	original.Info.Timestamp = time.Now().UTC().Add(-maintenanceRetention - time.Hour).Truncate(time.Second)
	failedReactionJob(t, h, "terminal", original.Info.Timestamp.Unix()-1, true)
	other := groupReactionOriginal(t, ms, original.Message.Message)
	other.Info.Timestamp = original.Info.Timestamp.In(time.FixedZone("local", 2*60*60)).Add(987 * time.Millisecond)
	for _, m := range []*storage.StoredMessage{original, other} {
		require.NoError(t, ms.UpsertOneMessage(m))
		first := m.Info.Timestamp.Unix()
		if m == original {
			first -= 5
		}
		_, err := ms.db.Exec(`INSERT INTO gows_maintenance_activity(id,provider_jid,jid,timestamp,from_me,identity_known)
		VALUES($1,$2,$2,$3,TRUE,TRUE)`, m.Info.ID, m.Info.Chat.String(), first)
		require.NoError(t, err)
	}
	check := func() {
		t.Helper()
		require.False(t, chronologySummary(t, ms, session, original).OwnKnown)
		require.True(t, chronologySummary(t, ms, session, other).OwnKnown)
	}
	check()
	require.NoError(t, h.Prune(ctx))
	var remaining int
	require.NoError(t, ms.db.Get(&remaining, "SELECT COUNT(*) FROM gows_maintenance_activity"))
	require.Zero(t, remaining)
	check()
	start()
	check()
}

func TestReactionPruneScopedClockAndInvalidLegacyData(t *testing.T) {
	ctx := context.Background()
	ms, h, session := reactionChronologyFixture(t)
	original := groupReactionOriginal(t, ms, &waE2E.Message{Conversation: proto.String("clock")})
	original.Info.Timestamp = time.Now().UTC().Truncate(time.Second).Add(-maintenanceRetention - time.Hour)
	other := groupReactionOriginal(t, ms, original.Message.Message)
	other.Info.Timestamp = original.Info.Timestamp.Add(999900 * time.Microsecond)
	for _, m := range []*storage.StoredMessage{original, other} {
		require.NoError(t, ms.UpsertOneMessage(m))
		first := m.Info.Timestamp.Unix()
		if m == original {
			first -= 2
		}
		_, err := ms.db.Exec(`INSERT INTO gows_maintenance_activity(id,provider_jid,jid,timestamp,from_me,identity_known) VALUES($1,$2,$2,$3,TRUE,TRUE)`, m.Info.ID, m.Info.Chat.String(), first)
		require.NoError(t, err)
	}
	// A damaged row must neither clear the conflict nor block the entire session.
	for id, data := range map[string]string{"broken": "{", "missing": "{}", "invalid": `{"Info":{"Timestamp":"bad"}}`} {
		_, err := ms.db.Exec(`INSERT INTO gows_messages(id,jid,timestamp,from_me,is_real,data) VALUES ($1,$2,$3,TRUE,FALSE,$4)`, id, original.Info.Chat.String(), original.Info.Timestamp, data)
		require.NoError(t, err)
		_, err = ms.db.Exec(`INSERT INTO gows_maintenance_activity(id,provider_jid,jid,timestamp,from_me,identity_known) VALUES($1,$2,$2,$3,TRUE,TRUE)`, id, original.Info.Chat.String(), original.Info.Timestamp.Unix())
		require.NoError(t, err)
	}
	require.True(t, chronologySummary(t, ms, session, original).OwnKnown)
	require.NoError(t, h.Prune(ctx))
	require.False(t, h.PersistenceUncertain())
	require.True(t, chronologySummary(t, ms, session, original).OwnKnown, "a clock conflict alone only affects time-based coverage")
	failedReactionJob(t, h, "terminal", original.Info.Timestamp.Unix()-1, true)
	require.False(t, chronologySummary(t, ms, session, original).OwnKnown)
	require.True(t, chronologySummary(t, ms, session, other).OwnKnown)
}
