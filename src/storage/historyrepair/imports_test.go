package historyrepair

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
	"testing"
)

func inlineHistory(t *testing.T, h *waHistorySync.HistorySync) []byte {
	t.Helper()
	b, err := proto.Marshal(h)
	require.NoError(t, err)
	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)
	_, err = w.Write(b)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	raw, err := proto.Marshal(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(), InitialHistBootstrapInlinePayload: compressed.Bytes()})
	require.NoError(t, err)
	return raw
}

func importFixture(t *testing.T) (Scope, *sql.DB) {
	scope, db := repairFixture(t)
	_, err := db.Exec("CREATE TABLE gows_maintenance_history_jobs(id text primary key,notification BLOB,acked BOOLEAN,stored BOOLEAN,attempts INTEGER,last_error TEXT,created BIGINT)")
	require.NoError(t, err)
	return scope, db
}

func TestImportAuditNeverReplaysOrExports(t *testing.T) {
	scope, db := importFixture(t)
	insertFixture(t, db, scope, "retained", true, true)
	message := func(id string) *waHistorySync.HistorySyncMsg {
		return &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
			Key:              &waCommon.MessageKey{ID: proto.String(id), RemoteJID: proto.String(scope.Group), FromMe: proto.Bool(false)},
			MessageTimestamp: proto.Uint64(uint64(scope.Since + 1)), Message: &waE2E.Message{Conversation: proto.String("Private material")}}}
	}
	conv := &waHistorySync.Conversation{ID: proto.String(scope.Group), Messages: []*waHistorySync.HistorySyncMsg{message("retained"), message("absent"), message("absent")}}
	h := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(), Conversations: []*waHistorySync.Conversation{conv, {ID: proto.String("status@broadcast"), Messages: []*waHistorySync.HistorySyncMsg{message("excluded")}}}}
	data := inlineHistory(t, h)
	external, err := proto.Marshal(&waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType_NON_BLOCKING_DATA.Enum(), DirectPath: proto.String("/private")})
	require.NoError(t, err)
	for i, b := range [][]byte{data, external, []byte("broken")} {
		_, err = db.Exec("INSERT INTO gows_maintenance_history_jobs VALUES(?,?,FALSE,FALSE,5,'history_store_failed',?)", i, b, scope.Until)
		require.NoError(t, err)
	}
	_, err = db.Exec("INSERT INTO gows_maintenance_history_jobs VALUES(99,?,FALSE,FALSE,5,'',?)", data, scope.Until)
	require.NoError(t, err)
	var version int
	require.NoError(t, db.QueryRow("PRAGMA data_version").Scan(&version))
	for range 2 {
		result, err := AuditImports(context.Background(), scope.Database)
		require.NoError(t, err)
		require.Equal(t, ImportAudit{Jobs: 3, Inline: 1, References: 1, Invalid: 1, Entries: 3, Duplicates: 1, Present: 1, Absent: 1, ExcludedChats: 1}, result)
		raw, err := json.Marshal(result)
		require.NoError(t, err)
		for _, token := range []string{"Private material", scope.Group, "retained", "/private", "broken"} {
			require.NotContains(t, string(raw), token)
		}
	}
	var after int
	require.NoError(t, db.QueryRow("PRAGMA data_version").Scan(&after))
	require.Equal(t, version, after)
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM gows_messages").Scan(&count))
	require.Equal(t, 1, count)
}

func TestImportAuditBoundsAndPrivacy(t *testing.T) {
	scope, db := importFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := AuditImports(ctx, scope.Database)
	require.Error(t, err)
	_, err = db.Exec("INSERT INTO gows_maintenance_history_jobs VALUES(?,zeroblob(2097153),FALSE,FALSE,5,'history_store_failed',1)", "private")
	require.NoError(t, err)
	_, err = AuditImports(context.Background(), scope.Database)
	require.Error(t, err)
	require.NotContains(t, err.Error(), scope.Database)
	require.NotContains(t, err.Error(), "private")
}
