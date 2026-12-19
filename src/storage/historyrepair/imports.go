package historyrepair

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"time"

	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// ImportAudit contains only counts. Absence is ambiguous: the user may have
// deleted an original after the sync, beyond local tombstone retention.
// An ID match alone is also insufficient authority to update a message.
type ImportAudit struct {
	Jobs                         int `json:"jobs"`
	Inline                       int `json:"inline"`
	References                   int `json:"references"`
	Invalid                      int `json:"invalid"`
	Entries                      int `json:"entries"`
	Duplicates                   int `json:"duplicates"`
	Present                      int `json:"present_ids"`
	Absent                       int `json:"absent_ids"`
	ExcludedChats                int `json:"excluded_chats"`
	Unverified                   int `json:"unverified"`
	FirstSeenWithSyncedReactions int `json:"first_seen_with_synced_reactions"`
}

var auditRefused = errors.New("history inspection unavailable or over budget")

// AuditImports deliberately cannot connect to WhatsApp, invoke the ordinary
// download handler (which writes session state), or issue delivery receipts.
func AuditImports(parent context.Context, path string) (ImportAudit, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	var empty ImportAudit
	if !filepath.IsAbs(path) || ctx.Err() != nil {
		return empty, auditRefused
	}
	db, err := openDatabase(path, true)
	if err != nil {
		return empty, auditRefused
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return empty, auditRefused
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT CASE WHEN length(notification) BETWEEN 1 AND 2097152 THEN notification END,created
 FROM gows_maintenance_history_jobs WHERE acked=FALSE AND stored=FALSE AND attempts=5 AND last_error='history_store_failed'
 ORDER BY created,id LIMIT 129`)
	if err != nil {
		return empty, auditRefused
	}
	defer rows.Close()
	type job struct {
		payload []byte
		created int64
	}
	var jobs []job
	var compressed int
	for rows.Next() {
		var j job
		if err := rows.Scan(&j.payload, &j.created); err != nil || len(j.payload) == 0 || len(jobs) >= 128 {
			return empty, auditRefused
		}
		compressed += len(j.payload)
		if compressed > 16<<20 {
			return empty, auditRefused
		}
		jobs = append(jobs, j)
	}
	if rows.Err() != nil || rows.Close() != nil {
		return empty, auditRefused
	}
	report := ImportAudit{Jobs: len(jobs)}
	seen := map[string]bool{}
	lookup, err := tx.PrepareContext(ctx, "SELECT EXISTS(SELECT 1 FROM gows_messages WHERE id=?)")
	if err != nil {
		return empty, auditRefused
	}
	defer lookup.Close()
	budget := 64 << 20
	decoder := proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 64}
	for _, j := range jobs {
		var n waE2E.HistorySyncNotification
		if decoder.Unmarshal(j.payload, &n) != nil || n.SyncType == nil || j.created <= 0 || j.created > time.Now().Unix() {
			report.Invalid++
			continue
		}
		if n.InitialHistBootstrapInlinePayload == nil && n.GetDirectPath() != "" {
			report.References++
			continue
		}
		if n.GetDirectPath() != "" || len(n.InitialHistBootstrapInlinePayload) == 0 {
			report.Invalid++
			continue
		}
		blob, size, err := storage.DecodeHistoryBlob(n.InitialHistBootstrapInlinePayload, min(budget, 16<<20))
		budget -= size
		if errors.Is(err, storage.ErrHistoryBudget) {
			return empty, auditRefused
		}
		if err != nil || int32(blob.GetSyncType()) != int32(n.GetSyncType()) {
			report.Invalid++
			continue
		}
		report.Inline++
		for _, conv := range blob.GetConversations() {
			jid, err := types.ParseJID(conv.GetID())
			if err != nil || jid.User == "" || jid.String() != conv.GetID() ||
				(jid.Server != types.DefaultUserServer && jid.Server != types.LegacyUserServer && jid.Server != types.HiddenUserServer && jid.Server != types.GroupServer) {
				report.ExcludedChats++
				continue
			}
			for _, entry := range conv.GetMessages() {
				report.Entries++
				if report.Entries > 100000 || ctx.Err() != nil {
					return empty, auditRefused
				}
				m := entry.GetMessage()
				k := m.GetKey()
				id := k.GetID()
				if len(id) == 0 || len(id) > 128 || k.FromMe == nil || k.GetRemoteJID() != conv.GetID() || m.GetMessageTimestamp() == 0 || m.GetMessageTimestamp() > uint64(j.created) {
					report.Unverified++
					continue
				}
				if seen[id] {
					report.Duplicates++
					continue
				}
				seen[id] = true
				if len(m.GetReactions()) > 0 {
					report.FirstSeenWithSyncedReactions++
				}
				var present bool
				if err := lookup.QueryRowContext(ctx, id).Scan(&present); err != nil {
					return empty, auditRefused
				}
				if present {
					report.Present++
				} else {
					report.Absent++
				}
			}
		}
	}
	return report, nil
}
