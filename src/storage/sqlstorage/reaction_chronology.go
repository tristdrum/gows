package sqlstorage

import (
	"context"
	"database/sql"
	"encoding/json"

	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

const (
	maxReactionNotificationBytes = 2 << 20
	maxReactionQueueBytes        = 8 << 20
)

type reactionChronology struct {
	first, latest int64
	unsettled     bool
}

// Read jobs in the same snapshot as the messages. A job's registration
// time has only second precision. Never include the registration second itself.
// Keep the existing storage gap (already exclusive) even after other faults.
func (s SqlMessageStore) readReactionChronology(ctx context.Context, tx *sqlx.Tx) (reactionChronology, error) {
	unknown := reactionChronology{unsettled: true}
	// Validate the whole queue in SQL before transferring or decoding any
	// notification. The same snapshot protects the following payload read.
	// SQLite may contain values of the wrong storage class even in BYTEA.
	byteLength := "length(notification)"
	if tx.DriverName() != "postgres" {
		byteLength = "CASE WHEN typeof(notification)='blob' THEN length(notification) ELSE 0 END"
	}
	var raw string
	var writing bool
	var jobCount int
	if err := tx.QueryRowContext(ctx, `SELECT data,EXISTS(SELECT 1 FROM gows_maintenance_writes),
		(SELECT CASE WHEN COUNT(*)>$1 OR MIN(n)<1 OR MAX(n)>$2 OR SUM(n)>$3 THEN -1 ELSE COUNT(*) END
			FROM (SELECT `+byteLength+` AS n FROM gows_maintenance_history_jobs
			      WHERE stored<>TRUE LIMIT $4) sizes)
		FROM gows_maintenance_state WHERE id=1`,
		maintenanceMaxJobs, maxReactionNotificationBytes, maxReactionQueueBytes, maintenanceMaxJobs+1).Scan(&raw, &writing, &jobCount); err != nil {
		return unknown, err
	}
	var state maintenanceState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return unknown, err
	}
	now := time.Now().Unix()
	const earliest = 1230768000 // 2009-01-01 UTC. Earlier registrations cannot be WhatsApp history.
	gap := state.reactionGapBefore()
	if !state.Connected || !state.Offline || state.Pending != 0 || writing || jobCount < 0 ||
		gap != 0 && (gap < earliest || gap > now+1) {
		return unknown, nil
	}
	// Preserve the existing tolerance for small provider clock skew on
	// legacy gaps. A job exemption always needs an already elapsed second.
	chronology := reactionChronology{first: gap, latest: now + 60}
	if jobCount == 0 {
		return chronology, nil
	}
	// Attempts beyond the worker's five tries or an already acknowledged
	// unstored job contradict its state machine. Neither can prove a cutoff.
	rows, err := tx.QueryContext(ctx, `SELECT CASE WHEN stored=FALSE AND acked=FALSE AND TRIM(id)<>''
		AND attempts=5 AND last_error='history_store_failed'
		AND created BETWEEN $1 AND $2 AND created=CAST(created AS BIGINT) THEN created ELSE 0 END,
		notification FROM gows_maintenance_history_jobs WHERE stored<>TRUE LIMIT $3`, earliest, now, jobCount)
	if err != nil {
		return unknown, err
	}
	defer rows.Close()
	budget := 32 << 20
	for rows.Next() {
		var created int64
		var notification sql.RawBytes
		if err := rows.Scan(&created, &notification); err != nil {
			return unknown, err
		}
		first := s.clocks.boundary(notification, created, &budget)
		if created == 0 || first == 0 {
			return unknown, nil
		}
		chronology.first = max(chronology.first, first)
		chronology.latest = now
	}
	return chronology, rows.Err()
}

func (c reactionChronology) covers(t *reactionTarget, aliases indexAliases) bool {
	if c.first == 0 {
		return true
	}
	second := t.original.Info.Timestamp.Unix()
	return !t.timeConflict && second >= c.first && second <= c.latest && aliases.validReactionOriginalTime(t.original)
}

func (a indexAliases) validReactionOriginalTime(m *storage.StoredMessage) bool {
	i := m.Info
	if i.Timestamp.Unix() <= 0 || i.Edit != types.EditAttributeEmpty || m.NewsletterMeta != nil || m.IsEdit != (m.MinEdit != nil) {
		return false
	}
	if e := m.MinEdit; e != nil && (e.Version != 1 || e.OriginalTimestampMS != i.Timestamp.UnixMilli() || e.EditedAtMS < e.OriginalTimestampMS) {
		return false
	}
	if hasReactionEditFrame(m) {
		return false
	}
	// Live messages have no SourceWebMsg. For a history record, check the
	// actual provider key separately: ParseWebMessage can take chat from the
	// enclosing conversation and substitute a protocol's target for Info.ID.
	src := m.SourceWebMsg
	if src == nil {
		return true
	}
	k := src.GetKey()
	if k == nil || k.GetID() != i.ID || k.FromMe == nil || k.GetFromMe() != i.IsFromMe ||
		src.GetMessageTimestamp() != uint64(i.Timestamp.Unix()) ||
		a.identity(k.GetRemoteJID()) != a.identity(i.Chat.String()) {
		return false
	}
	if i.IsGroup && !i.IsFromMe && k.GetParticipant() == "" && src.GetParticipant() == "" {
		return false
	}
	for _, participant := range []string{k.GetParticipant(), src.GetParticipant(), src.GetOriginalSelfAuthorUserJIDString()} {
		if participant != "" && a.identity(participant) != a.identity(i.Sender.String()) {
			return false
		}
	}
	return true
}

func hasReactionEditFrame(m *storage.StoredMessage) bool {
	for _, content := range []*waE2E.Message{m.Message.Message, m.RawMessage, m.SourceWebMsg.GetMessage()} {
		if edit, err := editProtocol(content); err != nil || edit != nil {
			return true
		}
	}
	return false
}

// A duplicate may replace ordinary content but conflicting send times can
// never prove freshness. Keep one private bit in the same CAS, including
// across another replay, a normalised edit or a status-only write.
func conflictingReactionTimes(current, incoming *storage.StoredMessage) bool {
	if !current.IsReal || !incoming.IsReal {
		return false
	}
	a := (indexAliases{}).withSourceAliases(current, nil).withSourceAliases(incoming, nil)
	return current.Info.Timestamp.Unix() != incoming.Info.Timestamp.Unix() ||
		!a.validReactionOriginalTime(current) || !a.validReactionOriginalTime(incoming)
}
