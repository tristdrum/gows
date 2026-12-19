package sqlstorage

import (
	"context"
	"errors"
	"strings"

	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
)

// Old readers need the broad storage_gap_before even for a scoped failure.
// Old writers drop this proof when rewriting the ledger. Without a matching
// proof, including after a downgrade, trust only the conservative legacy gap.
type reactionGap struct {
	Version int    `json:"version"`
	Broad   int64  `json:"broad"`
	Before  *int64 `json:"before"`
}

func (s maintenanceState) unregisteredHistory() bool {
	return s.Fault == "history_queue_full" || s.Fault == "history_registration_failed"
}

func (s maintenanceState) validReactionGap() bool {
	p := s.ReactionGap
	return p != nil && p.Version == 1 && p.Broad > 0 && p.Broad == s.StorageGapBefore &&
		p.Before != nil && *p.Before >= 0 && *p.Before <= p.Broad
}

func (s *maintenanceState) bindReactionGap(before int64) {
	s.ReactionGap = &reactionGap{Version: 1, Broad: s.StorageGapBefore, Before: &before}
}

// Legacy registration failures updated Since but not storage_gap_before.
// Capture that cutoff once, even over an older gap. Pruning can advance the
// voice tracking floor without representing another lost notification.
func (s *maintenanceState) preserveLegacyGap() {
	if s.unregisteredHistory() {
		if !s.validReactionGap() || *s.ReactionGap.Before != s.StorageGapBefore {
			s.StorageGapBefore = max(s.StorageGapBefore, s.Since)
			s.bindReactionGap(s.StorageGapBefore)
		}
	} else if s.StorageGapBefore == 0 && (s.Fault == "storage_failed" || s.Fault == "storage_interrupted") {
		s.StorageGapBefore = s.Since
		s.ReactionGap = nil
	}
}

func (s maintenanceState) reactionGapBefore() int64 {
	s.preserveLegacyGap()
	if s.StorageGapBefore == 0 && (s.unregisteredHistory() || s.Fault == "storage_failed" || s.Fault == "storage_interrupted") {
		return -1
	}
	if s.validReactionGap() && s.Fault != "storage_interrupted" {
		return *s.ReactionGap.Before
	}
	return s.StorageGapBefore
}

func (s *maintenanceState) recordScopedFault() {
	before := s.reactionGapBefore()
	s.recordFault("storage_failed")
	s.bindReactionGap(before)
}

// ErrMetadataWrite is only for malformed contact data or ancillary work after
// successful persistence. A failed deletion is never ancillary.
var ErrMetadataWrite = errors.New("maintenance metadata write failed")

// Message IDs are the primary keys in this session. Keep only the affected
// ID, never a body, actor, reaction value, chat or error text. Mixed events
// or unverifiable targets retain the broad barrier.
func reactionFaultTarget(msg *events.Message, edit *waE2E.ProtocolMessage) string {
	if msg == nil {
		return ""
	}
	m := msg.Message
	r, enc, protocol := m.GetReactionMessage(), m.GetEncReactionMessage(), m.GetProtocolMessage()
	synced := len(msg.SourceWebMsg.GetReactions()) > 0 || len(msg.SourceWebMsg.GetMessageAddOns()) > 0
	if r != nil || enc != nil {
		if r != nil && enc != nil || synced || edit != nil || protocol != nil || storage.IsRealMessage(msg) {
			return ""
		}
		return reactionTargetID(&storage.StoredMessage{Message: msg})
	}
	if protocol != nil && protocol.GetType() == waE2E.ProtocolMessage_REVOKE {
		if synced || edit != nil || storage.IsRealMessage(msg) {
			return ""
		}
		return protocol.GetKey().GetID()
	}
	id := msg.Info.ID
	if edit != nil {
		id = edit.GetKey().GetID()
	} else if !synced && !storage.IsRealMessage(msg) {
		return ""
	}
	if synced && msg.SourceWebMsg.GetKey().GetID() != id {
		return ""
	}
	return id
}

func recordWriteFailure(ctx context.Context, tx *sqlx.Tx, s *maintenanceState, target string, err error) error {
	switch {
	case err == ErrMetadataWrite:
		s.recordScopedFault()
	case target == "" || len(target) > 128 || strings.ContainsRune(target, 0) || strings.TrimSpace(target) != target:
		s.recordFault("storage_failed")
	default:
		if _, err := tx.ExecContext(ctx, `INSERT INTO gows_reaction_faults(id) VALUES($1) ON CONFLICT(id) DO NOTHING`, target); err != nil {
			return err
		}
		s.recordScopedFault()
	}
	return nil
}

// FailMessage is only for live events rejected before write registration.
// The history worker owns its own batch failure and retry state.
func (h *SQLMaintenanceHistoryStore) FailMessage(ctx context.Context, msg *events.Message) error {
	var target string
	if msg != nil {
		if edit, err := decodeMessageEdit(&storage.StoredMessage{Message: msg}); err == nil {
			target = reactionFaultTarget(msg, edit)
		}
	}
	return h.change(ctx, func(tx *sqlx.Tx, s *maintenanceState) error {
		return recordWriteFailure(ctx, tx, s, target, nil)
	})
}

// Look up original and action IDs together, after the shared evidence
// limit has been applied. A snapshot may be the only copy of an action.
func readReactionFaults(ctx context.Context, tx *sqlx.Tx, targets map[string]*reactionTarget) error {
	affected := make(map[string]bool)
	legacy := false
	for id, t := range targets {
		affected[id] = false
		for i := range t.evidence {
			e := &t.evidence[i]
			if e.Unknown {
				continue
			}
			if e.ActionID == "" {
				legacy = true
			} else if !validReactionActionID(e.ActionID, id) {
				e.Unknown = true
			} else {
				affected[e.ActionID] = false
			}
		}
	}
	// Old private snapshots did not retain the action ID. They cannot
	// disprove a match once the session has any revoked or failed IDs.
	if legacy {
		var risk bool
		if err := tx.GetContext(ctx, &risk, `SELECT EXISTS(SELECT 1 FROM gows_reaction_revoked)
			OR EXISTS(SELECT 1 FROM gows_reaction_faults)`); err != nil {
			return err
		}
		affected[""] = risk
	}
	ids := make([]string, 0, len(affected))
	for id := range affected {
		if id != "" {
			ids = append(ids, id)
		}
	}
	for len(ids) > 0 {
		n := min(500, len(ids))
		values := strings.TrimSuffix(strings.Repeat("(?),", n), ",")
		args := make([]any, n)
		for i, id := range ids[:n] {
			args[i] = id
		}
		query := "WITH wanted(id) AS (VALUES " + values + ") SELECT id FROM wanted WHERE " +
			"EXISTS(SELECT 1 FROM gows_reaction_faults f WHERE f.id=wanted.id) OR " + reactionRevokedSQL("wanted.id")
		var blocked []string
		if err := tx.SelectContext(ctx, &blocked, tx.Rebind(query), args...); err != nil {
			return err
		}
		for _, id := range blocked {
			affected[id] = true
		}
		ids = ids[n:]
	}
	for id, t := range targets {
		if affected[id] {
			// Without a reliable actor the entire target is uncertain. A
			// physical deletion must not revive an earlier peer reaction.
			t.unsettled = true
			t.evidence = nil
			continue
		}
		for i := range t.evidence {
			e := &t.evidence[i]
			if affected[e.ActionID] {
				e.Unknown = true
			}
		}
	}
	return nil
}
