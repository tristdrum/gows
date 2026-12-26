package sqlstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow/types"
)

var _ storage.ReactionReader = (*SqlMessageStore)(nil)

// Only the unwrapped event Message is authoritative. RawMessage and the
// source web payload can duplicate it or contain unrelated quoted messages.
func reactionTargetExpr(dialect string) string {
	return reactionTargetColumn(dialect, "data")
}

// column is either the indexed payload or OLD.data in the deletion trigger.
func reactionTargetColumn(dialect, column string) string {
	if dialect == "postgres" {
		return "gows_reaction_target_v1(" + column + ")"
	}
	return fmt.Sprintf(`CASE WHEN json_valid(%[1]s) THEN COALESCE(
		json_extract(%[1]s,'$.Message.reactionMessage.key.ID'),
		json_extract(%[1]s,'$.Message.encReactionMessage.targetMessageKey.ID')) END`, column)
}

// An additive expression index also covers retained actions. Do not advance
// the migration version: the previous image must still open and write the DB.
func (c *GContainer) installReactionIndex() error {
	if c.dialect == "postgres" {
		// PostgreSQL 15 has no IS JSON predicate. A malformed historical
		// non-message must neither block startup nor break future writes.
		_, err := c.db.Exec(`CREATE OR REPLACE FUNCTION gows_reaction_target_v1(payload text)
			RETURNS text LANGUAGE plpgsql IMMUTABLE STRICT AS $$
			DECLARE doc json; target text;
			BEGIN
				doc:=payload::json;
				target:=COALESCE(doc#>>'{Message,reactionMessage,key,ID}',doc#>>'{Message,encReactionMessage,targetMessageKey,ID}');
				IF length(target)<=128 THEN RETURN target; END IF;
				RETURN NULL;
			EXCEPTION WHEN data_exception THEN RETURN NULL;
			END; $$`)
		if err != nil {
			return err
		}
	}
	// Migration 003 marked pre-existing rows real. The reaction's own
	// structural key must be indexed independently of that legacy bit.
	expr := reactionTargetExpr(c.dialect)
	_, err := c.db.Exec(`CREATE INDEX IF NOT EXISTS gows_reaction_frame_target_idx ON gows_messages ((` + expr + `)) WHERE (` + expr + `) IS NOT NULL`)
	return err
}

type reactionTarget struct {
	original     *storage.StoredMessage
	evidence     []reactionEvidence
	overflow     bool
	unsettled    bool
	timeConflict bool
}

type reactionRead struct {
	filters storage.MessageFilter
	sorts   []storage.Sort
	page    storage.Pagination
	merge   bool
	// Detail reads select one exact original and paginate only the actors.
	id            string
	chat          types.JID
	offset, limit int
}

func (s SqlMessageStore) GetMessagesWithReactions(ctx context.Context, session storage.ReactionSession, filters storage.MessageFilter, order storage.Sort, page storage.Pagination, merge bool) ([]*storage.StoredMessage, error) {
	if page.Limit < 1 || page.Limit > storage.MaxReactionPage {
		return nil, errors.New("reaction history requires a limit of 1 to 100")
	}
	return s.projectReactions(ctx, session, reactionRead{filters: filters, sorts: []storage.Sort{order}, page: page, merge: merge})
}

func (s SqlMessageStore) GetMessageReactions(ctx context.Context, session storage.ReactionSession, jid types.JID, id string, offset, limit int) (*storage.StoredMessage, error) {
	if id == "" || jid.IsEmpty() || offset < 0 || limit < 1 || limit > storage.MaxReactionPage {
		return nil, storage.ErrNotFound
	}
	result, err := s.projectReactions(ctx, session, reactionRead{id: id, chat: jid, offset: offset, limit: limit})
	if err != nil {
		return nil, err
	}
	if len(result) != 1 || result[0].MinReactions.ReactionDetails == nil {
		return nil, storage.ErrNotFound
	}
	return result[0], nil
}

func (s SqlMessageStore) projectReactions(ctx context.Context, session storage.ReactionSession, req reactionRead) ([]*storage.StoredMessage, error) {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.db.DriverName() == "postgres" {
		opts.Isolation = sql.LevelRepeatableRead
	}
	tx, err := s.db.BeginTxx(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var chronology reactionChronology
	if session.CheckMaintenance {
		chronology, err = s.readReactionChronology(ctx, tx)
		if err != nil {
			return nil, err
		}
		session.Unsettled = session.Unsettled || chronology.unsettled
	}
	remaining := maxReactionEvidence
	result, targets, err := s.readReactionTargets(ctx, tx, req, &remaining, session.CheckMaintenance)
	if err != nil {
		return nil, err
	}
	if err = requireOrdinaryReactionGroups(ctx, tx, targets); err != nil {
		return nil, err
	}
	if err = readReactionEvents(ctx, tx, targets, remaining); err != nil {
		return nil, err
	}
	if session.CheckMaintenance {
		if err = readReactionFaults(ctx, tx, targets); err != nil {
			return nil, err
		}
	}
	aliases, err := reactionAliases(ctx, tx, session, req.chat, targets)
	if err != nil {
		return nil, err
	}
	for _, t := range targets {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		source := aliases.withSourceAliases(t.original, nil)
		if !source.eligible(session, t.original, req.chat) {
			t.original.MinReactions = storage.UnavailableReactions()
			continue
		}
		actors := source.withSourceAliases(nil, t.evidence)
		current := session
		current.Unsettled = current.Unsettled || t.unsettled || !chronology.covers(t, source)
		t.original.MinReactions = actors.summary(current, t, req.offset, req.limit)
		if req.limit > 0 {
			if err := readReactionNames(ctx, tx, session.Owner, t.original.MinReactions.Actors); err != nil {
				return nil, err
			}
		}
	}
	return result, tx.Commit()
}

// Both the legacy activity tombstone and a durable revoke override a
// replayed row. Only pass the message-ID column of a package-owned query.
func reactionRevokedSQL(id string) string {
	return "EXISTS(SELECT 1 FROM gows_maintenance_activity a WHERE a.id=" + id + " AND a.deleted=TRUE) OR " +
		"EXISTS(SELECT 1 FROM gows_reaction_revoked r WHERE r.id=" + id + ")"
}

// Read originals, their indexed identity and private reaction evidence once.
// Keep page order separately from the verified targets eligible for projection.
func (s SqlMessageStore) readReactionTargets(ctx context.Context, tx *sqlx.Tx, req reactionRead, remaining *int, checkMaintenance bool) ([]*storage.StoredMessage, map[string]*reactionTarget, error) {
	conditions, err := s.messageConditions(ctx, tx, req.filters, req.merge)
	if err != nil {
		return nil, nil, err
	}
	if req.id != "" {
		conditions = append(conditions, sq.Eq{"id": req.id})
	}
	// An older writer could replace both the indexed and serialized time.
	// The activity ledger never proves reaction coverage, but a retained
	// first observation can disprove the time of a replay.
	firstSeen := "NULL AS first_seen_second"
	if checkMaintenance {
		// Exclude revoked bodies before applying page bounds or decoding.
		conditions = append(conditions, sq.Expr("NOT ("+reactionRevokedSQL("gows_messages.id")+")"))
		firstSeen = `CASE WHEN EXISTS(SELECT 1 FROM gows_reaction_clock_conflicts c WHERE c.id=gows_messages.id)
			THEN 0 ELSE (SELECT a.timestamp FROM gows_maintenance_activity a WHERE a.id=gows_messages.id)
			END AS first_seen_second`
	}
	query, args, err := pageQuery(sq.Select("id", "jid", "from_me", "timestamp", firstSeen, "data").From(s.table.Name).Where(sq.And(conditions)), req.page, req.sorts)
	if err != nil {
		return nil, nil, err
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var result []*storage.StoredMessage
	targets := make(map[string]*reactionTarget)
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		var id, jid string
		var mine bool
		var indexed time.Time
		var observed sql.NullInt64
		var data sql.RawBytes
		if err := rows.Scan(&id, &jid, &mine, &indexed, &observed, &data); err != nil {
			return nil, nil, err
		}
		m := new(storage.StoredMessage)
		target := &reactionTarget{original: m}
		var history *reactionHistory
		if *remaining >= 0 {
			history = &reactionHistory{limit: *remaining}
		}
		if err := messageMapper.unmarshal(data, m, history); err != nil {
			return nil, nil, errors.New("invalid original reaction source")
		}
		result = append(result, m)
		if m.Info.ID != id || m.Info.Chat.String() != jid || m.Info.IsFromMe != mine {
			m.MinReactions = storage.UnavailableReactions()
			continue
		}
		second := m.Info.Timestamp.Unix()
		// PostgreSQL indexes the original wall clock without its offset.
		// Retain the existing unread projection. Compare the stored local
		// components and use the provider timestamp for chronology.
		indexSecond := second
		if s.db.DriverName() == "postgres" {
			_, offset := m.Info.Timestamp.Zone()
			indexSecond += int64(offset)
		}
		target.timeConflict = indexed.Unix() != indexSecond || observed.Valid && observed.Int64 != second || history != nil && history.timeConflict
		if history != nil && history.overflow {
			*remaining = -1
		} else if history != nil {
			synced, overflow := limitedSyncedEvidence(m, *remaining-len(history.records))
			if overflow {
				*remaining = -1
			} else {
				target.evidence = append(history.records, synced...)
				*remaining -= len(target.evidence)
			}
		}
		targets[id] = target
	}
	return result, targets, rows.Err()
}

func reactionEventsQuery(dialect string, ids []string, remaining int) (string, []any) {
	target := reactionTargetExpr(dialect)
	expr, args := buildInExpression(target, ids)
	return fmt.Sprintf("SELECT %s,id,jid,from_me,data FROM gows_messages WHERE (%s) IS NOT NULL AND %s LIMIT %d", target, target, expr, remaining+1), args
}

// The budget applies to the whole page, including embedded evidence. Never
// publish a positive count from a truncated batch: a missing action may remove it.
func readReactionEvents(ctx context.Context, tx *sqlx.Tx, targets map[string]*reactionTarget, remaining int) error {
	if len(targets) == 0 {
		return nil
	}
	saturate := func() {
		for _, t := range targets {
			t.overflow = true
			t.evidence = nil
		}
	}
	if remaining < 0 {
		saturate()
		return nil
	}
	ids := make([]string, 0, len(targets))
	for id := range targets {
		ids = append(ids, id)
	}
	query, args := reactionEventsQuery(tx.DriverName(), ids, remaining)
	rows, err := tx.QueryContext(ctx, tx.Rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if remaining == 0 {
			saturate()
			return nil
		}
		remaining--
		var target, id, jid string
		var mine bool
		var data sql.RawBytes
		if err := rows.Scan(&target, &id, &jid, &mine, &data); err != nil {
			return err
		}
		t := targets[target]
		if t == nil {
			continue
		}
		var m storage.StoredMessage
		if messageMapper.Unmarshal(data, &m) != nil || m.Info.ID != id || m.Info.Chat.String() != jid || m.Info.IsFromMe != mine || id == target || storage.IsRealMessage(m.Message) {
			t.evidence = append(t.evidence, reactionEvidence{Unknown: true})
			continue
		}
		t.evidence = append(t.evidence, standaloneEvidence(&m, target))
	}
	return rows.Err()
}

// chats:read may expose provider push names only. Keep the reaction's own
// display name first and never read the user's private address-book labels.
func readReactionNames(ctx context.Context, tx *sqlx.Tx, owner types.JID, actors []storage.ReactionActor) error {
	ids := make([]string, 0, len(actors))
	for _, a := range actors {
		if a.Name == nil {
			ids = append(ids, a.ActorID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	expr, args := buildInExpression("their_jid", ids)
	rows, err := tx.QueryContext(ctx, tx.Rebind(`SELECT their_jid,COALESCE(push_name,'')
		FROM whatsmeow_contacts WHERE `+expr+" AND our_jid=?"), append(args, owner.String())...)
	if err != nil {
		return err
	}
	defer rows.Close()
	names := make(map[string]string)
	for rows.Next() {
		var id, name string
		if err = rows.Scan(&id, &name); err != nil {
			return err
		}
		names[id] = name
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for i, a := range actors {
		if name := names[a.ActorID]; name != "" {
			actors[i].Name = &name
		}
	}
	return nil
}

// Positive evidence requires the matching cached group and both flags.
// A missing row can indicate a group we left or disabled group storage.
// WhatsMeow identifies community announcements only when both flags are true.
func requireOrdinaryReactionGroups(ctx context.Context, tx *sqlx.Tx, targets map[string]*reactionTarget) error {
	groups := make(map[string][]string)
	for id, t := range targets {
		if i := t.original.Info; i.IsGroup {
			groups[i.Chat.String()] = append(groups[i.Chat.String()], id)
		}
	}
	if len(groups) == 0 {
		return nil
	}
	jids := make([]string, 0, len(groups))
	for jid := range groups {
		jids = append(jids, jid)
	}
	expr, args := buildInExpression("id", jids)
	rows, err := tx.QueryContext(ctx, tx.Rebind("SELECT id,data FROM gows_groups WHERE "+expr), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var raw []byte
		if err = rows.Scan(&id, &raw); err != nil {
			return err
		}
		var info struct {
			JID                           string
			IsAnnounce, IsDefaultSubGroup *bool
		}
		if json.Unmarshal(raw, &info) == nil && info.JID == id &&
			info.IsAnnounce != nil && info.IsDefaultSubGroup != nil &&
			!(*info.IsAnnounce && *info.IsDefaultSubGroup) {
			delete(groups, id)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, unverified := range groups {
		for _, id := range unverified {
			targets[id].original.MinReactions = storage.UnavailableReactions()
			delete(targets, id)
		}
	}
	return nil
}
