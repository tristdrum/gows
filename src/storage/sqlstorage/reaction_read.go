package sqlstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow/types"
)

var _ storage.ReactionReader = (*SqlMessageStore)(nil)

const reactionBatchSize = 100

// Only the unwrapped event Message is authoritative. RawMessage and the
// source web payload can duplicate it or contain unrelated quoted messages.
func reactionTargetExpr(dialect string) string {
	if dialect == "postgres" {
		return "gows_reaction_target_v1(data)"
	}
	return `CASE WHEN json_valid(data) THEN COALESCE(
		json_extract(data,'$.Message.reactionMessage.key.ID'),
		json_extract(data,'$.Message.encReactionMessage.targetMessageKey.ID')) END`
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
	_, err := c.db.Exec(`CREATE INDEX IF NOT EXISTS gows_reaction_target_idx ON gows_messages ((` + reactionTargetExpr(c.dialect) + `)) WHERE is_real=false`)
	return err
}

type reactionTarget struct {
	original *storage.StoredMessage
	evidence []reactionEvidence
	overflow bool
}

func (s SqlMessageStore) AddReactionSummaries(ctx context.Context, session storage.ReactionSession, messages []*storage.StoredMessage) error {
	for len(messages) > 0 {
		batch := messages[:min(len(messages), reactionBatchSize)]
		ids := make([]string, 0, len(batch))
		for _, m := range batch {
			ids = append(ids, m.Info.ID)
		}
		result, err := s.projectReactions(ctx, session, ids, types.EmptyJID, 0, 0)
		if err != nil {
			return err
		}
		for _, m := range batch {
			m.MinReactions = storage.UnavailableReactions()
			if r := result[m.Info.ID]; r != nil && r.Info.Chat == m.Info.Chat && r.Info.IsFromMe == m.Info.IsFromMe && r.Info.Sender == m.Info.Sender {
				m.MinReactions = r.MinReactions
			}
		}
		messages = messages[len(batch):]
	}
	return nil
}

func (s SqlMessageStore) GetMessageReactions(ctx context.Context, session storage.ReactionSession, jid types.JID, id string, offset, limit int) (*storage.StoredMessage, error) {
	if id == "" || jid.IsEmpty() || offset < 0 || limit < 1 || limit > 100 {
		return nil, storage.ErrNotFound
	}
	result, err := s.projectReactions(ctx, session, []string{id}, jid, offset, limit)
	if err != nil {
		return nil, err
	}
	if result[id] == nil {
		return nil, storage.ErrNotFound
	}
	return result[id], nil
}

func (s SqlMessageStore) projectReactions(ctx context.Context, session storage.ReactionSession, ids []string, chat types.JID, offset, limit int) (map[string]*storage.StoredMessage, error) {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.db.DriverName() == "postgres" {
		opts.Isolation = sql.LevelRepeatableRead
	}
	tx, err := s.db.BeginTxx(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if session.CheckMaintenance {
		var raw string
		var pendingHistory bool
		if err := tx.QueryRowContext(ctx, `SELECT data, EXISTS(SELECT 1 FROM gows_maintenance_history_jobs WHERE stored=false)
			FROM gows_maintenance_state WHERE id=1`).Scan(&raw, &pendingHistory); err != nil {
			return nil, err
		}
		var state maintenanceState
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			return nil, err
		}
		// A read must use the same SQL snapshot as the persistence ledger.
		// Registration precedes async writes, including linked-device history.
		session.Unsettled = session.Unsettled || !state.Connected || !state.Offline || state.Pending > 0 || pendingHistory ||
			state.Fault == "storage_interrupted" || state.Fault == "storage_failed"
	}
	targets, err := readReactionTargets(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	if err = readReactionEvents(ctx, tx, ids, targets); err != nil {
		return nil, err
	}
	aliases, err := reactionAliases(ctx, tx, session, chat, targets)
	if err != nil {
		return nil, err
	}
	result := make(map[string]*storage.StoredMessage, len(targets))
	for id, t := range targets {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		source := aliases.withSourceAliases(t.original, nil)
		if !source.eligible(session, t.original, chat) {
			continue
		}
		actors := source.withSourceAliases(nil, t.evidence)
		t.original.MinReactions = actors.summary(session, t, offset, limit)
		if limit > 0 {
			if err := readReactionNames(ctx, tx, session.Owner, t.original.MinReactions.Actors); err != nil {
				return nil, err
			}
		}
		result[id] = t.original
	}
	return result, tx.Commit()
}

func readReactionTargets(ctx context.Context, tx *sqlx.Tx, ids []string) (map[string]*reactionTarget, error) {
	expr, args := buildInExpression("id", ids)
	rows, err := tx.QueryContext(ctx, tx.Rebind(`SELECT id,jid,from_me,data FROM gows_messages WHERE is_real=true AND jid<>'status@broadcast' AND `+expr), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	targets := make(map[string]*reactionTarget, len(ids))
	for rows.Next() {
		var id, jid string
		var mine bool
		var data []byte
		if err := rows.Scan(&id, &jid, &mine, &data); err != nil {
			return nil, err
		}
		m := new(storage.StoredMessage)
		if err := messageMapper.Unmarshal(data, m); err != nil {
			return nil, errors.New("invalid original reaction source")
		}
		if m.Info.ID != id || m.Info.Chat.String() != jid || m.Info.IsFromMe != mine {
			continue
		}
		records, err := retainedReactions(data)
		if err != nil {
			return nil, err
		}
		records = append(records, syncedEvidence(m)...)
		targets[id] = &reactionTarget{original: m, evidence: records, overflow: len(records) > maxReactionEvidence}
	}
	return targets, rows.Err()
}

func reactionEventsQuery(dialect string, ids []string) (string, []any) {
	target := reactionTargetExpr(dialect)
	expr, args := buildInExpression(target, ids)
	return fmt.Sprintf("SELECT %s,id,jid,from_me,data FROM gows_messages WHERE is_real=false AND %s LIMIT %d", target, expr, maxReactionEvidence+1), args
}

func readReactionEvents(ctx context.Context, tx *sqlx.Tx, ids []string, targets map[string]*reactionTarget) error {
	query, args := reactionEventsQuery(tx.DriverName(), ids)
	rows, err := tx.QueryContext(ctx, tx.Rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		if count > maxReactionEvidence {
			// No ordering assumptions about an incomplete scan. A discarded
			// record could be the newest removal for any actor in the batch.
			for _, t := range targets {
				t.overflow = true
			}
			return nil
		}
		var target, id, jid string
		var mine bool
		var data []byte
		if err := rows.Scan(&target, &id, &jid, &mine, &data); err != nil {
			return err
		}
		t := targets[target]
		if t == nil || t.overflow {
			continue
		}
		var m storage.StoredMessage
		if messageMapper.Unmarshal(data, &m) != nil || m.Info.ID != id || m.Info.Chat.String() != jid || m.Info.IsFromMe != mine || id == target {
			t.evidence = append(t.evidence, reactionEvidence{Unknown: true})
			continue
		}
		t.evidence = append(t.evidence, standaloneEvidence(&m, target))
	}
	return rows.Err()
}

// Contact names are a local display aid, independent of the provider revision.
// Look up only the verified actors on this page in the linked device's book.
func readReactionNames(ctx context.Context, tx *sqlx.Tx, owner types.JID, actors []storage.ReactionActor) error {
	if len(actors) == 0 {
		return nil
	}
	ids := make([]string, len(actors))
	for i, a := range actors {
		ids[i] = a.ActorID
	}
	expr, args := buildInExpression("their_jid", ids)
	rows, err := tx.QueryContext(ctx, tx.Rebind(`SELECT their_jid,COALESCE(NULLIF(full_name,''),NULLIF(push_name,''),first_name,'')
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
