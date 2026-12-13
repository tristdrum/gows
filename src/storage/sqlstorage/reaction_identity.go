package sqlstorage

import (
	"context"
	"maps"
	"strings"

	"github.com/devlikeapro/gows/storage"
	"github.com/jmoiron/sqlx"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

func reactionAliases(ctx context.Context, tx *sqlx.Tx, session storage.ReactionSession, chat types.JID, targets map[string]*reactionTarget) (indexAliases, error) {
	aliases := make(indexAliases)
	wanted := make(map[string]bool)
	collect := func(j string) {
		if strings.HasSuffix(j, "@lid") {
			if k, err := types.ParseJID(j); err == nil && k.User != "" {
				wanted[k.User] = true
			}
		}
	}
	collect(chat.String())
	for _, t := range targets {
		i := t.original.Info
		collect(i.Chat.String())
		collect(i.Sender.String())
		collect(i.SenderAlt.String())
		collect(i.RecipientAlt.String())
		if t.overflow {
			continue
		}
		for _, e := range t.evidence {
			collect(e.Sender)
			collect(e.Alt)
			collect(e.Chat)
			collect(e.TargetChat)
			collect(e.Participant)
		}
	}
	lids := make([]string, 0, len(wanted))
	for k := range wanted {
		lids = append(lids, k)
	}
	for len(lids) > 0 {
		n := min(500, len(lids))
		expr, args := buildInExpression("lid", lids[:n])
		var rows []struct{ Lid, Pn string }
		if err := tx.SelectContext(ctx, &rows, tx.Rebind("SELECT lid,pn FROM whatsmeow_lid_map WHERE "+expr), args...); err != nil {
			return nil, err
		}
		for _, r := range rows {
			if reactionUser(types.NewJID(r.Pn, types.DefaultUserServer)) {
				aliases[r.Lid+"@lid"] = r.Pn + "@s.whatsapp.net"
			}
		}
		lids = lids[n:]
	}
	if !session.Owner.IsEmpty() && !session.LID.IsEmpty() {
		aliases[session.LID.ToNonAD().String()] = session.Owner.ToNonAD().String()
	}
	return aliases, nil
}

// WhatsMeow can supply an authenticated alternate before the device's LID
// map is populated. Scope that evidence to its own original. A reaction
// participant can never supply the proof for a requested chat alias.
func (a indexAliases) withSourceAliases(m *storage.StoredMessage, events []reactionEvidence) indexAliases {
	aliases := a
	cloned := false
	add := func(x, y types.JID) {
		if !reactionUser(x) || !reactionUser(y) || x.Server == y.Server {
			return
		}
		if x.Server == types.DefaultUserServer {
			x, y = y, x
		}
		lid, pn := x.ToNonAD().String(), y.ToNonAD().String()
		if aliases[lid] != "" {
			return
		}
		if !cloned {
			aliases = maps.Clone(a)
			cloned = true
		}
		aliases[lid] = pn
	}
	if m != nil {
		add(m.Info.Sender, m.Info.SenderAlt)
		if !m.Info.IsGroup && m.Info.IsFromMe {
			add(m.Info.Chat, m.Info.RecipientAlt)
		}
	}
	for _, e := range events {
		if e.Alt != "" {
			actor, err := types.ParseJID(e.Sender)
			alt, altErr := types.ParseJID(e.Alt)
			if err == nil && altErr == nil {
				add(actor, alt)
			}
		}
	}
	return aliases
}

func reactionUser(j types.JID) bool {
	return j.User != "" && strings.Trim(j.User, "0123456789") == "" && (j.Server == types.DefaultUserServer || j.Server == types.HiddenUserServer)
}

func (a indexAliases) identity(raw string) string {
	j, err := types.ParseJID(raw)
	if err != nil || strings.Count(raw, "@") != 1 || !reactionUser(j) && (j.User == "" || j.Server != types.GroupServer) {
		return ""
	}
	return a.canonical(j.ToNonAD().String())
}

func (a indexAliases) eligible(session storage.ReactionSession, m *storage.StoredMessage, requested types.JID) bool {
	i := m.Info
	if !reactionUser(session.Owner) || !reactionUser(i.Sender) || i.IsNewsletterStatus || i.IsGroup != (i.Chat.Server == types.GroupServer) ||
		!i.IsGroup && !reactionUser(i.Chat) || !i.BroadcastListOwner.IsEmpty() ||
		m.IsViewOnce || m.IsViewOnceV2 || m.IsViewOnceV2Extension || !storage.IsRealMessage(m.Message) {
		return false
	}
	msg := m.Message.Message
	for _, c := range []*waE2E.Message{msg, m.RawMessage, m.SourceWebMsg.GetMessage()} {
		if c.GetViewOnceMessage() != nil || c.GetViewOnceMessageV2() != nil || c.GetViewOnceMessageV2Extension() != nil ||
			c.GetImageMessage().GetViewOnce() || c.GetVideoMessage().GetViewOnce() || c.GetPtvMessage().GetViewOnce() || c.GetAudioMessage().GetViewOnce() {
			return false
		}
	}
	if msg.Conversation == nil && msg.ExtendedTextMessage == nil && msg.ImageMessage == nil && msg.VideoMessage == nil &&
		msg.AudioMessage == nil && msg.DocumentMessage == nil && msg.DocumentWithCaptionMessage == nil && msg.StickerMessage == nil && msg.PtvMessage == nil {
		return false
	}
	chat, sender, owner := a.identity(i.Chat.String()), a.identity(i.Sender.String()), a.identity(session.Owner.String())
	if chat == "" || sender == "" || owner == "" || (sender == owner) != i.IsFromMe || !i.IsGroup && !i.IsFromMe && sender != chat {
		return false
	}
	return requested.IsEmpty() || a.identity(requested.String()) == chat
}

// The nested FromMe is relative to the actor. Incoming direct reactions
// address our linked device. Group keys for someone else's message must
// identify the original participant, not the reacting participant.
func (a indexAliases) actor(session storage.ReactionSession, m *storage.StoredMessage, e reactionEvidence) (string, bool) {
	owner := a.identity(session.Owner.String())
	chat := a.identity(m.Info.Chat.String())
	sender := a.identity(m.Info.Sender.String())
	actor := a.identity(e.Sender)
	if actor == "" && e.Mine && e.Sender == "" {
		actor = owner
	}
	if actor == "" || strings.HasSuffix(actor, "@g.us") ||
		e.Mine != (actor == owner) || !m.Info.IsGroup && !e.Mine && actor != chat || a.identity(e.Chat) != chat {
		return "", false
	}
	if e.Unknown || e.At <= 0 || e.At > 9007199254740991 || len(e.Text) > 256 || strings.TrimSpace(e.Text) != e.Text {
		return actor, false
	}
	if e.HasTarget {
		remote := chat
		if !m.Info.IsGroup && !e.Mine {
			remote = owner
		}
		if a.identity(e.TargetChat) != remote || e.TargetMine != (sender == actor) ||
			m.Info.IsGroup && !e.TargetMine && e.Participant == "" ||
			e.Participant != "" && a.identity(e.Participant) != sender {
			return actor, false
		}
	}
	return actor, true
}
