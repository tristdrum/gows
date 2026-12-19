package gows

import (
	"context"
	"errors"
	"time"

	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// WhatsMeow's DownloadHistorySync writes aliases before returning the blob.
// Keep its authenticated media transport, but verify identities before the
// first history write. The offline audit never calls this method.
func (g *GoWS) downloadHistoryBlob(ctx context.Context, n *waE2E.HistorySyncNotification) (*waHistorySync.HistorySync, error) {
	data := n.InitialHistBootstrapInlinePayload
	if data == nil {
		var err error
		data, err = g.Download(ctx, n)
		if err != nil {
			return nil, errors.New("history download failed")
		}
	}
	blob, _, err := storage.DecodeHistoryBlob(data, 128<<20)
	if err != nil {
		return nil, err
	}
	if n.SyncType != nil && int32(n.GetSyncType()) != int32(blob.GetSyncType()) {
		return nil, errors.New("history type mismatch")
	}
	return blob, nil
}

func (g *GoWS) persistHistoryAuxiliary(ctx context.Context, blob *waHistorySync.HistorySync) error {
	if err := g.verifyHistoryMappings(ctx, blob.GetPhoneNumberToLidMappings()); err != nil {
		return err
	}
	// Retain the pinned client's independent device settings and message
	// secret handling on normal downloads, after mapping verification.
	if blob.GlobalSettings != nil {
		g.int.StoreGlobalSettings(ctx, blob.GlobalSettings)
	}
	if blob.CompanionMetaNonce != nil {
		g.int.StoreCompanionMetaNonce(ctx, blob.GetCompanionMetaNonce())
	}
	if blob.GetSyncType() != waHistorySync.HistorySync_PUSH_NAME && len(blob.GetConversations()) > 0 {
		g.int.StoreHistoricalMessageSecrets(ctx, blob.GetConversations())
	}
	if salt := blob.GetNctSalt(); len(salt) > 0 {
		if err := g.Store.NCTSalt.PutNCTSalt(ctx, salt); err != nil {
			return err
		}
	}
	for _, push := range blob.GetPushnames() {
		jid, err := types.ParseJID(push.GetID())
		if err != nil {
			return err
		}
		if _, _, err = g.Store.Contacts.PutPushName(ctx, jid, push.GetPushname()); err != nil {
			return err
		}
	}
	own := g.GetOwnId().ToNonAD()
	for _, conv := range blob.GetConversations() {
		chat, err := types.ParseJID(conv.GetID())
		if err != nil {
			return err
		}
		if !maintenanceOrdinaryJID(chat) || g.storageEventHandler.shouldIgnoreJID(chat) {
			continue
		}
		canonical, err := g.maintenanceCanonical(chat)
		if err != nil {
			return err
		}
		pn, err := types.ParseJID(canonical)
		if err != nil {
			return err
		}
		if conv.GetTcToken() != nil && pn.Server == types.DefaultUserServer {
			token := store.PrivacyToken{User: pn, Token: conv.GetTcToken(), Timestamp: time.Unix(int64(conv.GetTcTokenTimestamp()), 0), SenderTimestamp: time.Unix(int64(conv.GetTcTokenSenderTimestamp()), 0)}
			if err = g.Store.PrivacyTokens.PutPrivacyTokens(ctx, token); err != nil {
				return err
			}
		}
		secrets := []store.MessageSecretInsert{}
		for _, entry := range conv.GetMessages() {
			m := entry.GetMessage()
			if m.GetMessageSecret() == nil {
				continue
			}
			key := m.GetKey()
			sender := chat
			if key.GetFromMe() {
				sender = own
			} else if chat.Server == types.GroupServer {
				participant := key.GetParticipant()
				if participant == "" {
					participant = m.GetParticipant()
				}
				sender, err = types.ParseJID(participant)
				if err != nil {
					return err
				}
			}
			if sender.IsEmpty() || key.GetID() == "" {
				return errors.New("history secret identity unavailable")
			}
			secrets = append(secrets, store.MessageSecretInsert{Chat: chat, Sender: sender, ID: key.GetID(), Secret: m.GetMessageSecret()})
		}
		if len(secrets) > 0 {
			if err = g.Store.MsgSecrets.PutMessageSecrets(ctx, secrets); err != nil {
				return err
			}
		}
	}
	return nil
}

// A sync chunk may include several historic LIDs for the same number. Never
// select one by list order or write an obsolete alias back over the active one.
func (g *GoWS) verifyHistoryMappings(ctx context.Context, pairs []*waHistorySync.PhoneNumberToLIDMapping) error {
	if len(pairs) == 0 {
		return nil
	}
	byLID := make(map[types.JID]types.JID, len(pairs))
	byPN := make(map[types.JID]types.JID, len(pairs))
	for _, pair := range pairs {
		pn, err := types.ParseJID(pair.GetPnJID())
		if err != nil {
			return errors.New("invalid history phone identity")
		}
		if pn.Server == types.LegacyUserServer {
			pn.Server = types.DefaultUserServer
		}
		lid, err := types.ParseJID(pair.GetLidJID())
		if err != nil || pn.User == "" || lid.User == "" || pn.Server != types.DefaultUserServer || lid.Server != types.HiddenUserServer || pn != pn.ToNonAD() || lid != lid.ToNonAD() {
			return errors.New("history mapping identity invalid")
		}
		if old, ok := byLID[lid]; ok && old != pn {
			return errors.New("ambiguous history alias owner")
		}
		byLID[lid] = pn
		if old, ok := byPN[pn]; ok && old != lid {
			byPN[pn] = types.EmptyJID
		} else {
			byPN[pn] = lid
		}
	}
	aliases := g.Store.LIDs
	var missing []store.LIDMapping
	for pn, want := range byPN {
		active, err := aliases.GetLIDForPN(ctx, pn)
		if err != nil {
			return err
		}
		if active.IsEmpty() && !want.IsEmpty() {
			owner, err := aliases.GetPNForLID(ctx, want)
			if err != nil {
				return err
			}
			if !owner.IsEmpty() {
				return errors.New("inconsistent history mapping")
			}
			missing = append(missing, store.LIDMapping{PN: pn, LID: want})
		} else if active.IsEmpty() || byLID[active] != pn {
			return errors.New("history mapping has no current match")
		} else {
			byPN[pn] = active
		}
	}
	checked := make([]store.LIDMapping, 0, len(byPN))
	for pn, lid := range byPN {
		checked = append(checked, store.LIDMapping{PN: pn, LID: lid})
	}
	if err := g.Maintenance.BindHistoryMappings(ctx, checked, missing); err != nil {
		return err
	}
	if len(missing) > 0 {
		// Negative lookups can be cached. Reload SQL only after the insert
		// committed, never call the provider's overwriting history bulk writer.
		if err := g.container.LIDMap.FillCache(ctx); err != nil {
			return err
		}
	}
	for pn, lid := range byPN {
		forward, err := aliases.GetLIDForPN(ctx, pn)
		if err != nil {
			return err
		}
		reverse, err := aliases.GetPNForLID(ctx, lid)
		if err != nil {
			return err
		}
		if forward != lid || reverse != pn {
			return errors.New("history mapping readback mismatch")
		}
	}
	return nil
}
