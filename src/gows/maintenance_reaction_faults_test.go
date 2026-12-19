package gows

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

type failedAliasWrite struct{ store.LIDStore }

func (failedAliasWrite) PutLIDMapping(context.Context, types.JID, types.JID) error {
	return errors.New("fixture")
}

type failedReactionInsert struct{ storage.MessageStorage }

func (failedReactionInsert) UpsertOneMessage(*storage.StoredMessage) error {
	return errors.New("fixture")
}

type failedReactionDelete struct{ storage.MessageStorage }

func (failedReactionDelete) DeleteMessage(types.MessageID) error { return errors.New("fixture") }

type failedMetadataUpdate struct {
	storage.ChatEphemeralSettingStorage
}

func (failedMetadataUpdate) UpdateChatEphemeralSetting(*storage.StoredChatEphemeralSetting) error {
	return errors.New("fixture")
}

func TestReactionFaultsDispatch(t *testing.T) {
	for _, stage := range []string{"contact", "alias", "metadata", "revoke", "primary", "registration"} {
		t.Run(stage, func(t *testing.T) {
			g := maintenanceTestClient(t)
			ctx := context.Background()
			g.handleMaintenanceEvent(&events.Connected{})
			g.handleMaintenanceEvent(&events.OfflineSyncCompleted{})
			reader := g.Storage.Messages.(storage.ReactionReader)
			stamp := time.Now().UTC().Truncate(time.Second).Add(-time.Second)
			session := storage.ReactionSession{Owner: types.NewJID("27760000010", types.DefaultUserServer), CheckMaintenance: true}
			peer := types.NewJID("27760000020", types.DefaultUserServer)
			source := types.MessageSource{Sender: session.Owner, Chat: peer, IsFromMe: true}
			event := func(id string, content *waE2E.Message) *events.Message {
				return &events.Message{Info: types.MessageInfo{MessageSource: source, ID: id, Timestamp: stamp}, Message: content}
			}
			known := func(id string) bool {
				session.Unsettled = g.Maintenance.PersistenceUncertain()
				m, err := reader.GetMessageReactions(ctx, session, peer, id, 0, 10)
				require.NoError(t, err)
				return m.MinReactions.OwnKnown
			}
			for _, id := range []string{"target", "other"} {
				status := storage.StatusServerAck
				require.NoError(t, g.storageEventHandler.persistHistoryMessage(ctx, event(id, &waE2E.Message{Conversation: proto.String("fixture")}), &status))
				require.True(t, known(id))
			}
			key := &waCommon.MessageKey{ID: proto.String("target"), FromMe: proto.Bool(true), RemoteJID: proto.String(peer.String())}
			switch stage {
			case "contact":
				g.Store.LIDs = g.container.LIDMap
				require.True(t, g.handleMaintenanceEvent(&events.Contact{JID: peer, Action: &waSyncAction.ContactAction{LidJID: proto.String("invalid:device@lid")}}))
			case "alias":
				require.NoError(t, g.container.LIDMap.PutLIDMapping(ctx, types.NewJID("10001", types.HiddenUserServer), peer))
				g.Store.LIDs = failedAliasWrite{g.container.LIDMap}
				require.True(t, g.handleMaintenanceEvent(&events.Contact{JID: peer, Action: &waSyncAction.ContactAction{LidJID: proto.String("10002@lid")}}))
			case "metadata":
				g.Storage.ChatEphemeralSetting = failedMetadataUpdate{g.Storage.ChatEphemeralSetting}
				require.True(t, g.handleMaintenanceEvent(event("frame", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum()}})))
			case "revoke":
				g.Storage.Messages = failedReactionDelete{g.Storage.Messages}
				require.True(t, g.handleMaintenanceEvent(event("frame", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}})))
			case "primary":
				g.Storage.Messages = failedReactionInsert{g.Storage.Messages}
				require.True(t, g.handleMaintenanceEvent(event("frame", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: key}})))
			case "registration":
				require.False(t, g.handleMaintenanceEvent(event("", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: key}})))
			}
			g.stopMaintenanceHistory()
			if stage == "metadata" || stage == "revoke" {
				_, err := g.Storage.Messages.GetMessage("frame")
				require.NoError(t, err, "post-save failures still have the primary frame")
			}
			page, err := g.Maintenance.Page(ctx, storage.MaintenanceQuery{From: stamp.Unix(), To: stamp.Unix(), Limit: 5})
			require.NoError(t, err)
			require.Contains(t, page.Coverage.Errors, "storage_failed")
			require.Equal(t, stage != "alias", known("other"))
			if stage == "revoke" {
				_, err := reader.GetMessageReactions(ctx, session, peer, "target", 0, 10)
				require.ErrorIs(t, err, storage.ErrNotFound)
				return
			}
			require.Equal(t, stage == "contact" || stage == "metadata", known("target"))
		})
	}
}
