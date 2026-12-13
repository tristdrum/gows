package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/devlikeapro/gows/gows"
	__ "github.com/devlikeapro/gows/proto"
	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestReactionRPCUsesOnlyVerifiedSessionAndOptIn(t *testing.T) {
	server := NewServer()
	ctx := context.Background()
	session := &__.Session{Id: "fixture"}
	cli, err := server.Sm.Build(session.Id, gows.SessionConfig{
		Store: gows.StoreConfig{Dialect: "sqlite3", Address: filepath.Join(t.TempDir(), "session.db") + "?_foreign_keys=on&_busy_timeout=10000"},
		Log:   gows.LogConfig{Level: "ERROR"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { server.Sm.Stop(session.Id) })
	owner := types.NewJID("27760000010", types.DefaultUserServer)
	peer := types.NewJID("27760000020", types.DefaultUserServer)
	cli.Store.ID = &owner
	require.NoError(t, cli.Maintenance.Connect(ctx))
	require.NoError(t, cli.Maintenance.OfflineComplete(ctx))
	original := &events.Message{
		Info:    types.MessageInfo{ID: "original", MessageSource: types.MessageSource{Chat: peer, Sender: peer}, Timestamp: time.Now()},
		Message: &waE2E.Message{Conversation: proto.String("private original")},
	}
	save := func(m *events.Message) {
		writes, err := cli.Maintenance.BeginMessage(ctx, m)
		require.NoError(t, err)
		require.NoError(t, cli.Storage.Messages.UpsertOneMessage(&storage.StoredMessage{Message: m}))
		require.NoError(t, cli.Maintenance.FinishMessage(ctx, writes, nil))
	}
	save(original)
	request := &__.GetMessagesRequest{Session: session, Pagination: &__.Pagination{Limit: 5}, Filters: &__.MessageFilters{}, SortBy: &__.SortBy{}}
	ordinary, err := server.GetMessages(ctx, request)
	require.NoError(t, err)
	require.Len(t, ordinary.Elements, 1)
	require.NotContains(t, ordinary.Elements[0].Data, "MinReactions")
	for _, limit := range []uint64{0, 101} {
		request.Pagination.Limit = limit
		_, err = server.GetMessages(ctx, request)
		require.NoError(t, err, "legacy history accepts its existing limits")
		request.MinReactions = true
		_, err = server.GetMessages(ctx, request)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		request.MinReactions = false
	}
	request.MinReactions = true
	request.Pagination.Limit = 100
	opted, err := server.GetMessages(ctx, request)
	require.NoError(t, err)
	require.Len(t, opted.Elements, 1)
	require.Contains(t, opted.Elements[0].Data, `"MinReactions":{"version":1,"counts":{},"total":0,"my_reaction":null,"coverage":"available_synced_history","own_known":true}`)
	requestDetail := &__.GetMessageReactionsRequest{Session: session, Jid: peer.String(), Id: original.Info.ID}
	detail, err := server.GetMessageReactions(ctx, requestDetail)
	require.NoError(t, err)
	require.Contains(t, detail.Data, `"actors":[]`)
	require.Contains(t, detail.Data, `"next_offset":null`)
	action := &events.Message{Info: types.MessageInfo{ID: "act", MessageSource: types.MessageSource{Chat: peer, Sender: owner, IsFromMe: true}, Timestamp: time.Now()}, Message: cli.BuildReaction(peer, peer, original.Info.ID, "🎉")}
	save(action)
	detail, err = server.GetMessageReactions(ctx, requestDetail)
	require.NoError(t, err)
	var result struct {
		Info         types.MessageInfo
		Message      *waE2E.Message
		MinReactions map[string]any
	}
	require.NoError(t, json.Unmarshal([]byte(detail.Data), &result))
	require.Equal(t, original.Info.ID, result.Info.ID)
	require.Equal(t, "private original", result.Message.GetConversation())
	require.Equal(t, "🎉", result.MinReactions["my_reaction"])
	require.Equal(t, true, result.MinReactions["chat_verified"])
	require.NoError(t, cli.Maintenance.Begin(ctx))
	pending, err := server.GetMessageReactions(ctx, requestDetail)
	require.NoError(t, err)
	require.Contains(t, pending.Data, `"own_known":false`)
	require.Contains(t, pending.Data, `"my_reaction":null`)
	require.NoError(t, cli.Maintenance.Finish(ctx, nil))
	requestDetail.Jid = owner.String()
	_, err = server.GetMessageReactions(ctx, requestDetail)
	require.Equal(t, codes.NotFound, status.Code(err))
	requestDetail.Jid = peer.String()
	requestDetail.Limit = 101
	_, err = server.GetMessageReactions(ctx, requestDetail)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
