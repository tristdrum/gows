package server

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/devlikeapro/gows/gows"
	pb "github.com/devlikeapro/gows/proto"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/types"
)

func TestStatusReceiptRPCBinding(t *testing.T) {
	c := &pb.StatusReceiptContext{Version: 1, AccountId: "account", SessionName: "s", ExpectedPhone: "15550000001", ShardId: "shard", Epoch: 0, AttemptToken: strings.Repeat("b", 32)}
	digest, err := receiptDigest(c, "s", "ID1", c.ExpectedPhone)
	require.NoError(t, err)
	require.Len(t, digest, 64)
	for _, wrong := range [][]string{{"wrong", "ID1", c.ExpectedPhone}, {"s", "ID1", "15550000002"}, {"s", "bad id", c.ExpectedPhone}} {
		_, err = receiptDigest(c, wrong[0], wrong[1], wrong[2])
		require.Error(t, err)
	}
	c.Epoch++
	changed, err := receiptDigest(c, "s", "ID1", c.ExpectedPhone)
	require.NoError(t, err)
	require.NotEqual(t, digest, changed)
	c.AttemptToken = ""
	_, err = receiptDigest(c, "s", "ID1", c.ExpectedPhone)
	require.Error(t, err)
	srv := &Server{}
	req := &pb.MessageRequest{Jid: types.StatusBroadcastJID.String(), Text: "test", StatusReceipt: c}
	_, err = srv.SendMessage(context.Background(), req)
	require.Error(t, err)
	req.StatusReceipt = nil
	_, err = srv.SendStatusWithReceipt(context.Background(), req)
	require.Error(t, err)
	req.StatusReceipt = c
	req.Participants = []string{"15550000002@g.us"}
	_, err = srv.SendStatusWithReceipt(context.Background(), req)
	require.Error(t, err)
}

func TestStatusReceiptRPCWithoutHistory(t *testing.T) {
	srv := NewServer()
	session := &pb.Session{Id: "s"}
	ctx := context.Background()
	cli, err := srv.Sm.Build(session.Id, gows.SessionConfig{
		Store: gows.StoreConfig{Dialect: "sqlite3", Address: filepath.Join(t.TempDir(), "session.db") + "?_foreign_keys=on&_busy_timeout=10000"},
		Log:   gows.LogConfig{Level: "ERROR"}, Ignore: &gows.IgnoreJidsConfig{Status: true},
	})
	require.NoError(t, err)
	t.Cleanup(func() { srv.Sm.Stop(session.Id) })
	owner := types.NewJID("15550000001", types.DefaultUserServer)
	cli.Store.ID = &owner
	c := &pb.StatusReceiptContext{Version: 1, AccountId: "account", SessionName: "s", ExpectedPhone: owner.User, ShardId: "shard", Epoch: 0, AttemptToken: strings.Repeat("b", 32)}
	req := &pb.StatusReceiptRequest{Session: session, Context: c, MessageId: "ID1"}
	receipt, err := srv.GetStatusReceipt(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "absent", receipt.State)
	require.Equal(t, uint32(1), receipt.Context.Version)
	require.Empty(t, receipt.Context.AttemptToken)
	digest, err := receiptDigest(c, session.Id, req.MessageId, owner.User)
	require.NoError(t, err)
	require.NoError(t, cli.Storage.StatusReceipts.ReserveReceipt(ctx, req.MessageId, digest, 2))
	receipt, err = srv.GetStatusReceipt(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "started", receipt.State)
	require.Zero(t, receipt.AcceptedAtMs)
	require.Equal(t, uint32(2), receipt.ExpectedBatches)
	_, err = cli.Storage.StatusReceipts.AcceptReceipt(ctx, req.MessageId, digest, 2)
	require.NoError(t, err)
	receipt, err = srv.GetStatusReceipt(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "accepted", receipt.State)
	require.Positive(t, receipt.AcceptedAtMs)
	require.Greater(t, receipt.ExpiresAtMs, receipt.AcceptedAtMs)
	require.Equal(t, uint32(2), receipt.AcceptedBatches)
	c.AttemptToken = strings.Repeat("a", 32)
	_, err = srv.GetStatusReceipt(ctx, req)
	require.Error(t, err)
	require.NotContains(t, err.Error(), c.AttemptToken)
}
func TestStatusReceiptParticipants(t *testing.T) {
	require.True(t, validReceiptParticipants(nil))
	require.True(t, validReceiptParticipants([]string{"15550000001@s.whatsapp.net"}))
	require.False(t, validReceiptParticipants(make([]string, 101)))
	for _, jid := range []string{"", "15550000001@g.us", "15550000001:1@s.whatsapp.net", "bad@s.whatsapp.net"} {
		require.False(t, validReceiptParticipants([]string{"15550000001@s.whatsapp.net", jid}))
	}
}
