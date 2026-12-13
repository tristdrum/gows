package gows

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestReactionSendCannotOutrunStorage(t *testing.T) {
	g := maintenanceTestClient(t)
	block := &maintenanceBlockingMessages{MessageStorage: g.Storage.Messages, entered: make(chan struct{}), release: make(chan struct{})}
	g.Storage.Messages = block
	owner := types.NewJID("27760000010", types.DefaultUserServer)
	peer := types.NewJID("27760000020", types.DefaultUserServer)
	source := types.MessageSource{Chat: peer, Sender: owner, IsFromMe: true}
	action := &events.Message{
		Info: types.MessageInfo{ID: "reaction", MessageSource: source, Timestamp: time.Now()},
		Message: &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{
			Key:  &waCommon.MessageKey{ID: proto.String("original"), RemoteJID: proto.String(peer.String()), FromMe: proto.Bool(true)},
			Text: proto.String("✅"), SenderTimestampMS: proto.Int64(time.Now().UnixMilli()),
		}},
	}
	done := make(chan bool, 1)
	go func() { done <- g.handleMaintenanceEvent(action) }()
	<-block.entered
	select {
	case <-done:
		close(block.release)
		t.Fatal("returned while reaction persistence was pending")
	case <-time.After(25 * time.Millisecond):
		close(block.release)
	}
	require.True(t, <-done)
	row, err := g.Storage.Messages.GetMessage("reaction")
	require.NoError(t, err)
	require.False(t, row.IsReal)
	require.Equal(t, "✅", row.Message.Message.GetReactionMessage().GetText())
}
