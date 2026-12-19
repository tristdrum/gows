package storage

import (
	"bytes"
	"compress/zlib"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestHistoryBlobDoesNotAcceptTruncationOrOverrun(t *testing.T) {
	raw, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum()})
	require.NoError(t, err)
	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)
	_, err = w.Write(raw)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	b := compressed.Bytes()
	_, size, err := DecodeHistoryBlob(b, len(raw))
	require.NoError(t, err)
	require.Equal(t, len(raw), size)
	_, _, err = DecodeHistoryBlob(b, len(raw)-1)
	require.ErrorIs(t, err, ErrHistoryBudget)
	for _, invalid := range [][]byte{nil, b[:len(b)-1], append(bytes.Clone(b), 1)} {
		_, _, err = DecodeHistoryBlob(invalid, len(raw))
		require.Error(t, err)
	}
}
