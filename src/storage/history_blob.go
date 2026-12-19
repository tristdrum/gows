package storage

import (
	"bytes"
	"compress/zlib"
	"errors"
	"io"

	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"google.golang.org/protobuf/proto"
)

var ErrHistoryBudget = errors.New("history payload exceeds budget")

// DecodeHistoryBlob has no client, storage or event side effects. It is safe
// to inspect an exhausted inline job without invoking the live import path.
func DecodeHistoryBlob(data []byte, limit int) (*waHistorySync.HistorySync, int, error) {
	if limit <= 0 || limit > 128<<20 || len(data) > 64<<20 {
		return nil, 0, ErrHistoryBudget
	}
	raw := bytes.NewReader(data)
	reader, err := zlib.NewReader(raw)
	if err != nil {
		return nil, 0, errors.New("invalid compressed history")
	}
	b, err := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	closeErr := reader.Close()
	n := len(b)
	if n > limit {
		return nil, n, ErrHistoryBudget
	}
	if err != nil || closeErr != nil || raw.Len() != 0 {
		return nil, n, errors.New("incomplete history stream")
	}
	var h waHistorySync.HistorySync
	decoder := proto.UnmarshalOptions{RecursionLimit: 64}
	if decoder.Unmarshal(b, &h) != nil {
		return nil, n, errors.New("invalid history chunk")
	}
	if len(h.GetConversations()) > 10000 {
		return nil, n, ErrHistoryBudget
	}
	return &h, n, nil
}
