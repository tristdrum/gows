package gows

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/devlikeapro/gows/storage"
	"github.com/stretchr/testify/require"
	"go.mau.fi/whatsmeow/types"
)

type batchRecorder struct {
	planned, accepted uint32
	failCommit        bool
}

func (r *batchRecorder) CheckReceiptID(_ context.Context, _ string) error {
	if r.planned > 0 {
		return storage.ErrStatusReceiptConflict
	}
	return nil
}
func (r *batchRecorder) ReserveReceipt(ctx context.Context, id, digest string, count uint32) error {
	if err := r.CheckReceiptID(ctx, id); err != nil {
		return err
	}
	r.planned = count
	return nil
}
func (r *batchRecorder) AcceptReceipt(ctx context.Context, id, digest string, count uint32) (*storage.StatusReceipt, error) {
	if ctx.Err() != nil || r.failCommit {
		return nil, errors.New("failed commit")
	}
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("unbounded commit")
	}
	r.accepted = count
	return &storage.StatusReceipt{ExpectedBatches: r.planned, AcceptedBatches: count}, nil
}
func (r *batchRecorder) GetReceipt(context.Context, string, string) (*storage.StatusReceipt, error) {
	panic("unexpected read")
}

func TestStatusReceiptBatches(t *testing.T) {
	for _, tc := range []string{"success", "partial", "cancelAfterAck", "cancelBeforeDispatch", "commitFailure", "selfOnly", "empty", "resolverError"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &batchRecorder{failCommit: tc == "commitFailure"}
			digest := strings.Repeat("a", 64)
			self := types.NewJID("15550000001", types.DefaultUserServer)
			allowed := types.NewJID("15550000002", types.DefaultUserServer)
			excluded := types.NewJID("15550000003", types.DefaultUserServer)
			resolutions, calls := 0, 0
			resolve := func() ([]types.JID, error) {
				resolutions++
				switch tc {
				case "selfOnly":
					return []types.JID{self}, nil
				case "empty":
					return []types.JID{types.EmptyJID}, nil
				case "resolverError":
					return nil, errors.New("no audience")
				}
				list := make([]types.JID, StatusParticipantsBatchSize)
				for i := range list {
					list[i] = allowed
				}
				return append(list, self), nil
			}
			if tc == "cancelBeforeDispatch" {
				cancel()
			}
			send := func(batch []types.JID) error {
				calls++
				require.Positive(t, r.planned)
				require.Zero(t, r.accepted)
				require.NotContains(t, batch, excluded)
				if calls == 1 {
					require.Equal(t, self, batch[0])
				}
				if calls == 2 && tc == "partial" {
					return errors.New("failed")
				}
				if calls == 2 && tc == "cancelAfterAck" {
					cancel()
				}
				return nil
			}
			receipt, err := dispatchStatus(ctx, r, "id", digest, nil, resolve, send)
			require.LessOrEqual(t, resolutions, 1)
			switch tc {
			case "resolverError", "empty", "cancelBeforeDispatch":
				require.Error(t, err)
				require.Zero(t, calls)
				require.Zero(t, r.accepted)
				return
			case "partial", "commitFailure":
				require.Error(t, err)
				require.Nil(t, receipt)
				require.Zero(t, r.accepted)
				require.Equal(t, 2, calls)
			default:
				require.NoError(t, err)
				require.Equal(t, 1, resolutions)
				if tc == "selfOnly" {
					require.Equal(t, 1, calls)
				} else {
					require.Equal(t, 2, calls)
				}
				require.Equal(t, uint32(calls), receipt.AcceptedBatches)
				require.Equal(t, receipt.ExpectedBatches, receipt.AcceptedBatches)
			}
			before := calls
			for _, duplicate := range []string{digest, ""} {
				_, err = dispatchStatus(context.Background(), r, "id", duplicate, []types.JID{allowed}, resolve, send)
				require.Error(t, err)
				require.Equal(t, before, calls)
			}
		})
	}
}

func TestStatusReceiptExplicitContacts(t *testing.T) {
	participants := []types.JID{types.NewJID("15550000001", types.DefaultUserServer)}
	r := &batchRecorder{}
	receipt, err := dispatchStatus(context.Background(), r, "id", strings.Repeat("a", 64), participants, func() ([]types.JID, error) { panic("explicit recipients must not be expanded") }, func(batch []types.JID) error { require.Equal(t, participants, batch); return nil })
	require.NoError(t, err)
	require.Equal(t, uint32(1), receipt.AcceptedBatches)
}
