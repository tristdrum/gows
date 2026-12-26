package storage

import (
	"context"
	"errors"
)

var ErrStatusReceiptConflict = errors.New("status_receipt_conflict")

type StatusReceipt struct {
	ExpectedBatches uint32
	AcceptedBatches uint32
	AcceptedAtMS    int64
	ExpiresAtMS     int64
}

type StatusReceiptStorage interface {
	CheckReceiptID(ctx context.Context, id string) error
	ReserveReceipt(ctx context.Context, id, digest string, expected uint32) error
	AcceptReceipt(ctx context.Context, id, digest string, accepted uint32) (*StatusReceipt, error)
	GetReceipt(ctx context.Context, id, digest string) (*StatusReceipt, error)
}
