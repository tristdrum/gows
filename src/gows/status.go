package gows

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/devlikeapro/gows/storage"
	"github.com/samber/lo"
	"github.com/samber/lo/mutable"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
)

const StatusParticipantsBatchSize = 5_000

func (gows *GoWS) SendStatusMessage(ctx context.Context, to types.JID, msg *waE2E.Message, extra whatsmeow.SendRequestExtra) (*whatsmeow.SendResponse, error) {
	resp, _, err := gows.sendStatusMessage(ctx, to, msg, extra, "")
	return resp, err
}

func (gows *GoWS) sendStatusMessage(ctx context.Context, to types.JID, msg *waE2E.Message, extra whatsmeow.SendRequestExtra, digest string) (*whatsmeow.SendResponse, *storage.StatusReceipt, error) {
	if extra.ID == "" {
		extra.ID = gows.Client.GenerateMessageID()
	}
	resolve := func() ([]types.JID, error) { return gows.int.GetBroadcastListParticipants(ctx, to) }
	send := func(batch []types.JID) error {
		batchExtra := extra
		batchExtra.Participants = batch
		_, err := gows.Client.SendMessage(ctx, to, msg, batchExtra)
		if err == nil {
			gows.Log.Infof("Status batch acknowledged (%s): %d participants", extra.ID, len(batch))
		} else {
			gows.Log.Errorf("Status batch failed (%s)", extra.ID)
		}
		return err
	}
	receipt, err := dispatchStatus(ctx, gows.Storage.StatusReceipts, extra.ID, digest, extra.Participants, resolve, send)
	if err != nil {
		return nil, nil, err
	}
	return &whatsmeow.SendResponse{ID: extra.ID, Timestamp: time.Now()}, receipt, nil
}

// Resolve the current privacy list once. Every call into WhatsMeow has a
// nonempty explicit batch, so it never needs to re-resolve recipients.
func dispatchStatus(ctx context.Context, store storage.StatusReceiptStorage, id, digest string, participants []types.JID, resolve func() ([]types.JID, error), send func([]types.JID) error) (*storage.StatusReceipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	batchSize := len(participants)
	if batchSize == 0 {
		list, err := resolve()
		if err != nil {
			return nil, err
		}
		mutable.Reverse(list)
		participants = list
		batchSize = StatusParticipantsBatchSize
	}
	valid := lo.Filter(participants, func(p types.JID, _ int) bool {
		return p.Server == types.DefaultUserServer && p.User != ""
	})
	if len(valid) == 0 {
		return nil, errors.New("no valid status recipients")
	}
	batches := lo.Chunk(valid, batchSize)
	if digest != "" {
		if err := store.ReserveReceipt(ctx, id, digest, uint32(len(batches))); err != nil {
			return nil, err
		}
	} else if err := store.CheckReceiptID(ctx, id); err != nil {
		return nil, err
	}

	var errs []error
	var acknowledged uint32
	for i, batch := range batches {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := send(batch); err != nil {
			errs = append(errs, fmt.Errorf("batch %d: %w", i+1, err))
		} else {
			acknowledged++
		}
	}
	if len(errs) > 0 || digest == "" {
		return nil, errors.Join(errs...)
	}
	// Losing the caller after the last ACK must not abandon the durable result.
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return store.AcceptReceipt(finish, id, digest, acknowledged)
}
