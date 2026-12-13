package storage

import (
	"context"

	"go.mau.fi/whatsmeow/types"
)

const MaxReactionPage = 100

// ReactionSession comes from the linked device, never from a request.
type ReactionSession struct {
	Owner, LID       types.JID
	CheckMaintenance bool
	Unsettled        bool
}

type ReactionReader interface {
	GetMessagesWithReactions(context.Context, ReactionSession, MessageFilter, Sort, Pagination, bool) ([]*StoredMessage, error)
	GetMessageReactions(context.Context, ReactionSession, types.JID, string, int, int) (*StoredMessage, error)
}

type ReactionActor struct {
	ActorID     string  `json:"actor_id"`
	FromMe      bool    `json:"from_me"`
	Name        *string `json:"name"`
	Emoji       string  `json:"emoji"`
	TimestampMS int64   `json:"timestamp_ms"`
}

type ReactionDetails struct {
	ChatVerified bool            `json:"chat_verified"`
	Actors       []ReactionActor `json:"actors"`
	Revision     string          `json:"revision"`
	NextOffset   *int            `json:"next_offset"`
}

type ReactionSummary struct {
	Version    int            `json:"version"`
	Counts     map[string]int `json:"counts"`
	Total      int            `json:"total"`
	MyReaction *string        `json:"my_reaction"`
	Coverage   string         `json:"coverage"`
	OwnKnown   bool           `json:"own_known"`
	*ReactionDetails
}

func UnavailableReactions() *ReactionSummary {
	return &ReactionSummary{Version: 1, Counts: map[string]int{}, Coverage: "unavailable"}
}
