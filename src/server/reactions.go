package server

import (
	"context"
	"errors"

	"github.com/devlikeapro/gows/gows"
	__ "github.com/devlikeapro/gows/proto"
	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func reactionSession(cli *gows.GoWS) storage.ReactionSession {
	return storage.ReactionSession{Owner: cli.Store.GetJID(), LID: cli.Store.GetLID(), CheckMaintenance: true, Unsettled: cli.Maintenance.PersistenceUncertain()}
}

func (s *Server) GetMessageReactions(ctx context.Context, req *__.GetMessageReactionsRequest) (*__.Json, error) {
	jid, err := types.ParseJID(req.GetJid())
	if err != nil || jid.User == "" || jid.String() != req.GetJid() || req.GetId() == "" || len(req.GetId()) > 128 || req.GetLimit() > 100 {
		return nil, status.Error(codes.InvalidArgument, "Invalid reaction source or pagination")
	}
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = 50
	}
	cli, err := s.Sm.Get(req.GetSession().GetId())
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Reaction session unavailable")
	}
	reader, ok := cli.Storage.Messages.(storage.ReactionReader)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "Reaction history unavailable")
	}
	m, err := reader.GetMessageReactions(ctx, reactionSession(cli), jid, req.Id, int(req.Offset), limit)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "Reaction source not found")
		}
		return nil, status.Error(codes.Unavailable, "Reaction history unavailable")
	}
	return toJson(m)
}
