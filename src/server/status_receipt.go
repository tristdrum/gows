package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"

	pb "github.com/devlikeapro/gows/proto"
	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	errReceiptInvalid     = status.Error(codes.InvalidArgument, "status_receipt_invalid")
	errReceiptUnavailable = status.Error(codes.Unavailable, "status_receipt_unavailable")
	receiptPhone          = regexp.MustCompile(`^[1-9][0-9]{4,14}$`)
	receiptID             = regexp.MustCompile(`^[A-Za-z0-9]{1,128}$`)
	receiptToken          = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// Persist only a digest. An exact read proves every binding field and the
// opaque attempt token before echoing that caller's context in a response.
func receiptDigest(c *pb.StatusReceiptContext, session, id, phone string) (string, error) {
	if c == nil || c.Version != 1 || c.SessionName != session || session == "" || len(session) > 128 ||
		!receiptID.MatchString(id) || c.ExpectedPhone != phone || !receiptPhone.MatchString(phone) ||
		c.AccountId == "" || len(c.AccountId) > 128 || c.ShardId == "" || len(c.ShardId) > 128 ||
		c.Epoch < 0 || !receiptToken.MatchString(c.AttemptToken) {
		return "", errReceiptInvalid
	}
	raw, err := json.Marshal([]any{c.Version, c.AccountId, c.SessionName, c.ExpectedPhone, c.ShardId, c.Epoch, c.AttemptToken, id})
	if err != nil {
		return "", errReceiptInvalid
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func receiptResponse(c *pb.StatusReceiptContext, id string, r *storage.StatusReceipt) *pb.StatusReceipt {
	if r == nil {
		return &pb.StatusReceipt{Context: &pb.StatusReceiptContext{Version: 1}, State: "absent"}
	}
	state := "started"
	if r.AcceptedAtMS > 0 && r.ExpectedBatches > 0 && r.AcceptedBatches == r.ExpectedBatches {
		state = "accepted"
	}
	return &pb.StatusReceipt{Context: c, MessageId: id, State: state, ExpectedBatches: r.ExpectedBatches, AcceptedBatches: r.AcceptedBatches, AcceptedAtMs: r.AcceptedAtMS, ExpiresAtMs: r.ExpiresAtMS}
}

// A separate RPC ensures an older peer never silently ignores the opt-in.
func (s *Server) SendStatusWithReceipt(ctx context.Context, req *pb.MessageRequest) (*pb.MessageResponse, error) {
	if req.GetStatusReceipt() == nil || req.Jid != types.StatusBroadcastJID.String() || strings.TrimSpace(req.Text) == "" ||
		req.Media != nil || !validReceiptParticipants(req.Participants) || req.PollVote != nil || req.Poll != nil || req.Event != nil || req.List != nil || req.Location != nil || len(req.Contacts) > 0 ||
		req.ReplyTo != "" || len(req.Mentions) > 0 || req.LinkPreview || req.Preview != nil {
		return nil, errReceiptInvalid
	}
	res, err := s.sendMessage(ctx, req)
	if err != nil {
		return nil, errReceiptUnavailable
	}
	return res, nil
}

func (s *Server) GetStatusReceipt(ctx context.Context, req *pb.StatusReceiptRequest) (*pb.StatusReceipt, error) {
	session := req.GetSession().GetId()
	cli, err := s.Sm.Get(session)
	if err != nil || cli.Storage == nil || cli.Storage.StatusReceipts == nil {
		return nil, errReceiptUnavailable
	}
	digest, err := receiptDigest(req.Context, session, req.MessageId, cli.GetOwnId().User)
	if err != nil {
		return nil, err
	}
	receipt, err := cli.Storage.StatusReceipts.GetReceipt(ctx, req.MessageId, digest)
	if err != nil {
		return nil, errReceiptUnavailable
	}
	return receiptResponse(req.Context, req.MessageId, receipt), nil
}

// An omitted list selects the current privacy resolver. An explicit list
// must be entirely direct phone JIDs, without device or group addressing.
func validReceiptParticipants(participants []string) bool {
	if len(participants) > 100 {
		return false
	}
	for _, raw := range participants {
		phone, ok := strings.CutSuffix(raw, "@"+types.DefaultUserServer)
		if !ok || !receiptPhone.MatchString(phone) {
			return false
		}
	}
	return true
}
