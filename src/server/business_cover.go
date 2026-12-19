package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"time"

	pb "github.com/devlikeapro/gows/proto"
	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var internationalDigits = regexp.MustCompile("^[1-9][0-9]{6,14}$")

// SetProxyAddress("") disables the environment proxy for normal GOWS media.
var businessCoverHTTP = func() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}()

type coverOwner struct {
	pn, lid types.JID
	proxied bool
}
type coverProfile struct {
	found bool
	id    string
}
type coverIQ interface {
	SendIQ(context.Context, whatsmeow.DangerousInfoQuery) (*wa.Node, error)
}
type coverWire interface {
	coverIQ
	RefreshMediaConn(context.Context, bool) (*whatsmeow.MediaConn, error)
}

func (s *Server) BusinessCover(ctx context.Context, req *pb.BusinessCoverRequest) (*pb.BusinessCoverResponse, error) {
	name, phone, picture := req.GetSession().GetId(), req.GetExpectedPhone(), req.GetPicture()
	if name == "" || !internationalDigits.MatchString(phone) {
		return nil, status.Error(codes.InvalidArgument, "invalid Business cover request")
	}
	if len(picture) > 0 && !validCoverPNG(picture) {
		return nil, status.Error(codes.InvalidArgument, "invalid Business cover image")
	}
	cli, err := s.Sm.Get(name)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "Business cover session unavailable")
	}
	expected := types.NewJID(phone, types.DefaultUserServer)
	owner := func() (coverOwner, error) {
		current, err := s.Sm.Get(name)
		if err != nil || cli != current || !cli.IsConnected() || !cli.IsLoggedIn() {
			return coverOwner{}, status.Error(codes.FailedPrecondition, "Business cover session changed or disconnected")
		}
		pn := cli.GetOwnId().ToNonAD()
		if pn != expected {
			return coverOwner{}, status.Error(codes.PermissionDenied, "Business cover session identity mismatch")
		}
		if !cli.BusinessCoverPrivateLogs {
			return coverOwner{}, status.Error(codes.FailedPrecondition, "Business cover requires non-debug session logging")
		}
		return coverOwner{pn: pn, lid: cli.Store.GetLID().ToNonAD(), proxied: cli.UsesMediaProxy}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 24*time.Second)
	defer cancel()
	state, err := runBusinessCover(ctx, cli.DangerousInternals(), owner, businessCoverHTTP, picture)
	if err != nil {
		return nil, err
	}
	return &pb.BusinessCoverResponse{State: state}, nil
}

func runBusinessCover(ctx context.Context, wire coverWire, owner func() (coverOwner, error), httpClient *http.Client, picture []byte) (string, error) {
	who, err := owner()
	if err != nil {
		return "", err
	}
	profile, err := readBusinessCover(ctx, wire, who, "")
	if err != nil {
		return "", err
	}
	if len(picture) == 0 {
		if profile.found {
			return "business_profile_found", nil
		}
		return "business_profile_absent", nil
	}
	if !profile.found {
		return "", status.Error(codes.FailedPrecondition, "Business profile absent")
	}
	if who.proxied {
		return "", status.Error(codes.FailedPrecondition, "Business cover upload unavailable for a proxied session")
	}
	// Get the provider's media host on the same client that owns the profile.
	if _, err = owner(); err != nil {
		return "", err
	}
	media, err := wire.RefreshMediaConn(ctx, false)
	if err != nil {
		return "", coverProviderError(ctx, "media connection", err)
	}
	if _, err = owner(); err != nil {
		return "", err
	}
	receipt, err := uploadBusinessCover(ctx, httpClient, media, picture)
	if err != nil {
		return "", err
	}
	if _, err = owner(); err != nil {
		return "", err
	}
	// The outer RPC is bounded too. Do not dispatch a change without time
	// to confirm its result, even when WhatsApp loses the acknowledgement.
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 10*time.Second {
		return "", status.Error(codes.DeadlineExceeded, "insufficient time to confirm Business cover")
	}
	_, setErr := wire.SendIQ(ctx, coverMutation(receipt))
	// An explicit provider rejection is definitive. A lost acknowledgement
	// still requires a fresh read; the mutation must never be replayed here.
	var iqErr *whatsmeow.IQError
	if errors.As(setErr, &iqErr) && iqErr.Code >= 400 && iqErr.Code < 500 {
		return "", coverProviderError(ctx, "update", setErr)
	}
	for _, delay := range []time.Duration{0, time.Second, 2 * time.Second} {
		if delay > 0 {
			select {
			case <-ctx.Done():
				return "unconfirmed", nil
			case <-time.After(delay):
			}
		}
		who, err = owner()
		if err != nil {
			break
		}
		after, err := readBusinessCover(ctx, wire, who, receipt.ID.String())
		if err != nil || !after.found {
			break
		}
		if after.id == receipt.ID.String() {
			return "verified", nil
		}
	}
	return "unconfirmed", nil
}

func readBusinessCover(ctx context.Context, wire coverIQ, who coverOwner, expectedID string) (coverProfile, error) {
	addresses := []types.JID{who.pn}
	if who.lid.Server == types.HiddenUserServer && who.lid.User != "" {
		addresses = append(addresses, who.lid)
	}
	var observed coverProfile
	for _, address := range addresses {
		target := wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": address}}
		query := wa.Node{Tag: "business_profile", Attrs: wa.Attrs{"v": "244"}, Content: []wa.Node{target}}
		r, err := wire.SendIQ(ctx, whatsmeow.DangerousInfoQuery{Namespace: "w:biz", Type: "get", To: types.ServerJID, Content: []wa.Node{query}})
		if errors.Is(err, whatsmeow.ErrIQNotFound) {
			continue
		}
		if err != nil {
			return coverProfile{}, coverProviderError(ctx, "profile read", err)
		}
		if r == nil {
			return coverProfile{}, status.Error(codes.DataLoss, "invalid Business profile response")
		}
		container, hasContainer := r.GetOptionalChildByTag("business_profile")
		if !hasContainer {
			if emptyBusinessNode(r) {
				continue
			}
			return coverProfile{}, status.Error(codes.DataLoss, "unexpected Business profile response")
		}
		profile, ok := container.GetOptionalChildByTag("profile")
		if !ok {
			if emptyBusinessNode(&container) {
				continue
			}
			return coverProfile{}, status.Error(codes.DataLoss, "unexpected Business profile shape")
		}
		identity, ok := profile.Attrs["jid"].(types.JID)
		identity = identity.ToNonAD()
		if !ok || identity.User == "" || !slices.Contains(addresses, identity) {
			return coverProfile{}, status.Error(codes.PermissionDenied, "Business profile identity mismatch")
		}
		var id string
		if cover, present := profile.GetOptionalChildByTag("cover_photo"); present {
			id, _ = cover.Attrs["id"].(string)
		}
		observed = coverProfile{found: true, id: id}
		if expectedID == "" || id == expectedID {
			return observed, nil
		}
	}
	return observed, nil
}

func emptyBusinessNode(n *wa.Node) bool {
	if n.Content == nil {
		return true
	}
	children, ok := n.Content.([]wa.Node)
	return ok && len(children) == 0
}

func coverProviderError(ctx context.Context, stage string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) && iq.Code >= 400 && iq.Code < 500 {
		return status.Errorf(codes.FailedPrecondition, "Business cover %s rejected (%d)", stage, iq.Code)
	}
	return status.Errorf(codes.Unavailable, "Business cover %s unavailable", stage)
}
