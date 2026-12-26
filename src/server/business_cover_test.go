package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	pb "github.com/devlikeapro/gows/proto"
	"hash/crc32"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var coverTestOwner = coverOwner{pn: types.NewJID("1234567890", types.DefaultUserServer), lid: types.NewJID("9876543210", types.HiddenUserServer)}

type coverWireStub struct {
	replies    []*wa.Node
	queries    []whatsmeow.DangerousInfoQuery
	mediaCalls int
	media      *whatsmeow.MediaConn
	setErr     error
}

func (w *coverWireStub) SendIQ(_ context.Context, q whatsmeow.DangerousInfoQuery) (*wa.Node, error) {
	w.queries = append(w.queries, q)
	if q.Type == "set" {
		return nil, w.setErr
	}
	if len(w.replies) == 0 {
		return nil, errors.New("unexpected query")
	}
	r := w.replies[0]
	w.replies = w.replies[1:]
	return r, nil
}
func (w *coverWireStub) RefreshMediaConn(context.Context, bool) (*whatsmeow.MediaConn, error) {
	w.mediaCalls++
	return w.media, nil
}
func profileReply(profiles ...wa.Node) *wa.Node {
	return &wa.Node{Tag: "iq", Content: []wa.Node{{Tag: "business_profile", Content: profiles}}}
}
func TestBusinessCoverNoUploadForMissingBusiness(t *testing.T) {
	w := &coverWireStub{replies: []*wa.Node{profileReply(), profileReply()}}
	own := func() (coverOwner, error) { return coverTestOwner, nil }
	_, err := runBusinessCover(context.Background(), w, own, nil, []byte{1})
	if status.Code(err) != codes.FailedPrecondition || w.mediaCalls != 0 || len(w.queries) != 2 {
		t.Fatalf("unexpected state: %v", err)
	}
	for _, q := range w.queries {
		if q.Type != "get" {
			t.Fatal("write on absence")
		}
	}
}
func TestBusinessCoverReadAcceptsOwnLIDAndIgnoresParentID(t *testing.T) {
	profile := wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": coverTestOwner.lid, "id": "unexpected-parent-id"}}
	w := &coverWireStub{replies: []*wa.Node{profileReply(), profileReply(profile)}}
	r, err := readBusinessCover(context.Background(), w, coverTestOwner, "")
	if err != nil || !r.found || r.id != "" || len(w.queries) != 2 {
		t.Fatal("failed to recognise own business without assuming a cover ID")
	}
}

func TestBusinessCoverIdentitiesAndReadOnly(t *testing.T) {
	ctx := context.Background()
	own := func() (coverOwner, error) { return coverTestOwner, nil }
	denied := func() (coverOwner, error) { return coverOwner{}, status.Error(codes.PermissionDenied, "wrong account") }
	found := profileReply(wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": coverTestOwner.pn}})
	other := profileReply(wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": types.NewJID("other", types.HiddenUserServer)}})
	proxied := func() (coverOwner, error) { who := coverTestOwner; who.proxied = true; return who, nil }
	for _, tc := range []struct {
		name    string
		owner   func() (coverOwner, error)
		replies []*wa.Node
		image   []byte
		want    string
		code    codes.Code
	}{
		{"wrong-session", denied, nil, []byte{1}, "", codes.PermissionDenied},
		{"wrong-profile", own, []*wa.Node{other}, []byte{1}, "", codes.PermissionDenied},
		{"unknown-provider-shape", own, []*wa.Node{profileReply(wa.Node{Tag: "unexpected"})}, []byte{1}, "", codes.DataLoss},
		{"business", own, []*wa.Node{found}, nil, "business_profile_found", codes.OK},
		{"standard", own, []*wa.Node{profileReply(), profileReply()}, nil, "business_profile_absent", codes.OK},
		{"proxied-write", proxied, []*wa.Node{found}, []byte{1}, "", codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &coverWireStub{replies: tc.replies}
			state, err := runBusinessCover(ctx, w, tc.owner, nil, tc.image)
			if status.Code(err) != tc.code || state != tc.want || w.mediaCalls != 0 {
				t.Fatalf("state=%s err=%v uploads=%d", state, err, w.mediaCalls)
			}
			for _, q := range w.queries {
				if q.Type != "get" {
					t.Fatal("unexpected write")
				}
			}
		})
	}
}

func TestBusinessCoverApplyOnceAndReadback(t *testing.T) {
	const id = "987654321098765432"
	before := profileReply(wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": coverTestOwner.pn}})
	after := profileReply(wa.Node{Tag: "profile", Attrs: wa.Attrs{"jid": coverTestOwner.lid}, Content: []wa.Node{{Tag: "cover_photo", Attrs: wa.Attrs{"id": id}}}})
	picture := []byte("synthetic image transport fixture")
	for _, tc := range []struct {
		name    string
		replies []*wa.Node
		setErr  error
		changed bool
		want    string
		code    codes.Code
		sets    int
	}{
		{"matching-lid", []*wa.Node{before, before, after}, nil, false, "verified", codes.OK, 1},
		{"delayed-readback", []*wa.Node{before, before, before, after}, nil, false, "verified", codes.OK, 1},
		{"lost-ack", []*wa.Node{before, after}, errors.New("transport lost"), false, "verified", codes.OK, 1},
		{"unconfirmed", []*wa.Node{before, before, before}, nil, false, "unconfirmed", codes.OK, 1},
		{"provider-rejected", []*wa.Node{before}, whatsmeow.ErrIQForbidden, false, "", codes.FailedPrecondition, 1},
		{"session-replaced", []*wa.Node{before}, nil, true, "", codes.PermissionDenied, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posted atomic.Bool
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h := sha256.Sum256(picture)
				token := base64.RawURLEncoding.EncodeToString(h[:])
				b, _ := io.ReadAll(r.Body)
				if r.Method != "POST" || r.Header.Get("Content-Type") != "application/octet-stream" || r.URL.Path != "/pps/biz-cover-photo/"+token || r.URL.Query().Get("auth") != "test" || r.URL.Query().Get("token") != token || !bytes.Equal(b, picture) {
					t.Error("wrong upload")
				}
				posted.Store(true)
				io.WriteString(w, `{"fbid":"987654321098765432","ts":123,"meta_hmac":"test-signature"}`)
			}))
			defer srv.Close()
			media := &whatsmeow.MediaConn{Auth: "test", Hosts: []whatsmeow.MediaConnHost{{Hostname: strings.TrimPrefix(srv.URL, "https://")}}}
			wire := &coverWireStub{media: media, replies: tc.replies, setErr: tc.setErr}
			own := func() (coverOwner, error) {
				if tc.changed && posted.Load() {
					return coverOwner{}, status.Error(codes.PermissionDenied, "replaced")
				}
				return coverTestOwner, nil
			}
			state, err := runBusinessCover(context.Background(), wire, own, srv.Client(), picture)
			if state != tc.want || status.Code(err) != tc.code || !posted.Load() || wire.mediaCalls != 1 {
				t.Fatalf("state=%s err=%v", state, err)
			}
			sets := 0
			for _, q := range wire.queries {
				if q.Type == "set" {
					sets++
					profile := q.Content.([]wa.Node)[0]
					cover, ok := profile.GetOptionalChildByTag("cover_photo")
					if q.Timeout <= 0 || q.Timeout > 5*time.Second || !q.NoRetry || q.Namespace != "w:biz" || q.To != types.ServerJID || profile.Tag != "business_profile" || profile.Attrs["v"] != "3" || profile.Attrs["mutation_type"] != "delta" || !ok || cover.Attrs["op"] != "update" || cover.Attrs["id"] != id || cover.Attrs["ts"] != "123" || cover.Attrs["token"] != "test-signature" {
						t.Fatal("incorrect mutation")
					}
				}
			}
			if sets != tc.sets {
				t.Fatalf("sent %d mutations", sets)
			}
		})
	}
}

func TestBusinessCoverAcceptsOnlyOneBoundedStaticPNG(t *testing.T) {
	var valid bytes.Buffer
	if err := png.Encode(&valid, image.NewGray(image.Rect(0, 0, 1920, 1080))); err != nil {
		t.Fatal(err)
	}
	if !validCoverPNG(valid.Bytes()) {
		t.Fatal("valid cover rejected")
	}
	var tiny bytes.Buffer
	png.Encode(&tiny, image.NewGray(image.Rect(0, 0, 1, 1)))
	data := valid.Bytes()
	animation := make([]byte, 20)
	binary.BigEndian.PutUint32(animation, 8)
	copy(animation[4:8], "acTL")
	binary.BigEndian.PutUint32(animation[16:], crc32.ChecksumIEEE(animation[4:16]))
	animated := bytes.Join([][]byte{data[:33], animation, data[33:]}, nil)
	for name, b := range map[string][]byte{"tiny": tiny.Bytes(), "truncated": data[:len(data)-1], "too large": make([]byte, maxBusinessCoverSize+1), "trailing": append(bytes.Clone(data), 0), "animated": animated} {
		if validCoverPNG(b) {
			t.Fatalf("accepted %s", name)
		}
		srv := NewServer()
		_, err := srv.BusinessCover(context.Background(), &pb.BusinessCoverRequest{Session: &pb.Session{Id: "fixture"}, ExpectedPhone: "1234567890", Picture: b})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s reached session resolution", name)
		}
	}
	for _, body := range []string{`{"fbid":1,"ts":2}`, `{"fbid":1,"ts":0,"meta_hmac":"x"}`, `{"fbid":1,"ts":2,"meta_hmac":"x"}junk`} {
		if _, err := parseCoverReceipt(strings.NewReader(body)); status.Code(err) != codes.DataLoss {
			t.Fatal("invalid receipt admitted")
		}
	}
}
