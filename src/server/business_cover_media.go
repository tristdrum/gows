package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"image/png"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxBusinessCoverSize = 2 << 20

func validCoverPNG(data []byte) bool {
	if len(data) > maxBusinessCoverSize {
		return false
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width != 1920 || cfg.Height != 1080 {
		return false
	}
	// Go's PNG reader ignores animation chunks and data following IEND.
	// Accept exactly one static PNG and verify its image data and chunk CRCs.
	var ended bool
	for offset := 8; offset+12 <= len(data); {
		length := uint64(binary.BigEndian.Uint32(data[offset : offset+4]))
		if length > uint64(len(data)-offset-12) {
			return false
		}
		typ := string(data[offset+4 : offset+8])
		offset += 12 + int(length)
		switch typ {
		case "acTL", "fcTL", "fdAT":
			return false
		case "IEND":
			ended = offset == len(data)
			if !ended {
				return false
			}
		}
	}
	if !ended {
		return false
	}
	_, err = png.Decode(bytes.NewReader(data))
	return err == nil
}

type coverReceipt struct {
	ID        json.Number `json:"fbid"`
	Timestamp json.Number `json:"ts"`
	HMAC      string      `json:"meta_hmac"`
}

func parseCoverReceipt(r io.Reader) (coverReceipt, error) {
	invalid := status.Error(codes.DataLoss, "invalid Business cover upload receipt")
	b, err := io.ReadAll(io.LimitReader(r, (64<<10)+1))
	var result coverReceipt
	if err != nil || len(b) > 64<<10 || json.Unmarshal(b, &result) != nil || result.HMAC == "" {
		return coverReceipt{}, invalid
	}
	for _, number := range []json.Number{result.ID, result.Timestamp} {
		if n, err := strconv.ParseUint(number.String(), 10, 64); err != nil || n == 0 {
			return coverReceipt{}, invalid
		}
	}
	return result, nil
}

// The upstream Business cover upload uses the unmodified image and unpadded
// URL-safe digest. The receipt signature is consumed only by the profile IQ.
func uploadBusinessCover(ctx context.Context, client *http.Client, media *whatsmeow.MediaConn, data []byte) (coverReceipt, error) {
	if media == nil || len(media.Hosts) == 0 || media.Hosts[0].Hostname == "" || media.Auth == "" {
		return coverReceipt{}, status.Error(codes.Unavailable, "Business cover media host unavailable")
	}
	digest := sha256.Sum256(data)
	token := base64.RawURLEncoding.EncodeToString(digest[:])
	target := url.URL{Scheme: "https", Host: media.Hosts[0].Hostname, Path: "/pps/biz-cover-photo/" + token, RawQuery: url.Values{"auth": {media.Auth}, "token": {token}}.Encode()}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(data))
	if err != nil {
		return coverReceipt{}, status.Error(codes.Unavailable, "invalid Business cover media host")
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Origin", socket.Origin)
	resp, err := client.Do(req)
	if err != nil {
		return coverReceipt{}, coverProviderError(ctx, "upload", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return coverReceipt{}, status.Errorf(codes.Unavailable, "Business cover upload rejected (HTTP %d)", resp.StatusCode)
	}
	return parseCoverReceipt(resp.Body)
}

func coverMutation(r coverReceipt) whatsmeow.DangerousInfoQuery {
	update := wa.Node{Tag: "cover_photo", Attrs: wa.Attrs{"op": "update", "id": r.ID.String(), "ts": r.Timestamp.String(), "token": r.HMAC}}
	profile := wa.Node{Tag: "business_profile", Attrs: wa.Attrs{"v": "3", "mutation_type": "delta"}, Content: []wa.Node{update}}
	return whatsmeow.DangerousInfoQuery{Namespace: "w:biz", Type: "set", Timeout: 5 * time.Second, To: types.ServerJID, Content: []wa.Node{profile}, NoRetry: true}
}
