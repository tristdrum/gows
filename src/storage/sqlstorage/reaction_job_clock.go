package sqlstorage

import (
	"crypto/sha256"
	"strings"
	"sync"

	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// One bounded cache per linked store. No message, identity, notification or
// media data survives decoding. A changed notification requires fresh proof.
type reactionClockCache struct {
	mu     sync.Mutex
	values map[[32]byte]jobClock
}

type jobClock struct {
	valid  bool
	latest int64
	skew   int64
	size   int
}

func (cache *reactionClockCache) boundary(raw []byte, created int64, budget *int) int64 {
	if len(raw) == 0 || len(raw) > maxReactionNotificationBytes {
		return 0
	}
	key := sha256.Sum256(raw)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	clock, found := cache.values[key]
	if !found {
		clock = notificationTime(raw, *budget)
		if clock.valid {
			if cache.values == nil || len(cache.values) >= maintenanceMaxJobs {
				cache.values = make(map[[32]byte]jobClock)
			}
			cache.values[key] = clock
		}
	}
	*budget -= clock.size
	if !clock.valid || *budget < 0 {
		return 0
	}
	return max(clock.latest, created+clock.skew) + 1
}

// Only after successful transport and parsing can the worker record
// history_store_failed. The notification's oldest timestamp is no upper bound.
// Check the retained message clocks too so local registration skew cannot
// turn an affected original into an apparently newer one.
func notificationTime(raw []byte, budget int) jobClock {
	var n waE2E.HistorySyncNotification
	var invalid jobClock
	if proto.Unmarshal(raw, &n) != nil || n.SyncType == nil || n.GetFileLength() > 64<<20 {
		return invalid
	}
	switch n.GetSyncType() {
	case waE2E.HistorySyncType_INITIAL_BOOTSTRAP, waE2E.HistorySyncType_INITIAL_STATUS_V3,
		waE2E.HistorySyncType_FULL, waE2E.HistorySyncType_RECENT, waE2E.HistorySyncType_PUSH_NAME,
		waE2E.HistorySyncType_NON_BLOCKING_DATA, waE2E.HistorySyncType_ON_DEMAND:
	default:
		return invalid
	}
	if n.InitialHistBootstrapInlinePayload == nil {
		// Do not retrieve a signed path. Only a non-blocking data notification
		// can use the local receipt boundary alone, with a full minute for skew.
		if n.GetSyncType() != waE2E.HistorySyncType_NON_BLOCKING_DATA || strings.TrimSpace(n.GetDirectPath()) == "" || n.GetFileLength() == 0 ||
			len(n.MediaKey) != 32 || len(n.FileSHA256) != 32 || len(n.FileEncSHA256) != 32 {
			return invalid
		}
		return jobClock{valid: true, skew: 60}
	}
	if n.GetDirectPath() != "" {
		return invalid
	}
	h, size, err := storage.DecodeHistoryBlob(n.InitialHistBootstrapInlinePayload, min(budget, 16<<20))
	if err != nil || int32(h.GetSyncType()) != int32(n.GetSyncType()) {
		return invalid
	}
	v := jobClock{valid: true, size: size}
	count := 0
	for _, c := range h.GetConversations() {
		count += len(c.GetMessages())
		if count > 100000 {
			return invalid
		}
		for _, entry := range c.GetMessages() {
			m := entry.GetMessage()
			at := int64(m.GetMessageTimestamp())
			if at < 1 || at > 253402300799 {
				return invalid
			}
			v.latest = max(v.latest, at, m.GetMessage().GetReactionMessage().GetSenderTimestampMS()/1000, m.GetMessage().GetProtocolMessage().GetTimestampMS()/1000)
			for _, r := range m.GetReactions() {
				v.latest = max(v.latest, r.GetSenderTimestampMS()/1000)
			}
			for _, a := range m.GetMessageAddOns() {
				v.latest = max(v.latest, a.GetServerTimestampMS()/1000, a.GetSenderTimestampMS()/1000)
			}
		}
	}
	return v
}
