package sqlstorage

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"

	"github.com/devlikeapro/gows/storage"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
)

// A synced reaction's key describes its actor. A standalone or add-on
// ReactionMessage.key describes its target from that actor's perspective.
type reactionEvidence struct {
	// The provider action ID is private and survives duplicate/edit CAS.
	ActionID                string `json:"ActionID,omitempty"`
	Chat, Sender, Alt, Name string
	Mine, Unknown           bool
	Text                    string
	At                      int64
	HasTarget, TargetMine   bool
	TargetChat, Participant string
}

func (e *reactionEvidence) target(key *waCommon.MessageKey, id string) {
	e.HasTarget, e.TargetMine = true, key.GetFromMe()
	e.TargetChat, e.Participant = key.GetRemoteJID(), key.GetParticipant()
	if key == nil || key.GetID() != id || key.FromMe == nil {
		e.Unknown = true
	}
}

// A timed add-on may no longer apply even when the original is retained.
// Only parent-dependent expiry can be proved by the original's presence.
func uncertainExpiry(duration uint32, expiry *waE2E.MessageContextInfo_MessageAddonExpiryType) bool {
	return duration != 0 || expiry != nil && *expiry != waE2E.MessageContextInfo_DEPENDENT_ON_PARENT
}

func (e *reactionEvidence) content(msg *waE2E.Message, id string) {
	r := msg.GetReactionMessage()
	if r == nil || msg.GetEncReactionMessage() != nil {
		e.Unknown = true
		return
	}
	if c := msg.GetMessageContextInfo(); c != nil && uncertainExpiry(c.GetMessageAddOnDurationInSecs(), c.MessageAddOnExpiryType) {
		e.Unknown = true
		return
	}
	e.target(r.GetKey(), id)
	e.Text, e.At = r.GetText(), r.GetSenderTimestampMS()
	if r.Text == nil {
		e.Unknown = true
	}
}

func reactionTargetID(m *storage.StoredMessage) string {
	if id := m.Message.Message.GetReactionMessage().GetKey().GetID(); id != "" {
		return id
	}
	return m.Message.Message.GetEncReactionMessage().GetTargetMessageKey().GetID()
}

func standaloneEvidence(m *storage.StoredMessage, target string) reactionEvidence {
	e := reactionEvidence{ActionID: m.Info.ID, Chat: m.Info.Chat.String(), Sender: m.Info.Sender.String(), Alt: m.Info.SenderAlt.String(),
		Name: m.Info.PushName, Mine: m.Info.IsFromMe, Unknown: !reactionUser(m.Info.Sender) || m.Info.IsGroup != (m.Info.Chat.Server == types.GroupServer)}
	e.content(m.Message.Message, target)
	return e
}

func validReactionActionID(id, original string) bool {
	return id != "" && id != original && len(id) <= 128 && strings.TrimSpace(id) == id && !strings.ContainsRune(id, 0)
}

func syncedActor(key *waCommon.MessageKey, m *storage.StoredMessage) reactionEvidence {
	e := reactionEvidence{Chat: key.GetRemoteJID(), Sender: key.GetParticipant(), Mine: key.GetFromMe()}
	if key == nil || key.FromMe == nil || !validReactionActionID(key.GetID(), m.Info.ID) {
		e.Unknown = true
	} else {
		e.ActionID = key.GetID()
	}
	if e.Sender == "" && !e.Mine && !m.Info.IsGroup {
		e.Sender = e.Chat
	}
	return e
}

func syncedEvidence(m *storage.StoredMessage) []reactionEvidence {
	records, overflow := limitedSyncedEvidence(m, maxReactionEvidence)
	if overflow {
		return []reactionEvidence{{Unknown: true}}
	}
	return records
}

func limitedSyncedEvidence(m *storage.StoredMessage, limit int) ([]reactionEvidence, bool) {
	src := m.SourceWebMsg
	if len(src.GetReactions()) > limit {
		return nil, true
	}
	var result []reactionEvidence
	for _, r := range src.GetReactions() {
		e := syncedActor(r.GetKey(), m)
		e.Text, e.At = r.GetText(), r.GetSenderTimestampMS()
		if r.Text == nil {
			e.Unknown = true
		}
		result = append(result, e)
	}
	for _, a := range src.GetMessageAddOns() {
		msg := a.GetMessageAddOn()
		if a.GetMessageAddOnType() != waWeb.MessageAddOn_REACTION && msg.GetReactionMessage() == nil && msg.GetEncReactionMessage() == nil {
			continue
		}
		if len(result) >= limit {
			return nil, true
		}
		e := syncedActor(a.GetMessageAddOnKey(), m)
		if c := a.GetAddOnContextInfo(); c != nil && uncertainExpiry(c.GetMessageAddOnDurationInSecs(), c.MessageAddOnExpiryType) {
			e.Unknown = true
		} else {
			e.content(msg, m.Info.ID)
		}
		if e.At == 0 {
			e.At = a.GetSenderTimestampMS()
		}
		if a.GetMessageAddOnType() != waWeb.MessageAddOn_REACTION && a.GetMessageAddOnType() != waWeb.MessageAddOn_UNDEFINED {
			e.Unknown = true
		}
		result = append(result, e)
	}
	if len(result) > 0 {
		// ParseWebMessage assigns the conversation's chat to Info. A nested
		// source key must still belong to the same original.
		if k := src.GetKey(); k == nil || k.GetID() != m.Info.ID || k.FromMe == nil || k.GetFromMe() != m.Info.IsFromMe || k.GetRemoteJID() != m.Info.Chat.String() {
			return []reactionEvidence{{Unknown: true}}, false
		}
	}
	return result, false
}

// Keep lost synced evidence inside the original row's existing CAS. The
// private field travels with that row on delete and is never part of RPC JSON.
const maxReactionEvidence = 8192

// Decode the private array incrementally. The enclosing JSON is already
// validated by encoding/json. A sentinel entry ends collection immediately.
type reactionHistory struct {
	timeConflict bool
	limit        int
	records      []reactionEvidence
	overflow     bool
}

func (h *reactionHistory) UnmarshalJSON(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
		return errors.New("invalid retained reaction history")
	}
	for d.More() {
		if len(h.records) >= h.limit {
			h.overflow = true
			h.records = nil
			return nil
		}
		var e reactionEvidence
		if err := d.Decode(&e); err != nil {
			return err
		}
		h.records = append(h.records, e)
	}
	return nil
}

func retainedReactions(data []byte) ([]reactionEvidence, bool, error) {
	if !bytes.Contains(data, []byte(`"MinReaction`)) {
		return nil, false, nil
	}
	var row struct {
		MinReactionHistory      reactionHistory
		MinReactionTimeConflict json.RawMessage
	}
	row.MinReactionHistory.limit = maxReactionEvidence
	if err := json.Unmarshal(data, &row); err != nil {
		return nil, false, err
	}
	if row.MinReactionHistory.overflow {
		row.MinReactionHistory.records = []reactionEvidence{{Unknown: true}}
	}
	return row.MinReactionHistory.records, len(row.MinReactionTimeConflict) > 0, nil
}

func keepSyncedReactions(data, prior []byte, accepted, current, incoming *storage.StoredMessage, timeConflict bool) ([]byte, error) {
	if !accepted.IsReal {
		return data, nil
	}
	other := current
	if accepted == current {
		other = incoming
	}
	records, priorConflict, err := retainedReactions(prior)
	if err != nil {
		return nil, err
	}
	more := syncedEvidence(other)
	if !timeConflict && !priorConflict && len(records)+len(more) == 0 {
		return data, nil
	}
	if (len(more) > 0 || accepted != current) && (accepted.Info.Chat.ToNonAD() != other.Info.Chat.ToNonAD() || accepted.Info.IsFromMe != other.Info.IsFromMe ||
		accepted.Info.IsGroup != other.Info.IsGroup || !sameSender(accepted.Info.Sender, other.Info.Sender, other.Info.SenderAlt) && !sameSender(accepted.Info.SenderAlt, other.Info.Sender, other.Info.SenderAlt)) {
		// Both the previous snapshot and retained records belong to the
		// previous original. A reused component ID cannot carry them over.
		if accepted != current {
			records = nil
		}
		more = []reactionEvidence{{Unknown: true}}
	}
	seen := make(map[reactionEvidence]bool)
	for _, e := range syncedEvidence(accepted) {
		seen[e] = true
	}
	var history []reactionEvidence
	for _, e := range append(records, more...) {
		if seen[e] {
			continue
		}
		seen[e] = true
		history = append(history, e)
		if len(history) > maxReactionEvidence {
			history = []reactionEvidence{{Unknown: true}}
			break
		}
	}
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if timeConflict || priorConflict {
		obj["MinReactionTimeConflict"] = json.RawMessage("true")
	}
	delete(obj, "MinReactionHistory")
	if len(history) > 0 {
		obj["MinReactionHistory"], err = json.Marshal(history)
		if err != nil {
			return nil, err
		}
	}
	return json.Marshal(obj)
}

// An event ID denotes one immutable action. A key-only duplicate, a stale
// version or a conflicting sender must not erase a known removal.
func keepReactionAction(current, incoming *storage.StoredMessage) bool {
	id := reactionTargetID(current)
	if id == "" {
		return false
	}
	before, after := standaloneEvidence(current, id), standaloneEvidence(incoming, id)
	return after.Unknown || after.At <= 0 || before.Chat != after.Chat || before.Sender != after.Sender ||
		before.Mine != after.Mine || !before.Unknown && after.At <= before.At
}
