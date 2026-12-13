package sqlstorage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"github.com/devlikeapro/gows/storage"
)

func (a indexAliases) summary(session storage.ReactionSession, t *reactionTarget, offset, limit int) *storage.ReactionSummary {
	out := storage.UnavailableReactions()
	out.Coverage = "available_synced_history"
	latest := make(map[string]reactionEvidence)
	names := make(map[string]reactionEvidence)
	unknown := make(map[string]bool)
	conflict := make(map[string]bool)
	if t.overflow || session.Unsettled {
		out.Coverage = "partial"
	}
	if !t.overflow {
		for _, e := range t.evidence {
			actor, ok := a.actor(session, t.original, e)
			if !ok {
				unknown[actor] = true
				out.Coverage = "partial"
				continue
			}
			if e.Name != "" && (e.At > names[actor].At || e.At == names[actor].At && e.Name < names[actor].Name) {
				names[actor] = e
			}
			old := latest[actor]
			if e.At > old.At {
				latest[actor] = e
				delete(conflict, actor)
			} else if e.At == old.At && e.Text != old.Text {
				// A removal at the same millisecond must never revive a prior
				// emoji. Conflicting positive values have no reliable ordering.
				if e.Text == "" {
					latest[actor] = e
					delete(conflict, actor)
				} else if old.Text != "" {
					conflict[actor] = true
				}
			}
		}
	}
	if len(conflict) > 0 {
		out.Coverage = "partial"
	}
	out.OwnKnown = out.Coverage == "available_synced_history"
	actors := make([]storage.ReactionActor, 0, len(latest))
	for id, e := range latest {
		if unknown[""] || unknown[id] || conflict[id] || e.Text == "" || !out.OwnKnown && e.Mine {
			continue
		}
		if e.Mine {
			out.MyReaction = &e.Text
		}
		out.Counts[e.Text]++
		out.Total++
		if limit > 0 {
			r := storage.ReactionActor{ActorID: id, FromMe: e.Mine, Emoji: e.Text, TimestampMS: e.At}
			if n := names[id].Name; n != "" {
				r.Name = &n
			}
			actors = append(actors, r)
		}
	}
	if limit > 0 {
		sort.Slice(actors, func(i, j int) bool { return actors[i].ActorID < actors[j].ActorID })
		// Bind the revision to the entire visible set, not the requested slice.
		info := t.original.Info
		raw, _ := json.Marshal([]any{info.ID, info.Chat, info.Sender, info.IsFromMe, info.Timestamp, out, actors})
		digest := sha256.Sum256(raw)
		start := min(offset, len(actors))
		end := min(start+limit, len(actors))
		out.ReactionDetails = &storage.ReactionDetails{ChatVerified: true, Actors: actors[start:end], Revision: hex.EncodeToString(digest[:])}
		if end < len(actors) {
			out.NextOffset = &end
		}
	}
	return out
}
