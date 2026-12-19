# Message history integrity

`storage.IsRealMessage` is the canonical classifier for unwrapped provider
content. `SqlMessageStore.UpsertOneMessage` chooses the accepted representation
and updates its JSON, indexed classification and routing fields atomically.
Real content survives key-only duplicates, normalized edits survive original
message replay, and status is monotonic across delivery, history and receipts.
Receipts use `UpdateMessageStatus`; they must not upsert a previously read
message snapshot. Existing revoke/delete handlers remain authoritative.

## Edited message projection

Stored history merges a supported `MESSAGE_EDIT` protocol into the existing
original message instead of treating its notification as new user content.
Both raw API events and normalized linked-device/history events must retain a
verifiable protocol target and positive provider `TimestampMS`. The store checks
the authenticated event's chat, sender and ownership against the original row;
device qualifiers and explicit sender alternate identities do not change the
original identity. The nested key uses the editor's perspective, so an incoming
direct edit names this account as its recipient rather than the editor's chat.

Only text or image/video/document captions change. The merge preserves original
send time, ID, sender, media artifacts, receipt status and unknown retained JSON
fields. `RawMessage` and `SourceWebMsg` content stay consistent. Internal `MinEdit`
metadata records version `1`, `edited_at_ms` and `original_timestamp_ms` separately
from `Info.Timestamp`; zero original time means legacy edited content cannot
prove it. Newer provider versions win. Older versions and equal-version duplicates
or conflicts retain the already accepted content, so receipt/history replay cannot
undo an edit. It does not create an edit-content audit trail.

Raw protocol frames remain under their own non-real IDs for provider resend and
acknowledgement handling, and stay excluded from visible history. Applying an
edit is update-only: a missing original or concurrent delete is not recreated.
This forward correction does not backfill historical protocol rows, queue edits
that arrived before their original, or add generic revoke tombstones. Unsupported
or unverifiable edit envelopes fail without replacing original content; ordinary
non-edit storage behavior is unchanged.

An update retries a bounded compare-and-set when another writer changes the
payload. Malformed existing payloads fail without replacement. A delete observed
during an update is not reinserted. This does not introduce persistent revoke
tombstones or change the handling of a new delivery after an already completed
delete.

The separate [current Status buffer](STATUS_HISTORY.md) adds bounded revoke
tombstones only for explicitly authorized Status capture. Generic message
storage continues to exclude Status; ordinary chat semantics above are unchanged.

## Synced reactions

`GetMessages.min_reactions` opts into per-original `MinReactions` summaries.
Opt-in requests require an explicit page limit of 1 to 100. Ordinary history
requests retain their existing limits.
`GetMessageReactions` accepts the requested chat JID, original message ID,
offset and limit (default 50, maximum 100). It checks the linked device,
ordinary chat, sender, direction and supported original content, then returns
the original plus one actor page and a revision over the full projected set.
Callers must bind continuation to the same session, chat, original and revision.
Use the reaction's provider display name first and the linked device's
provider push name when missing. Never read saved contact labels under
`chats:read`. No request downloads history, emits receipts or alters unread counts.

A group requires a matching cached `gows_groups` JID and explicit boolean
`IsAnnounce` and `IsDefaultSubGroup` flags. Both true identify a community
announcement group. An admin-only ordinary group remains eligible. Missing,
invalid, incomplete or mismatched metadata leaves summaries unavailable
and blocks the detail lookup used to verify changes. Reads never fetch a
group or warm a cache.

GOWS indexes structured standalone reaction target IDs regardless of the
legacy `is_real` bit. The expression index is additive and leaves
`gows_migrations` unchanged for rollback. The first startup builds it over
retained history. The old image can keep writing
rows, but lacks the new duplicate protection. Roll back consumers with GOWS.
Ordinary bodies are never rewritten to apply a standalone reaction. During
an existing duplicate or edit CAS, private `MinReactionHistory` retains synced
reaction and add-on evidence that would otherwise be discarded. It follows
the original's deletion and stays out of RPC JSON.

Read the nested target key from the actor's perspective. Only provider LID
mappings, linked-device identities and explicit source alternates establish
aliases. Per actor the latest sender timestamp wins, including blank removals.
At an equal timestamp removal wins and conflicting non-empty values remain
unknown. Reaction event persistence completes before the send returns.
Opt-in pages use the ordinary history filters, sort and pagination. They
select indexed identity and content together, decoding each original and
its private retained evidence once. Originals, aliases, group checks, actions
and the session ledger share one read-only SQL snapshot.
Pending writes withhold owner certainty. Historical storage faults apply to
originals predating the durable `storage_gap_before` boundary. A later
diagnostic cannot clear that boundary. The separate ordinary activity
ledger's untracked flag does not determine reaction coverage.

`available_synced_history` covers only retained evidence. Unsupported sources
have `unavailable` coverage in batches and no detail result. Encrypted,
time-limited, ambiguous, unsettled or excessive evidence yields `partial` coverage.
Action queries use batches of up to 100 target IDs. Embedded and standalone
evidence share one budget of 8,192 entries per page plus an overflow sentinel.
Overflow withholds counts for the whole page without additional lookups.
An independent exact lookup has its own budget.
Incomplete totals count verified observations only. A zero with incomplete
coverage cannot prove an empty set. Never infer a no-op when `own_known` is
false. Only explicit actor pages expose projected actor records. Consumers
must strip raw `SourceWebMsg.reactions` and `messageAddOns` before exposing
normalised data.

Run focused regressions from `src/`:

```sh
go test ./storage/... ./gows ./server
go test -race ./storage/sqlstorage ./gows ./server -run 'TestMessageIntegrity(CAS|Concurrent|Receipts)|TestReaction'
```

The integrity tests always use temporary SQLite databases. To also run against
PostgreSQL, set `GOWS_TEST_POSTGRES_DSN` through a private local environment file.
It must identify a disposable loopback database named `gows_*_test`; the harness
runs the actual provider migrations. Never use a live session or application
database. The tests skip PostgreSQL when the variable is absent.

Generate ignored protobuf sources with `make build-proto` if needed; `protoc`,
`protoc-gen-go` and `protoc-gen-go-grpc` must be on PATH.

## Explicit historical repair

Build from `src/` with
`go build -o ../bin/gows-history-repair ./cmd/history-classification-repair`.
The standalone command opens an existing SQLite file directly; it runs no
migrations, session startup, webhooks or WhatsApp operations.

```sh
gows-history-repair audit --db /absolute/provider.db --group fixture@g.us \
  --since 1700000000 --until 1700000100 --ids exact-provider-id \
  --max-candidates 1 --manifest /private/new-manifest.json
gows-history-repair apply --db /absolute/provider.db --manifest /private/new-manifest.json
gows-history-repair rollback --db /absolute/provider.db --manifest /private/new-manifest.json
```

Audit uses SQLite `mode=ro` and `query_only`, an exact group and exclusive-end
time window, at most 100 candidates and at most 1,000 selected source rows.
`--ids` restricts the scope further and requires every supplied ID to exist
inside the group/window. Reports contain counts only. The manifest is created
exclusively with mode 0600 and contains private message payloads, exact
before/after states and digests; never commit, print or share it.

Only intact content classified as real is eligible. Prefer correcting only the
indexed column; correct serialized `IsReal` only when needed. Unknown fields
are preserved. Malformed/ambiguous rows are reported and excluded, and a
key-only payload with inconsistent classification stays unresolved. This tool
cannot recover overwritten content.

Apply and rollback validate the entire manifest and perform one transaction.
Every row must still match its expected payload, classification, group and
timestamp. A changed/missing candidate refuses the transaction. Repeating the
same operation skips rows already at its target state. Rollback refuses rows
changed by newer provider activity.

The caller must separately approve the exact live scope and revalidate durable
account/session/shard/epoch routing plus the active process's database path
immediately before a production operation. This file-level command cannot
establish those application routing facts. Run the exact known row first, then
separately audit any approved bounded remainder.

## Reaction failures and old imports

An eligible original must postdate the most recent relevant unresolved evidence.
Only validated terminal storage failures after five attempts can use an import
cutoff. Inline evidence also checks the decoded provider timestamps. Indirect
non-blocking data uses the immutable registration second with clock allowance.
Current writes, in-flight downloads, missing evidence, time contradictions and
other failures stay partial. The aggregate compressed read budget is 8 MiB.
Only bounded digest and time metadata are cached within the session.

An unrelated metadata failure after successful storage retains the voice warning
without hiding verified reactions. A failed message, reaction or revoke with an
exact target affects that target. Failed identity changes and unidentifiable losses
stay broad. Revoked messages and reaction references remain excluded across
physical deletion, stale duplicates and short-lived activity pruning. Checks run
in the same read transaction as the indexed original, embedded actions and alias
map. See [the maintenance contract](MAINTENANCE_HISTORY.md) for the read-only
audit of older jobs and rollback behaviour.
