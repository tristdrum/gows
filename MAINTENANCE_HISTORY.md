# Min maintenance history

The private `GetMaintenanceHistory` RPC returns fixed-window keyset pages and
provider-observed coverage. It does not claim complete global WhatsApp history.

Keep the notification registration synchronous before goroutines. Manual history
acknowledgements follow checked auxiliary writes, ordinary storage and a durable
stored marker. Never equate `OfflineSyncCompleted` with finished persistence.

The additive `gows_maintenance_*` tables preserve the existing migration version.
Legacy writes must keep working and invalidate coverage. Exact message ID/chat/time
registrations, including original edit/revoke targets, authorize writes; unrelated
pending work never does. Triggers use standard SQL, not connection-local UDFs.
Status, newsletters and broadcasts are excluded from seed, activity, reads and raw
payloads regardless of grants. Validated PN/LID aliases remain intact. Metadata retains no deleted content. Invalidate coverage
on dedicated `.min-maintenance-history-restored` markers before exposing the store.

Run `go test -race -p 2 ./gows ./storage/sqlstorage ./server` from `src` after generating
protobuf bindings. Tests use temporary databases and failure-injection fixtures;
never connect a customer session for this suite. Live-image/delivery proof belongs
to Min's authorized release, whose canonical contract is
`min.cool/docs/GOWS_MAINTENANCE_HISTORY.md`.

PostgreSQL boundary tests use a caller-created local `gows_*_test` database through
`GOWS_TEST_POSTGRES_DSN`; they clear only its public schema. The optional
`GOWS_SEED_TIMING=1 go test ./storage/sqlstorage -run ^TestMaintenanceSeedTiming$ -count=1 -v`
rehearsal creates/removes 28 synthetic SQLite databases with four parallel starters.
Its local warm-cache timing is not Linux image or live readiness proof.

Maintenance pages reconcile every LID in their time window against the durable
provider mapping before chat filtering and token calculation. Cached callback
hints cannot authorize a PN alias. Reassignment/removal invalidates affected
window tokens, including a LID moving out of the selected chat; unresolved LIDs
and unknown LID filters hold coverage. PostgreSQL uses one repeatable-read snapshot
for mapping reconciliation and the page. No WhatsApp request is made.

## Retained imports and reaction certainty

Normal new jobs use the pinned client's media download, bounded decompression
and a side-effect-free decoder before checking history aliases. The provider's
combined download-and-store method can overwrite a newer alias and compact its
input slice before verification. Use the current two-way mapping when several
historical aliases exist. Insert only an unbound pair. Check the durable SQL
mapping in the same transaction, including on retries, and reconcile the
provider cache after adding new mappings. Global settings, nonce, salt and
message secrets stay on the normal import path. A conflict keeps the job open.

For a private, read-only inventory, run the installed history repair executable
with `audit-imports --db /absolute/path/to/gows.db` on the verified session.
It inspects exhausted storage failures only. It opens the existing database in
read-only mode and emits aggregate counts. It does not contact WhatsApp or run
session boot, handlers, receipts, dispatch or repair writes. External references
are counted without downloading them. Inline records are bounded by compressed
and expanded byte limits, depth, job count and message count. The first-seen
synced reaction count includes only the original snapshot's reactions array.
An absent ID could have been cleared, revoked or expired. A present ID alone
does not prove the same live message. Never use this report as a replay manifest.

Reaction chronology is independent of the voice maintenance page and release
evidence. Keep unknown losses and interrupted registration conservative across
restarts and rollback. The old storage cutoff remains on disk. Its versioned
refinement survives only while it matches the broad cutoff. Per-session tables
retain affected and revoked component IDs without message bodies. A previous
writer can discard the refinement and will therefore restore broader uncertainty.
Recovery does not rearm, acknowledge, delete or change existing jobs or holds.

When a revoked reaction is deleted, its original message ID comes from the
deleted database row in that same transaction. A delayed removal cannot
silently expose a previous reaction. Activity expiry preserves a conflicting
original time as an ID-only clock warning. It limits time-based coverage
without discarding otherwise verifiable reaction evidence. Seeding and expiry
compare the same provider second across time zones and fractional seconds.
