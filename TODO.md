# TODO

## Ideas

These are some ideas for improvements that may or may not make sense
or come to fruition. Here just to percolate.

### Provide a way to do schema migration for subscriptions `updated_at`
`ensure-schema` creates the `updated_at` column on fresh installs but
existing installs won't get it. Add `ALTER TABLE ... ADD COLUMN IF NOT
EXISTS updated_at ...` so upgrades work without manual intervention.

### Return `:index-key?` in return of `list-topics`
The `topics` table doesn't store whether a btree key index was
created, so there's no way to retrieve that info later short of
querying `pg_indexes`. Either store it in the table or document the
limitation.

### A `:from` option for consumers
A consumer creates a missing subscription at cursor 0, and
`reset-consumer-offset!` only moves an existing one, so starting a new
group elsewhere takes an `ensure-subscription :from ...` call before
`start-consumer` (the README says so). A `:from` option on the consumer
constructors, passed through to that `ensure-subscription`, would do it
in one step.

### Pause/resume a consumer
Closing and restarting is the only option. A pause/resume mechanism
would let operators temporarily halt consumption without losing the
connection or restarting threads.

### Poison records block or crash the whole batch
Currently, if a deserializer throws for a single record, the entire
batch fails and the consumer's exception handler is invoked. Likewise,
with the `:tx-wrap` commit mode a handler that keeps throwing
on a record blocks the group, retrying on every notification/poll with
no backoff or retry limit. Consider
per-record error handling so that one corrupted record doesn't prevent
the rest of the batch from being processed (e.g. skip-and-log, or a
dead-letter callback option on `start-consumer`).


## Correctness

### `:lag` over-counts across eid gaps
`:lag` is `max_eid - cursor`, which over-counts when there are
sequence gaps (rolled-back inserts). It's documented as an upper
bound; it could be computed with a count when it's small.

## Performance

### NOTIFY serializes notifying commits database-wide
Postgres takes a global lock at commit for any transaction that issued
a NOTIFY, so commits from all producers on all topics are serialized
through it. The README's best practices recommend batching with
`append!`. Possibly consider an opt-in mode that skips the trigger and
relies on polling for very hot topics.

### Per-call topic lookup in `append!`
With a string topic, `insert-records` still runs a `fetch-topic`
lookup on every call. Callers can pass a topic map to skip it; a
per-config cache (an atom from `make-config`, evicted by
`remove-topic!`, retried once on `undefined_table`) would make the
string form fast too.

### Retention via DELETE causes bloat
`trim-topic!` deletes rows, which leaves dead tuples and depends on
vacuum. Kafka just drops whole log segments. Consider an opt-in
time-range partitioned layout for `log__*` tables so retention becomes
`DROP`/`DETACH PARTITION`.

### Hot subs row per group
Each consumer fetch is its own transaction that locks and updates the
group's `subs` row. `init!` now creates `subs` with `fillfactor = 50`,
so those updates can be HOT updates. Still to do:
- Existing installs keep the default fillfactor. `ALTER TABLE ... SET
  (fillfactor = 50)` (only affects pages written after it, unless the
  table is rewritten) could go in `init!` alongside the `updated_at`
  migration.
- Document the trade-off with `:max-records`: bigger batches mean fewer
  updates to the row.

## Kafka parity (document as non-goals, or consider)
- Partitions / scale-out within a single group.
- Log compaction by key.
- Seeking by timestamp (`reset-consumer-offset!` only takes an eid;
  the BRIN index on `timestamp` would make this cheap).
- Group rebalancing.

## Docs
- `append!` with a caller-supplied `:conn` acts as a transactional
  outbox, a real advantage over Kafka that the README only mentions in
  passing. (Effectively-once processing with `:tx-wrap` is covered.)

## Tests
- `add-topic-spec-test` sometimes errors: the generator can produce the
  same topic name twice ("Topic name collision").
- Consumer tests sleep and poll for state. Driving the worker directly
  with `wake!`, with no scheduler or listener, would make the lock,
  standby, and reconnect tests deterministic.
