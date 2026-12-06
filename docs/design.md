# Records core

The first slice deliberately keeps the layers separate:

```text
SQLite projection  <- fast local reads and search
op log             <- durable, device-scoped, idempotent sync
transport          <- SSH today, Unibus next
schema             <- namespaced record meaning
book               <- ownership and future encryption boundary
```

## Op

```json
{
  "op_id": "op-...",
  "book_id": "personal/avery/contacts",
  "device_id": "uuid",
  "seq": 1,
  "hlc": 1793838952614,
  "kind": "contact.put",
  "entity_id": "contact-...",
  "body": { "...": "schema payload" }
}
```

`op_id` is a BLAKE3 digest of the envelope and body. `(book_id, device_id, seq)`
is unique. Re-delivery is a no-op — including locally: `append` compares against
the newest op for the entity on the same device, so a producer that restates
what it already wrote adds nothing. That is what lets an adapter re-attach to a
streaming harness and still hold one copy of the transcript.

## Sync

Each side publishes a vector:

```json
{"book_id":"personal/avery/contacts","devices":{"<device>":591}}
```

The peer sends ops with `seq > vector[device]`. The receiver verifies the op id,
applies the projection, and appends the op. No global order is assumed.

## Materialization order

The projection is deterministic under reordering and restart. For one entity,
the winning op is the greatest under:

```text
(updated_hlc, origin, deleted, op_id)
```

- Higher `updated_hlc` wins.
- Equal HLC is ordered by the lexical `origin` (the existing policy).
- Equal HLC **and** origin prefers a tombstone over a live write, then the
  lexical `op_id`. A delete can therefore never be resurrected by an
  equal-HLC/equal-origin put.
- Replaying an already-durable op re-applies the projection, so a restart or a
  partial older writer heals a missing/stale materialized row without deleting
  or rewriting the op log.

`updated_hlc` is producer-supplied. This ordering is deterministic across
permutations; it does not normalize a producer that mixed millisecond and
microsecond HLC scales. That is a separate clock migration and must not be
fixed by silently rewriting history.

## ACK reconciliation

`records.sync.ack.v1` carries exact durable receipts:

```json
{"book_id":"…","op_id":"op-…","digest":"blake3:…","peer_id":"records.studio"}
```

The sender clears an outbox row only when the receipt matches the exact book,
op id and body digest it sent, and the ACK came from the authenticated peer it
dialled. A vector is a resume hint, not an acknowledgement: vector coverage,
counts, HLC, or an unauthenticated “applied N” claim never clear a row. A lost,
empty, partial, wrong-book, wrong-peer, wrong-op or wrong-digest ACK leaves the
row durable for retry. An old peer that omits receipts acknowledges nothing.

## Why SQLite

SQLite is the local materialized view and index, not the sync authority. It
gives instant list/search and survives restart. PostgreSQL 17 will use the same
logical schema for always-on nodes; it will be a backend, not the sync protocol.

## What is deferred

- encryption and key wrapping
- multi-field merge/conflict retention
- team/company book grants
- share projections and tickets
- CardDAV/CalDAV
- Unibus provider/consumer transport
- calendar recurrence and alarms
