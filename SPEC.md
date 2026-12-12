# Getter Cache-Coherence Protocol (GCP/1.0)

```
Getter Gateway Project                                   Specification
Category: Informational (project-local)                  GCP/1.0
```

## Status of This Memo

This document specifies version 1.0 of the Getter Cache-Coherence
Protocol (GCP/1.0), the invalidation protocol intended to keep the
in-memory caches of multiple Getter Gateway nodes coherent with one
another.

**Honest status:** the transport is specified, the reference
implementation is in-process only. The shipped code
(`getter/coherence.py`) implements the message codec and the node
logic defined here and is tested with two nodes wired together by an
in-memory bus. **No network transport is shipped.** A deployed Getter
Gateway today is a single node with an in-memory cache; nothing in
this document should be read as claiming otherwise. This memo is a
project-local specification written in RFC style; it is not an IETF
RFC and has not been reviewed by any standards body.

Distribution of this memo is unlimited (MIT licence, see `LICENSE`).

## Abstract

Getter Gateway nodes cache upstream HTTP responses. When one node
invalidates a cached entry — because an uncacheable write passed
through it, or because an operator or the gateway itself dropped the
entry — peer nodes holding the same key must drop their copies too,
or they will keep serving stale data until TTL expiry. GCP/1.0 is a
small JSON-lines protocol for that job: nodes announce themselves
with `HELLO`, broadcast versioned invalidations with `INV`, confirm
receipt with `ACK`, and probe liveness with `PING`/`PONG`. The
protocol is deliberately minimal: six field names, five message
types, idempotent application, and explicit rules for ordering,
loss, and duplication. It provides no authentication and no
encryption in version 1.0 (see Section 10); it is designed for a
trusted network segment and says so plainly.

## Table of Contents

1. Introduction
2. Terminology
3. Protocol Overview
4. Message Format
5. Node State
6. Invalidation Semantics
7. Ordering, Loss, and Duplication
8. Acknowledgement and Retransmission
9. Liveness and Membership
10. Security Considerations
11. IANA Considerations
12. Conformance
13. References

## 1. Introduction

A single Getter Gateway node needs no coherence protocol: its cache
is the only copy. The moment two nodes sit in front of the same
upstream, a write through node A invalidates A's copy of a path
while node B keeps serving its copy until its TTL expires. Bounded
staleness via TTL is sometimes acceptable; GCP/1.0 exists for
deployments where it is not, and where "the write happened, so the
next read anywhere must not see the old value" is the requirement.

GCP/1.0 takes the simplest approach that satisfies that requirement
without pretending to be a consensus protocol:

* Invalidations, not values, are propagated. A node never sends a
  cached body to a peer; it only tells peers to drop a key. The next
  request for that key re-fetches from upstream through the normal
  coalescing path.
* Every invalidation carries a per-key version, so receivers can tell
  a new invalidation from a retransmitted or reordered old one.
* Every message carries the sender's node identity, an epoch that
  changes on restart, and a sequence number, so receivers can detect
  restarts, duplicates, and gaps.
* Delivery is at-least-once with acknowledgement and bounded
  retransmission; application is idempotent, so duplicates are
  harmless.

GCP/1.0 does **not** provide linearizability, read-your-writes
across nodes before the `INV` lands, or any guarantee about a node
that is partitioned away. Section 6.4 states the exact guarantee.

## 2. Terminology

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT",
"SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this
document are to be interpreted as described in RFC 2119 / RFC 8174
when, and only when, they appear in all capitals.

* **Node** — one Getter Gateway process participating in GCP/1.0.
* **Peer** — another node, from one node's point of view.
* **Key** — a cache key, exactly as the gateway computes it:
  `METHOD + path + "?" + query`, path and query verbatim (for
  example `GET /api/products/42?`). A key is an opaque string to
  GCP/1.0; nodes MUST NOT parse it beyond equality comparison.
* **Entry** — a cached response stored under a key.
* **Invalidation** — dropping the entry for a key, if one exists.
  Invalidating a key with no entry is a successful no-op.
* **Version** — a per-key, monotonically increasing integer assigned
  by the node originating an invalidation (Section 6.2).
* **Epoch** — an integer identifying one incarnation of a node. It
  MUST change every time the node restarts (Section 5.2).
* **Sequence number (`seq`)** — a per-node, per-epoch, monotonically
  increasing integer identifying one message from that node
  (Section 5.3).

## 3. Protocol Overview

A node joins by sending `HELLO` to its peers. Thereafter:

1. When a node invalidates a key locally (an uncacheable method with
   a 2xx/3xx upstream response, or any other local drop), it assigns
   the key its next version and broadcasts `INV` for that key and
   version to all known peers.
2. A peer receiving `INV` drops its entry for the key if the version
   is newer than the last version it applied from that origin
   (Section 6.3), and replies `ACK` whether or not it held an entry.
3. The origin retransmits `INV` to any peer that has not acknowledged
   it, with backoff, up to a bounded number of attempts
   (Section 8).
4. Nodes exchange `PING`/`PONG` to detect dead peers; a peer that
   stops answering is removed from the retransmission set so one
   dead node cannot block invalidation of the rest.

The protocol is transport-agnostic: any channel that delivers lines
of text (a TCP connection per peer pair is the intended deployment)
can carry it. The reference implementation ships no transport; the
codec and node logic are exercised over an in-memory bus.

## 4. Message Format

### 4.1. Encoding

Messages are encoded as JSON Lines: one JSON object per line,
UTF-8 encoded, terminated by a single line-feed character (`\n`,
U+000A). A receiver MUST ignore empty lines. A line that is not a
valid JSON object, or that fails the validation rules of
Section 4.4, MUST be discarded without closing the channel and
without changing node state; one malformed line MUST NOT be able to
kill a peer connection or the node.

### 4.2. Fields

Every message is a JSON object drawn from exactly these six field
names. These names are binding; implementations MUST NOT rename,
abbreviate, or case-fold them.

| Field     | Type    | Meaning |
|-----------|---------|---------|
| `type`    | string  | Message type: `INV`, `ACK`, `HELLO`, `PING`, or `PONG`. |
| `node_id` | string  | Identity of the sending node. Stable across restarts of the same node; unique within the deployment. |
| `epoch`   | integer | Incarnation of the sending node (Section 5.2). |
| `seq`     | integer | Sequence number of this message in the sender's per-epoch sequence (Section 5.3). For `ACK` and `PONG`, `seq` echoes the sequence number being acknowledged / answered (Sections 4.3, 8.1). |
| `key`     | string  | Cache key the message concerns. Present on `INV` and `ACK`; absent otherwise. |
| `version` | integer | Per-key invalidation version. Present on `INV` and `ACK`; absent otherwise. |

Receivers MUST ignore fields they do not recognise, so that a
future minor revision can add optional fields without breaking
1.0 nodes. Senders of GCP/1.0 MUST NOT emit fields other than the
six above.

### 4.3. Message Types

**`HELLO`** — node join / restart announcement.
Fields: `type`, `node_id`, `epoch`, `seq`. Sent when a node starts
and whenever it (re)connects to a peer. It announces the sender's
current epoch; see Section 5.2 for how receivers react to an epoch
change. A node receiving `HELLO` from a previously unknown
`node_id` adds that node to its peer set. `HELLO` is not
acknowledged; the peer's own `HELLO` (or any subsequent message)
serves as evidence of life.

```json
{"type":"HELLO","node_id":"gateway-a","epoch":1718035200,"seq":1}
```

**`INV`** — invalidate a key.
Fields: `type`, `node_id`, `epoch`, `seq`, `key`, `version`.
Broadcast by the node that invalidated the key locally. Semantics in
Section 6.

```json
{"type":"INV","node_id":"gateway-a","epoch":1718035200,"seq":42,"key":"GET /api/products/42?","version":7}
```

**`ACK`** — acknowledgement of an `INV`.
Fields: `type`, `node_id`, `epoch`, `seq`, `key`, `version`.
Here `node_id` and `epoch` identify the **acknowledging** node,
while `seq`, `key`, and `version` echo the `INV` being
acknowledged. An `ACK` is sent for every `INV` received, including
duplicates and already-superseded versions, so that retransmission
can stop (Section 8.1).

```json
{"type":"ACK","node_id":"gateway-b","epoch":1718035191,"seq":42,"key":"GET /api/products/42?","version":7}
```

**`PING`** — liveness probe.
Fields: `type`, `node_id`, `epoch`, `seq`. The receiver MUST reply
with `PONG` echoing `seq`.

```json
{"type":"PING","node_id":"gateway-a","epoch":1718035200,"seq":43}
```

**`PONG`** — liveness reply.
Fields: `type`, `node_id`, `epoch`, `seq`, where `node_id`/`epoch`
identify the replying node and `seq` echoes the `PING` being
answered.

```json
{"type":"PONG","node_id":"gateway-b","epoch":1718035191,"seq":43}
```

### 4.4. Validation

A receiver MUST discard a message if any of the following hold:

* `type` is missing, not a string, or not one of the five types;
* `node_id` is missing, not a string, or empty;
* `epoch` or `seq` is missing, not an integer, or negative;
  (booleans are not integers for this purpose, even in languages
  where `bool` is a subtype of `int`);
* for `INV` and `ACK`: `key` is missing, not a string, or empty, or
  `version` is missing, not an integer, or negative.

A message whose `node_id` equals the receiver's own `node_id` and
whose `epoch` equals the receiver's own epoch is an echo of the
receiver's own traffic and MUST be ignored.

## 5. Node State

### 5.1. Identity

Each node has a `node_id`: a non-empty string, stable across
restarts, unique within the deployment. How ids are assigned
(configuration, hostname, orchestrator identity) is out of scope.
Two concurrently running nodes MUST NOT share a `node_id`; GCP/1.0
cannot distinguish them and coherence between them is undefined.

### 5.2. Epoch

Each incarnation of a node has an `epoch`: a non-negative integer
that MUST be different from every previous incarnation of the same
`node_id`, and SHOULD be greater than all of them (a Unix timestamp
in seconds at process start, or a persisted counter incremented on
start, both satisfy this in practice; a timestamp can repeat if a
node restarts within the same second, so a persisted counter is
RECOMMENDED where durable storage exists).

The epoch exists so peers can tell "the same node, restarted, with
its sequence and version counters reset" apart from "the same node,
still running". Receiver rules, per known `node_id`:

* A message with an epoch **greater** than the recorded epoch: the
  node has restarted. The receiver MUST discard all per-peer state
  for the old incarnation (last-seen `seq`, applied-version records
  for that origin, outstanding retransmissions to it), record the
  new epoch, and then process the message normally.
* A message with an epoch **equal** to the recorded epoch: process
  normally.
* A message with an epoch **less** than the recorded epoch: it is a
  delayed message from a dead incarnation. It MUST be ignored
  (including not being `ACK`ed, since the incarnation that would
  consume the `ACK` no longer exists).
* The first message ever seen from a `node_id` establishes its
  recorded epoch.

### 5.3. Sequence Numbers

Within one epoch, a node assigns `seq` starting from 1 and
incrementing by 1 for every message it originates (`HELLO`, `INV`,
`PING`). `ACK` and `PONG` do not consume the sender's sequence;
their `seq` echoes the message they answer (Section 4.3), so a
receiver never mistakes an acknowledgement for a new originated
message. Sequence numbers MUST NOT wrap within an epoch; a node
approaching the limits of its integer representation MUST restart
with a new epoch instead (in practice unreachable: 2^63 messages).

Receivers MAY use `seq` to detect duplicates and gaps. Because
application is idempotent (Section 7), receivers are NOT required
to buffer or reorder messages by `seq`.

### 5.4. Per-Key Version Counters

A node maintains, for each key it has invalidated in this epoch, the
last version it assigned. See Section 6.2. A node also maintains,
for each `(origin node_id, origin epoch, key)` it has applied an
`INV` from, the greatest version applied. This is the record the
version comparison of Section 6.3 consults. Implementations MAY
bound this state (for example by expiring records for keys idle
beyond the maximum cache TTL); expiring a record is safe because an
`INV` old enough to be affected would also find no live entry to
drop — but see the caution in Section 7.3.

## 6. Invalidation Semantics

### 6.1. When a Node Invalidates

A node invalidates a key locally, and therefore originates an `INV`,
whenever it drops a cached entry for a reason a peer would also
need to act on. In Getter Gateway this includes at minimum: an
uncacheable method (anything other than `GET`/`HEAD`) for the same
path completing with a 2xx/3xx upstream response. Ordinary TTL
expiry and stale-while-revalidate refresh do NOT originate `INV`:
peers' entries expire on their own schedules, and broadcasting
expiry would cost more than it saves.

### 6.2. Assigning Versions

On local invalidation of a key, the origin node increments its
per-key version counter for that key (starting at 1 for the first
invalidation of that key in the epoch) and uses the new value as
the `INV`'s `version`. Versions are therefore strictly increasing
per `(origin node, epoch, key)`. Versions from different origins,
or from different epochs of the same origin, are **not** comparable
with each other and MUST NOT be compared.

### 6.3. Applying an INV

On receiving a valid `INV` from a current-epoch peer, a node:

1. Looks up the greatest version it has applied for
   `(origin node_id, origin epoch, key)`.
2. If the message's `version` is **greater** than that record (or
   no record exists): the invalidation is new. The node MUST drop
   its entry for `key` if one exists, MUST record the new version,
   and MUST count the invalidation (the gateway's `invalidations`
   statistic). Dropping is unconditional — the receiver does not
   compare the entry's age or contents against anything; a newer
   version from that origin always wins over a locally held entry.
3. If `version` is **equal to or less than** the record: the
   message is a duplicate or a reordered, superseded invalidation.
   The node MUST NOT drop its entry on the strength of it — the
   entry it holds, if any, was necessarily fetched after the newer
   invalidation it already applied — and MUST NOT change the record.
4. In all cases (applied, duplicate, or superseded) the node MUST
   reply `ACK` echoing `seq`, `key`, and `version`, so the origin
   can stop retransmitting.

Note what this does and does not do when two nodes invalidate the
same key concurrently: each origin's `INV` is applied by the other
node under its own origin record, so both nodes drop the key. The
version spaces never need to be reconciled, because dropping is
idempotent and always safe. The cost of this simplicity is an
occasional unnecessary drop (and refetch), never a stale read.

### 6.4. The Guarantee

If a node originates `INV` for a key and every peer `ACK`s it, then
from that moment no peer holds an entry for that key that predates
the invalidation. Before the `ACK`s complete — during propagation —
a peer may still serve its old entry. GCP/1.0 is therefore
**eventually coherent with acknowledgement**, not linearizable.
Deployments needing stronger guarantees must not cache, or must use
a different system; this protocol does not pretend otherwise.

## 7. Ordering, Loss, and Duplication

### 7.1. Ordering

GCP/1.0 does not require ordered delivery. Reordering of `INV`
messages from one origin is neutralised by the version comparison
of Section 6.3: an older version arriving after a newer one is
recognised as superseded and ignored. Reordering across origins is
harmless because drops are idempotent. A `HELLO` announcing a new
epoch that arrives after other messages from that epoch is also
harmless: the epoch rules of Section 5.2 are applied per message,
not only on `HELLO`.

### 7.2. Duplication

Delivery is at-least-once, so duplicates are expected, not
exceptional. Every message type is idempotent under duplication:
a duplicate `INV` is superseded-or-equal and only re-`ACK`ed
(Section 6.3 step 3); a duplicate `HELLO` re-records the same
epoch; a duplicate `PING` gets another `PONG`; a duplicate `ACK`
or `PONG` matches state that is already resolved and is ignored.

### 7.3. Loss

Loss of an `INV` is repaired by retransmission (Section 8). Loss of
an `ACK` causes a retransmission of the `INV`, which is then
re-`ACK`ed as a duplicate. Loss of `HELLO` is repaired implicitly:
the next message from that node carries the same `node_id`/`epoch`
and establishes the peer record. Loss of `PING`/`PONG` is handled
by the liveness rules of Section 9.

One caution on expiring applied-version records (Section 5.4): if a
record is expired and a very old retransmitted `INV` for that key
then arrives, it will look new and drop a current entry. That is a
wasted refetch, not a correctness violation — dropping is always
safe — but implementations that expire records SHOULD use a horizon
well beyond the retransmission bound of Section 8.2 so it cannot
happen in practice.

## 8. Acknowledgement and Retransmission

### 8.1. ACK Rules

Every valid `INV` from a current-epoch peer MUST be `ACK`ed,
whether it was applied, a duplicate, or superseded (Section 6.3
step 4). The `ACK`'s `node_id`/`epoch` are the acknowledger's;
`seq`/`key`/`version` echo the `INV`. An origin matches an `ACK` to
an outstanding invalidation by `(acknowledging node_id, seq)`; the
echoed `key`/`version` are for logging and debugging and MUST NOT
be required to match before the retransmission is cancelled —
`seq` within the origin's epoch already identifies the `INV`
uniquely.

### 8.2. Retransmission

The origin retains each `INV` until every peer known at send time
has `ACK`ed it or been declared dead (Section 9). Retransmission
SHOULD use exponential backoff with jitter: a first retry after
approximately 200 ms, doubling each attempt, capped at
approximately 5 s, for at most 8 attempts (roughly 25 s total).
These values are RECOMMENDED defaults, not wire requirements;
deployments MAY tune them. Retransmitted messages are byte-for-byte
the original `INV` — same `seq`, same `version` — so receivers see
them as duplicates, not as new invalidations.

If the attempt bound is exhausted with peers still unacknowledged,
the origin MUST stop retransmitting and SHOULD log the failure with
the key and the silent peers. It MUST NOT block request handling on
coherence traffic at any point: invalidation propagation is
background work, and a partitioned peer degrades the deployment to
TTL-bounded staleness for that peer, never to unavailability.

### 8.3. New and Departed Peers

A peer that joins after an `INV` was originated does not receive
that `INV` retroactively; it starts with an empty cache, so there
is nothing to invalidate. A peer that restarts (new epoch) likewise
starts empty, which is why Section 5.2 lets receivers discard its
old state. A peer declared dead is removed from outstanding
retransmission sets; if it later reappears (same or new epoch) it
rejoins via `HELLO` and is included in subsequent broadcasts.

## 9. Liveness and Membership

Nodes SHOULD send `PING` to each peer periodically (RECOMMENDED:
every 5 s) and MUST answer `PING` with `PONG` echoing `seq`. A peer
from which no message of any type has been received for a
configurable interval (RECOMMENDED: three missed ping intervals)
MAY be declared dead: removed from broadcast and retransmission
sets until it next speaks. Membership — how a node learns its peers'
addresses in the first place — is out of scope for GCP/1.0; static
configuration is the assumed mechanism for 1.0 deployments.

There is no leader, no election, and no quorum in GCP/1.0. Every
node is symmetric. This is a deliberate limitation, stated so nobody
mistakes this protocol for a consensus system.

## 10. Security Considerations

**GCP/1.0 has no authentication, no authorisation, and no
encryption. None. This is a known, stated limitation of version
1.0, not an oversight to be discovered later.**

Consequences, plainly:

* Any process that can reach a node's coherence channel can send
  `INV` messages and flush its cache key by key (a denial-of-service
  / cache-busting vector), forge `ACK`s to suppress retransmission
  (leaving peers stale), or impersonate a `node_id` with a large
  epoch to make receivers discard the real node's state.
* `INV` messages disclose which keys are being written, which may
  itself be sensitive metadata.
* There is no protection against replay: a captured old `INV` can be
  resent, though the version comparison limits the damage to
  dropping entries (Section 7.3).

Therefore: a GCP/1.0 channel MUST only be exposed on a network
segment trusted to the same degree as the nodes themselves (a
private VPC/subnet, a service mesh with mTLS terminated by the
mesh, a Unix socket, or similar). It MUST NOT be exposed to the
public internet or to untrusted tenants. The gateway's HTTP surface
has the same posture in this release (no auth, no TLS termination)
and the same deployment requirement.

A future version should add, at minimum, mutually authenticated TLS
or a shared-secret HMAC over each line, with key rotation. Until
then, the trusted-segment requirement above is normative, and any
deployment ignoring it is out of conformance with this
specification.

## 11. IANA Considerations

This document has no IANA actions. No port number is requested or
assigned for GCP/1.0; deployments choose their own. The media type
`application/x-getter-coherence` is mentioned here only as a
project-local label for the JSON-lines stream and is **not**
registered with IANA; implementations MUST NOT claim otherwise. If
GCP is ever submitted for standardisation, port and media-type
registration would be part of that process — it has not happened.

## 12. Conformance

An implementation conforms to GCP/1.0 if it:

1. encodes and decodes messages exactly as in Section 4, including
   the binding field names `type`, `node_id`, `epoch`, `seq`,
   `key`, and `version`;
2. validates and discards malformed messages as in Section 4.4;
3. maintains epoch, sequence, and per-key version state as in
   Section 5;
4. applies `INV` with the version comparison of Section 6.3 and
   `ACK`s every valid `INV`;
5. retransmits unacknowledged `INV`s with a bounded attempt count
   and never blocks request handling on coherence (Section 8);
6. answers `PING` with `PONG` echoing `seq`;
7. is deployed only on a trusted network segment (Section 10).

The reference implementation (`getter/coherence.py`) implements
items 1–6 as a codec plus node logic, tested in-process with two
nodes on an in-memory bus. It ships **no network transport**, so
item 7 is currently a deployment note about a transport that does
not exist yet. Transport specified, reference implementation
in-process only: that is the honest status of GCP/1.0 today.

## 13. References

### 13.1. Normative

* [RFC2119] Bradner, S., "Key words for use in RFCs to Indicate
  Requirement Levels", BCP 14, RFC 2119, March 1997.
* [RFC8174] Leiba, B., "Ambiguity of Uppercase vs Lowercase in
  RFC 2119 Key Words", BCP 14, RFC 8174, May 2017.
* [RFC8259] Bray, T., "The JavaScript Object Notation (JSON) Data
  Interchange Format", STD 90, RFC 8259, December 2017.

### 13.2. Informative

* `CONTRACT.md` in this repository — the binding product contract,
  including the coherence semantics this specification formalises.
* HTTP caching terminology (fresh, stale, revalidation) follows
  RFC 9111, "HTTP Caching", June 2022.

---

*Getter Gateway · GCP/1.0 · Single-node demo today: in-memory cache,
coherence transport specified, reference implementation in-process
only.*
