"""GCP/1.0 cache-coherence codec and node logic (slice A).

Implements the Getter Cache-Coherence Protocol message layer specified
in SPEC.md: JSON-lines encoding, one message per line, with types

- ``INV``   invalidate ``key`` at ``version``
- ``ACK``   acknowledge an INV (carries the same ``key``/``version``)
- ``HELLO`` node join, carrying the node's ``epoch``
- ``PING`` / ``PONG`` liveness

Every message carries ``type``, ``node_id``, ``epoch`` and a per-sender
monotonic ``seq``. INV additionally requires ``key`` and ``version``.

Honest scope (contract): this is the codec plus in-process node logic,
tested with two nodes wired by :class:`InMemoryBus`. No network
transport is shipped; multi-node transport is specified, not built.

Version rule: a node applies an INV only when its version is newer than
every version it has seen for that key (including the version of a
locally cached entry). Stale or replayed INVs are ignored — no drop, no
ACK — which makes redelivery safe.

Single-event-loop use; no locks (see cache.py).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Dict, List, Optional, Union

from .cache import GetterCache

__all__ = [
    "Message",
    "CoherenceNode",
    "InMemoryBus",
    "encode",
    "decode",
    "MESSAGE_TYPES",
]

MESSAGE_TYPES = ("INV", "ACK", "HELLO", "PING", "PONG")

def _require_non_negative_int(value, field_name: str) -> int:
    # bool is an int subclass; True is not a valid epoch/seq/version.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("%s must be an integer, got %r" % (field_name, value))
    if value < 0:
        raise ValueError("%s must be >= 0, got %r" % (field_name, value))
    return value


def _require_non_empty_str(value, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(
            "%s must be a non-empty string, got %r" % (field_name, value)
        )
    return value


@dataclass
class Message:
    """One GCP/1.0 message. Validated on construction."""

    type: str
    node_id: str
    epoch: int = 0
    seq: int = 0
    key: Optional[str] = None
    version: Optional[int] = None

    def __post_init__(self) -> None:
        if self.type not in MESSAGE_TYPES:
            raise ValueError("unknown message type: %r" % (self.type,))
        _require_non_empty_str(self.node_id, "node_id")
        _require_non_negative_int(self.epoch, "epoch")
        _require_non_negative_int(self.seq, "seq")
        if self.type == "INV":
            _require_non_empty_str(self.key, "key")
            if self.version is None:
                raise ValueError("INV requires a version")
            _require_non_negative_int(self.version, "version")
        else:
            # key/version are optional outside INV (ACK uses them to name
            # what it acknowledges) but must travel as a valid pair.
            if (self.key is None) != (self.version is None):
                raise ValueError("key and version must be given together")
            if self.key is not None:
                _require_non_empty_str(self.key, "key")
                _require_non_negative_int(self.version, "version")

    # -- constructors ---------------------------------------------------

    @classmethod
    def inv(cls, node_id, epoch, seq, key, version) -> "Message":
        return cls("INV", node_id, epoch, seq, key=key, version=version)

    @classmethod
    def ack(cls, node_id, epoch, seq, key, version) -> "Message":
        return cls("ACK", node_id, epoch, seq, key=key, version=version)

    @classmethod
    def hello(cls, node_id, epoch, seq) -> "Message":
        return cls("HELLO", node_id, epoch, seq)

    @classmethod
    def ping(cls, node_id, epoch, seq) -> "Message":
        return cls("PING", node_id, epoch, seq)

    @classmethod
    def pong(cls, node_id, epoch, seq) -> "Message":
        return cls("PONG", node_id, epoch, seq)

    def to_dict(self) -> dict:
        data = {
            "type": self.type,
            "node_id": self.node_id,
            "epoch": self.epoch,
            "seq": self.seq,
        }
        if self.key is not None:
            data["key"] = self.key
            data["version"] = self.version
        return data


def encode(msg: Union[Message, dict]) -> str:
    """Encode a message as one JSON line (no trailing newline).

    Accepts a :class:`Message` or a plain dict with the same fields
    (validated the same way). Callers writing to a stream append "\\n".
    """
    if isinstance(msg, dict):
        msg = _message_from_dict(msg)
    if not isinstance(msg, Message):
        raise ValueError("cannot encode %r as a GCP message" % (msg,))
    # Re-validate in case fields were mutated after construction.
    Message(msg.type, msg.node_id, msg.epoch, msg.seq, msg.key, msg.version)
    return json.dumps(msg.to_dict(), separators=(",", ":"), sort_keys=True)


def _message_from_dict(data) -> Message:
    if not isinstance(data, dict):
        raise ValueError("GCP message must be a JSON object, got %r" % (data,))
    for required in ("type", "node_id", "epoch", "seq"):
        if required not in data:
            raise ValueError("GCP message missing field: %s" % required)
    # Unknown fields are ignored for forward compatibility within GCP/1.x.
    return Message(
        type=data["type"],
        node_id=data["node_id"],
        epoch=data["epoch"],
        seq=data["seq"],
        key=data.get("key"),
        version=data.get("version"),
    )


def decode(line: Union[str, bytes]) -> Message:
    """Decode one JSON line into a :class:`Message`.

    Raises ``ValueError`` on malformed JSON, a non-object payload, an
    unknown message type, missing required fields, or invalid field
    values (wrong types, negative epoch/seq/version, empty ids/keys).
    """
    if isinstance(line, (bytes, bytearray)):
        try:
            line = bytes(line).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError("GCP line is not valid UTF-8") from exc
    if not isinstance(line, str):
        raise ValueError("GCP line must be str or bytes, got %r" % (line,))
    text = line.strip()
    if not text:
        raise ValueError("empty GCP line")
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError("malformed GCP JSON: %s" % exc) from exc
    return _message_from_dict(data)


class InMemoryBus:
    """Synchronous in-process bus wiring CoherenceNodes together.

    Delivery is immediate and in-order, in the caller's stack — a test
    harness for the node logic, not a transport. Every message sent is
    appended to :attr:`sent` as ``(sender_id, Message)`` for inspection.
    """

    def __init__(self) -> None:
        self._nodes: Dict[str, "CoherenceNode"] = {}
        self.sent: List = []

    def register(self, node: "CoherenceNode") -> None:
        self._nodes[node.node_id] = node

    # Alias: "connecting nodes" reads better at call sites.
    def connect(self, node: "CoherenceNode") -> None:
        self.register(node)

    @property
    def node_ids(self) -> List[str]:
        return list(self._nodes.keys())

    def broadcast(self, sender_id: str, msg: Message) -> None:
        """Deliver ``msg`` to every registered node except the sender."""
        self.sent.append((sender_id, msg))
        for node_id, node in list(self._nodes.items()):
            if node_id != sender_id:
                node.receive(msg)

    def send(self, sender_id: str, recipient_id: str, msg: Message) -> None:
        """Deliver ``msg`` to one node (ACK/PONG replies)."""
        self.sent.append((sender_id, msg))
        recipient = self._nodes.get(recipient_id)
        if recipient is not None and recipient_id != sender_id:
            recipient.receive(msg)


class CoherenceNode:
    """One gateway node's coherence state: versions, peers, INV handling.

    ``epoch`` identifies this incarnation of the node (a restart should
    use a higher epoch, e.g. a start timestamp); it travels on every
    message and in HELLO. ``bus`` may be None for a standalone node —
    local invalidation still bumps versions, it just cannot broadcast.
    """

    def __init__(
        self,
        node_id: str,
        cache: GetterCache,
        bus: Optional[InMemoryBus] = None,
        epoch: int = 1,
    ) -> None:
        _require_non_empty_str(node_id, "node_id")
        _require_non_negative_int(epoch, "epoch")
        self.node_id = node_id
        self.cache = cache
        self.bus = bus
        self.epoch = epoch
        self._seq = 0
        self._versions: Dict[str, int] = {}
        self._peers: Dict[str, int] = {}  # node_id -> last seen epoch
        self.acks_received: List[Message] = []
        if bus is not None:
            bus.register(self)

    # -- helpers --------------------------------------------------------

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    @property
    def peers(self) -> Dict[str, int]:
        return dict(self._peers)

    def seen_version(self, key: str) -> int:
        """Highest version seen/applied for ``key`` (0 if never seen)."""
        return self._versions.get(key, 0)

    def join(self) -> Message:
        """Broadcast HELLO announcing this node and its epoch."""
        msg = Message.hello(self.node_id, self.epoch, self._next_seq())
        if self.bus is not None:
            self.bus.broadcast(self.node_id, msg)
        return msg

    def ping(self, recipient_id: Optional[str] = None) -> Message:
        """Send PING to one peer, or broadcast it when no recipient given."""
        msg = Message.ping(self.node_id, self.epoch, self._next_seq())
        if self.bus is not None:
            if recipient_id is None:
                self.bus.broadcast(self.node_id, msg)
            else:
                self.bus.send(self.node_id, recipient_id, msg)
        return msg

    # -- invalidation ---------------------------------------------------

    def local_invalidate(self, key: str) -> int:
        """Invalidate ``key`` locally and broadcast INV; return new version.

        The version bumped past is the max of the highest version seen
        for the key and the cached entry's version, so peers holding an
        older copy always see this INV as newer.
        """
        entry = self.cache.peek(key)
        current = self._versions.get(key, 0)
        if entry is not None:
            current = max(current, entry.version)
        new_version = current + 1
        self._versions[key] = new_version
        self.cache.invalidate(key)
        msg = Message.inv(
            self.node_id, self.epoch, self._next_seq(), key, new_version
        )
        if self.bus is not None:
            self.bus.broadcast(self.node_id, msg)
        return new_version

    def receive(self, msg: Union[Message, dict, str, bytes]) -> Optional[Message]:
        """Handle one inbound message; return the reply sent, if any.

        Accepts a Message, a dict, or a raw JSON line. INV with a newer
        version drops the entry and replies ACK via the bus; a stale
        INV is ignored entirely. PING replies PONG. HELLO records the
        peer's epoch. ACKs are recorded in ``acks_received``. Messages
        from this node itself are ignored.
        """
        if isinstance(msg, (str, bytes, bytearray)):
            msg = decode(msg)
        elif isinstance(msg, dict):
            msg = _message_from_dict(msg)
        if not isinstance(msg, Message):
            raise ValueError("cannot receive %r as a GCP message" % (msg,))
        if msg.node_id == self.node_id:
            return None

        self._peers[msg.node_id] = msg.epoch

        if msg.type == "INV":
            return self._apply_inv(msg)
        if msg.type == "PING":
            pong = Message.pong(self.node_id, self.epoch, self._next_seq())
            if self.bus is not None:
                self.bus.send(self.node_id, msg.node_id, pong)
            return pong
        if msg.type == "ACK":
            self.acks_received.append(msg)
            return None
        # HELLO / PONG: peer epoch already recorded above.
        return None

    def _apply_inv(self, msg: Message) -> Optional[Message]:
        assert msg.key is not None and msg.version is not None  # validated
        entry = self.cache.peek(msg.key)
        known = self._versions.get(msg.key, 0)
        if entry is not None:
            known = max(known, entry.version)
        if msg.version <= known:
            # Stale/replayed INV: already superseded. Remember the
            # high-water mark, drop nothing, send no ACK.
            self._versions[msg.key] = known
            return None
        self._versions[msg.key] = msg.version
        self.cache.invalidate(msg.key)
        ack = Message.ack(
            self.node_id, self.epoch, self._next_seq(), msg.key, msg.version
        )
        if self.bus is not None:
            self.bus.send(self.node_id, msg.node_id, ack)
        return ack
