import json
import unittest

from getter.cache import GetterCache
from getter.coherence import CoherenceNode, InMemoryBus, Message, decode, encode


class TestCodec(unittest.TestCase):
    def test_round_trip_all_types(self):
        messages = [
            Message.inv("node-a", 1, 7, "GET /a?", 3),
            Message.ack("node-b", 2, 8, "GET /a?", 3),
            Message.hello("node-a", 1, 1),
            Message.ping("node-a", 1, 2),
            Message.pong("node-b", 2, 3),
        ]
        for msg in messages:
            line = encode(msg)
            self.assertNotIn("\n", line)
            self.assertEqual(decode(line), msg)
            self.assertEqual(decode(line + "\n"), msg)  # JSON-lines framing
            self.assertEqual(decode(line.encode("utf-8")), msg)

    def test_encode_dict_and_wire_fields(self):
        line = encode({"type": "INV", "node_id": "n1", "epoch": 4,
                       "seq": 9, "key": "GET /x?", "version": 2})
        data = json.loads(line)
        self.assertEqual(data, {"type": "INV", "node_id": "n1", "epoch": 4,
                                "seq": 9, "key": "GET /x?", "version": 2})

    def test_unknown_extra_fields_ignored(self):
        line = json.dumps({"type": "PING", "node_id": "n1", "epoch": 1,
                           "seq": 1, "future_field": True})
        self.assertEqual(decode(line).type, "PING")

    def test_malformed_json_rejected(self):
        for bad in ("", "   ", "not json", "{", "[1,2]", '"INV"', "42"):
            with self.assertRaises(ValueError, msg=bad):
                decode(bad)

    def test_unknown_type_rejected(self):
        line = json.dumps({"type": "FLUSH", "node_id": "n1",
                           "epoch": 1, "seq": 1})
        with self.assertRaises(ValueError):
            decode(line)
        with self.assertRaises(ValueError):
            Message("FLUSH", "n1", 1, 1)

    def test_missing_fields_rejected(self):
        base = {"type": "PING", "node_id": "n1", "epoch": 1, "seq": 1}
        for field in ("type", "node_id", "epoch", "seq"):
            data = dict(base)
            del data[field]
            with self.assertRaises(ValueError, msg=field):
                decode(json.dumps(data))

    def test_inv_requires_key_and_version(self):
        for data in (
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1},
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1,
             "key": "GET /x?"},
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1,
             "version": 2},
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1,
             "key": "", "version": 2},
        ):
            with self.assertRaises(ValueError, msg=str(data)):
                decode(json.dumps(data))

    def test_invalid_field_values_rejected(self):
        bad_messages = [
            {"type": "PING", "node_id": "", "epoch": 1, "seq": 1},
            {"type": "PING", "node_id": 7, "epoch": 1, "seq": 1},
            {"type": "PING", "node_id": "n1", "epoch": -1, "seq": 1},
            {"type": "PING", "node_id": "n1", "epoch": 1, "seq": -1},
            {"type": "PING", "node_id": "n1", "epoch": 1.5, "seq": 1},
            {"type": "PING", "node_id": "n1", "epoch": True, "seq": 1},
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1,
             "key": "k", "version": -1},
            {"type": "INV", "node_id": "n1", "epoch": 1, "seq": 1,
             "key": "k", "version": "2"},
            # key without version outside INV is a broken pair
            {"type": "ACK", "node_id": "n1", "epoch": 1, "seq": 1,
             "key": "k"},
        ]
        for data in bad_messages:
            with self.assertRaises(ValueError, msg=str(data)):
                decode(json.dumps(data))


class TestTwoNodeCoherence(unittest.TestCase):
    def setUp(self):
        self.bus = InMemoryBus()
        self.cache_a = GetterCache()
        self.cache_b = GetterCache()
        self.node_a = CoherenceNode("node-a", self.cache_a, self.bus, epoch=1)
        self.node_b = CoherenceNode("node-b", self.cache_b, self.bus, epoch=1)
        self.key = "GET /product/1?"
        self.cache_a.put(self.key, 200, {}, b"v1")
        self.cache_b.put(self.key, 200, {}, b"v1")

    def test_inv_propagates_and_acks(self):
        version = self.node_a.local_invalidate(self.key)
        self.assertEqual(version, 2)  # bumped past cached entry version 1
        self.assertNotIn(self.key, self.cache_a)
        self.assertNotIn(self.key, self.cache_b)  # INV applied on peer
        self.assertEqual(self.node_b.seen_version(self.key), 2)
        # Peer ACKed, and the ACK reached the originator.
        self.assertEqual(len(self.node_a.acks_received), 1)
        ack = self.node_a.acks_received[0]
        self.assertEqual((ack.type, ack.key, ack.version),
                         ("ACK", self.key, 2))

    def test_stale_version_inv_ignored(self):
        self.node_a.local_invalidate(self.key)  # version 2 everywhere
        # Peer re-caches fresh content at a newer local version...
        self.cache_b.put(self.key, 200, {}, b"v2", version=5)
        # ...then a replayed/stale INV (version 2) arrives.
        stale = Message.inv("node-a", 1, 99, self.key, 2)
        self.assertIsNone(self.node_b.receive(stale))
        self.assertIn(self.key, self.cache_b)  # not dropped
        self.assertEqual(self.cache_b.peek(self.key).body, b"v2")

    def test_equal_version_inv_ignored(self):
        msg = Message.inv("node-a", 1, 1, self.key, 1)
        self.assertIsNone(self.node_b.receive(msg))
        self.assertIn(self.key, self.cache_b)

    def test_newer_inv_after_local_recache_applies(self):
        self.cache_b.put(self.key, 200, {}, b"v2", version=5)
        msg = Message.inv("node-a", 1, 1, self.key, 6)
        reply = self.node_b.receive(msg)
        self.assertNotIn(self.key, self.cache_b)
        self.assertEqual(reply.type, "ACK")
        self.assertEqual(reply.version, 6)

    def test_versions_bump_monotonically(self):
        first = self.node_a.local_invalidate(self.key)
        second = self.node_a.local_invalidate(self.key)
        self.assertEqual((first, second), (2, 3))
        self.assertEqual(self.node_b.seen_version(self.key), 3)

    def test_own_message_ignored(self):
        msg = Message.inv("node-b", 1, 1, self.key, 99)
        self.assertIsNone(self.node_b.receive(msg))
        self.assertIn(self.key, self.cache_b)

    def test_hello_records_peer_epoch(self):
        self.node_a.join()
        self.assertEqual(self.node_b.peers.get("node-a"), 1)

    def test_ping_replies_pong(self):
        self.node_a.ping("node-b")
        sent_types = [msg.type for _, msg in self.bus.sent]
        self.assertEqual(sent_types, ["PING", "PONG"])

    def test_receive_accepts_wire_line(self):
        line = encode(Message.inv("node-a", 1, 1, self.key, 10))
        reply = self.node_b.receive(line)
        self.assertNotIn(self.key, self.cache_b)
        self.assertEqual(reply.type, "ACK")

    def test_standalone_node_without_bus(self):
        cache = GetterCache()
        cache.put("k", 200, {}, b"x")
        node = CoherenceNode("solo", cache)
        self.assertEqual(node.local_invalidate("k"), 2)
        self.assertNotIn("k", cache)

    def test_seq_increments_per_message(self):
        self.node_a.join()
        self.node_a.local_invalidate(self.key)
        seqs = [msg.seq for sender, msg in self.bus.sent
                if sender == "node-a"]
        self.assertEqual(seqs, [1, 2])


if __name__ == "__main__":
    unittest.main()
