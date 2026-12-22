import base64
import hashlib
import unittest
from relay import build


class RelayTest(unittest.TestCase):
    def test_roundtrip(self):
        height = dict(revision_number="1", revision_height="100")
        packet = dict(sequence="4", source_channel="channel-1", source_port="transfer",
                      destination_port="transfer", destination_channel="channel-2",
                      data="YWJj", timeout_timestamp="0", timeout_height=height)
        query = dict(proof="AQ==", proof_height=height)
        prefix = bytes.fromhex("000000000000000000000000000000010000000000000064")
        digest = hashlib.sha256(prefix + hashlib.sha256(b"abc").digest()).digest()
        query["commitment"] = base64.b64encode(digest).decode()
        self.assertIn("proof_commitment", build(packet, query, "dest"))
        query["acknowledgement"] = base64.b64encode(hashlib.sha256(b"ack").digest()).decode()
        self.assertIn("proof_acked", build(packet, query, "src", "YWNr"))
        with self.assertRaises(ValueError):
            build(packet, query, "src", "AQ==")
        with self.assertRaises(ValueError):
            build(dict(packet, data="AQ=="), query, "dest")
