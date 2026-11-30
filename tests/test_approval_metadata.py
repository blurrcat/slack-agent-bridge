"""Self-contained approval metadata can only be read with the connection's key."""

import unittest

from slack_agent_bridge.approval_metadata import Approval, decode_approval, encode_approval


class ApprovalMetadataTests(unittest.TestCase):
    def test_round_trip_preserves_request_id_type_and_permissions(self):
        key = b"test connection key"
        for request_id in (42, "42"):
            with self.subTest(request_id=request_id):
                approval = Approval("codex-1", request_id, "acceptForSession", '{"network":{"enabled":true}}')
                self.assertEqual(decode_approval(key, encode_approval(key, approval)), approval)

    def test_tampered_and_old_connection_values_are_rejected(self):
        key = b"test connection key"
        token = encode_approval(key, Approval("codex-1", 42, "accept"))
        self.assertIsNone(decode_approval(key, token + "0"))
        self.assertIsNone(decode_approval(b"new connection key", token))
        self.assertIsNone(decode_approval(key, "not signed"))
