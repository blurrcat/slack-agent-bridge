"""Exercise routing decisions without an event loop, Slack, or Codex."""

import json
import unittest
from dataclasses import replace

from slack_agent_bridge.events import (
    HarnessTurnCompleted, HarnessTurnStarted, SlackMessagePosted,
    SlackReplyPosted, SlackThread,
)
from slack_agent_bridge.session_store import (
    CloseSession, InterruptTurn, ReplyAction, ResumeSession, SendPrompt, SessionStore,
)


class SessionStoreTests(unittest.TestCase):
    def setUp(self):
        self.routing = {
            "inbox_channel_id": "CINBOX",
            "owner_user_id": "UOWNER",
            "bot_user_id": "UBRIDGE",
            "bot_id": "BSELF",
            "allowed_user_ids": frozenset({"UGUEST", "UOTHER", "UBRIDGE"}),
            "allowed_bot_ids": frozenset({"BSELF"}),
        }
        self.store = SessionStore(**self.routing)
        self.thread = SlackThread("CINBOX", "1.000000")

    def test_inbox_member_can_claim_an_origin_once_and_only_in_the_inbox(self):
        origin = self.origin(user="UUNKNOWN")
        self.assertFalse(self.store.accept_origin(replace(origin, thread=SlackThread("COTHER", "1.000000"))))
        self.assertFalse(self.store.accept_origin(replace(origin, user_id=None)))
        self.assertTrue(self.store.accept_origin(origin))
        self.assertFalse(self.store.accept_origin(self.origin(event_id="second-delivery")))

    def test_bridge_messages_are_ignored_even_if_allowlisted(self):
        origin = self.origin()
        self.assertFalse(self.store.accept_origin(replace(origin, bot_id="BSELF", subtype="bot_message")))
        self.assertFalse(self.store.accept_origin(replace(origin, user_id="UBRIDGE")))
        self.assertTrue(self.store.accept_origin(origin))
        self.store.register_live(self.thread, "codex-1")
        reply = self.reply("3.000000")
        self.assertIsNone(self.store.route_reply(replace(reply, bot_id="BSELF", subtype="bot_message")))
        self.assertIsNone(self.store.route_reply(replace(reply, user_id="UBRIDGE")))

    def test_message_workspace_is_context_not_a_routing_key(self):
        origin = self.origin(ts="2.000000")
        self.assertTrue(self.store.accept_origin(replace(origin, workspace_id="TOTHER")))
        self.store.register_live(self.thread, "codex-1")
        reply = replace(self.reply("3.000000"), workspace_id="TOTHER")
        self.assertEqual(self.store.route_reply(reply), SendPrompt("codex-1"))
        self.assertIsNone(self.store.route_reply(replace(reply, thread=SlackThread("COTHER", "1.000000"))))

    def test_unknown_reply_is_ignored_and_not_buffered(self):
        reply = self.reply("3.000000")
        self.assertIsNone(self.store.route_reply(reply))
        self.assertTrue(self.store.accept_origin(self.origin(ts="2.000000")))
        self.store.register_live(self.thread, "codex-1")
        self.assertEqual(self.store.route_reply(self.reply("4.000000", user="UUNKNOWN")), SendPrompt("codex-1"))
        self.assertEqual(self.store.route_reply(self.reply("4.100000", user="UOTHER")), SendPrompt("codex-1"))
        self.assertEqual(self.store.route_reply(reply), SendPrompt("codex-1"))

    def test_interrupt_uses_latest_turn_even_if_an_older_turn_finishes(self):
        self.store.accept_origin(self.origin(ts="2.000000"))
        self.store.register_live(self.thread, "codex-1")
        self.store.record_turn_started(HarnessTurnStarted("codex-1", "turn-a", 3_000_000_000))
        self.store.record_turn_started(HarnessTurnStarted("codex-1", "turn-b", 5_000_000_000))
        self.store.finish_turn(HarnessTurnCompleted("codex-1", "turn-a", "completed"))
        self.assertIsNone(self.store.route_reply(self.reply("4.000000", "!esc")))
        interrupt = self.reply("5.000000", "!esc")
        self.assertIsNone(self.store.route_reply(replace(interrupt, user_id="UUNKNOWN")))
        self.assertEqual(self.store.route_reply(interrupt), InterruptTurn("codex-1", "turn-b"))
        self.store.record_turn_started(HarnessTurnStarted("codex-1", "turn-c", 6_000_000_000))
        self.assertIsNone(self.store.route_reply(interrupt))

    def test_close_is_owner_only(self):
        self.store.accept_origin(self.origin(ts="2.000000"))
        self.store.register_live(self.thread, "codex-1")
        self.store.record_turn_started(HarnessTurnStarted("codex-1", "turn-a", 3_000_000_000))
        self.assertIsNone(self.store.route_reply(self.reply("3.000000", "!done")))
        self.assertEqual(self.store.route_reply(self.reply("4.000000", "!done", user="UOWNER")), CloseSession("codex-1", "turn-a"))
        self.store.mark_closed(self.thread)
        self.assertIsNone(self.store.thread_for_session("codex-1"))
        self.assertIsNone(self.store.route_reply(self.reply("5.000000", user="UOWNER")))

    def test_snapshot_preserves_known_threads_without_restoring_live_turns(self):
        origin = self.origin()
        closed = SlackThread("CINBOX", "2.000000")
        self.assertTrue(self.store.accept_origin(origin))
        self.assertTrue(self.store.accept_origin(replace(origin, thread=closed)))
        self.store.register_live(self.thread, "codex-1")
        self.store.record_turn_started(HarnessTurnStarted("codex-1", "turn-a", 3_000_000_000))
        self.store.mark_closed(closed)

        snapshot = self.store.serialize()
        self.assertEqual(json.loads(snapshot), [
            {"channel_id": "CINBOX", "root_ts": "1.000000", "session_id": "codex-1", "closed": False},
            {"channel_id": "CINBOX", "root_ts": "2.000000", "session_id": None, "closed": True},
        ])
        restored = SessionStore.deserialize(snapshot, **self.routing)
        self.assertEqual(restored.serialize(), snapshot)
        self.assertIsNone(restored.thread_for_session("codex-1"))
        self.assertFalse(restored.accept_origin(origin))
        reply = self.reply("4.000000")
        self.assertEqual(restored.route_reply(reply), ResumeSession("codex-1"))
        self.assertIsNone(restored.route_reply(replace(reply, thread=closed)))
        restored.register_live(self.thread, "codex-1")
        self.assertIsNone(restored.route_reply(self.reply("4.000000", "!esc")))

    def test_members_can_resume_a_restored_thread_without_being_allowlisted(self):
        self.assertTrue(self.store.accept_origin(self.origin()))
        current_routing = {**self.routing, "allowed_user_ids": frozenset()}
        restored = SessionStore.deserialize(self.store.serialize(), **current_routing)
        self.assertIs(restored.route_reply(self.reply("4.000000", user="UGUEST")), ReplyAction.RECOVER)
        self.assertIs(restored.route_reply(self.reply("4.000000", user="UOWNER")), ReplyAction.RECOVER)

    def test_invalid_snapshots_are_rejected(self):
        row = {"channel_id": "CINBOX", "root_ts": "1.000000", "session_id": None, "closed": False}
        for snapshot in ("bad json", "{}", "[1]", "[{}]", json.dumps([row, row]),
                         json.dumps([{**row, "session_id": 42}]), json.dumps([{**row, "closed": 0}])):
            with self.subTest(snapshot=snapshot), self.assertRaises(ValueError):
                SessionStore.deserialize(snapshot, **self.routing)

    def origin(self, *, ts="1.000000", user="UGUEST", event_id="origin"):
        return SlackMessagePosted("TWORKSPACE", self.thread, event_id, ts, "original job", user_id=user)

    def reply(self, ts, text="follow-up", *, user="UGUEST"):
        return SlackReplyPosted("TWORKSPACE", self.thread, f"reply-{ts}", ts, text, user_id=user)
