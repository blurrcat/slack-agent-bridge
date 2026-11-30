"""Integration scenarios through the Bridge and its Slack and Codex transport seams."""

import asyncio
import json
import sys
import tempfile
import time
import unittest
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from unittest.mock import AsyncMock, patch

from slack_sdk.socket_mode.request import SocketModeRequest

from slack_agent_bridge.bridge import Bridge
from slack_agent_bridge.config import parse_config


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    async def test_inboxes_isolate_prompts_approvals_and_thread_commands(self):
        async with running_bridge(second_mode="second") as slack:
            root = "1.000000"
            await slack.message(root, "approve")
            await slack.message(root, "approve", channel="CSECOND")
            first_card = await slack.card(root)
            second_card = await slack.card(root, channel="CSECOND")
            await slack.click(second_card, "Reject", channel="CINBOX")
            await slack.click(first_card, "Approve once")
            await slack.click(second_card, "Approve")
            await slack.posted(root, "decision: accept")
            await slack.posted(root, "decision: acceptForSession", channel="CSECOND")

            await slack.message("2.000000", "launcher", root=root)
            await slack.message("2.000000", "launcher", root=root, channel="CSECOND")
            await slack.posted(root, "default-cwd:")
            await slack.posted(root, "second-cwd:second", channel="CSECOND")

            await slack.message("3.000000", "hold", root=root)
            await slack.message("3.000000", "hold", root=root, channel="CSECOND")
            await slack.card(root, after=first_card["ts"])
            await slack.card(root, after=second_card["ts"], channel="CSECOND")
            await slack.message(f"{time.time() + 1:.6f}", "!esc", root=root, channel="CSECOND")
            await slack.message("4.000000", "after interrupt", root=root, channel="CSECOND")
            await slack.posted(root, "second-1: after interrupt", channel="CSECOND")
            await slack.message("4.000000", "still active", root=root)
            await slack.posted(root, "steered: still active")
            await slack.message("5.000000", "!done", root=root, channel="CSECOND")
            await slack.posted(root, "Bye.", channel="CSECOND")
            await slack.message("6.000000", "must not run", root=root, channel="CSECOND")
            await slack.message("6.000000", "must not run", channel="COTHER")
            await slack.message("7.000000", "another job", channel="CSECOND")
            await slack.message("7.000000", "still open", root=root)
            await slack.posted("7.000000", "second-2: another job", channel="CSECOND")
            await slack.posted(root, "codex-1: still open")
            self.assertFalse(any(_posted_text(v).endswith(("must not run", "decision: decline"))
                                 for _, v in slack.observed))
            slack.socket.connect.assert_awaited_once()

    async def test_failed_card_rejects_only_its_harness_with_overlapping_request_ids(self):
        async def fail_second_card(method, args):
            if method == "chat_postMessage" and args["channel"] == "CSECOND" and "blocks" in args:
                raise TimeoutError

        async with running_bridge(second_mode="second", before_write=fail_second_card) as slack:
            await slack.message("1.000000", "approve")
            card = await slack.card("1.000000")
            await slack.message("1.000000", "approve", channel="CSECOND")
            await slack.posted("1.000000", "decision: rejected", channel="CSECOND")
            await slack.click(card, "Approve")
            await slack.posted("1.000000", "decision: acceptForSession")

    async def test_duplicate_live_session_id_is_not_used_by_the_second_inbox(self):
        async with running_bridge(second_mode="duplicate-ids") as slack:
            await slack.message("1.000000", "first")
            await slack.posted("1.000000", "codex-1: first")
            await slack.message("1.000000", "must not run", channel="CSECOND")
            await slack.posted("1.000000", "Codex returned a duplicate session ID. Your prompt was not run.",
                               channel="CSECOND")
            await slack.message("2.000000", "still open", root="1.000000")
            await slack.posted("1.000000", "codex-1: still open")
            self.assertFalse(any(_posted_text(v).endswith("must not run") for _, v in slack.observed))

    async def test_missing_session_recovers_even_if_the_id_is_live_in_another_inbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "snapshot.json"
            path.write_text(json.dumps([
                {"channel_id": "CSECOND", "root_ts": "1.000000", "session_id": "codex-1", "closed": False},
            ]))
            async with running_bridge(second_mode="second-reject-resume", state_path=path) as slack:
                await slack.message("1.000000", "original")
                await slack.posted("1.000000", "codex-1: original")
                await slack.message("2.000000", "fresh prompt", root="1.000000", channel="CSECOND")
                await slack.posted("1.000000", "second-1: fresh prompt", channel="CSECOND")
                self.assertEqual(slack.second_trace.read_text().splitlines(),
                                 ["resumed: codex-1", "started", "recovering", "prompt received"])

    async def test_snapshot_resumes_through_the_harness_for_each_configured_inbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "snapshot.json"
            path.write_text(json.dumps([
                {"channel_id": "CINBOX", "root_ts": "1.000000", "session_id": "old-first", "closed": False},
                {"channel_id": "CSECOND", "root_ts": "1.000000", "session_id": "old-second", "closed": False},
                {"channel_id": "COTHER", "root_ts": "1.000000", "session_id": "old-other", "closed": False},
            ]))
            async with running_bridge(second_mode="second", state_path=path) as slack:
                await slack.message("2.000000", "must not run", root="1.000000", channel="COTHER")
                await slack.message("2.000000", "launcher", root="1.000000", channel="CSECOND")
                await slack.message("2.000000", "launcher", root="1.000000")
                await slack.posted("1.000000", "second-cwd:second", channel="CSECOND")
                await slack.posted("1.000000", "default-cwd:")
                self.assertEqual(slack.harness_trace.read_text().splitlines(), ["resumed: old-first"])
                self.assertEqual(slack.second_trace.read_text().splitlines(), ["resumed: old-second"])

    async def test_slack_sessions_get_thread_context_in_developer_instructions(self):
        extra = "Prefer concise replies.\nInclude test results."
        async with running_bridge(mode="reject-second-start", codex_developer_instructions=extra) as slack:
            await slack.message("1.000000", "new job")
            await slack.posted("1.000000", "codex-1: new job")
            await slack.message("2.000000", "second job")
            await slack.posted("2.000000", "Codex did not confirm the session start. Post a new message to try again.")
            await slack.message("3.000000", "follow up", root="2.000000")
            await slack.posted("2.000000", "codex-2: follow up")

            starts = slack.harness_trace.with_suffix(".starts").read_text().splitlines()
            self.assertEqual(len(starts), 2)
            for line, root in zip(starts, ("1.000000", "2.000000"), strict=True):
                instructions = json.loads(line)["developerInstructions"]
                for expected in ("Slack thread", "TWORKSPACE", "CINBOX", root, "Markdown", "Slack MCP"):
                    self.assertIn(expected, instructions)
                self.assertIn("Ask follow-up questions in your normal Slack reply", instructions)
                self.assertIn("Do not use the structured question tool", instructions)
                self.assertTrue(instructions.endswith("\n\n" + extra))

    async def test_without_extra_instructions_the_slack_context_is_still_sent(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "new job")
            await slack.posted("1.000000", "codex-1: new job")
            params = json.loads(slack.harness_trace.with_suffix(".starts").read_text())
            self.assertIn("Slack thread", params["developerInstructions"])
            self.assertTrue(params["developerInstructions"].endswith("reference the artifact in your reply."))

    async def test_slow_prompt_ack_does_not_block_approval_in_another_session(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "wait-for-other-approval")
            await slack.card("1.000000")
            await slack.message("2.000000", "approve")
            card = await slack.card("2.000000")
            await slack.click(card, "Approve once")
            await slack.posted("2.000000", "decision: accept")
            await slack.posted("1.000000", "codex-1: first prompt acknowledged")


    async def test_owner_can_close_while_active_prompt_ack_is_outstanding(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "no-prompt-receipt")
            await slack.card("1.000000")
            await slack.message("2.000000", "!done", root="1.000000")
            await slack.posted("1.000000", "Bye.")
            self.assertEqual(slack.harness_trace.read_text().splitlines(),
                             ["started", "interrupt", "unsubscribe"])

    async def test_prompt_cast_rejection_does_not_block_the_next_prompt(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "reject-prompt")
            await slack.message("2.000000", "try again", root="1.000000")
            await slack.posted("1.000000", "codex-1: try again")
            replies = [_posted_text(value) for method, value in slack.observed if method == "chat_postMessage"]
            self.assertEqual(replies, ["codex-1: try again"])

    async def test_allowed_users_and_bots_can_prompt_a_bot_started_session(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "unknown bot", bot="BUNKNOWN")
            await slack.message("2.000000", "itself", bot="BSELF")
            await slack.message("2.100000", "!join https://example.test/archives/thread")
            await slack.message("3.000000", "authorized", bot="BFLOW")
            await slack.message("3.000000", "duplicate", bot="BFLOW")
            await slack.posted("3.000000", "codex-1: authorized")
            await slack.message("4.000000", "unknown bot follow-up", root="3.000000", bot="BUNKNOWN")
            await slack.message("4.100000", "unknown user follow-up", root="3.000000", user="UUNKNOWN")
            await slack.message("4.200000", "!done", root="3.000000", bot="BFLOW")
            await slack.message("4.300000", "guest follow-up", root="3.000000", user="UGUEST")
            await slack.message("4.400000", "bot follow-up", root="3.000000", bot="BFLOW")
            await slack.message("5.000000", "owner follow-up", root="3.000000")
            await slack.posted("3.000000", "codex-1: owner follow-up")
            eyes = [value["timestamp"] for name, value in slack.observed if name == "reactions_add"]
            self.assertEqual(eyes, ["3.000000"])
            replies = [_posted_text(value) for name, value in slack.observed if name == "chat_postMessage"]
            self.assertEqual(replies, ["codex-1: authorized", "codex-1: guest follow-up",
                                       "codex-1: bot follow-up", "codex-1: owner follow-up"])

    async def test_guest_steers_but_only_owner_closes(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "hold", user="UGUEST")
            await slack.card("1.000000")
            await slack.message("2.000000", "!done", root="1.000000", user="UGUEST")
            await slack.message("3.000000", "change course", root="1.000000", user="UGUEST")
            await slack.posted("1.000000", "steered: change course")
            first_card = await slack.card("1.000000")
            await slack.message("4.000000", "hold", root="1.000000")
            await slack.card("1.000000", after=first_card["ts"])
            await slack.message("5.000000", "!end", root="1.000000")
            await slack.message("6.000000", "must not run", root="1.000000")
            await slack.posted("1.000000", "Bye.")
            await slack.message("7.000000", "other session")
            await slack.posted("7.000000", "codex-2: other session")
            writes = [(method, value.get("name") or _posted_text(value)) for method, value in slack.observed]
            self.assertLess(writes.index(("reactions_add", "white_check_mark")),
                            writes.index(("chat_postMessage", "Bye.")))
            self.assertFalse(any("must not run" in (text or "") for _, text in writes))
            slack.web.conversations_history.assert_not_awaited()
            self.assertFalse(any("DO NOT EXPOSE" in (text or "") for _, text in writes))

    async def test_stale_interrupt_does_not_stop_a_later_turn(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "hold")
            await slack.card("1.000000")
            await slack.message("2.000000", "!esc", root="1.000000")
            await slack.message("3.000000", "still working", root="1.000000")
            await slack.posted("1.000000", "steered: still working")

    async def test_interrupt_is_silent_and_leaves_session_open(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "hold")
            await slack.card("1.000000")
            await slack.message(f"{time.time() + 1:.6f}", "!esc", root="1.000000")
            await slack.message("3.000000", "again", root="1.000000")
            await slack.posted("1.000000", "codex-1: again")
            self.assertEqual(
                [_posted_text(v) for method, v in slack.observed if method == "chat_postMessage" and "blocks" not in v],
                ["codex-1: again"],
            )

    async def test_only_owner_can_use_intact_signed_approval(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve", user="UGUEST")
            card = await slack.card("1.000000")
            await slack.click(card, "Approve once", user="UGUEST")
            await slack.click(card, "Approve once", channel="OTHER")
            await slack.click(card, "Approve once", tamper=True)
            await slack.click(card, "Approve once", action_id="bridge:acceptForSession")
            await slack.click(card, "Approve")
            await slack.posted("1.000000", "decision: acceptForSession")
            await slack.find("chat_delete", lambda value: value["ts"] == card["ts"] and value["channel"] == card["channel"])
            await slack.click(card, "Approve once")
            await slack.message("3.000000", "!done", root="1.000000")
            await slack.posted("1.000000", "Bye.")

    async def test_permission_approval_preserves_requested_grant_and_scope(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "permissions")
            await slack.click(await slack.card("1.000000"), "Approve")
            await slack.posted("1.000000", "decision: session")

    async def test_expired_card_is_deleted_only_when_clicked(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "expire-on-steer")
            card = await slack.card("1.000000")
            await slack.message("2.000000", "expire", root="1.000000")
            await slack.posted("1.000000", "steered: expire")
            slack.web.chat_delete.assert_not_awaited()
            await slack.click(card, "Approve")
            await slack.find("chat_delete", lambda value: value["ts"] == card["ts"] and value["channel"] == card["channel"])
            await slack.message("3.000000", "fresh prompt", root="1.000000")
            await slack.posted("1.000000", "codex-1: fresh prompt")
            self.assertIn("stale response ignored", slack.harness_trace.read_text().splitlines())
            self.assertFalse(any(_posted_text(v).startswith("decision:") for _, v in slack.observed))

    async def test_structured_questions_are_rejected_without_a_card(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "question")
            await slack.posted("1.000000", "decision: rejected")
            self.assertFalse(any("blocks" in value for _, value in slack.observed))

    async def test_secrets_are_not_requested_in_slack(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "secret-question")
            await slack.posted("1.000000", "decision: rejected")
            self.assertFalse(any("blocks" in value for _, value in slack.observed))

    async def test_bridge_dispatches_during_slow_slack_write_and_worker_stays_fifo(self):
        release = asyncio.Event()
        entered = asyncio.Event()

        async def stall_first_eyes(method, args):
            if method == "reactions_add" and args["timestamp"] == "1.000000":
                entered.set()
                await release.wait()
                raise TimeoutError

        async with running_bridge(before_write=stall_first_eyes) as slack:
            await slack.message("1.000000", "hello")
            await entered.wait()
            await slack.message("2.000000", "second session")
            # A second start gets to the app server before any of its Slack writes.
            await slack.wait_for_harness_starts(2)
            self.assertEqual(slack.observed, [])
            release.set()
            await slack.posted("2.000000", "codex-2: second session")
            await slack.posted("1.000000", "codex-1: hello")
            self.assertEqual(len(slack.observed), 3)
            reaction = next(i for i, (method, v) in enumerate(slack.observed)
                            if method == "reactions_add" and v["timestamp"] == "2.000000")
            reply = next(i for i, (_, v) in enumerate(slack.observed) if _posted_text(v) == "codex-2: second session")
            self.assertLess(reaction, reply)

    async def test_posts_each_answer_before_the_turn_completes(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "reply-before-completion")
            try:
                async with asyncio.timeout(1):
                    await slack.posted("1.000000", "first answer")
                    await slack.posted("1.000000", "second answer")
            finally:
                slack.harness_trace.with_suffix(".complete-turn").touch()

            await slack.message("2.000000", "follow-up", root="1.000000")
            await slack.posted("1.000000", "codex-1: follow-up")
            replies = [_posted_text(v) for name, v in slack.observed if name == "chat_postMessage"]
            self.assertEqual(replies, ["first answer", "second answer", "codex-1: follow-up"])

    async def test_early_turn_completion_does_not_mix_turn_responses(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "finish-before-followup")
            await slack.card("1.000000")
            await slack.message("2.000000", "next", root="1.000000")
            await slack.posted("1.000000", "finished before follow-up")
            await slack.posted("1.000000", "codex-1: next")

    async def test_late_completion_does_not_clear_the_new_current_turn(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "finish-before-followup")
            first_card = await slack.card("1.000000")
            await slack.message("2.000000", "hold", root="1.000000")
            await slack.card("1.000000", after=first_card["ts"])
            await slack.posted("1.000000", "finished before follow-up")

            await slack.message(f"{time.time() + 1:.6f}", "!esc", root="1.000000")
            await slack.message("3.000000", "again", root="1.000000")
            await slack.posted("1.000000", "codex-1: again")

    async def test_failed_approval_card_post_does_not_leave_codex_waiting(self):
        async def fail_cards(method, args):
            if method == "chat_postMessage" and "blocks" in args:
                raise TimeoutError

        async with running_bridge(before_write=fail_cards) as slack:
            await slack.message("1.000000", "approve")
            await slack.posted("1.000000", "decision: rejected")

    async def test_redelivered_prompt_is_forwarded_again(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "original")
            await slack.posted("1.000000", "codex-1: original")
            await slack.message("2.000000", "first reply", root="1.000000")
            await slack.message("2.000000", "first reply", root="1.000000")
            await slack.message("3.000000", "next reply", root="1.000000")
            await slack.posted("1.000000", "codex-1: next reply")
            self.assertEqual([_posted_text(v) for name, v in slack.observed if name == "chat_postMessage"],
                             ["codex-1: original", "codex-1: first reply", "codex-1: first reply", "codex-1: next reply"])

    async def test_reply_to_unknown_thread_after_restart_is_ignored(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "original", user="UGUEST")
            await slack.posted("1.000000", "codex-1: original")

        async with running_bridge() as slack:
            await slack.message("2.000000", "do not run", root="1.000000", user="UGUEST")
            await slack.message("3.000000", "new job")
            await slack.posted("3.000000", "codex-1: new job")
            slack.web.conversations_history.assert_not_awaited()
            self.assertEqual(slack.harness_trace.read_text().splitlines(), ["started"])

    async def test_periodic_snapshot_resumes_open_threads_and_keeps_closed_threads_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            snapshot_path = Path(tmp) / "custom" / "snapshot.json"
            expected = [
                {"channel_id": "CINBOX", "root_ts": "1.000000", "session_id": "codex-1", "closed": False},
                {"channel_id": "CINBOX", "root_ts": "2.000000", "session_id": None, "closed": True},
            ]
            async with running_bridge(state_path=snapshot_path, save_interval=0.01) as slack:
                await slack.message("1.000000", "original")
                await slack.posted("1.000000", "codex-1: original")
                await slack.message("2.000000", "another")
                await slack.posted("2.000000", "codex-2: another")
                await slack.message("3.000000", "!done", root="2.000000")
                await slack.posted("2.000000", "Bye.")
                while not snapshot_path.exists() or json.loads(snapshot_path.read_text()) != expected:
                    await asyncio.sleep(0.005)

            async with running_bridge(state_path=snapshot_path) as slack:
                await slack.message("1.000000", "original")
                await slack.message("4.000000", "closed prompt", root="2.000000")
                await slack.message("5.000000", "follow-up", root="1.000000")
                await slack.posted("1.000000", "codex-1: follow-up")
                self.assertEqual(slack.harness_trace.read_text().splitlines(), ["resumed: codex-1"])
                self.assertEqual([_posted_text(v) for name, v in slack.observed if name == "chat_postMessage"],
                                 ["codex-1: follow-up"])

    async def test_resume_failure_primes_replacement_from_slack_context(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "snapshot.json"
            path.write_text(json.dumps([
                {"channel_id": "CINBOX", "root_ts": "1.000000", "session_id": "previous-session", "closed": False},
            ]))
            async with running_bridge(state_path=path, mode="resume-wrong-id") as slack:
                await slack.message("2.000000", "new prompt", root="1.000000")
                await slack.posted("1.000000", "codex-1: new prompt")
                self.assertEqual(slack.harness_trace.read_text().splitlines(),
                                 ["resumed: previous-session", "started", "recovering", "prompt received"])

    async def test_corrupt_snapshot_logs_warning_and_starts_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "snapshot.json"
            path.write_text("not JSON")
            with self.assertLogs("slack_agent_bridge.bridge", level="WARNING") as logs:
                async with running_bridge(state_path=path) as slack:
                    await slack.message("1.000000", "new job")
                    await slack.posted("1.000000", "codex-1: new job")
            self.assertIn("Could not restore SessionStore", logs.output[0])

    async def test_replacement_receives_prompt_without_waiting_for_recovery(self):
        async with running_bridge(mode="reject-first-start") as slack:
            await slack.message("1.000000", "original")
            await slack.posted("1.000000", "Codex did not confirm the session start. Post a new message to try again.")
            await slack.message("2.000000", "new prompt", root="1.000000")
            await slack.posted("1.000000", "codex-1: new prompt")
            self.assertEqual(slack.harness_trace.read_text().splitlines(), ["started", "recovering", "prompt received"])

    async def test_agent_reply_uses_standard_markdown(self):
        answer = "**bold** and [a link](https://example.test)\n\n> quoted text"
        async with running_bridge() as slack:
            await slack.message("1.000000", answer)
            posted = await slack.posted("1.000000", f"codex-1: {answer}")
            self.assertEqual(posted["markdown_text"], f"codex-1: {answer}")
            self.assertIsNone(posted.get("text"))

    async def test_oversized_markdown_reply_falls_back_to_text(self):
        answer = "x" * 12_001
        async with running_bridge() as slack:
            await slack.message("1.000000", answer)
            posted = await slack.posted("1.000000", f"codex-1: {answer}")
            self.assertEqual(posted["text"], f"codex-1: {answer}")
            self.assertIsNone(posted.get("markdown_text"))

    async def test_agent_text_cannot_trigger_slack_mentions(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "say <@UOTHER> and <!channel>")
            posted = await slack.posted("1.000000", "codex-1: say &lt;@UOTHER&gt; and &lt;!channel&gt;")
            self.assertNotIn("<@UOTHER>", posted["markdown_text"])

    async def test_only_supported_offered_decisions_are_shown(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve-once-only")
            card = await slack.card("1.000000")
            labels = [button["text"]["text"] for button in card["blocks"][1]["elements"]]
            self.assertEqual(labels, ["Approve once"])
            await slack.click(card, "Approve once")
            await slack.posted("1.000000", "decision: accept")

    async def test_oversized_permission_grant_is_rejected_instead_of_truncated(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "permissions-large")
            await slack.posted("1.000000", "This approval request is too large for a Slack button and was rejected.")
            await slack.posted("1.000000", "decision: rejected")
            self.assertFalse(any("blocks" in value for _, value in slack.observed))

    async def test_long_approval_preview_is_trimmed_without_losing_buttons(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve-long")
            card = await slack.card("1.000000")
            preview = card["blocks"][0]["text"]["text"]
            self.assertIn("Command: echo test", preview)
            self.assertIn("[Approval details trimmed]", preview)
            self.assertLessEqual(len(preview), 3000)
            self.assertNotIn("Long justification", card["text"])
            await slack.click(card, "Reject")
            await slack.posted("1.000000", "decision: decline")


@asynccontextmanager
async def running_bridge(*, before_write=None, mode="", state_path=None, save_interval=60,
                         codex_developer_instructions=None, second_mode=None):
    slack = SlackHarness(before_write)
    with tempfile.TemporaryDirectory() as tmp:
        trace = Path(tmp) / "harness.log"
        args = [str(Path(__file__).with_name("fake_codex.py")), str(trace)]
        if mode:
            args.append(mode)
        slack.harness_trace = trace
        settings = {
            "inbox_channel_id": "CINBOX",
            "owner_user_id": "UOWNER",
            "slack_app_token": "xapp-test",
            "slack_bot_token": "xoxb-test",
            "allowed_user_ids": ["UGUEST", "UOTHER"],
            "allowed_bot_ids": ["BFLOW", "BSELF"],
            "codex_command": [sys.executable, *args],
            "state_path": str(state_path or Path(tmp) / "sessions.json"),
            "codex_developer_instructions": codex_developer_instructions,
        }
        if second_mode is not None:
            del settings["inbox_channel_id"]
            default_cwd = Path(tmp) / "default-cwd"
            second_cwd = Path(tmp) / "second-cwd"
            default_cwd.mkdir()
            second_cwd.mkdir()
            slack.second_trace = Path(tmp) / "second.log"
            settings["codex_cwd"] = str(default_cwd)
            settings["inboxes"] = {
                "CINBOX": {},
                "CSECOND": {
                    "codex_cwd": str(second_cwd),
                    "codex_command": [sys.executable, args[0], str(slack.second_trace), second_mode],
                },
            }
        config = parse_config(settings)
        with (
            patch("slack_agent_bridge.bridge._PERSIST_INTERVAL", save_interval),
            patch("slack_agent_bridge.bridge.AsyncWebClient", return_value=slack.web),
            patch("slack_agent_bridge.bridge.SocketModeClient", return_value=slack.socket),
        ):
            bridge = Bridge(config)
            task = asyncio.create_task(bridge.run())
            try:
                async with asyncio.timeout(5):
                    await slack.connected.wait()
                    yield slack
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task


class SlackHarness:
    def __init__(self, before_write):
        self.connected = asyncio.Event()
        self.socket = AsyncMock()
        self.socket.socket_mode_request_listeners = []
        self.socket.message_processor = None
        self.socket.connect.side_effect = self.connected.set
        self.web = AsyncMock()
        self.web.auth_test.return_value = {"user_id": "UBRIDGE", "bot_id": "BSELF"}
        self.writes = asyncio.Queue()
        self.observed = []
        self.before_write = before_write
        for method in ("chat_postMessage", "chat_delete", "reactions_add"):
            getattr(self.web, method).side_effect = self._recorder(method)

    def _recorder(self, method):
        async def record(**kwargs):
            if self.before_write is not None:
                await self.before_write(method, kwargs)
            # An actual Slack timestamp, unique for each recorded write.
            result = {**kwargs, "ts": kwargs.get("ts", f"100.{len(self.observed):06}")}
            self.observed.append((method, result))
            self.writes.put_nowait((method, result))
            return result

        return record

    async def message(self, ts, text, *, root=None, user="UOWNER", bot=None, channel="CINBOX"):
        event = {"type": "message", "channel": channel, "ts": ts, "text": text, "user": user}
        if root is not None:
            event["thread_ts"] = root
        if bot is not None:
            event.update(bot_id=bot, subtype="bot_message")
        await self.deliver("events_api", {"team_id": "TWORKSPACE", "event_id": f"Ev{channel}{ts}", "event": event})

    async def card(self, root, *, after=None, channel="CINBOX"):
        return await self.find("chat_postMessage", lambda v: (
            v["channel"] == channel and v.get("thread_ts") == root and "blocks" in v and (after is None or v["ts"] > after)
        ))

    async def posted(self, root, text, *, channel="CINBOX"):
        return await self.find("chat_postMessage", lambda v: (
            v["channel"] == channel and v.get("thread_ts") == root and _posted_text(v) == text
        ))

    async def click(self, card, label, *, user="UOWNER", channel=None, tamper=False, action_id=None):
        button = next(
            item for block in card["blocks"] if block["type"] == "actions"
            for item in block["elements"] if item["text"]["text"] == label
        )
        button = dict(button)
        if tamper:
            button["value"] += "0"
        if action_id is not None:
            button["action_id"] = action_id
        await self.deliver("interactive", {
            "type": "block_actions", "user": {"id": user},
            "container": {"channel_id": channel or card["channel"], "message_ts": card["ts"]},
            "actions": [button],
        })

    async def wait_for_harness_starts(self, count):
        while not self.harness_trace.exists() or self.harness_trace.read_text().count("started\n") < count:
            await asyncio.sleep(0.005)

    async def find(self, method, predicate):
        while True:
            for name, value in self.observed:
                if name == method and predicate(value):
                    return value
            await self.writes.get()

    async def deliver(self, kind, payload):
        request = SocketModeRequest(type=kind, envelope_id="envelope", payload=payload)
        for listener in self.socket.socket_mode_request_listeners:
            await listener(self.socket, request)


def _posted_text(payload):
    return payload.get("markdown_text") or payload.get("text") or ""
