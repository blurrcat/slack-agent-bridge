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
    async def test_join_reply_permalink_reuses_root_and_routes_only_mentions(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "!join <https://example.slack.com/archives/CTARGET/p9000000?thread_ts=8.000000&cid=CTARGET>", bot="BFLOW")
            reply = await slack.find("chat_postMessage", lambda v: v.get("thread_ts") == "1.000000")
            self.assertIn("https://example.slack.com/archives/CTARGET/p8000000", _posted_text(reply))
            eyes = await slack.find("reactions_add", lambda v: v["name"] == "eyes")
            self.assertEqual((eyes["channel"], eyes["timestamp"]), ("CTARGET", "8.000000"))
            await slack.message("2.000000", "!join https://example.slack.com/archives/CTARGET/p8000000", user="UGUEST")
            duplicate = await slack.find("chat_postMessage", lambda v: v.get("thread_ts") == "2.000000")
            self.assertIn("already active", _posted_text(duplicate))

            await slack.message("10.000000", "ordinary discussion", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            await slack.message("11.000000", "!done", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            await slack.message("12.000000", "<@UBRIDGE> first question", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            answer = await slack.posted("8.000000", "codex-1: first question")
            self.assertEqual(answer["channel"], "CTARGET")
            await slack.message("13.000000", "<@UBRIDGE> second question", root="8.000000", channel="CTARGET", user="UANOTHER")
            await slack.posted("8.000000", "codex-1: second question")
            await slack.message("14.000000", "!done", root="8.000000", channel="CTARGET")
            await slack.closed("8.000000")
            replies = [_posted_text(v) for method, v in slack.observed
                       if method == "chat_postMessage" and v["channel"] == "CTARGET"]
            self.assertEqual(replies, ["codex-1: first question", "codex-1: second question"])

    async def test_join_optional_prompt_and_controls_run_in_target_thread(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "inbox context")
            await slack.posted("1.000000", "codex-1: inbox context")
            await slack.message("2.000000", "!join <https://example.slack.com/archives/CTARGET/p9000000|reply> approve")
            card = await slack.card("8.000000")
            self.assertEqual(card["channel"], "CTARGET")
            (priming,) = slack.harness_trace.with_suffix(".joins").read_text().splitlines()
            prompt = json.loads(priming)
            for value in ("Slack MCP", "TWORKSPACE", "CTARGET", "8.000000"):
                self.assertIn(value, prompt)
            self.assertNotIn("inbox context", prompt)
            self.assertNotIn("CINBOX", prompt)
            self.assertNotIn("approve", prompt)
            await slack.click(card, "Approve once", user="UTEAMMATE", channel="CTARGET")
            await slack.click(card, "Reject", channel="CTARGET")
            await slack.posted("8.000000", "decision: decline")
            await slack.message("10.000000", "<@UBRIDGE> hold", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            await slack.card("8.000000", after=card["ts"])
            await slack.message(f"{time.time() + 1:.6f}", "!esc", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            await slack.message("11.000000", "<@UBRIDGE> again", root="8.000000", channel="CTARGET", user="UTEAMMATE")
            await slack.posted("8.000000", "codex-2: again")

    async def test_joined_mapping_survives_restart_and_close_allows_fresh_join(self):
        link = "https://example.slack.com/archives/CTARGET/p8000000"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sessions.json"
            async with running_bridge(state_path=path) as slack:
                await slack.message("9.000000", "<@UBRIDGE> unmapped", root="8.000000", channel="CTARGET")
                await slack.message("10.000000", f"!join {link} original")
                await slack.posted("8.000000", "codex-1: original")
                self.assertEqual(slack.harness_trace.read_text().splitlines(), ["started"])

            async with running_bridge(state_path=path) as slack:
                await slack.message("11.000000", "<@UBRIDGE> resumed", root="8.000000", channel="CTARGET")
                await slack.posted("8.000000", "codex-1: resumed")
                self.assertEqual(slack.harness_trace.read_text().splitlines(), ["resumed: codex-1"])
                await slack.message("12.000000", "!end", root="8.000000", channel="CTARGET")
                await slack.closed("8.000000")

            async with running_bridge(state_path=path) as slack:
                await slack.message("13.000000", "<@UBRIDGE> closed", root="8.000000", channel="CTARGET")
                await slack.message("10.000000", f"!join {link} original")
                await slack.message("14.000000", f"!join {link} fresh", user="UGUEST")
                await slack.posted("8.000000", "codex-1: fresh")
                slack.web.reactions_remove.assert_awaited_once_with(
                    channel="CTARGET", timestamp="8.000000", name="white_check_mark",
                )
                self.assertEqual(slack.harness_trace.read_text().splitlines(), ["started"])

    async def test_joined_recovery_requires_confirmed_missing_session(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sessions.json"
            path.write_text(json.dumps([{
                "channel_id": "CTARGET", "root_ts": "8.000000", "session_id": "previous-session",
                "joined": True, "closed": False,
            }]))
            for mode in ("resume-wrong-id", "resume-missing"):
                async with running_bridge(state_path=path, mode=mode) as slack:
                    await slack.message("10.000000", "<@UBRIDGE> new prompt", root="8.000000", channel="CTARGET")
                    if mode == "resume-wrong-id":
                        await slack.posted("8.000000", "Codex could not confirm the session resumed. Try your mention again.")
                        self.assertEqual(slack.harness_trace.read_text().splitlines(), ["resumed: previous-session"])
                    else:
                        await slack.posted("8.000000", "codex-1: new prompt")
                        self.assertEqual(slack.harness_trace.read_text().splitlines(), ["resumed: previous-session", "started"])
                        prompt = json.loads(slack.harness_trace.with_suffix(".joins").read_text())
                        self.assertIn("strictly before 10.000000", prompt)
                        self.assertNotIn("new prompt", prompt)

    async def test_join_can_retry_after_codex_rejects_the_context_turn(self):
        link = "https://example.slack.com/archives/CTARGET/p8000000"
        async with running_bridge(mode="reject-first-prime") as slack:
            await slack.message("9.000000", f"!join {link} rejected prompt")
            await slack.posted("9.000000", "Codex could not start reading the joined thread. Try !join again.")
            self.assertFalse(any(method == "reactions_add" for method, _ in slack.observed))
            await slack.message("10.000000", f"!join {link} retry")
            await slack.posted("8.000000", "codex-2: retry")

    async def test_a_mention_during_priming_cannot_expose_the_recap(self):
        async with running_bridge(mode="slow-prime") as slack:
            await slack.message("9.000000", "!join https://example.slack.com/archives/CTARGET/p8000000")
            await slack.find("reactions_add", lambda v: v["name"] == "eyes")
            await slack.message("10.000000", "<@UBRIDGE> after context", root="8.000000", channel="CTARGET")
            # Process a later Slack event before allowing Codex to finish priming.
            await slack.message("11.000000", "!join")
            await slack.posted("11.000000", "Usage: `!join <thread_link> [prompt]`")
            slack.harness_trace.with_suffix(".finish-prime").touch()
            await slack.posted("8.000000", "codex-1: after context")
            self.assertEqual(
                [_posted_text(v) for method, v in slack.observed
                 if method == "chat_postMessage" and v["channel"] == "CTARGET"],
                ["codex-1: after context"],
            )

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
            instructions = params["developerInstructions"]
            self.assertIn("Slack thread", instructions)
            self.assertIn("block kit", instructions)
            self.assertIn("use Slack MCP or any other available skill", instructions)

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
            card = await slack.card("1.000000")
            slack.web.pins_add.assert_awaited_once_with(channel="CINBOX", timestamp="1.000000")
            await slack.message("2.000000", "!done", root="1.000000")
            await slack.closed("1.000000")
            slack.web.pins_remove.assert_awaited_once_with(channel="CINBOX", timestamp="1.000000")
            self.assertEqual(slack.harness_trace.read_text().splitlines(),
                             ["started", "interrupt", "unsubscribe"])
            await slack.message("3.000000", "other session")
            await slack.posted("3.000000", "codex-2: other session")
            self.assertEqual(
                [value for method, value in slack.observed
                 if method == "chat_postMessage" and value.get("thread_ts") == "1.000000"],
                [card],
            )

    async def test_owner_close_prefixes_close_silently(self):
        for command in ("!done *Sent using* <@UCONNECTOR>", "!end now", "!done123"):
            with self.subTest(command=command):
                async with running_bridge() as slack:
                    await slack.message("1.000000", "no-prompt-receipt")
                    card = await slack.card("1.000000")
                    await slack.message("2.000000", command, root="1.000000")
                    async with asyncio.timeout(1):
                        await slack.closed("1.000000")
                    slack.web.pins_remove.assert_awaited_once_with(channel="CINBOX", timestamp="1.000000")
                    self.assertEqual([value for method, value in slack.observed if method == "chat_postMessage"],
                                     [card])

    async def test_prompt_cast_rejection_does_not_block_the_next_prompt(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "reject-prompt")
            await slack.message("2.000000", "try again", root="1.000000")
            await slack.posted("1.000000", "codex-1: try again")
            replies = [_posted_text(value) for method, value in slack.observed if method == "chat_postMessage"]
            self.assertEqual(replies, ["codex-1: try again"])

    async def test_inbox_members_can_open_and_reply_without_being_allowlisted(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "member job", user="UMEMBER")
            await slack.posted("1.000000", "codex-1: member job")
            await slack.message("2.000000", "member follow-up", root="1.000000", user="UANOTHER")
            await slack.posted("1.000000", "codex-1: member follow-up")

    async def test_inbox_members_and_allowed_bots_can_prompt_a_bot_started_session(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "unknown bot", bot="BUNKNOWN")
            await slack.message("2.000000", "itself", bot="BSELF")
            await slack.message("2.100000", "!join https://example.test/archives/thread", user="UUNKNOWN")
            await slack.message("2.200000", "!done *Sent using* <@UCONNECTOR>")
            await slack.message("3.000000", "authorized", bot="BFLOW")
            await slack.message("3.000000", "duplicate", bot="BFLOW")
            await slack.posted("3.000000", "codex-1: authorized")
            await slack.message("4.000000", "unknown bot follow-up", root="3.000000", bot="BUNKNOWN")
            await slack.message("4.100000", "unknown user follow-up", root="3.000000", user="UUNKNOWN")
            await slack.message("4.200000", "!done", root="3.000000", bot="BFLOW")
            await slack.message("4.250000", "!done123", root="3.000000", bot="BFLOW")
            await slack.message("4.300000", "guest follow-up", root="3.000000", user="UGUEST")
            await slack.message("4.400000", "bot follow-up", root="3.000000", bot="BFLOW")
            await slack.message("5.000000", "done", root="3.000000")
            await slack.posted("3.000000", "codex-1: done")
            await slack.message("6.000000", "end", root="3.000000")
            await slack.posted("3.000000", "codex-1: end")
            eyes = [value["timestamp"] for name, value in slack.observed if name == "reactions_add"]
            self.assertEqual(eyes, ["3.000000"])
            replies = [_posted_text(value) for name, value in slack.observed if name == "chat_postMessage"]
            self.assertEqual(replies, ["codex-1: authorized", "codex-1: unknown user follow-up", "codex-1: guest follow-up",
                                       "codex-1: bot follow-up", "codex-1: done", "codex-1: end"])

    async def test_join_reply_is_forwarded_as_a_prompt(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "new job")
            await slack.posted("1.000000", "codex-1: new job")

            text = "!join https://example.test/archives/thread"
            await slack.message("2.000000", text, root="1.000000", user="UGUEST")
            await slack.posted("1.000000", f"codex-1: {text}")

    async def test_guest_steers_but_only_owner_closes(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "hold", user="UGUEST")
            await slack.card("1.000000")
            await slack.message("2.000000", "!done", root="1.000000", user="UGUEST")
            await slack.message("2.500000", "!end now", root="1.000000", user="UGUEST")
            await slack.message("3.000000", "change course", root="1.000000", user="UGUEST")
            await slack.posted("1.000000", "steered: change course")
            first_card = await slack.card("1.000000")
            await slack.message("4.000000", "hold", root="1.000000")
            await slack.card("1.000000", after=first_card["ts"])
            await slack.message("5.000000", "!end", root="1.000000")
            await slack.message("6.000000", "must not run", root="1.000000")
            await slack.closed("1.000000")
            await slack.message("7.000000", "other session")
            await slack.posted("7.000000", "codex-2: other session")
            writes = [(method, value.get("name") or _posted_text(value)) for method, value in slack.observed]
            self.assertEqual(
                [_posted_text(value) for method, value in slack.observed
                 if method == "chat_postMessage" and value.get("thread_ts") == "1.000000" and "blocks" not in value],
                ["steered: change course"],
            )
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
            await slack.closed("1.000000")

    async def test_network_only_approval_card_shows_reason_without_inferred_details(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve-network")
            card = await slack.card("1.000000")
            heading, reason, actions = card["blocks"]
            self.assertEqual(heading["text"]["text"], ":wrench: *Approve commandExecution?*")
            self.assertEqual(reason["text"], {
                "type": "plain_text", "text": "Fetch the public docs. <@UOTHER>",
            })
            self.assertNotIn("example.org", str(card))
            self.assertEqual(actions["type"], "actions")
            self.assertNotIn("fixture-raw-output", str(card))
            self.assertFalse(card["unfurl_links"])
            await slack.click(card, "Approve once")
            await slack.posted("1.000000", "decision: accept")

    async def test_approval_card_omits_missing_reason_and_details(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve")
            card = await slack.card("1.000000")
            heading, actions = card["blocks"]
            self.assertEqual(heading["text"], {"type": "mrkdwn", "text": ":wrench: *Approve commandExecution?*"})
            self.assertEqual(actions["type"], "actions")
            self.assertNotIn("fixture-secret", str(card))

    async def test_approval_card_names_the_terminal_input_action(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve-stdin")
            card = await slack.card("1.000000")
            self.assertEqual(card["blocks"][0]["text"]["text"], ":wrench: *Approve writeStdin?*")

    async def test_file_change_approval_uses_its_method_name(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "approve-file-change")
            card = await slack.card("1.000000")
            self.assertEqual(card["blocks"][0]["text"]["text"], ":wrench: *Approve fileChange?*")
            await slack.click(card, "Approve once")
            await slack.posted("1.000000", "decision: accept")

    async def test_permission_approval_preserves_requested_grant_and_scope(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "permissions")
            card = await slack.card("1.000000")
            self.assertEqual(card["blocks"][0]["text"]["text"], ":wrench: *Approve permissions?*")
            self.assertEqual([block["type"] for block in card["blocks"]], ["section", "actions"])
            await slack.click(card, "Approve")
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

    async def test_posts_worker_commentary_and_final_answer_without_tool_updates(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "progress-with-tools")
            try:
                progress = await slack.posted("1.000000", "Checking **the results**.")
                self.assertEqual(progress["markdown_text"], "Checking **the results**.")
            finally:
                slack.harness_trace.with_suffix(".complete-turn").touch()

            await slack.posted("1.000000", "Done.")
            await slack.message("2.000000", "follow-up", root="1.000000")
            await slack.posted("1.000000", "codex-1: follow-up")
            replies = [_posted_text(v) for name, v in slack.observed if name == "chat_postMessage"]
            self.assertEqual(replies, ["Checking **the results**.", "Done.", "codex-1: follow-up"])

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
                await slack.closed("2.000000")
                while not snapshot_path.exists() or json.loads(snapshot_path.read_text()) != expected:
                    await asyncio.sleep(0.005)

            async with running_bridge(state_path=snapshot_path) as slack:
                await slack.message("1.000000", "original")
                await slack.message("4.000000", "closed prompt", root="2.000000")
                await slack.message("5.000000", "follow-up", root="1.000000")
                await slack.posted("1.000000", "codex-1: follow-up")
                slack.web.pins_add.assert_awaited_once_with(channel="CINBOX", timestamp="1.000000")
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
                slack.web.pins_add.assert_awaited_once_with(channel="CINBOX", timestamp="1.000000")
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
        answer = (
            "Summary\n\n## Results\n\n**bold** and *italic*\n\n"
            "- [a link](https://example.test)\n- `a_b`\n\n"
            "```python\n  print('<&>')\n\n  # keep spacing\n```"
        )
        async with running_bridge() as slack:
            await slack.message("1.000000", answer)
            posted = await slack.posted("1.000000", f"codex-1: {answer}")
            self.assertEqual(posted["markdown_text"], f"codex-1: {answer}")
            self.assertIsNone(posted.get("text"))
            self.assertFalse(posted["unfurl_links"])
            self.assertFalse(posted["unfurl_media"])

    async def test_oversized_markdown_reply_falls_back_to_text(self):
        answer = "x" * 12_001
        async with running_bridge() as slack:
            await slack.message("1.000000", answer)
            posted = await slack.posted("1.000000", f"codex-1: {answer}")
            self.assertEqual(posted["text"], f"codex-1: {answer}")
            self.assertIsNone(posted.get("markdown_text"))

    async def test_agent_text_cannot_trigger_slack_mentions(self):
        async with running_bridge() as slack:
            await slack.message("1.000000", "say <@UOTHER> and <!channel>\n\n`<!here>`")
            posted = await slack.posted(
                "1.000000", "codex-1: say &lt;@UOTHER&gt; and &lt;!channel&gt;\n\n`&lt;!here&gt;`",
            )
            self.assertIsNone(posted.get("markdown_text"))
            self.assertFalse(posted["mrkdwn"])
            self.assertFalse(posted["link_names"])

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
            preview = card["blocks"][1]["text"]["text"]
            self.assertTrue(preview.startswith("Long justification."))
            self.assertIn("[Approval details trimmed]", preview)
            self.assertLessEqual(len(preview), 3000)
            self.assertNotIn("Long justification", card["text"])
            await slack.click(card, "Reject")
            await slack.posted("1.000000", "decision: decline")


@asynccontextmanager
async def running_bridge(*, before_write=None, mode="", state_path=None, save_interval=60,
                         codex_developer_instructions=None):
    slack = SlackHarness(before_write)
    with tempfile.TemporaryDirectory() as tmp:
        trace = Path(tmp) / "harness.log"
        args = [str(Path(__file__).with_name("fake_codex.py")), str(trace)]
        if mode:
            args.append(mode)
        slack.harness_trace = trace
        config = parse_config({
            "inbox_channel_id": "CINBOX",
            "owner_user_id": "UOWNER",
            "slack_app_token": "xapp-test",
            "slack_bot_token": "xoxb-test",
            "allowed_user_ids": ["UGUEST", "UOTHER"],
            "allowed_bot_ids": ["BFLOW", "BSELF"],
            "codex_command": [sys.executable, *args],
            "state_path": str(state_path or Path(tmp) / "sessions.json"),
            "codex_developer_instructions": codex_developer_instructions,
        })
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
        self.web.auth_test.return_value = {
            "user_id": "UBRIDGE", "bot_id": "BSELF", "team_id": "TWORKSPACE",
            "url": "https://example.slack.com/",
        }
        self.web.conversations_info.return_value = {"channel": {"is_member": True}}
        self.web.conversations_replies.side_effect = lambda *, channel, ts, limit: {
            "messages": [{"ts": ts, "thread_ts": "8.000000"}] if channel == "CTARGET" else [],
        }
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
        await self.deliver("events_api", {"team_id": "TWORKSPACE", "event_id": f"Ev{ts}", "event": event})

    async def card(self, root, *, after=None):
        return await self.find("chat_postMessage", lambda v: (
            v.get("thread_ts") == root and "blocks" in v and (after is None or v["ts"] > after)
        ))

    async def posted(self, root, text):
        return await self.find("chat_postMessage", lambda v: v.get("thread_ts") == root and _posted_text(v) == text)

    async def closed(self, root):
        await self.find("reactions_add", lambda v: v["timestamp"] == root and v["name"] == "white_check_mark")

    async def click(self, card, label, *, user="UOWNER", channel="CINBOX", tamper=False, action_id=None):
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
            "container": {"channel_id": channel, "message_ts": card["ts"]},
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
