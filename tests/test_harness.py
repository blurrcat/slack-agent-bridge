"""Exercise Codex command and notification races across a real subprocess pipe."""

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

from slack_agent_bridge.events import (
    HarnessRequestReceived, HarnessRequestResolved, HarnessTurnCompleted,
)
from slack_agent_bridge.harness import Harness, HarnessError


class HarnessTests(unittest.IsolatedAsyncioTestCase):
    async def test_codex_stderr_is_logged_at_error_level(self):
        with tempfile.TemporaryDirectory() as tmp:
            fake = Path(__file__).with_name("fake_codex.py")
            args = (str(fake), str(Path(tmp) / "trace"), "stderr")
            with self.assertLogs("slack_agent_bridge.harness", level="ERROR") as logs:
                async with asyncio.timeout(1), Harness(sys.executable, args) as harness:
                    await harness.initialize()
                    while not logs.records:
                        await asyncio.sleep(0.01)
                    self.assertTrue(await harness.start_session())
            self.assertEqual(logs.output, ["ERROR:slack_agent_bridge.harness:Codex stderr: test Codex diagnostic"])

    async def test_initialize_rejection_raises_harness_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = _fake_args(Path(tmp), "reject-initialize")
            async with asyncio.timeout(5), Harness(sys.executable, args) as harness:
                with (
                    self.assertLogs("slack_agent_bridge.harness", level="ERROR") as logs,
                    self.assertRaisesRegex(HarnessError, "Codex initialization failed"),
                ):
                    await harness.initialize()
                self.assertIn("Codex rejected initialize (code -32600).", logs.records[0].getMessage())

    async def test_start_returns_none_for_rejection_or_missing_id(self):
        for mode in ("reject-start", "missing-start-id"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                async with asyncio.timeout(5), Harness(sys.executable, _fake_args(Path(tmp), mode)) as harness:
                    await harness.initialize()
                    self.assertIsNone(await harness.start_session())

    async def test_resume_returns_only_success_or_failure(self):
        for mode, expected in (("", True), ("resume-other-id", True), ("resume-wrong-id", False)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                async with asyncio.timeout(5), Harness(sys.executable, _fake_args(Path(tmp), mode)) as harness:
                    await harness.initialize()
                    self.assertIs(await harness.resume_session("codex-1"), expected)

    async def test_read_failure_still_raises(self):
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(ExceptionGroup) as failure:
            args = _fake_args(Path(tmp), "disconnect-on-start")
            async with asyncio.timeout(5), Harness(sys.executable, args) as harness:
                await harness.initialize()
                await harness.start_session()
        self.assertIsNotNone(failure.exception.subgroup(HarnessError))

    async def test_send_interrupt_and_unsubscribe_do_not_wait_for_replies(self):
        args = (str(Path(__file__).with_name("fake_codex.py")),)
        async with asyncio.timeout(5), Harness(sys.executable, args) as harness:
            await harness.initialize()
            session = await _start_session(harness)
            await harness.send_message(session, "no-prompt-receipt")
            events = harness.events()
            request = await _event_of_type(events, HarnessRequestReceived)
            self.assertEqual(request.key.session_id, session)
            await harness.stop_session(session)

            # The fake keeps the turn active after unsubscribe. Interrupt is a separate call.
            await harness.interrupt(session, request.key.turn_id)
            completed = await _event_of_type(events, HarnessTurnCompleted)
            self.assertEqual(completed.status, "interrupted")

    async def test_interrupt_rejection_is_logged_without_waiting_for_a_reply(self):
        args = (str(Path(__file__).with_name("fake_codex.py")),)
        async with asyncio.timeout(5), Harness(sys.executable, args) as harness:
            await harness.initialize()
            with self.assertLogs("slack_agent_bridge.harness", level="ERROR") as logs:
                await harness.interrupt("missing-thread", "missing-turn")
                # This call's reply follows the rejection on the same stream.
                await _start_session(harness)
        self.assertEqual(len(logs.records), 1)
        self.assertIn("thread not found: missing-thread", logs.records[0].getMessage())

    async def test_request_resolution_is_forwarded_while_a_write_is_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            gate = Path(tmp) / "wire"
            args = (str(Path(__file__).with_name("fake_codex.py")), str(gate), "expiry-race")
            async with asyncio.timeout(5), Harness(sys.executable, args) as harness:
                await harness.initialize()
                approval_session = await _start_session(harness)
                other_session = await _start_session(harness)
                events = harness.events()

                await harness.send_message(approval_session, "pause-wire-for-expiry")
                request = await _event_of_type(events, HarnessRequestReceived)

                # Codex is not reading stdin. A submission bigger than the pipe has
                # to wait for its drain while the reader still forwards resolution.
                writing = asyncio.create_task(
                    harness.send_message(other_session, "large:" + "x" * (512 * 1024))
                )
                await asyncio.sleep(0)
                gate.with_suffix(".expire").touch()
                resolved = await _event_of_type(events, HarnessRequestResolved)
                self.assertEqual(resolved.session_id, request.key.session_id)
                self.assertEqual(resolved.request_id, request.key.request_id)
                self.assertFalse(writing.done())
                gate.with_suffix(".resume").touch()
                await writing
                finished = await _event_of_type(events, HarnessTurnCompleted)
                self.assertEqual(finished.session_id, other_session)
                await harness.send_message(other_session, "still alive")
                finished = await _event_of_type(events, HarnessTurnCompleted)
                self.assertEqual(finished.session_id, other_session)


def _fake_args(work: Path, mode: str) -> tuple[str, ...]:
    return str(Path(__file__).with_name("fake_codex.py")), str(work / "trace"), mode


async def _start_session(harness: Harness) -> str:
    session = await harness.start_session()
    assert session is not None, "Fake Codex did not start a session"
    return session


async def _event_of_type(events, expected):
    async for event in events:
        if isinstance(event, expected):
            return event
    raise AssertionError(f"Missing {expected.__name__}")
