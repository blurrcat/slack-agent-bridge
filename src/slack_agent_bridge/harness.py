"""Codex app-server transport and multiplexed Agent Session lifecycle."""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import time
from collections.abc import AsyncIterator
from pathlib import Path

from .events import (
    ApprovalDecision, ApprovalPreview, HarnessAgentMessageCompleted, HarnessApprovalRequest,
    HarnessEvent, HarnessRequestKey, HarnessRequestReceived,
    HarnessRequestResolved, HarnessTurnCompleted, HarnessTurnStarted,
)
from .json_decode import Dynamic, as_object, as_string


log = logging.getLogger(__name__)


class HarnessError(RuntimeError):
    """A fatal Codex startup or transport error."""


class _MissingSession(Exception):
    pass


class Harness:
    """A single app-server connection with one reader for all sessions."""

    def __init__(self, binary: str, args: tuple[str, ...] = (), *, cwd: Path | None = None):
        self._binary = binary
        self._args = args
        self._cwd = cwd
        self._ids = itertools.count(1)
        self._events: asyncio.Queue[HarnessEvent] = asyncio.Queue()
        # Only calls register a reply waiter. Casts have no pending entry.
        self._pending: dict[int, asyncio.Future[Dynamic]] = {}
        self._tasks = asyncio.TaskGroup()

    async def initialize(self) -> None:
        """Complete the handshake or raise if Codex cannot initialize."""
        # Codex returns server metadata, but the bridge only needs handshake success.
        reply = await self._call("initialize", {"clientInfo": {"name": "slack_agent_bridge", "version": "0.1.0"}})
        if reply is None:
            raise HarnessError("Codex initialization failed.")
        await self._cast({"method": "initialized"})

    async def start_session(self, *, developer_instructions: str | None = None) -> str | None:
        """Start a session with optional developer instructions and return its ID, if any."""
        params = {} if developer_instructions is None else {"developerInstructions": developer_instructions}
        reply = await self._call("thread/start", params, timeout=5)
        if reply is None:
            return None
        session_id = as_string(as_object(as_object(reply).get("thread")).get("id"))
        if not session_id:
            log.error("Codex returned no session ID for thread/start.")
            return None
        return session_id

    async def resume_session(self, session_id: str) -> bool:
        """Return whether Codex accepted the resume."""
        reply = await self._call("thread/resume", {"threadId": session_id, "excludeTurns": True}, timeout=5)
        return reply is not None

    async def resume_joined_session(self, session_id: str) -> bool | None:
        """Distinguish a confirmed missing session from an unconfirmed resume."""
        try:
            result = await self._call(
                "thread/resume", {"threadId": session_id, "excludeTurns": True},
                timeout=5, missing_session_id=session_id,
            )
        except _MissingSession:
            return False
        if as_object(as_object(result).get("thread")).get("id") == session_id:
            return True
        return None

    async def start_priming(self, session_id: str, text: str) -> bool:
        """Confirm a joined thread's initial context turn before acknowledging it."""
        reply = await self._call("turn/start", _turn_input(session_id, text), timeout=5)
        return bool(as_string(as_object(as_object(reply).get("turn")).get("id")))

    async def send_message(self, session_id: str, text: str) -> None:
        """Cast a prompt: wait for the write, not the reply."""
        await self._cast({
            "id": next(self._ids), "method": "turn/start", "params": _turn_input(session_id, text),
        })

    async def stop_session(self, session_id: str) -> None:
        """Cast an unsubscribe without waiting for confirmation."""
        await self._cast({"id": next(self._ids), "method": "thread/unsubscribe", "params": {
            "threadId": session_id,
        }})

    async def interrupt(self, session_id: str, turn_id: str) -> None:
        """Cast an interrupt for the supplied turn without waiting for confirmation."""
        await self._cast({"id": next(self._ids), "method": "turn/interrupt", "params": {
            "threadId": session_id, "turnId": turn_id,
        }})

    async def answer_request(
        self, request_id: int | str, response: ApprovalDecision, *, permissions_json: str | None = None,
    ) -> None:
        """Encode the Bridge's answer and write it to Codex."""
        if permissions_json is not None:
            result = {
                "permissions": {} if response == "decline" else json.loads(permissions_json),
                "scope": "session" if response == "acceptForSession" else "turn",
            }
        else:
            result = {"decision": response}
        await self._cast({"id": request_id, "result": result})

    async def reject_request(self, request_id: int | str) -> None:
        """Return a protocol error when the request cannot be presented."""
        await self._cast({"id": request_id, "error": {"code": -32601, "message": "Request not supported here."}})

    async def events(self) -> AsyncIterator[HarnessEvent]:
        """Expose observations from all attached sessions in arrival order."""
        while True:
            yield await self._events.get()

    async def __aenter__(self) -> Harness:
        """Launch the Codex app-server and start its transport readers."""
        self._process = await asyncio.create_subprocess_exec(
            self._binary, *self._args, "app-server", "--stdio", cwd=self._cwd, limit=2**22,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        await self._tasks.__aenter__()
        self._reader = self._tasks.create_task(self._read())
        self._stderr_reader = self._tasks.create_task(self._drain_stderr())
        return self

    async def __aexit__(self, *_: object) -> None:
        """Stop transport tasks, then close stdin before falling back to killing Codex."""
        self._reader.cancel()
        self._stderr_reader.cancel()
        try:
            await self._tasks.__aexit__(None, None, None)
        finally:
            stdin = self._process.stdin
            assert stdin is not None
            stdin.close()
            try:
                await asyncio.wait_for(self._process.wait(), 3)
            except TimeoutError:
                try:
                    self._process.kill()
                except ProcessLookupError:
                    pass
                await self._process.wait()

    async def _read(self) -> None:
        """Separate server requests, notifications, and replies from a single stdout reader."""
        stdout = self._process.stdout
        assert stdout is not None
        while line := await stdout.readline():
            try:
                message = as_object(json.loads(line))
            except (ValueError, UnicodeError):
                raise HarnessError("Invalid JSON from Codex app-server.") from None
            method = message.get("method")
            wire_id = message.get("id")
            if isinstance(method, str):
                params = as_object(message.get("params"))
                if isinstance(wire_id, (int, str)):
                    event = _parse_request(method, wire_id, params)
                    if event is None:
                        await self.reject_request(wire_id)
                else:
                    event = _parse_response(method, params)
                if event is not None:
                    self._events.put_nowait(event)
            elif isinstance(wire_id, int):
                # _call handles matched replies; log errors with no waiting caller here.
                future = self._pending.pop(wire_id, None)
                if future is not None and not future.done():
                    future.set_result(message)
                elif "error" in message:
                    error = as_object(message["error"])
                    code = error.get("code")
                    detail = as_string(error.get("message")) or "no error message"
                    log.error("Codex rejected unmatched request %s (code %s): %s",
                              wire_id, code if isinstance(code, int) else "unknown", detail)
        raise HarnessError("Codex app-server disconnected.")

    async def _call(
        self, method: str, params: Dynamic, *, timeout: float = 30, missing_session_id: str | None = None,
    ) -> object | None:
        """Return Codex's result, or None for a logged error."""
        request_id = next(self._ids)
        future: asyncio.Future[Dynamic] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            await self._cast({"id": request_id, "method": method, "params": params})
            try:
                reply = await asyncio.wait_for(future, timeout)
            except TimeoutError:
                log.error("Codex did not reply to %s within %ss.", method, timeout)
                return None
        finally:
            self._pending.pop(request_id, None)

        if "error" in reply:
            error = as_object(reply["error"])
            code = error.get("code")
            if (
                missing_session_id is not None and code == -32600
                and error.get("message") == f"no rollout found for thread id {missing_session_id}"
            ):
                raise _MissingSession
            log.error("Codex rejected %s (code %s).", method, code if isinstance(code, int) else "unknown")
            return None
        result = reply.get("result")
        if result is None:
            log.error("Codex returned no result for %s.", method)
        return result

    async def _cast(self, message: Dynamic) -> None:
        """Wait only for the wire write; don't register or wait for a reply."""
        stdin = self._process.stdin
        assert stdin is not None
        stdin.write(json.dumps(message).encode() + b"\n")
        await stdin.drain()

    async def _drain_stderr(self) -> None:
        """Keep stderr flowing and send Codex diagnostics to the service log."""
        stderr = self._process.stderr
        assert stderr is not None
        while chunk := await stderr.read(65536):
            if message := chunk.decode(errors="replace").rstrip():
                log.error("Codex stderr: %s", message)


def _turn_input(session_id: str, text: str) -> Dynamic:
    return {"threadId": session_id, "input": [{"type": "text", "text": text, "text_elements": []}]}


def _parse_response(method: str, params: Dynamic) -> HarnessEvent | None:
    """Translate a Codex notification without publishing or changing state."""
    session_id = params.get("threadId")
    if not isinstance(session_id, str):
        return None
    if method == "serverRequest/resolved":
        request_id = params.get("requestId")
        return HarnessRequestResolved(session_id, request_id) if isinstance(request_id, (int, str)) else None

    turn = as_object(params.get("turn"))
    turn_id = turn.get("id") if method in {"turn/started", "turn/completed"} else params.get("turnId")
    if not isinstance(turn_id, str):
        return None
    match method:
        case "turn/started":
            return HarnessTurnStarted(session_id, turn_id, time.time_ns())
        case "item/completed":
            item = as_object(params.get("item"))
            if item.get("type") == "agentMessage" and isinstance(text := item.get("text"), str):
                return HarnessAgentMessageCompleted(session_id, turn_id, text)
        case "turn/completed":
            return HarnessTurnCompleted(session_id, turn_id, as_string(turn.get("status")) or "unknown")
    return None


def _parse_request(method: str, request_id: int | str, params: Dynamic) -> HarnessEvent | None:
    """Translate a Codex request when it has the IDs the Bridge needs."""
    session_id = params.get("threadId")
    turn_id = params.get("turnId")
    if not isinstance(session_id, str) or not isinstance(turn_id, str):
        return None
    key = HarnessRequestKey(session_id, turn_id, request_id)
    return HarnessRequestReceived(key, _decode_request(method, params))


def _decode_request(method: str, params: Dynamic) -> HarnessApprovalRequest | None:
    """Project supported approvals into typed, immutable data."""
    reason = (as_string(params.get("reason")) or "").strip() or None
    raw_decisions = params.get("availableDecisions")
    decisions = tuple(value for value in raw_decisions if isinstance(value, str)) if isinstance(raw_decisions, list) else None

    match method:
        case "item/commandExecution/requestApproval":
            if all(params.get(name) in (None, "") for name in ("command", "networkApprovalContext")):
                return None
            # The protocol exposes command subtypes without naming the originating shell tool.
            command_kind = as_string(params.get("kind"))
            tool_name = command_kind if command_kind in ("writeStdin", "humanCommand") else "commandExecution"
            return HarnessApprovalRequest(ApprovalPreview(tool_name, reason), decisions)
        case "item/fileChange/requestApproval":
            return HarnessApprovalRequest(ApprovalPreview("fileChange", reason), decisions)
        case "item/permissions/requestApproval":
            permissions_json = json.dumps(as_object(params.get("permissions")))
            return HarnessApprovalRequest(ApprovalPreview("permissions", reason), decisions, permissions_json)
        case _:
            return None
