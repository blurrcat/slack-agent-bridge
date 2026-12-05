"""Codex app-server transport and multiplexed Agent Session lifecycle."""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import re
import time
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlsplit

from .events import (
    ApprovalDecision, ApprovalPreview, HarnessApproval, HarnessEvent, HarnessAgentMessageCompleted,
    HarnessRequestKey, HarnessRequestReceived,
    HarnessRequestResolved, HarnessTurnCompleted, HarnessTurnStarted,
)
from .json_decode import Dynamic, as_object, as_string


log = logging.getLogger(__name__)


class HarnessError(RuntimeError):
    """A fatal Codex startup or transport error."""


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

    async def send_message(self, session_id: str, text: str) -> None:
        """Cast a prompt: wait for the write, not the reply."""
        await self._cast({"id": next(self._ids), "method": "turn/start", "params": {
            "threadId": session_id,
            "input": [{"type": "text", "text": text, "text_elements": []}],
        }})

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

    async def _call(self, method: str, params: Dynamic, *, timeout: float = 30) -> object | None:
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
            code = as_object(reply["error"]).get("code")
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


def _decode_request(method: str, params: Dynamic) -> HarnessApproval | None:
    """Project supported approvals into typed, immutable data."""
    tool_name = _APPROVALS.get(method)
    if tool_name is None:
        return None
    if tool_name == "commandExecution" and all(params.get(name) in (None, "") for name in ("command", "networkApprovalContext")):
        return None

    reason = (as_string(params.get("reason")) or "").strip() or None
    if reason:
        reason = _CREDENTIAL_IN_REASON.sub("[redacted]", reason)
    network = as_object(params.get("networkApprovalContext")) if tool_name == "commandExecution" else {}
    destination = _network_destination(network)
    protocol = network.get("protocol")
    network_url = f"{protocol}://{destination}" if destination and protocol in ("http", "https") else None
    raw_decisions = params.get("availableDecisions")
    decisions = tuple(value for value in raw_decisions if isinstance(value, str)) if isinstance(raw_decisions, list) else None
    permissions = as_object(params.get("permissions")) if tool_name == "permissions" else {}
    permissions_json = json.dumps(permissions) if tool_name == "permissions" else None
    details = []
    if destination and protocol in ("socks5Tcp", "socks5Udp"):
        transport = "TCP" if protocol == "socks5Tcp" else "UDP"
        details.append(("Destination", f"{destination} (SOCKS5 {transport})"))
    actions = params.get("commandActions")
    if tool_name == "commandExecution" and isinstance(actions, list):
        action_types = [as_object(action).get("type") for action in actions]
        for action_type, label in (("read", "Read files"), ("listFiles", "List files"), ("search", "Search files")):
            if action_type in action_types:
                details.append(("Command action", label))
    if as_object(permissions.get("network")).get("enabled") is True:
        details.append(("Network access", "Requested"))
    file_system = as_object(permissions.get("fileSystem"))
    if file_system:
        entries = file_system.get("entries")
        modes = [as_object(entry).get("access") for entry in entries] if isinstance(entries, list) else []
        access = [mode for mode in ("read", "write") if file_system.get(mode) or mode in modes]
        details.append(("File system access", ", ".join(access) or "Requested"))
    if tool_name == "commandExecution":
        # The approval protocol exposes these subtypes without naming the originating shell tool.
        command_kind = as_string(params.get("kind"))
        if command_kind in ("writeStdin", "humanCommand"):
            tool_name = command_kind
    preview = ApprovalPreview(tool_name, reason, network_url, tuple(details))
    return HarnessApproval(preview, decisions, permissions_json)


def _network_destination(context: Dynamic) -> str | None:
    """Accept only a host with an optional port as a displayable destination."""
    host = as_string(context.get("host"))
    if not host or len(host) > 259:
        return None
    if not re.fullmatch(r"(?:[a-zA-Z0-9.-]+|\[[0-9a-fA-F:.]+\])(?::[0-9]{1,5})?", host):
        return None
    try:
        parts = urlsplit(f"//{host}")
        if parts.hostname and (parts.port is None or parts.port > 0):
            return host
    except ValueError:
        pass
    return None


_APPROVALS = {
    "item/commandExecution/requestApproval": "commandExecution",
    "item/fileChange/requestApproval": "fileChange",
    "item/permissions/requestApproval": "permissions",
}

# Reasons are free text. Redact recognizable credentials before posting the preview.
_CREDENTIAL_IN_REASON = re.compile(
    r"\b(?:authorization|[\w-]*(?:token|password|secret|api[_-]?key))\s*[:=]\s*"
    r"""(?:Bearer\s+)?(?:"[^"\r\n]*"|'[^'\r\n]*'|\S+)"""
    r"|\bBearer\s+\S+|https?://[^\s/]+@[^\s]+"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)",
    re.IGNORECASE,
)
