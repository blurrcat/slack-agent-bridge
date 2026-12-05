"""In-memory routing decisions and state; no transport or scheduler calls."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum, auto
from typing import Self

from .events import (
    HarnessAgentMessageCompleted, HarnessTurnCompleted, HarnessTurnStarted,
    SlackMessage, SlackMessagePosted, SlackReplyPosted, SlackThread,
)
from .json_decode import as_bool, as_object, as_string


# Slack adds this attribution to commands posted through the connector as a user.
_CONNECTOR_CLOSE = re.compile(r"!(?:done|end) \*Sent using\* <@U[A-Z0-9]+>")


class SessionStore:
    """Process-local Session Thread state for the Bridge dispatcher."""
    def __init__(
        self, threads: dict[SlackThread, _Session] | None = None, *,
        inbox_channel_id: str, owner_user_id: str, bot_user_id: str, bot_id: str | None = None,
        allowed_user_ids: frozenset[str] = frozenset(), allowed_bot_ids: frozenset[str] = frozenset(),
    ):
        self._inbox_channel_id = inbox_channel_id
        self._owner_user_id = owner_user_id
        self._bot_user_id = bot_user_id
        self._bot_id = bot_id
        self._allowed_user_ids = allowed_user_ids | {owner_user_id}
        self._allowed_bot_ids = allowed_bot_ids
        self._threads = {} if threads is None else threads.copy()

    def serialize(self) -> str:
        """Encode known threads, without live turns or authorization settings."""
        # JSON objects cannot use SlackThread keys; each row stores its address as fields.
        return json.dumps([
            {
                "channel_id": thread.channel_id,
                "root_ts": thread.root_ts,
                "session_id": session.id,
                "closed": session.closed,
            }
            for thread, session in self._threads.items()
        ])

    @classmethod
    def deserialize(
        cls, text: str, *,
        inbox_channel_id: str, owner_user_id: str, bot_user_id: str, bot_id: str | None = None,
        allowed_user_ids: frozenset[str] = frozenset(), allowed_bot_ids: frozenset[str] = frozenset(),
    ) -> Self:
        """Restore thread records without assuming their Codex sessions are attached."""
        rows = json.loads(text)
        if not isinstance(rows, list):
            raise ValueError("SessionStore snapshot must be a JSON array.")

        threads: dict[SlackThread, _Session] = {}
        for value in rows:
            row = as_object(value)
            channel = as_string(row.get("channel_id"))
            root = as_string(row.get("root_ts"))
            session_id = as_string(row.get("session_id"))
            closed = as_bool(row.get("closed"))
            if (
                not channel or not root
                or "session_id" not in row
                or (row["session_id"] is not None and not session_id)
                or closed is None
            ):
                raise ValueError("Invalid thread in SessionStore snapshot.")
            thread = SlackThread(channel, root)
            if thread in threads:
                raise ValueError("Duplicate thread in SessionStore snapshot.")
            threads[thread] = _Session(thread, id=session_id, closed=closed)
        return cls(
            threads, inbox_channel_id=inbox_channel_id, owner_user_id=owner_user_id,
            bot_user_id=bot_user_id, bot_id=bot_id, allowed_user_ids=allowed_user_ids, allowed_bot_ids=allowed_bot_ids,
        )

    def accept_origin(self, event: SlackMessagePosted) -> bool:
        """Claim an authorized Origin Message once."""
        if not self._authorized_message(event):
            return False
        command = event.text.strip()
        if command in {"!esc", "!done", "!end", "!join"} or command.startswith("!join "):
            return False
        if event.thread in self._threads:
            return False
        self._threads[event.thread] = _Session(event.thread)
        return True

    def route_reply(self, event: SlackReplyPosted) -> ReplyRoute:
        """Update routing state and return the next action, if any."""
        if not self._authorized_message(event):
            return None
        command = event.text.strip()
        session = self._threads.get(event.thread)
        if session is None or session.closed:
            return None
        session_id = session.id if session.attached else None
        turn = session.current_turn

        if command in {"!done", "!end"} or _CONNECTOR_CLOSE.fullmatch(command):
            if event.bot_id is not None or event.user_id != self._owner_user_id:
                return None
            if session_id is None:
                return ReplyAction.CLOSE_INACTIVE
            return CloseSession(session_id, turn.turn_id if turn is not None else None)

        if command == "!esc":
            if event.bot_id is None and event.user_id not in self._allowed_user_ids:
                return None
            # A delayed !esc must not interrupt a newer turn.
            if session_id is not None and turn is not None and _ns(event.message_ts) >= turn.observed_at_ns:
                return InterruptTurn(session_id, turn.turn_id)
            return None

        if session_id is not None:
            return SendPrompt(session_id)
        if session.id is not None:
            return ResumeSession(session.id)
        return ReplyAction.RECOVER

    def record_turn_started(self, event: HarnessTurnStarted) -> None:
        session = self._live_by_id(event.session_id)
        if session is not None and (session.current_turn is None or session.current_turn.turn_id != event.turn_id):
            session.current_turn = event

    def route_agent_message(self, event: HarnessAgentMessageCompleted) -> tuple[SlackThread, str] | None:
        """Forward completed agent messages from live sessions."""
        session = self._live_by_id(event.session_id)
        if session is None:
            return None
        return (session.thread, event.text) if event.text.strip() else None

    def finish_turn(self, event: HarnessTurnCompleted) -> SlackThread | None:
        session = self._live_by_id(event.session_id)
        if session is None:
            return None
        if session.current_turn is not None and session.current_turn.turn_id == event.turn_id:
            session.current_turn = None
        return session.thread

    def register_live(self, thread: SlackThread, session_id: str) -> None:
        session = self._threads[thread]
        session.id = session_id
        session.attached = True

    def thread_for_session(self, session_id: str) -> SlackThread | None:
        session = self._live_by_id(session_id)
        return session.thread if session is not None else None

    def mark_closed(self, thread: SlackThread) -> None:
        session = self._threads[thread]
        session.closed = True
        session.id = None
        session.current_turn = None
        session.attached = False

    def _live_by_id(self, session_id: str) -> _Session | None:
        return next((session for session in self._threads.values() if session.attached and session.id == session_id), None)

    def _authorized_message(self, event: SlackMessage) -> bool:
        """Accept human inbox messages and allowlisted bot messages, excluding the bridge itself."""
        if event.bot_id is not None:
            authorized = event.bot_id in self._allowed_bot_ids
        else:
            authorized = bool(event.user_id)
        return (
            authorized
            and event.thread.channel_id == self._inbox_channel_id
            and event.user_id != self._bot_user_id
            and (event.bot_id is None or event.bot_id != self._bot_id)
            and (event.subtype is None or (event.subtype == "bot_message" and event.bot_id is not None))
            and bool(event.text.strip())
        )


class ReplyAction(Enum):
    RECOVER = auto()
    CLOSE_INACTIVE = auto()


@dataclass(frozen=True)
class CloseSession:
    session_id: str
    turn_id: str | None


@dataclass(frozen=True)
class InterruptTurn:
    session_id: str
    turn_id: str


@dataclass(frozen=True)
class SendPrompt:
    session_id: str


@dataclass(frozen=True)
class ResumeSession:
    session_id: str


ReplyRoute = ReplyAction | CloseSession | InterruptTurn | SendPrompt | ResumeSession | None


@dataclass
class _Session:
    """Known thread identity plus its optional live attachment."""
    thread: SlackThread
    id: str | None = None
    current_turn: HarnessTurnStarted | None = None
    closed: bool = False
    attached: bool = False


def _ns(timestamp: str) -> Decimal:
    """Convert a Slack timestamp to exact nanoseconds without floating-point rounding."""
    return Decimal(timestamp) * 1_000_000_000
