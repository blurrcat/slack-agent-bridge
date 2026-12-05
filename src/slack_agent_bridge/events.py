"""Immutable messages exchanged by the Bridge and its transport adapters."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class SlackEvent:
    """Base for observations from SlackInbox and results from SlackOutbox."""
    pass


@dataclass(frozen=True)
class SlackThread:
    """Hashable thread address shared by session lookup and outgoing Slack replies."""
    channel_id: str
    root_ts: str


@dataclass(frozen=True)
class SlackMessage(SlackEvent):
    """Common Slack message metadata, including the sending workspace."""
    workspace_id: str
    thread: SlackThread
    event_id: str
    message_ts: str
    text: str
    user_id: str | None = None
    bot_id: str | None = None
    subtype: str | None = None


@dataclass(frozen=True)
class SlackMessagePosted(SlackMessage):
    """A root message, not yet an authorized Origin Message."""
    pass


@dataclass(frozen=True)
class SlackReplyPosted(SlackMessage):
    """A threaded reply, not yet an authorized prompt or command."""
    pass


@dataclass(frozen=True)
class SlackReaction(SlackEvent):
    """A reaction targeting a specific Slack message."""
    workspace_id: str
    event_id: str
    channel_id: str
    message_ts: str
    user_id: str
    emoji: str


@dataclass(frozen=True)
class SlackReactionAdded(SlackReaction):
    """A Slack user added an emoji to a message."""
    pass


@dataclass(frozen=True)
class SlackReactionRemoved(SlackReaction):
    """A Slack user removed an emoji from a message."""
    pass


@dataclass(frozen=True)
class SlackInteractionReceived(SlackEvent):
    """An untrusted approval button click."""
    user_id: str
    action_id: str
    value: str
    channel_id: str
    message_ts: str


@dataclass(frozen=True)
class SlackApprovalCardPostFailed(SlackEvent):
    """Slack did not post the approval card."""
    request_id: int | str


@dataclass(frozen=True)
class HarnessEvent:
    """Base for multiplexed observations from the Codex app-server."""
    pass


@dataclass(frozen=True)
class HarnessTurnStarted(HarnessEvent):
    """The first observation that this turn exists, not a prompt acknowledgment."""
    session_id: str
    turn_id: str
    observed_at_ns: int


@dataclass(frozen=True)
class HarnessAgentMessageCompleted(HarnessEvent):
    """Completed assistant text, including commentary and answers."""
    session_id: str
    turn_id: str
    text: str


@dataclass(frozen=True)
class HarnessTurnCompleted(HarnessEvent):
    """Terminal status for exactly one turn."""
    session_id: str
    turn_id: str
    status: str


@dataclass(frozen=True)
class HarnessRequestKey:
    """Scope a protocol request to the session and turn that issued it."""
    session_id: str
    turn_id: str
    request_id: int | str


ApprovalDecision = Literal["accept", "acceptForSession", "decline"]


@dataclass(frozen=True)
class ApprovalPreview:
    """Display data for an approval request."""
    tool_name: str
    reason: str | None
    network_url: str | None
    detail_rows: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class HarnessApproval:
    """The approval preview and the options offered by Codex."""
    preview: ApprovalPreview
    available_decisions: tuple[str, ...] | None = None
    permissions_json: str | None = None


@dataclass(frozen=True)
class HarnessRequestReceived(HarnessEvent):
    """A pending Codex request; no supported presentation is represented by None."""
    key: HarnessRequestKey
    request: HarnessApproval | None


@dataclass(frozen=True)
class HarnessRequestResolved(HarnessEvent):
    """The request ended; Codex provides the session and request IDs, not the turn ID."""
    session_id: str
    request_id: int | str
