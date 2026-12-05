"""FIFO worker for the Bridge's outbound Slack operations."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass

from aiohttp import ClientError
from slack_sdk.errors import SlackApiError, SlackRequestError
from slack_sdk.web.async_client import AsyncWebClient

from .events import ApprovalPreview, SlackApprovalCardPostFailed, SlackEvent, SlackThread
from .slack_polling import MARKER, PollingError


log = logging.getLogger(__name__)
_MARKDOWN_TEXT_LIMIT = 12_000
_SLACK_CONTROL_TAG = re.compile(r"<[@!#]")


class SlackOutbox:
    """Enqueue casts synchronously and run all Web API calls in one worker."""
    def __init__(self, web: AsyncWebClient, *, polling: bool = False):
        self._web = web
        self._polling = polling
        self._queue: asyncio.Queue[_Write] = asyncio.Queue()

    def started(self, thread: SlackThread) -> None:
        """Queue the acceptance reaction after the Agent Session opens."""
        self._queue.put_nowait(_Reaction(thread, "eyes"))

    def pin(self, thread: SlackThread) -> None:
        """Queue pinning the root of an active Session Thread."""
        if not self._polling:
            self._queue.put_nowait(_Pin(thread, pinned=True))

    def closed(self, thread: SlackThread) -> None:
        """Queue removal of the root pin and the close reaction."""
        if not self._polling:
            self._queue.put_nowait(_Pin(thread, pinned=False))
        self._queue.put_nowait(_Reaction(thread, "white_check_mark"))

    def reply(self, thread: SlackThread, text: str) -> None:
        """Queue a threaded reply without waiting for Slack."""
        self._queue.put_nowait(_Reply(thread, text))

    def post_card(self, thread: SlackThread, request_id: int | str, preview: ApprovalPreview,
                  buttons: tuple[tuple[str, str, str], ...]) -> None:
        """Queue an approval card and report failure so Bridge can reject the request."""
        self._queue.put_nowait(_Card(thread, request_id, preview, buttons))

    def post_approval_prompt(self, thread: SlackThread, request_id: int | str, text: str) -> None:
        self._queue.put_nowait(_ApprovalPrompt(thread, request_id, text))

    def delete_card(self, channel_id: str, message_ts: str) -> None:
        """Queue removal of the approval card from the thread."""
        self._queue.put_nowait(_DeleteCard(channel_id, message_ts))

    async def run(self, publish: Callable[[SlackEvent], None]) -> None:
        """Execute one command at a time and publish only outcomes that change Bridge policy."""
        while True:
            write = await self._queue.get()
            try:
                async with asyncio.timeout(8):
                    await self._write(write)
            except (SlackApiError, SlackRequestError, ClientError, OSError, PollingError, TimeoutError) as error:
                log.warning("Slack %s failed (%s).", type(write).__name__, type(error).__name__)
                if isinstance(write, (_Card, _ApprovalPrompt)):
                    publish(SlackApprovalCardPostFailed(write.request_id))

    async def _write(self, write: _Write) -> None:
        """Translate one queued command into Slack SDK calls."""
        match write:
            case _Reaction(thread, emoji):
                await self._web.reactions_add(channel=thread.channel_id, timestamp=thread.root_ts, name=emoji)
            case _Pin(thread, pinned):
                await self._write_pin(thread, pinned)
            case _Reply(thread, text) | _ApprovalPrompt(thread, _, text):
                # Slack's Markdown renderer recognizes Slack control tags too.
                # Use literal text for those replies so code keeps its original contents.
                if isinstance(write, _ApprovalPrompt) or len(text) > _MARKDOWN_TEXT_LIMIT or _SLACK_CONTROL_TAG.search(text):
                    await self._web.chat_postMessage(
                        channel=thread.channel_id, thread_ts=thread.root_ts,
                        metadata=MARKER if self._polling else None,
                        text=_escape(text), mrkdwn=False, parse="none", link_names=False,
                        unfurl_links=False, unfurl_media=False,
                    )
                else:
                    await self._web.chat_postMessage(
                        channel=thread.channel_id, thread_ts=thread.root_ts,
                        metadata=MARKER if self._polling else None,
                        markdown_text=text, link_names=False,
                        unfurl_links=False, unfurl_media=False,
                    )
            case _Card(thread, _, preview, buttons):
                await self._web.chat_postMessage(
                    channel=thread.channel_id, thread_ts=thread.root_ts,
                    text=f"Approve {preview.tool_name}? The bridge owner can respond.",
                    unfurl_links=False, unfurl_media=False,
                    blocks=[
                        *_approval_sections(preview),
                        {"type": "actions", "elements": [
                            {"type": "button", "action_id": action, "text": _plain(label), "value": value}
                            for action, label, value in buttons
                        ]},
                    ],
                )
            case _DeleteCard(channel_id, message_ts):
                await self._web.chat_delete(channel=channel_id, ts=message_ts)


    async def _write_pin(self, thread: SlackThread, pinned: bool) -> None:
        operation = self._web.pins_add if pinned else self._web.pins_remove
        already_done = ("already_pinned",) if pinned else ("no_pin", "not_pinned")
        try:
            await operation(channel=thread.channel_id, timestamp=thread.root_ts)
        except SlackApiError as error:
            code = error.response.get("error")
            if code not in already_done:
                log.warning("Slack %s failed for %s/%s (%s).",
                            operation.__name__, thread.channel_id, thread.root_ts, code)


@dataclass(frozen=True)
class _Pin:
    thread: SlackThread
    pinned: bool


@dataclass(frozen=True)
class _Reaction:
    thread: SlackThread
    emoji: str


@dataclass(frozen=True)
class _Reply:
    thread: SlackThread
    text: str


@dataclass(frozen=True)
class _Card:
    thread: SlackThread
    request_id: int | str
    preview: ApprovalPreview
    buttons: tuple[tuple[str, str, str], ...]


@dataclass(frozen=True)
class _ApprovalPrompt:
    thread: SlackThread
    request_id: int | str
    text: str


@dataclass(frozen=True)
class _DeleteCard:
    channel_id: str
    message_ts: str


_Write = _Pin | _Reaction | _Reply | _Card | _ApprovalPrompt | _DeleteCard


def _plain(text: str) -> dict[str, str]:
    return {"type": "plain_text", "text": text}


def _approval_sections(preview: ApprovalPreview) -> list[dict[str, str | dict[str, str]]]:
    sections: list[dict[str, str | dict[str, str]]] = [
        {"type": "section", "text": {"type": "mrkdwn", "text": f":wrench: *Approve {preview.tool_name}?*"}},
    ]
    if preview.reason:
        sections.append({"type": "section", "text": _plain(_preview(preview.reason))})
    if preview.detail_rows:
        rows = "\n".join(f"- {label}: {value}" for label, value in preview.detail_rows)
        sections.append({"type": "section", "text": _plain(_preview(rows))})
    return sections


def _preview(text: str) -> str:
    """Fit approval details into Slack's section limit with an explicit truncation marker."""
    suffix = "\n\n[Approval details trimmed]"
    return text if len(text) <= 3000 else text[:3000 - len(suffix)] + suffix


def _escape(text: str) -> str:
    # Escape Slack's control characters for the legacy text field.
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
