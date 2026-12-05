"""Private Agent Inbox polling with the Slack MCP OAuth cache."""

import asyncio
import json
import os
import re
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from slack_sdk.web.async_client import AsyncWebClient
from slack_sdk.web.async_slack_response import AsyncSlackResponse

from .events import SlackEvent, SlackMessage, SlackMessagePosted, SlackReplyPosted, SlackThread

MARKER = {"event_type": "slack_agent_bridge", "event_payload": {}}
INBOX = "inbox"
_TIMESTAMP = re.compile(r"[0-9]+\.[0-9]+")


class PollingError(RuntimeError):
    pass


def credentials_path() -> Path:
    return Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex") / ".credentials.json"


def _access_token(path: Path) -> str:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        matches = [
            entry["access_token"] for entry in data.values()
            if isinstance(entry, dict)
            and entry.get("server_name") == "slack"
            and entry.get("server_url") == "https://mcp.slack.com/mcp"
            and isinstance(entry.get("access_token"), str)
            and entry["access_token"]
        ]
    except (OSError, ValueError, AttributeError):
        matches = []
    if len(matches) != 1:
        raise PollingError("Expected one Slack MCP OAuth login in Codex's file credential cache.")
    return matches[0]


class PollingWebClient(AsyncWebClient):
    """Read the cache on each call, authenticating rotations before use."""

    def __init__(self, path: Path, owner: str, **kwargs: Any):
        super().__init__(**kwargs)
        self._path = path
        self._owner = owner
        self._token: str | None = None
        self.workspace_id: str | None = None
        self._lock = asyncio.Lock()

    async def api_call(self, api_method: str, **kwargs: Any) -> AsyncSlackResponse:
        async with self._lock:
            token = _access_token(self._path)
            if token != self._token:
                auth = await super().api_call("auth.test", headers={"Authorization": f"Bearer {token}"})
                workspace = auth.get("team_id")
                if (auth.get("user_id") != self._owner or auth.get("bot_id")
                        or not isinstance(workspace, str)
                        or self.workspace_id not in (None, workspace)):
                    raise PollingError("Slack MCP login does not match the configured Owner and workspace.")
                self._token = token
                self.workspace_id = workspace
        headers = {**(kwargs.pop("headers", None) or {}), "Authorization": f"Bearer {token}"}
        return await super().api_call(api_method, headers=headers, **kwargs)


@dataclass(frozen=True)
class PolledMessage(SlackEvent):
    stream: str
    timestamp: str
    message: SlackMessage | None
    handled: asyncio.Future[None]


class SlackPollingInbox:
    def __init__(self, web: PollingWebClient, channel: str, owner: str, workspace: str):
        self._web = web
        self._channel = channel
        self._owner = owner
        self._workspace = workspace

    async def baseline(self) -> str:
        result = await self._web.conversations_history(channel=self._channel, limit=1)
        rows = result.get("messages", [])
        return _timestamp(rows[0].get("ts")) if rows else "0.0"

    async def messages(self, stream: str, oldest: str) -> list[tuple[str, SlackMessage | None]]:
        rows = {}
        cursor = None
        while True:
            params = dict(oldest=oldest, limit=15,
                          include_all_metadata=True, cursor=cursor)
            if stream == INBOX:
                result = await self._web.conversations_history(channel=self._channel, **params)
            else:
                result = await self._web.conversations_replies(channel=self._channel, ts=stream, **params)
            for row in result.get("messages", []):
                ts = _timestamp(row.get("ts"))
                if Decimal(ts) > Decimal(oldest):
                    rows[ts] = row
            cursor = (result.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                if result.get("has_more"):
                    raise PollingError("Slack returned a truncated polling page without a cursor.")
                break
        return [(ts, self._decode(rows[ts], stream, ts)) for ts in sorted(rows, key=Decimal)]

    def _decode(self, row: dict, stream: str, ts: str) -> SlackMessage | None:
        if ((row.get("metadata") or {}).get("event_type") == MARKER["event_type"]
                or row.get("user") != self._owner or row.get("subtype")):
            return None
        text = row.get("text")
        if not isinstance(text, str) or not text.strip():
            return None
        root = ts if stream == INBOX else stream
        if row.get("thread_ts", ts) != root or (stream != INBOX and ts == root):
            return None
        message = SlackMessagePosted if stream == INBOX else SlackReplyPosted
        return message(self._workspace, SlackThread(self._channel, root), ts, ts, text, self._owner)


def _timestamp(value: object) -> str:
    if not isinstance(value, str) or not _TIMESTAMP.fullmatch(value):
        raise PollingError("Slack returned an invalid message timestamp.")
    return value
