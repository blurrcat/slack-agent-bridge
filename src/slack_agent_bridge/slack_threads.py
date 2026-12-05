"""Resolve Slack message permalinks with the installed bot's credentials."""

import re
from urllib.parse import urlsplit

from aiohttp import ClientError
from slack_sdk.errors import SlackApiError, SlackRequestError
from slack_sdk.web.async_client import AsyncWebClient

from .events import SlackThread
from .json_decode import as_object, as_string


class JoinTargetError(ValueError):
    pass


async def resolve_thread(web: AsyncWebClient, workspace_url: str, link: str) -> SlackThread:
    """Verify that a root or reply permalink identifies an accessible local thread."""
    try:
        url = urlsplit(link)
        path = re.fullmatch(r"/archives/([CG][A-Z0-9]+)/p([0-9]{7,})/?", url.path)
        if url.scheme != "https" or url.netloc != urlsplit(workspace_url).netloc or path is None:
            raise ValueError
        channel, stamp = path.groups()
        message_ts = f"{stamp[:-6]}.{stamp[-6:]}"
    except ValueError:
        raise JoinTargetError("Use a message permalink from this Slack workspace.") from None

    try:
        info = as_object((await web.conversations_info(channel=channel)).get("channel"))
        if (
            info.get("is_member") is not True or info.get("is_shared") is True
            or info.get("is_ext_shared") is True or info.get("is_archived") is True
            or info.get("is_mpim") is True
        ):
            raise JoinTargetError("Choose an active, local channel that the bridge bot has joined.")
        response = await web.conversations_replies(channel=channel, ts=message_ts, limit=1)
    except (SlackApiError, SlackRequestError, ClientError, OSError, TimeoutError):
        raise JoinTargetError("Slack could not resolve that message. Check the link and the bot's channel access.") from None

    messages = response.get("messages")
    if isinstance(messages, list) and messages:
        first = as_object(messages[0])
        if first.get("ts") == message_ts:
            root = as_string(first.get("thread_ts")) or message_ts
            if re.fullmatch(r"[0-9]+\.[0-9]{6}", root):
                return SlackThread(channel, root)
    raise JoinTargetError("Slack could not find that thread.")
