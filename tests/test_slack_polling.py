"""Drive private Inbox polling through the Slack Web API and Codex stdio seams."""

import asyncio
import json
import os
import re
import sys
import tempfile
import unittest
from contextlib import suppress
from pathlib import Path
from unittest.mock import patch

from slack_sdk.web.async_client import AsyncWebClient

from slack_agent_bridge.bridge import Bridge
from slack_agent_bridge.config import parse_config


class PollingTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_only_approval_ignores_marked_and_cross_owner_replies_after_cache_rotation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            cache = path / ".credentials.json"
            state = path / "state.json"
            shim = path / "codex.py"
            fake = Path(__file__).with_name("fake_codex.py").resolve()
            shim.write_text(
                "import json, runpy, sys\n"
                "def wrapped():\n"
                "    for line in sys.__stdin__:\n"
                "        message = json.loads(line)\n"
                "        if message.get('method') == 'turn/start':\n"
                "            item = message['params']['input'][0]\n"
                "            assert 'strictly before 2.000000' in item['text']\n"
                "            item['text'] = item['text'].split('\\n\\n', 1)[1]\n"
                "        yield json.dumps(message)\n"
                "sys.stdin = wrapped()\n"
                f"runpy.run_path({str(fake)!r}, run_name='__main__')\n"
            )

            def rotate(token):
                cache.write_text(json.dumps({"entry": {
                    "server_name": "slack", "server_url": "https://mcp.slack.com/mcp", "access_token": token,
                }}))

            rotate("fixture-first")
            history = [{"ts": "1.000000", "user": "UOWNER", "text": "previous job"}]
            replies = []
            sent = asyncio.Queue()
            authenticated = []
            read_replies = asyncio.Queue()

            async def call(_client, method, **kwargs):
                token = kwargs["headers"]["Authorization"]
                if method == "auth.test":
                    authenticated.append(token)
                    return {"user_id": "UOWNER", "team_id": "TWORKSPACE"}
                if method == "conversations.info":
                    return {"channel": {"is_private": True}}
                if method == "conversations.history":
                    return {"messages": list(reversed(history))}
                if method == "conversations.replies":
                    self.assertTrue(kwargs["params"]["include_all_metadata"])
                    read_replies.put_nowait(token)
                    return {"messages": list(replies)}
                if method == "chat.postMessage":
                    payload = kwargs["json"]
                    self.assertEqual(payload["metadata"]["event_type"], "slack_agent_bridge")
                    sent.put_nowait(payload.get("text") or payload["markdown_text"])
                return {"ok": True}

            config = parse_config({
                "transport": "polling", "inbox_channel_id": "CINBOX", "owner_user_id": "UOWNER",
                "state_path": str(state), "codex_command": [sys.executable, str(shim)],
            })
            with (
                patch.dict(os.environ, {"CODEX_HOME": directory}),
                patch.object(AsyncWebClient, "api_call", call),
                patch("slack_agent_bridge.bridge._POLL_INTERVAL", 0.05),
            ):
                task = asyncio.create_task(Bridge(config).run())
                try:
                    async with asyncio.timeout(20):
                        while not state.exists():
                            await asyncio.sleep(0.005)
                        history.append({"ts": "2.000000", "user": "UOWNER", "bot_id": "BCONNECTOR", "text": "approve"})
                        prompt = await sent.get()
                        match = re.search(r"!approve [0-9a-f]+", prompt)
                        assert match is not None
                        command = match.group()
                        rotate("fixture-rotated")
                        base = {"text": command, "thread_ts": "2.000000"}
                        replies.extend([
                            {**base, "ts": "3.000000", "user": "UOTHER"},
                            {**base, "ts": "4.000000", "user": "UOWNER",
                             "metadata": {"event_type": "slack_agent_bridge"}},
                        ])
                        while json.loads(state.read_text())["cursors"].get("2.000000") != "4.000000":
                            if task.done():
                                await task
                            await asyncio.sleep(0.005)
                        self.assertTrue(sent.empty())
                        replies.append({**base, "ts": "5.000000", "user": "UOWNER"})
                        self.assertEqual(await sent.get(), "decision: accept")
                        self.assertEqual(authenticated, ["Bearer fixture-first", "Bearer fixture-rotated"])
                        self.assertIn("Bearer fixture-rotated", [
                            read_replies.get_nowait() for _ in range(read_replies.qsize())
                        ])
                        self.assertNotIn("fixture-", state.read_text())
                finally:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
