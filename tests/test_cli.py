import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from slack_agent_bridge.cli import main
from slack_agent_bridge.config import ConfigError, parse_config


class InitTests(unittest.TestCase):
    def test_creates_private_config_without_overwriting_it(self):
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, {"HOME": home}):
            with (
                patch("builtins.input", side_effect=["CINBOX", "UOWNER"]),
                patch("getpass.getpass", side_effect=["xapp-example", "xoxb-example"]),
                redirect_stdout(io.StringIO()) as output,
            ):
                self.assertEqual(main(["init"]), 0)
            path = Path(home) / ".config/slack-agent-bridge/config.json"
            original = path.read_bytes()
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(original)["inbox_channel_id"], "CINBOX")
            self.assertNotIn("xapp-example", output.getvalue())
            self.assertNotIn("xoxb-example", output.getvalue())
            with redirect_stderr(io.StringIO()):
                self.assertNotEqual(main(["init"]), 0)
            self.assertEqual(path.read_bytes(), original)


class CodexConfigTests(unittest.TestCase):
    def setUp(self):
        self.slack = {
            "inbox_channel_id": "CINBOX",
            "owner_user_id": "UOWNER",
            "slack_app_token": "xapp-example",
            "slack_bot_token": "xoxb-example",
        }

    def test_legacy_config_normalizes_to_one_inbox(self):
        defaults = parse_config(self.slack)
        self.assertEqual(defaults.inboxes["CINBOX"].codex_command, ("codex",))
        command = ["/opt/codex", "-c", 'model="example"']
        config = parse_config({**self.slack, "codex_command": command})
        self.assertEqual(config.inboxes["CINBOX"].codex_command, tuple(command))

    def test_multiple_inboxes_override_or_inherit_global_launch_settings(self):
        data = {key: value for key, value in self.slack.items() if key != "inbox_channel_id"}
        config = parse_config({
            **data,
            "codex_command": ["codex-default", "--default"],
            "codex_cwd": "/work/default",
            "inboxes": {
                "CDEFAULT": {},
                "GCUSTOM": {"codex_cwd": "~/custom", "codex_command": ["codex-custom", "--custom"]},
            },
        })
        self.assertEqual(set(config.inboxes), {"CDEFAULT", "GCUSTOM"})
        self.assertEqual(config.inboxes["CDEFAULT"].codex_command, ("codex-default", "--default"))
        self.assertEqual(config.inboxes["CDEFAULT"].codex_cwd, Path("/work/default"))
        self.assertEqual(config.inboxes["GCUSTOM"].codex_command, ("codex-custom", "--custom"))
        self.assertEqual(config.inboxes["GCUSTOM"].codex_cwd, Path.home() / "custom")

    def test_invalid_inboxes_are_rejected(self):
        data = {key: value for key, value in self.slack.items() if key != "inbox_channel_id"}
        for invalid in (None, {}, [], {"INVALID": {}}, {"CFOO": []}, {"CFOO": {"codex_command": []}},
                        {"CFOO": {"codex_cwd": ""}}, {"CFOO": {"owner_user_id": "UOTHER"}}):
            with self.subTest(inboxes=invalid), self.assertRaisesRegex(ConfigError, "inboxes"):
                parse_config({**data, "inboxes": invalid})
        with self.assertRaisesRegex(ConfigError, "inbox_channel_id.*inboxes"):
            parse_config({**self.slack, "inboxes": {"CFOO": {}}})

    def test_default_state_path_uses_xdg_or_home(self):
        with tempfile.TemporaryDirectory() as home:
            root = Path(home)
            for xdg, expected in (("relative", root / ".local" / "state"), (str(root / "xdg"), root / "xdg")):
                with self.subTest(xdg=xdg), patch.dict(os.environ, {"HOME": home, "XDG_STATE_HOME": xdg}):
                    self.assertEqual(parse_config(self.slack).state_path, expected / "slack-agent-bridge/sessions.json")

    def test_config_rejects_an_empty_state_path(self):
        with self.assertRaisesRegex(ConfigError, "state_path must be a file path"):
            parse_config({**self.slack, "state_path": ""})

    def test_config_rejects_an_empty_command(self):
        with self.assertRaisesRegex(ConfigError, "codex_command cannot be empty"):
            parse_config({**self.slack, "codex_command": []})

    def test_config_accepts_optional_multiline_developer_instructions(self):
        key = "codex_developer_instructions"
        instructions = "Prefer concise replies.\nInclude test results."
        self.assertIsNone(parse_config(self.slack).codex_developer_instructions)
        self.assertIsNone(parse_config({**self.slack, key: None}).codex_developer_instructions)
        self.assertEqual(parse_config({**self.slack, key: instructions}).codex_developer_instructions, instructions)
        for invalid in ("", " \n", ["Prefer concise replies."]):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ConfigError, key):
                parse_config({**self.slack, key: invalid})


class RunTests(unittest.TestCase):
    def test_run_loads_config_without_creating_state_directory(self):
        with tempfile.TemporaryDirectory() as home:
            root = Path(home)
            config = root / "custom.json"
            config.write_text(json.dumps({
                "inbox_channel_id": "CINBOX",
                "owner_user_id": "UOWNER",
                "slack_app_token": "xapp-example",
                "slack_bot_token": "xoxb-example",
            }))
            state = root / "state"
            with (
                patch.dict(os.environ, {"HOME": home, "XDG_STATE_HOME": str(state)}),
                patch("slack_agent_bridge.cli.Bridge", autospec=True) as bridge,
            ):
                self.assertEqual(main(["run", "--config", str(config)]), 0)
                bridge.assert_called_once_with(parse_config(json.loads(config.read_text())))
                bridge.return_value.run.assert_awaited_once_with()
                self.assertFalse(state.exists())

    def test_run_arguments_override_file_values_before_validation(self):
        with tempfile.TemporaryDirectory() as home:
            root = Path(home)
            config = root / ".config/slack-agent-bridge/config.json"
            config.parent.mkdir(parents=True)
            data = {
                "inbox_channel_id": "bad old value",
                "owner_user_id": "UOWNER",
                "slack_app_token": "xapp-example",
                "slack_bot_token": "xoxb-example",
                "allowed_user_ids": ["UOLD"],
                "allowed_bot_ids": ["BFLOW"],
                "codex_command": ["old-codex"],
                "codex_cwd": "~/repo",
                "state_path": "~/old-snapshot.json",
            }
            original = json.dumps(data)
            config.write_text(original)
            with patch.dict(os.environ, {"HOME": home}), patch("slack_agent_bridge.cli.Bridge", autospec=True) as bridge:
                self.assertEqual(main([
                    "run", "--inbox-channel-id", "CINBOX", "--allowed-user-ids",
                    "--state-path", "~/new-snapshot.json",
                    "--codex-command", "new-codex", "-c", 'model="example"',
                ]), 0)
                expected = parse_config({
                    **data, "inbox_channel_id": "CINBOX", "allowed_user_ids": [],
                    "codex_command": ["new-codex", "-c", 'model="example"'],
                    "state_path": "~/new-snapshot.json",
                })
                self.assertEqual(expected.state_path, root / "new-snapshot.json")
                bridge.assert_called_once_with(expected)
                bridge.return_value.run.assert_awaited_once_with()
            self.assertEqual(config.read_text(), original)
