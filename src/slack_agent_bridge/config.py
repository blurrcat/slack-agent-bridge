import getpass
import json
import os
import re
import warnings
from argparse import Namespace
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType


DEFAULT_CODEX_BINARY = "codex"


class ConfigError(ValueError):
    pass


def default_state_path() -> Path:
    state_home = Path(os.environ.get("XDG_STATE_HOME", ""))
    if not state_home.is_absolute():
        state_home = Path.home() / ".local" / "state"
    return state_home / "slack-agent-bridge" / "sessions.json"


@dataclass(frozen=True)
class InboxConfig:
    codex_command: tuple[str, ...]
    codex_cwd: Path | None


@dataclass(frozen=True)
class Config:
    inboxes: Mapping[str, InboxConfig]
    owner_user_id: str
    slack_app_token: str = field(repr=False)
    slack_bot_token: str = field(repr=False)
    allowed_user_ids: frozenset[str] = frozenset()
    allowed_bot_ids: frozenset[str] = frozenset()
    state_path: Path = field(default_factory=default_state_path)
    codex_developer_instructions: str | None = None


def load_config(args: Namespace) -> Config:
    """Merge explicit run arguments over the JSON file, then validate the result."""
    path = args.config.expanduser() if args.config is not None else default_path()
    try:
        with path.open() as file:
            data = json.load(file)
    except FileNotFoundError:
        raise ConfigError(f"No configuration at {path}. Run slack-agent-bridge init first.") from None
    except (json.JSONDecodeError, UnicodeError):
        raise ConfigError(f"Invalid JSON configuration at {path}.") from None

    if not isinstance(data, dict):
        raise ConfigError("Configuration must be a JSON object.")
    overrides = {
        key: value for key, value in vars(args).items()
        if key not in {"command", "config"} and value is not None
    }
    return parse_config(data | overrides)


def init_config(path: Path) -> None:
    if path.exists() or path.is_symlink():
        raise ConfigError(f"Configuration already exists at {path}.")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            data = {
                "inbox_channel_id": input("Private inbox Slack channel ID: ").strip(),
                "owner_user_id": input("Your Slack user ID: ").strip(),
                "slack_app_token": getpass.getpass("Slack app token (xapp-…): ").strip(),
                "slack_bot_token": getpass.getpass("Slack bot token (xoxb-…): ").strip(),
            }
    except (EOFError, getpass.GetPassWarning):
        raise ConfigError("Init needs an interactive terminal to read tokens without echo.") from None
    parse_config(data)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise ConfigError(f"Configuration already exists at {path}.") from None
    with os.fdopen(fd, "w") as file:
        json.dump(data, file, indent=2)
        file.write("\n")


def default_path() -> Path:
    return Path.home() / ".config" / "slack-agent-bridge" / "config.json"


def parse_config(data: object) -> Config:
    if not isinstance(data, dict):
        raise ConfigError("Configuration must be a JSON object.")

    def required(key: str, prefixes: tuple[str, ...]) -> str:
        value = data.get(key)
        if not isinstance(value, str) or not value.startswith(prefixes) or not value.strip() == value:
            raise ConfigError(f"Invalid or missing {key}.")
        return value

    def strings(key: str, default: tuple[str, ...] = ()) -> tuple[str, ...]:
        value = data.get(key, list(default))
        if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
            raise ConfigError(f"{key} must be an array of nonempty strings.")
        return tuple(value)

    state_path = data.get("state_path")
    if state_path is not None and (not isinstance(state_path, str) or not state_path.strip()):
        raise ConfigError("state_path must be a file path.")
    instructions = data.get("codex_developer_instructions")
    if instructions is not None and (not isinstance(instructions, str) or not instructions.strip()):
        raise ConfigError("codex_developer_instructions must be a nonempty string.")
    return Config(
        inboxes=MappingProxyType(_parse_inboxes(data)),
        owner_user_id=required("owner_user_id", ("U", "W")),
        slack_app_token=required("slack_app_token", ("xapp-",)),
        slack_bot_token=required("slack_bot_token", ("xoxb-",)),
        allowed_user_ids=frozenset(strings("allowed_user_ids")),
        allowed_bot_ids=frozenset(strings("allowed_bot_ids")),
        state_path=Path(state_path).expanduser() if state_path is not None else default_state_path(),
        codex_developer_instructions=instructions,
    )


def _parse_inboxes(data: dict[str, object]) -> dict[str, InboxConfig]:
    defaults = _parse_launch(data, InboxConfig((DEFAULT_CODEX_BINARY,), None))
    if "inboxes" not in data:
        channel = data.get("inbox_channel_id")
        if not isinstance(channel, str) or not channel.startswith(("C", "G")) or channel.strip() != channel:
            raise ConfigError("Invalid or missing inbox_channel_id.")
        return {channel: defaults}

    if "inbox_channel_id" in data:
        raise ConfigError("Use either inbox_channel_id or inboxes, not both.")
    raw = data["inboxes"]
    if not isinstance(raw, dict) or not raw:
        raise ConfigError("inboxes must be a nonempty object keyed by Slack channel ID.")
    inboxes = {}
    for channel, settings in raw.items():
        if not isinstance(channel, str) or not re.fullmatch(r"[CG][A-Z0-9]+", channel):
            raise ConfigError("inboxes must be keyed by Slack channel ID.")
        if not isinstance(settings, dict) or settings.keys() - {"codex_command", "codex_cwd"}:
            raise ConfigError(f"inboxes.{channel} must be an object with only codex_command and codex_cwd settings.")
        inboxes[channel] = _parse_launch(settings, defaults, prefix=f"inboxes.{channel}.")
    return inboxes


def _parse_launch(data: dict[str, object], defaults: InboxConfig, *, prefix: str = "") -> InboxConfig:
    command = defaults.codex_command
    if "codex_command" in data:
        candidate = data["codex_command"]
        if not isinstance(candidate, list) or not all(isinstance(item, str) and item.strip() for item in candidate):
            raise ConfigError(f"{prefix}codex_command must be an array of nonempty strings.")
        if not candidate:
            raise ConfigError(f"{prefix}codex_command cannot be empty.")
        command = tuple(candidate)
    cwd = defaults.codex_cwd
    if "codex_cwd" in data:
        candidate = data["codex_cwd"]
        if candidate is not None and (not isinstance(candidate, str) or not candidate.strip()):
            raise ConfigError(f"{prefix}codex_cwd must be a directory path.")
        cwd = Path(candidate).expanduser() if isinstance(candidate, str) else None
    return InboxConfig(command, cwd)
