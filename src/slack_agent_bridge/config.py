import getpass
import json
import os
import warnings
from argparse import Namespace
from dataclasses import dataclass, field
from pathlib import Path


DEFAULT_CODEX_BINARY = "codex"


class ConfigError(ValueError):
    pass


def default_state_path() -> Path:
    state_home = Path(os.environ.get("XDG_STATE_HOME", ""))
    if not state_home.is_absolute():
        state_home = Path.home() / ".local" / "state"
    return state_home / "slack-agent-bridge" / "sessions.json"


@dataclass(frozen=True)
class Config:
    inbox_channel_id: str
    owner_user_id: str
    slack_app_token: str = field(repr=False)
    slack_bot_token: str = field(repr=False)
    allowed_user_ids: frozenset[str] = frozenset()
    allowed_bot_ids: frozenset[str] = frozenset()
    codex_binary: str = DEFAULT_CODEX_BINARY
    codex_args: tuple[str, ...] = ()
    codex_cwd: Path | None = None
    state_path: Path = field(default_factory=default_state_path)
    codex_developer_instructions: str | None = None
    transport: str = "socket"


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

    command = strings("codex_command", (DEFAULT_CODEX_BINARY,))
    if not command:
        raise ConfigError("codex_command cannot be empty.")
    cwd = data.get("codex_cwd")
    if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
        raise ConfigError("codex_cwd must be a directory path.")
    state_path = data.get("state_path")
    if state_path is not None and (not isinstance(state_path, str) or not state_path.strip()):
        raise ConfigError("state_path must be a file path.")
    instructions = data.get("codex_developer_instructions")
    if instructions is not None and (not isinstance(instructions, str) or not instructions.strip()):
        raise ConfigError("codex_developer_instructions must be a nonempty string.")
    transport = data.get("transport", "socket")
    if transport not in ("socket", "polling"):
        raise ConfigError("transport must be socket or polling.")
    if transport == "polling" and state_path is None:
        raise ConfigError("Polling requires an explicit state_path for the private Inbox.")
    return Config(
        transport=transport,
        inbox_channel_id=required("inbox_channel_id", ("C", "G")),
        owner_user_id=required("owner_user_id", ("U", "W")),
        slack_app_token=required("slack_app_token", ("xapp-",)) if transport == "socket" else "",
        slack_bot_token=required("slack_bot_token", ("xoxb-",)) if transport == "socket" else "",
        allowed_user_ids=frozenset(strings("allowed_user_ids")),
        allowed_bot_ids=frozenset(strings("allowed_bot_ids")),
        codex_binary=command[0],
        codex_args=command[1:],
        codex_cwd=Path(cwd).expanduser() if cwd is not None else None,
        state_path=Path(state_path).expanduser() if state_path is not None else default_state_path(),
        codex_developer_instructions=instructions,
    )
