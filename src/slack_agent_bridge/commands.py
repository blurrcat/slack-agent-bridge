"""Recognize bridge commands in Slack message text."""

from dataclasses import dataclass


@dataclass(frozen=True)
class CloseCommand:
    pass


@dataclass(frozen=True)
class InterruptCommand:
    pass


@dataclass(frozen=True)
class JoinCommand:
    argument: str | None


Command = CloseCommand | InterruptCommand | JoinCommand


def parse_command(text: str) -> Command | None:
    text = text.strip()
    if not text.startswith("!"):
        return None

    if text.startswith(("!done", "!end")):
        return CloseCommand()

    verb, _, argument = text.partition(" ")
    match verb:
        case "!esc":
            if not argument:
                return InterruptCommand()
        case "!join":
            return JoinCommand(argument.strip() or None)
    return None
