"""Recognize bridge commands in Slack message text."""

import re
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

    verb, _, argument = text.partition(" ")
    match verb:
        case "!done" | "!end":
            # The Slack connector appends this attribution to owner messages.
            if not argument or re.fullmatch(r"\*Sent using\* <@U[A-Z0-9]+>", argument):
                return CloseCommand()
        case "!esc":
            if not argument:
                return InterruptCommand()
        case "!join":
            return JoinCommand(argument.strip() or None)
    return None
