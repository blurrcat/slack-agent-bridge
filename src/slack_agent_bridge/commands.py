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
    thread_link: str
    prompt: str | None


@dataclass(frozen=True)
class InvalidCommand:
    message: str


Command = CloseCommand | InterruptCommand | JoinCommand


def parse_command(text: str) -> Command | InvalidCommand | None:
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
            parts = argument.split(maxsplit=1)
            if parts:
                link, *prompt = parts
                if link.startswith("<") and link.endswith(">"):
                    link = link[1:-1].partition("|")[0]
                if link:
                    return JoinCommand(link, prompt[0] if prompt else None)
            return InvalidCommand("Usage: `!join <thread_link> [prompt]`")
    return None
