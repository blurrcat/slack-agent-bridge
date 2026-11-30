"""CLI entry point for the Slack Agent Bridge."""

import argparse
import asyncio
import logging
import sys
from pathlib import Path

from .bridge import Bridge, BridgeError
from .config import ConfigError, default_path, init_config, load_config


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="slack-agent-bridge")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="Create the local configuration interactively")
    run = commands.add_parser("run", help="Run the bridge in the foreground")
    run.add_argument("--config", type=Path)
    run.add_argument("--inbox-channel-id")
    run.add_argument("--owner-user-id")
    run.add_argument("--allowed-user-ids", nargs="*")
    run.add_argument("--allowed-bot-ids", nargs="*")
    run.add_argument("--codex-cwd")
    run.add_argument("--state-path", help="File for session snapshots")
    run.add_argument("--codex-command", nargs=argparse.REMAINDER, help="Codex executable and args; put this flag last")
    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            path = default_path()
            init_config(path)
            print(f"Wrote {path}. Invite the bot to your private inbox, then run slack-agent-bridge run.")
        else:
            config = load_config(args)
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
            asyncio.run(Bridge(config).run())
        return 0
    except (ConfigError, BridgeError, OSError) as error:
        print(f"slack-agent-bridge: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
