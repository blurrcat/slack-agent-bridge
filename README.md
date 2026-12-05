# Slack Agent Bridge

Run your locally configured Codex harness from a private Slack inbox.

## Set up Slack

Create or reuse a Slack app. [slack-manifest.yaml](slack-manifest.yaml) shows
the minimum bot scopes and event subscription for the inbox. If you reuse an
app, add these settings without removing your existing scopes. Install or
reauthorize the app in your workspace, and **invite its bot to the private
inbox channel**. Workspace installation alone does not grant access to a
private channel. The bridge uses `pins:write` to pin the Session Thread root
when an Agent Session starts or resumes and unpin it when the Owner ends the session.

Get a bot token (`xoxb-…`) from **OAuth & Permissions**. In **Basic
Information → App-Level Tokens**, generate an app token (`xapp-…`) with
`connections:write`. Enable **Socket Mode**, **Event Subscriptions**, and **Interactivity**.

## Install and run

Have a working, signed-in Codex CLI (0.171.0 or later) on this machine. Install the bridge with
[uv](https://docs.astral.sh/uv/):

```sh
uv tool install 'git+https://github.com/blurrcat/slack-agent-bridge.git@v0.1.0'
slack-agent-bridge init
slack-agent-bridge run
```

For a local checkout before a tag is published, use `uv tool install .`
instead. `init` asks for your channel ID, Slack user ID, and tokens. It
writes `~/.config/slack-agent-bridge/config.json` with owner-only permissions.
Treat that JSON file as a secret. `run` reads it without prompting; use
`run --config /path/to/config.json` to use another file. Press Ctrl-C to
stop the foreground process.

Optional JSON fields:

- `allowed_user_ids`: array of additional Slack user IDs allowed to interrupt
  a turn with `!esc`. This does not restrict who can prompt.
- `allowed_bot_ids`: array of Slack **bot** IDs, not app or bot-user IDs.
- `codex_command`: executable followed by optional launcher arguments; defaults to
  `["codex"]`. Do not include `app-server` or its stdio flags; the bridge
  appends `app-server --stdio`.
- `codex_cwd`: working directory for Codex; by default it inherits yours.
- `codex_developer_instructions`: a nonempty string appended to the bridge's
  built-in Slack developer instructions when starting a new or replacement
  session. Omit it or use `null` to keep just the built-in instructions.
  This does not update existing sessions on resume.
- `state_path`: path to the session snapshot file (see below for the default).

Explicit `run` options override the corresponding JSON fields without
rewriting the file. Use `--inbox-channel-id`, `--owner-user-id`,
`--allowed-user-ids`, `--allowed-bot-ids`, `--codex-cwd`, `--state-path`, or
`--codex-command`. Allowlist options replace the whole list; pass the
option with no IDs to clear it. Put `--codex-command` last because it takes
the executable and all remaining arguments. Keep Slack tokens in the file.

Any person who can post in the configured inbox can start a session with a
top-level message and reply in an open session to start or steer a turn.
The bridge adds 👀 when the Codex session opens and posts its replies in
that thread. Bots must still be allowlisted. Only the Owner and allowlisted
users or bots can interrupt a turn with `!esc`.

Use a private inbox and give posting access only to people you trust to use
Codex with the permissions and connected tools the bridge provides.

Only the Owner can answer approval cards or close a session with `!done`
or `!end`. Cards show up to three choices: **Approve once**, **Approve**
(for this Codex session), and **Reject**. Bridge deletes the card after
a valid Owner click; Codex decides whether the request is still pending. Old
cards may remain visible after expiry or restart. Bridge rejects requests
that are too large to fit safely in a button.

Closing requests an interrupt for the known active turn, unpins the session
thread, and adds ✅ to the initial request without posting a reply. Codex asks
follow-up questions as normal Slack replies, not modal forms. Slack is not
used for secret inputs. Joined threads are not yet supported.

### Restarting the bridge

Bridge saves changed thread mappings and close markers once a minute to
the file set by `state_path`. If unset, it uses
`$XDG_STATE_HOME/slack-agent-bridge/sessions.json` (default:
`~/.local/state/slack-agent-bridge/sessions.json`). It loads the latest
snapshot at startup. If the file is missing or unreadable, Bridge starts
empty. Changes made since the last successful save may be lost on restart.

An authorized reply to a restored open thread first tries to resume its
Codex session. If that fails, Bridge starts a replacement and asks Codex
to recover context from the Slack thread. Closed or unknown threads remain
ignored, and Bridge does not scan Slack history for missed work. Slack
redelivering a follow-up may cause it to run again.

Run only one bridge per inbox and snapshot file.

## Deploy separately from your dev checkout

Keep the bridge code you run under `~/deployments/slack-agent-bridge` so
changes in your development checkout don't affect the running bridge.
Install from the GitHub `main` branch into a dedicated virtual environment:

```sh
mkdir -p -m 700 ~/deployments/slack-agent-bridge/work
git clone --single-branch --branch main https://github.com/blurrcat/slack-agent-bridge.git \
  ~/deployments/slack-agent-bridge/checkout
uv --directory ~/deployments/slack-agent-bridge/checkout sync --locked --no-dev
```

If you haven't configured the bridge already, run the deployed CLI's
`init` command once. The credentials stay in
`~/.config/slack-agent-bridge/config.json`, outside both Git checkouts.

```sh
~/deployments/slack-agent-bridge/checkout/.venv/bin/slack-agent-bridge init
```

Run the deployed CLI as a systemd user service. Running from `work/` keeps
Codex's default working directory separate from the deployed code. Set
`codex_cwd` in the config to work in a specific project instead. The unit
sets a basic `PATH` for common Codex CLI install locations; adjust it if your
Codex executable lives elsewhere (or set an absolute executable in
`codex_command`).

If migrating from tmux, finish active Slack sessions and stop the old bridge
before starting the service.

```sh
install -D -m 644 ~/deployments/slack-agent-bridge/checkout/deploy/systemd/slack-agent-bridge.service \
  "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/slack-agent-bridge.service"
systemctl --user daemon-reload
systemctl --user enable --now slack-agent-bridge.service
```

Check the service with `systemctl --user status slack-agent-bridge.service`.
Follow logs with `journalctl --user -u slack-agent-bridge.service -f` and
look for `Connected to Slack Socket Mode.`. Stop it with
`systemctl --user stop slack-agent-bridge.service`; disable automatic starts
with `systemctl --user disable slack-agent-bridge.service`. To have the user
service start at boot even when you are not logged in, enable lingering with
`loginctl enable-linger "$USER"`.

To upgrade, **stop the running bridge first**, then pull and sync the
deployment checkout. Reinstall the unit to pick up any changes. The config
and JSON snapshot stay in place. A subsequent authorized reply resumes a
saved session when possible. Deployments upgrading from SQLite must export
their session mappings and close markers to the JSON snapshot before startup.

```sh
systemctl --user stop slack-agent-bridge.service
git -C ~/deployments/slack-agent-bridge/checkout pull --ff-only origin main
uv --directory ~/deployments/slack-agent-bridge/checkout sync --locked --no-dev
install -D -m 644 ~/deployments/slack-agent-bridge/checkout/deploy/systemd/slack-agent-bridge.service \
  "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/slack-agent-bridge.service"
systemctl --user daemon-reload
systemctl --user start slack-agent-bridge.service
```

## Deploy separately from your dev checkout

Keep the bridge code you run under `~/deployments/slack-agent-bridge` so
changes in your development checkout don't affect the running bridge.
Install from the GitHub `main` branch into a dedicated virtual environment:

```sh
mkdir -p -m 700 ~/deployments/slack-agent-bridge/work
git clone --single-branch --branch main https://github.com/blurrcat/slack-agent-bridge.git \
  ~/deployments/slack-agent-bridge/checkout
uv --directory ~/deployments/slack-agent-bridge/checkout sync --locked --no-dev
```

If you haven't configured the bridge already, run the deployed CLI's
`init` command once. The credentials stay in
`~/.config/slack-agent-bridge/config.json`, outside both Git checkouts.

```sh
~/deployments/slack-agent-bridge/checkout/.venv/bin/slack-agent-bridge init
```

Run the deployed CLI as a systemd user service. Running from `work/` keeps
Codex's default working directory separate from the deployed code. Set
`codex_cwd` in the config to work in a specific project instead. The unit
sets a basic `PATH` for common Codex CLI install locations; adjust it if your
Codex executable lives elsewhere (or set an absolute executable in
`codex_command`).

If migrating from tmux, finish active Slack sessions and stop the old bridge
before starting the service. Restarting does not resume existing sessions.

```sh
install -D -m 644 ~/deployments/slack-agent-bridge/checkout/deploy/systemd/slack-agent-bridge.service \
  "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/slack-agent-bridge.service"
systemctl --user daemon-reload
systemctl --user enable --now slack-agent-bridge.service
```

Check the service with `systemctl --user status slack-agent-bridge.service`.
Follow logs with `journalctl --user -u slack-agent-bridge.service -f` and
look for `Listening in …`. Stop it with
`systemctl --user stop slack-agent-bridge.service`; disable automatic starts
with `systemctl --user disable slack-agent-bridge.service`. To have the user
service start at boot even when you are not logged in, enable lingering with
`loginctl enable-linger "$USER"`.

To upgrade, **stop the running bridge first**, then pull and sync the
deployment checkout. Reinstall the unit to pick up any changes. The config
and SQLite state stay in place.

```sh
systemctl --user stop slack-agent-bridge.service
git -C ~/deployments/slack-agent-bridge/checkout pull --ff-only origin main
uv --directory ~/deployments/slack-agent-bridge/checkout sync --locked --no-dev
install -D -m 644 ~/deployments/slack-agent-bridge/checkout/deploy/systemd/slack-agent-bridge.service \
  "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/slack-agent-bridge.service"
systemctl --user daemon-reload
systemctl --user start slack-agent-bridge.service
```

## Tests

```sh
uv run python -m unittest discover -s tests -v
```

## Private Inbox polling prototype

Set `"transport": "polling"` in a separate run configuration with an
`inbox_channel_id`, `owner_user_id`, and an explicit `state_path` dedicated to
that Inbox. Run it with `slack-agent-bridge run --config /path/to/polling.json`.
The Owner must match the Slack user authenticated by Codex. The channel must
be private and accessible to that user.

The prototype uses the Slack MCP login in Codex's file OAuth cache
(`$CODEX_HOME/.credentials.json`, or `~/.codex/.credentials.json`). It reads
the access token from disk before Slack API calls and checks the identity
when the token changes. Codex owns credential refresh. The bridge saves
only workspace, channel and Owner IDs, session mappings, and message
cursors. The file cache format is a Codex implementation detail, and
keychain-only and connector-managed logins are unsupported.

Post an ordinary message in the Inbox to start a session. Reply in its
thread to continue it. For an approval, reply with the exact approval or
rejection command shown in the thread. Only the authenticated Owner can
answer, and each command is scoped to its pending request and thread.
Pinning is disabled because the Slack MCP token lacks the pinning scope.

As a prototype exception to [ADR-0004](docs/adr/0004-use-slack-threads-for-v1.md),
polling accepts only Owner messages and catches up from its saved cursors.
On first run, polling starts at the latest Inbox message. On subsequent
runs it continues from the saved cursors. Cursors are saved before
dispatch to prevent replay. A process failure between saving a cursor and
sending the prompt can require the Owner to repost it. The prototype polls
the Inbox and each open thread separately, so Slack's per-method rate
limits can delay delivery as the number of open threads grows.
