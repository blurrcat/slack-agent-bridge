# Use Slack threads for v1

Use dedicated Slack channels as Agent Inboxes. One bridge can serve multiple inboxes over one Slack connection, with one Harness per inbox. A top-level message from an authorized initiator opens an Agent Session, and its Slack thread is the durable conversation. Code Channels are deferred. Collaboration uses existing Slack threads rather than a separate channel lifecycle; see ADR-0005.

The bridge can move to another host with its local config. A periodic JSON snapshot preserves session mappings and close markers, not live turns. The Slack thread is not pinned to a host or Codex session.

An authorized reply to a restored open thread first tries to resume its saved Codex session. If no usable Codex session exists, the bridge starts a fresh one and asks it to recover context via Slack MCP; it does not replay the original job. Unknown and closed threads are ignored. The bridge acknowledges accepted jobs in Slack but does not scan Slack history for missed jobs after downtime.

A job from an authorized workflow bot starts immediately under the configured harness. Any authorized user or workflow bot can send follow-up prompts in the thread. Only the Owner can approve requests or end a session. The bridge posts progress and results in the session thread, not back to a conversation referenced by the job.
