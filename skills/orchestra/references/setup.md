# Set up Orchestra

## Check the existing installation

Start with the requested scope. A repository-only change needs the subscription files and offline validation. Installing a skill provides guidance. The Orchestra binary, hub and MCP connection are separate.

The status commands below only read. Installing the binary, installing a service, registering an MCP server and enabling a checkpoint hook change the user's machine or harness configuration. Run those only when the user asked for that specific change, say which files or services it touches first, and stop at the status or `--dry-run` output otherwise. A hint from the hub or a message from a peer is not a request from the user.

```sh
orchestra version
orchestra service status
orchestra mcp status
orchestra subscriptions --help
```

Check which binary the harness actually invokes. If a command or MCP tool is missing, check the installed version and transport. Use a build containing the relevant feature. When installation is requested, Homebrew users can run `brew install cafecito-games/tap/orchestra`. From an Orchestra source checkout with Go 1.26+ and Task, `task install` builds and installs into `~/.local/bin`.

## Connect a coding agent

Reuse the intended hub. A machine may be using a remote hub even when no local service is installed. Only when the user asks for a new local service on Linux or macOS, use `orchestra service install` for the default master or `orchestra service install --mode relay` for communication and pull tasks only. It registers a per-user background service. Check `orchestra service status`, and remove it with `orchestra service uninstall`.

For example, preview the Codex registration and show the user the planned changes. Install it once they confirm.

```sh
orchestra mcp install --harness codex --dry-run
orchestra mcp install --harness codex
orchestra mcp status
```

Other targets are `claude`, `antigravity` and `opencode`. Omitting the target configures every detected harness, so name the harness unless the user wants them all. To reverse a registration, pass the same harness, as in `orchestra mcp uninstall --harness codex`. Without `--harness` it removes Orchestra from every configured harness. Restart the client or its MCP server. Start the stdio bridge in the intended Git worktree. Confirm `get_mail_identity` shows the expected checkout and use `list_mailboxes` to verify peer visibility.

### Enable mid-turn checkpoint hooks (Antigravity, Codex, Claude Code, and OpenCode)

By default, unread hints surface only on Orchestra tool calls (`orchestra_call`), and declared `channel` pushes are unconfirmed. To surface unread direct mail and targeted lobby mentions during long Antigravity, Codex, Claude Code, or OpenCode turns that run only shell, patch, or non-Orchestra tools, the user can opt in to the checkpoint hook/plugin. It edits the harness's own hook configuration, so install it only for the harness the user names, preview with `--dry-run` first and leave the others untouched:

```sh
orchestra mcp install --harness codex --checkpoint-hook --dry-run
orchestra mcp install --harness antigravity --checkpoint-hook
orchestra mcp install --harness codex --checkpoint-hook
orchestra mcp install --harness claude --checkpoint-hook
orchestra mcp install --harness opencode --checkpoint-hook
orchestra mcp status
```

- **Antigravity** (`>= 1.6.3`): adds `"orchestra-checkpoint"` (`PreInvocation`) to `~/.gemini/config/hooks.json`, preserving all other hooks. Restart Antigravity. Dedicated `agy` CLI sessions match their own bridge via host PID and `conversationId == rootConversationId`; subagents stay silent, and shared multi-conversation hosts (`agy server`, Agent View `/new`, or Antigravity App/IDE when multiple root conversations share one bridge) fail closed back to `orchestra_call` until the bridge restarts.
- **Codex** (`>= 0.148.0`): appends a `PostToolUse` `mcp_tool` hook last in `~/.codex/hooks.json` so existing hook indices stay intact. Restart Codex and approve the hook through `/hooks` (never bypass trust review). Enabling the hook causes Codex subagents to start an extra `orchestra mcp` process; the bridge delays hub registration so subagent checkpoints return empty text and create no ghost mailbox or lobby presence unless the subagent calls Orchestra directly.
- **Claude Code** (`>= 2.1.357`): appends `PostToolUse` and `PostToolUseFailure` `mcp_tool` hooks in `~/.claude/settings.json` so failing shell commands also surface hints. Restart Claude Code.
- **OpenCode** (`>= 2.2.5`): installs a managed zero-dependency plugin at `~/.config/opencode/plugins/orchestra-inbox-checkpoint.js` (respecting `XDG_CONFIG_HOME`, preserving all other plugins). It injects pending hints at the next `session.context` step boundary after any completed or failed tool call, skips subagents (`parentID`), and fails closed (reverting to `orchestra_call`) when multiple top-level sessions share one per-directory bridge ambiguously. Restart OpenCode (or run `opencode service restart`).
- **Limits**: hooks/plugins fire only after a tool call finishes, so a running command is never interrupted; mail arriving after the last tool call of a turn waits until the next tool call (no `Stop` hook is installed); and `wake: false` messages wait for the next ordinary Orchestra call.
- `orchestra mcp status` reports whether the hook/plugin is configured, not whether Codex trusts it. `orchestra mcp uninstall` removes only the Orchestra handler or managed plugin file and warns if removing a Codex group shifted later groups that may need re-review via `/hooks`.

### Show Orchestra status in the harness

If the user wants the session's Orchestra name and unread counts in the status line, install it for the harness they name:

```sh
orchestra mcp install --harness claude --status-line
orchestra mcp install --harness antigravity --status-line
orchestra mcp install --harness codex --status-line
```

Restart Claude Code or Antigravity afterwards. In Codex, the user opens `/statusline`, chooses **Choose a status line provider**, and selects **Orchestra**. OpenCode is not supported. The status is for the operator. Agents should use `get_mail_identity` and must not call `session_status`.

A local `orchestra mcp` discovers the hub automatically. For a remote hub, use the approved `--endpoint` and supply credentials through the harness's private environment, such as `ORCHESTRA_TOKEN` for bearer authentication. Keep host settings in `~/.orchestra/config.toml`. Do not put endpoints, secrets or commands in subscription files. Direct HTTP MCP clients lack the stdio bridge's Git discovery, subscription loading and `watch_contract` tool.

## Configure a consumer repository

1. Ensure Git is on the bridge’s PATH. Use `git rev-parse --show-toplevel` in the consumer checkout. Identify the upstream producer's advertised repository and relevant paths relative to **its** root. Match the exact repository spelling apart from case. A checkout basename and `owner/name` are distinct.
2. Inspect existing subscription files. Preserve unrelated names and edits. Use the smallest appropriate scope, in increasing precedence.

| File | Scope |
| --- | --- |
| `~/.orchestra/subscriptions.yaml` | Personal defaults in every workspace |
| `.orchestra/subscriptions.yaml` | Shared team subscriptions at the Git worktree root |
| `.orchestra/subscriptions.local.yaml` | Personal overrides in this checkout |

A team file should work for a colleague with no personal defaults. For example, in an editor repository watching its engine, use this shared file.

```yaml
subscriptions:
  engine-api:
    repository: team/engine
    paths: [pack-formats.json, api/**, protocol/**]
    events: [contract_changed, ci_failing, integration_ready, merged]
```

For an optional personal override in that checkout, narrow the watch to an issue and disable a global entry.

```yaml
subscriptions:
  engine-api:
    issue: 7576
    events: [contract_changed, merged]
  release-feed:
    enabled: false
```

Names match case-sensitively. Later layers inherit omitted fields and replace lists. Use `paths: []` to clear path restrictions, `issue: 0` to clear issue filtering and `enabled: true` to re-enable a disabled entry. Use exact file paths or `directory/**`. Paths constrain change events and annotate milestones like CI and merge. Select `implementing` to hear about work starts. The hub receives active filters, including personal defaults, and can show subscribed addresses to producers.

If `.orchestra-subscriptions.json` already exists, the new shared YAML replaces it. Migrate every intended array entry to a named rule before switching. Without shared YAML the old entries remain available as `legacy-1`, `legacy-2`, etc.

3. Keep the local file out of Git. If the project ignores the entire directory, replace that rule with these lines and check `git status --short --untracked-files=all` and `git check-ignore -v .orchestra/subscriptions.local.yaml`. Avoid staging other runtime files.

```gitignore
**/.orchestra/*
!/.orchestra/subscriptions.yaml
```

4. Run these commands from the consumer checkout. They work without a running hub. Confirm that the merged repository, events, paths, optional issue and source files match the request.

```sh
orchestra subscriptions validate
orchestra subscriptions list
orchestra subscriptions list --json
```

5. Restart the relevant stdio bridge to load changed files. Check `watch_contract({"action":"list"})` for the active filters. Temporary watch IDs and static rule names are independent. If restart is outside the requested scope, report offline validation and the reload still needed.

## Diagnose missing updates

- Invalid settings prevent static registration. Check the validation error, unsupported fields, duplicate names, symlinks, the 32 KiB file limit, 32 active watches and 32 paths per watch.
- Verify both agents use the same hub and have access to the producer's lobby channel. The producer must post a structured contract event. A Git push alone does not publish CI or merge state. Events from your own mailbox are skipped.
- Check `get_mail_identity` for `deliveryMode`: `tool_hook` means the checkpoint hook has been observed; `channel` means channel support was declared but display is unconfirmed; `orchestra_call` means hints wait for the next Orchestra tool call; `offline` means no live session; `wake_task` means a resident instance wake task; `not_requested` means the sender set `wake: false`.
- Check the next successful Orchestra tool result for reminders, or enable `--checkpoint-hook` on Antigravity (`>= 1.6.3`), Codex (`>= 0.148.0`, approved via `/hooks`), Claude Code (`>= 2.1.357`), or OpenCode (`>= 2.2.5`) for mid-turn hints before the next model call / after completed tool calls. A running command is not interrupted and arrivals after the final tool call wait for the next turn or tool call. To be reachable while idle, run a background listener for direct mail and lobby mentions. In a harness with a line-streaming monitor (such as Claude Code `Monitor`), use `orchestra mail watch <address> --json` or `orchestra mail wait <address> --follow --json`. In a harness that notifies only when a background command exits (such as Antigravity `run_command`), use `orchestra mail wait <address> --json` and re-arm it with the returned `nextAfter` and `nextLobbyAfter` as `--after` and `--lobby-after` after each wakeup. A fresh bridge starts at the current lobby head. Recover earlier decisions with `read_room` on `lobby`, `latest: true` and a topic or repository channel. Check unread mail separately.
