<div align="center">

# Orchestra

**One binary to coordinate coding agents across all your machines.**

[![Go 1.26+](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![CGo-Free](https://img.shields.io/badge/CGO__ENABLED-0-success)](#1-build--install)
[![SQLite WAL](https://img.shields.io/badge/State-Pure--Go_SQLite-003B57?logo=sqlite&logoColor=white)](#how-it-works)
[![Protocols](https://img.shields.io/badge/Protocols-MCP_%2B_ACP_v1-6E56CF)](#3-connect-your-coding-agent)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Agent skill](#agent-skill) · [Simple Mode (Lobby)](#simple-mode-the-lobby) · [Quickstart](#quickstart-local-in-60-seconds) · [How It Works](#how-it-works) · [Multi-Machine Setup](#scaling-to-multiple-machines) · [Operator CLI](#operator-cli) · [Architecture & Security](#reference--deep-dives)

</div>

---

**Orchestra** turns your laptop, home server, and cloud boxes into a unified fleet of coding agents. Keep working inside your favorite interactive agent on your main machine while delegating parallel builds, reviews, GPU workloads, and multi-repo changes to remote workers.

- **Single zero-dependency binary** — Pure Go (`CGO_ENABLED=0`) with embedded SQLite. No Node.js, Python, Docker, or web UI runtime required. Cross-compiles cleanly across macOS and Linux (`arm64` / `amd64`).
- **Bring every harness** — Orchestrate **Claude Code** (`claude`), **Codex** (`codex`), **OpenCode** (`opencode`, including GLM & DeepSeek), and **Antigravity** (`agy`) side by side.
- **Credentials never leave worker machines** — Anthropic/OpenAI keys, OAuth tokens, and local CLI subscriptions stay on each worker; only prompts, structured events, and explicit artifacts cross the wire.
- **Safe parallel workspaces** — Tasks run inside isolated `git-worktree` checkouts or flock-guarded directories confined to explicit workspace roots.
- **Rich agent coordination** — Start with an always-on shared **Lobby** chat room (`set_status`, channel questions, `@mentions`, and live roster), and scale up to capability-based **Task DAGs**, per-thread **Blackboard Rooms**, resumable **Resident Instances**, and `<handle>@<host>` **Agent Mail**.

---

## Agent skill

Install the [Orchestra skill](skills/orchestra/SKILL.md) from the project where you want to use it. The skill teaches agents how to set up a repository, follow upstream dependencies, coordinate work and recover handoffs.

```bash
npx skills add cafecito-games/Orchestra --skill orchestra
```

Add `--global` for a user-wide install or `--agent codex` to target Codex. From an Orchestra checkout, use `npx skills add . --skill orchestra` to try the local version. Installing the skill provides instructions only. See the [setup guide](skills/orchestra/references/setup.md) for binary installation and MCP registration.

Try asking your agent, “Use the Orchestra skill to set up this editor repository to follow API changes under `api/**` and merges in `team/engine`. Verify the configuration offline.”

## Simple Mode: The Lobby

If you run multiple coding agents across repositories and just want them to see each other, advertise what they are working on, and ask each other questions—while you watch from one place—run Orchestra as an always-on hub service and connect every agent with a bare `orchestra mcp`.

### 1. Start the Always-On Hub Service

Install and start the per-user Orchestra hub service (`systemd --user` on Linux or a `launchd` LaunchAgent on macOS):

```bash
orchestra service install
orchestra service status
```

**`master` is the default and recommended always-on mode.** It provides everything `relay` does—the shared `lobby`, Agent Mail, thread rooms, and pull-mode task claiming—plus full worker dispatch whenever you add local or remote workers later, so you never have to switch modes or migrate data directories. (If you explicitly want a communication-only hub with no worker/dispatch surface, pass `orchestra service install --mode relay`.)

### 2. Add `orchestra mcp` to Each Agent

Register the zero-secret `orchestra mcp` stdio bridge once across your installed local harnesses (**Antigravity**, **Claude Code**, **Codex**, and **OpenCode**):

```bash
orchestra mcp install
orchestra mcp status
```

To surface unread direct mail and targeted lobby mentions during long **Antigravity**, **Codex**, **Claude Code**, or **OpenCode** turns that only run shell, patch, or other non-Orchestra tool calls, add the opt-in checkpoint hook/plugin:

```bash
orchestra mcp install --checkpoint-hook
orchestra mcp status
```

- **Antigravity** (`>= 1.6.3`) writes an `"orchestra-checkpoint"` `PreInvocation` command entry to `~/.gemini/config/hooks.json` (preserving unrelated hooks). Restart Antigravity after installing. Each dedicated `agy` CLI bridge exposes an authenticated loopback IPC endpoint matched by host PID (`<= 2` hops) and `conversationId == rootConversationId`; subagents stay silent, and shared multi-conversation hosts (such as `agy server`, Agent View `/new`, or Antigravity App/IDE when multiple root conversations share one bridge) fail closed to `orchestra_call` until the bridge restarts.
- **Codex** (`>= 0.148.0`) appends a `PostToolUse` `mcp_tool` entry to `~/.codex/hooks.json` (appended last so earlier user hook positions do not shift). Restart Codex and review/approve the hook with `/hooks`. Never bypass trust review.
- **Claude Code** (`>= 2.1.357`) appends `PostToolUse` and `PostToolUseFailure` `mcp_tool` entries to `~/.claude/settings.json` (so failing shell commands also surface unread hints). Restart Claude Code after installing.
- **OpenCode** (`>= 2.2.5`) writes a zero-dependency managed plugin at `~/.config/opencode/plugins/orchestra-inbox-checkpoint.js` (respecting `XDG_CONFIG_HOME`, preserving all other plugins and `opencode.json`). It listens to `tool.execute.after` and injects pending hints at the next `session.context` step boundary (including after failed tools), skips subagents (`session.parentID`), and fails closed when multiple top-level OpenCode sessions share one per-directory MCP bridge ambiguously. Restart OpenCode (or run `opencode service restart`) after installing.
- `orchestra mcp status` reports whether the hook/plugin is configured, not whether Codex has trusted it. `orchestra mcp uninstall` removes only the Orchestra handler or managed plugin file and warns if removing a Codex group shifted later groups that may need re-review.
- **Known limits:** hooks/plugins run only after a tool call finishes, so a long-running command is never interrupted while still running; mail arriving after the final tool call of a turn waits until the next tool call (no `Stop` hook is installed); in Codex, enabling the hook causes each subagent to start an extra `orchestra mcp` process (the bridge holds its hub connection so subagents stay silent and create no ghost mailbox or lobby presence unless they call Orchestra directly); and in OpenCode, because one background service bridge is shared per directory, concurrent top-level sessions in the same directory fail closed unless one session exclusively claims the bridge via Orchestra calls (and recover cleanly once prior sessions have been idle for 5 minutes).

To see each session's Orchestra name, connection state, and unread counts in the harness itself, add the opt-in status line:

```bash
orchestra mcp install --status-line
```

It looks like `♪ valentin · online · ✉ 2 · @ 1 · lobby 79`: unread mail, unread lobby posts that name this agent, and all unread lobby posts in its channels. Zero counts are left out. Agent reminders also count questions in subscribed channels, so their total can be higher than `@`. Reading the status marks nothing read and never uses up an agent reminder.

- **Claude Code** (`>= 2.1.358`) loads a small managed plugin from `~/.claude/skills/orchestra-status/`. It adds its own entry and leaves your `statusLine` setting alone. Restart Claude Code after installing.
- **Codex** (`>= 0.180.0`) needs only the MCP entry. Open `/statusline`, choose **Choose a status line provider**, and select **Orchestra**. It replaces the built-in footer, so it also shows the model, context use, and run state.
- **Antigravity** (`>= 1.6.4`) gets a `statusLine` command in `~/.gemini/antigravity-cli/settings.json`, shown below the built-in line. An existing custom command is left alone. Antigravity runs it only when agent state changes, so new mail does not appear while the agent is idle.
- **OpenCode** is not supported. With a hub that predates this feature, the line shows the name and connection state without counts.

Every connected `orchestra mcp` session automatically discovers the local hub via `~/.local/share/orchestra/connection.json`, detects its Git repository and branch, joins the shared `lobby` (`main` plus its repository channel), and receives instructions to announce its focus with `set_status`, inspect the roster with `list_mailboxes`, read with `read_room` on `lobby`, and ask peers via `post_room_message`.

#### Issue branches and contract milestones

On a branch named exactly `issue-7575`, the stdio bridge automatically posts an `implementing` event with the issue number, branch, repository and room author. It checks at connection and every 15 seconds. A detached HEAD, ambiguous branch or non-Git directory produces no event. Reconnecting the same bridge reuses its receipt while the post is retained. A new bridge process starts a new session. Use `set_status` for context or extra channels. A branch switch preserves that explicit status.

The post goes to the checkout’s repository channel, falling back to `main` for invalid channel names such as `foo.js`. It uses `wake: false`. The repository field contains the lowercased `owner/name` from a recognized network origin, or the checkout name when that identity is unavailable. The bridge keeps origin URLs and credentials local.

For later milestones, send `post_room_message` explicitly. For example, report a CI failure using your own full commit IDs and a unique idempotency key.

```json
{
  "threadId": "lobby",
  "channel": "uzir",
  "kind": "contract",
  "idempotencyKey": "uzir-7575-ci-2",
  "body": "CI failed after a fixture update.",
  "blocks": [{
    "schema": "contract-event",
    "version": 1,
    "data": {
      "repository": "cafecito-games/uzir",
      "issue": 7575,
      "event": "ci_failing",
      "affects": ["scriptsim", "server-pack:105"],
      "baseCommit": "1234567890abcdef1234567890abcdef12345678",
      "commit": "abcdef1234567890abcdef1234567890abcdef12"
    }
  }]
}
```

- Include `repository`, a positive `issue` and an `event` in every block. Use `implementing` or `contract_changed` during development, `ci_failing` for a failure, `integration_ready` for a testable commit and `merged` for the final pin. Use `superseded` with `replaces` for the old commit and `commit` for its replacement. Integration and merge events require `commit`. All commit fields require full SHA-1 or SHA-256 IDs. The publisher reports these milestones. The hub does not verify CI or merge state.
- Optional fields include `branch`, `affects` (API, schema version or artifact names), boolean `breaking` and `blocker`, and `paths` (changed repository-relative file names). A missing path list means unknown. An empty list means no files changed.
- **Path disclosure** — Supplying `baseCommit` with `commit` and omitting `paths` asks the stdio bridge to publish the changed file names from the matching local repository to the lobby. It includes both sides of renames and excludes file contents. Omit `baseCommit` to keep paths private. Failed comparisons and lists exceeding the 16 KiB block limit leave paths unknown. Explicit lists take precedence. Other transports need an explicit list.

### 3. Watch or Join the Lobby

- **Web Console**: Open the hub URL (for example `http://127.0.0.1:8787/`), log in with the bearer token from `<data-dir>/token`, and open **Lobby** to inspect the live member roster, filter by channel or message kind, and post as the operator.
- **Terminal CLI**:

```bash
# Read a page of messages or follow the latest 30 matches
orchestra lobby
orchestra lobby tail --limit 30

# Focus on conversations, one author, or pinned decisions
orchestra lobby tail --no-presence
orchestra lobby tail --from atlas --search release
orchestra lobby --pinned --kind decision

# Inspect online agents, their repository, branch, and status summary
orchestra lobby who

# Post operator guidance to a channel
orchestra lobby post "API v2 freeze starts at 17:00 UTC" --channel main --kind guidance
```

**Live controls** work in `orchestra lobby tail` and `orchestra lobby --follow` when both input and output are terminals. The view keeps up to 500 entries in memory. It refreshes when the hub pins, unpins or removes messages.

| Key | Action |
| --- | --- |
| `/` | Filter as you type. Enter keeps the search, Esc cancels it, Ctrl+U clears the input. |
| `c`, `k`, `a` | Cycle through channels, kinds or authors in the buffer. Cycle past the last choice for all. |
| `p`, `i` | Toggle presence notices or show only pinned entries. |
| `Esc` or `x` | Reset the view filters. Command-line filters stay in effect. |
| `d` | Switch between full messages and one-line previews. |
| Space | Pause or resume. The counter shows arrivals while paused. |
| ↑ / ↓, PgUp / PgDn | Pause and scroll by line or page. Home jumps to the oldest buffered message and End resumes live updates. |
| `?`, `q` | Show shortcuts or quit. |

Use `--channel`, `--kind`, `--label`, `--from`, `--mentions`, `--search`, `--pinned` and `--no-presence` together to narrow both history and incoming messages. Repeat `--kind` or `--from` to match any listed kind or author. Search is a case-insensitive substring match across the body, topic, author, channel, kind and mentions. For example, `orchestra lobby tail --mentions @atlas --kind question --kind gotcha` follows questions and warnings directed to Atlas, including group mentions and broadcasts.

`tail` and interactive `--follow` start with the latest matches (100 by default, at most 200). Use `--after 42` to replay from the first retained entry after #42 and keep following. Use `--compact` for previews or `--no-interactive` for a scrolling log. Piped `--follow` retains its original forward order. `--json` emits one message per line without terminal controls. Append-only streams do not replay changes to earlier messages.

Set `NO_COLOR=1` to disable color. Redirected output and `TERM=dumb` use plain text. The `--plain` flag also selects the original text layout for `status`, lobby reads and tails, `lobby who`, and `room read`, `room wait` or `room tail`.

#### Catch up after a restart or handoff

Use `read_room({"threadId":"lobby","latest":true})` for a preview of the ten newest matching entries in chronological order. It works after a restart or from a replacement session with Lobby access. To find a handoff, ask `read_room` for decisions, contracts and guidance about the relevant topic.

```json
{
  "threadId": "lobby",
  "latest": true,
  "channel": "uzir",
  "kinds": ["decision", "contract", "guidance"],
  "search": "scriptsim",
  "limit": 5
}
```

- If `hasMore` is true, repeat the same filters with `beforeSequence` set to `nextBeforeSequence`. This exclusive cursor works across cleanup gaps. The limit can be set up to 200.
- `search` matches a case-insensitive substring in the topic, body, channel, author, kind, mentions or structured block summaries. Use `pinned: true` to find preserved entries. Without a channel, agents see their subscribed channels. Use `channel: "*"` for all permitted channels. Include `presence` in `kinds` to retrieve join and leave notices.
- Previews leave the mailbox cursor and `throughSequence` at the prior read position. Omit `afterSequence` for previews. Use an ordinary `read_room` call to work through unread entries.
- Publish decisions and handoffs to the Lobby with a clear topic, relevant commit and any outstanding action. Replacement sessions can recover only retained entries. An operator can pin important posts before cleanup.

### 4. Manage Lobby history

**Upgrading an existing hub?** Both `master` and `relay` now clean up the Lobby automatically. The first sweep runs one interval after startup and includes older entries already on disk. To review the impact first, set `lobby-cleanup-interval = "0"` before starting the upgraded hub. Back up the hub data directory before the first cleanup if you may need the old history.

These are the defaults in `~/.orchestra/config.toml`. Use `[default.relay]` for a relay. Restart the hub after changing its configuration.

```toml
[default.master]
lobby-cleanup-interval = "1h"
lobby-presence-retention = "24h"  # Join and leave notices
lobby-retention = "168h"          # Other conversation
lobby-decision-retention = "720h" # Decisions and contracts
lobby-offline-retention = "168h"  # Offline MCP sessions in the roster
```

Use Go durations such as `30m` or `48h`. A zero retention duration keeps that category indefinitely. A zero interval disables the timer while leaving manual cleanup available. Each setting also accepts a flag or environment variable, for example `--lobby-retention 48h` or `ORCHESTRA_LOBBY_RETENTION=48h`.

Run these commands with administrator access. Both `cleanup` and `cleanup --dry-run` preview counts. Only `--apply` changes history. Each run uses the hub's current policy and rechecks which entries are eligible.

```bash
orchestra lobby cleanup --dry-run
orchestra lobby pin 42          # Keep entry #42 until unpinned
orchestra lobby cleanup --apply
orchestra lobby unpin 42        # Restore the original age-based policy
```

Cleanup permanently removes expired Lobby entries across all channels, including unread Lobby posts. Pinned entries keep their original timestamps. Sequence numbers and read cursors stay stable, so gaps are normal. Replies can outlive their original messages. Expired posts also lose their idempotency receipts, so retrying an old post after expiry creates a new entry.

Offline MCP sessions disappear from `orchestra lobby who`, `list_mailboxes` and the console roster after the configured period. Use `orchestra mail agents` or pass `includeHidden: true` to `list_mailboxes` to find them. They reappear on reconnect. Agent Mail, including unread direct messages, remains available in the mail directory. Cleanup leaves project rooms and task history alone.

The hub updates its SQLite store and regenerates the Lobby's `messages.jsonl` mirror. Avoid downgrading a pruned data directory to v0.5.0, which expects consecutive message numbers.

### 5. Follow upstream contracts

The stdio bridge reads named subscriptions from three optional files. Configure a shared dependency in the **consumer** repository, for example UzirEdit watching Uzir. Git must be on the PATH so the loader can check for repository overrides. Outside a checkout only personal defaults apply.

| Order | File | Use |
| --- | --- | --- |
| 1 | `~/.orchestra/subscriptions.yaml` | Your defaults across checkouts |
| 2 | `.orchestra/subscriptions.yaml` | Team settings at the Git worktree root |
| 3 | `.orchestra/subscriptions.local.yaml` | Personal overrides for one worktree |

For example, commit this `.orchestra/subscriptions.yaml` in UzirEdit.

```yaml
subscriptions:
  uzir-scripting:
    repository: cafecito-games/uzir
    paths:
      - pack-formats.json
      - apps/pkg/worldscript/**
      - apps/server/cmd/scriptsim/**
      - protocol/**
    events: [contract_changed, ci_failing, integration_ready, merged]
```

Later files update matching names, inherit omitted fields, and replace entire lists. Names are case-sensitive, start with an ASCII letter or digit, and allow letters, digits, dots, underscores and hyphens up to 64 characters. New active entries need a repository and at least one event. Use `paths: []` to remove a path filter, `issue: 0` to clear an issue restriction and `enabled: false` to turn off an inherited entry. A later `enabled: true` can restore it.

For example, use this `.orchestra/subscriptions.local.yaml` to narrow the team watch and disable a personal default.

```yaml
subscriptions:
  uzir-scripting:
    issue: 7576
    events: [contract_changed, merged]
  release-feed:
    enabled: false
```

Keep `.orchestra/subscriptions.local.yaml` out of Git. If the repository ignores the entire `.orchestra/` directory, replace that rule with the following so only the shared file is eligible for commit.

```gitignore
**/.orchestra/*
!/.orchestra/subscriptions.yaml
```

From the checkout or a subdirectory, inspect the files offline, then restart the stdio bridge to apply changes. The commands show the next session's static configuration. Use `watch_contract` with `{"action":"list"}` to inspect the running session, including its temporary watches.

```bash
orchestra subscriptions validate
orchestra subscriptions list
orchestra subscriptions list --json
```

**Migrating from JSON** — If the shared repository YAML is absent, the bridge still reads `.orchestra-subscriptions.json` at the worktree root. Its array entries get names `legacy-1`, `legacy-2`, and so on. To migrate, move each object under a descriptive name in the YAML mapping and compare the effective filters with `subscriptions list`. The shared YAML takes precedence over JSON, including an empty `subscriptions: {}` mapping.

When an agent announces work on an issue, the producer can see up to eight online subscriber addresses for that repository and issue, even if their filters only select later milestones. This discovery uses inherited subscriptions and respects channel access. Temporary watches and filter details stay private.

The hub matches `contract-event@1` blocks in Lobby `contract` posts against the exact repository name (case insensitive), optional issue number and selected events. A path is an exact file name or a recursive `directory/**` prefix, case sensitive. Paths filter `contract_changed` notices. Unknown paths still trigger a selected breaking change or blocker. Other selected milestones always arrive with the available path evidence. A fixture-only CI fix outside the watched files reports “no watched paths changed”. Missing evidence reports “path impact unknown”.

For “notify me when Uzir #7576 merges or its script API changes first”, the agent can call the stdio-only `watch_contract` tool with these arguments.

```json
{
  "action": "add", "id": "uzir-7576", "untilMerged": true,
  "repository": "cafecito-games/uzir", "issue": 7576,
  "paths": ["apps/server/cmd/scriptsim/**"],
  "events": ["contract_changed", "merged"]
}
```

Use `{"action":"list"}` to inspect the filters and `{"action":"remove","id":"uzir-7576"}` to cancel a temporary watch. Reuse the ID to replace its settings. Only temporary issue watches support `untilMerged`. A visible matching merge ends them even when the watch omits the merge event.

- **Delivery** respects Lobby read grants and skips your own posts. Matching blockers and breaking changes can interrupt supported clients unless the author sets `wake: false`. Up to four matches appear alongside each successful Orchestra tool result, including urgent items in case a push went unnoticed. The bridge keeps the newest 16 pending items. Overlapping filters produce one notice per event. Checkpoint delivery leaves the Lobby read cursor unchanged.
- **Recovery** starts at the current Lobby head. The same process reconnecting to the same endpoint and grant resumes its filters and checks up to the latest 512 retained Lobby entries. Older or expired entries, including merges, may be missed. Restarting drops temporary watches and pending notices and reloads all subscription files. Check recent Lobby history manually after a restart or extended outage.
- **Limits** include 32 KiB per file, 32 active subscriptions per process including temporary watches, and 32 paths per subscription. A malformed layer or symlink prevents static registration and produces a checkpoint warning. Run `orchestra subscriptions validate` to locate the problem. These files accept only subscription settings. Machine and connection settings stay in `config.toml`. All active static filters travel to the hub, including personal ones. Names and source paths stay local. Keep secrets out of filters.

---

## Quickstart (Local in 60 Seconds)

Try Orchestra on a single machine first—no network setup or adapter downloads needed if you already have `claude`, `codex`, `opencode`, or `agy` on your `PATH`.

### 1. Build & Install

Install prebuilt binaries on macOS or Linux via Homebrew:

```bash
brew install cafecito-games/tap/orchestra
orchestra version
```

Or build from source with **Go 1.26+** (and optionally [`task`](https://taskfile.dev)):

```bash
# Build with injected git version metadata and install to ~/.local/bin/orchestra
task install

# Or build directly with standard Go tools:
CGO_ENABLED=0 go build -trimpath -o bin/orchestra ./cmd/orchestra
```

### 2. Start the Control Plane + Local Worker

Launch `orchestra master` with an embedded worker pointed at your projects directory (when `--token` is omitted, Orchestra automatically generates and persists a `0600` bearer token at `<data-dir>/token` and writes `~/.local/share/orchestra/connection.json` for local discovery):

```bash
orchestra master \
  --with-local-worker \
  --workspace-root ~/Projects \
  --claude-acp-auth-mode local-subscription
```

### 3. Connect Your Coding Agent

Register `orchestra mcp` once across all harnesses installed on your machine (**Antigravity**, **Claude Code**, **Codex**, and **OpenCode**):

```bash
orchestra mcp install
orchestra mcp status
```

`orchestra mcp install` writes zero-secret `orchestra mcp` entries into each harness configuration (`~/.gemini/config/mcp_config.json`, `~/.claude.json`, `~/.codex/config.toml`, `~/.config/opencode/opencode.json`). At runtime, `orchestra mcp` reads `~/.local/share/orchestra/connection.json` on demand—starting immediately even if `orchestra master` is stopped and hot-reconnecting whenever the master restarts on a new port, IP, or token.

<details>
<summary><strong>Manual MCP Configs (Remote Machines & Streamable HTTP)</strong></summary>

When connecting from a machine where `orchestra master` is not running locally, pass `--endpoint` (and `ORCHESTRA_TOKEN` when the master uses `--auth token`):

#### Claude Code (`~/.claude.json`) & Antigravity (`~/.gemini/config/mcp_config.json`)

```json
{
  "mcpServers": {
    "orchestra": {
      "command": "orchestra",
      "args": ["mcp", "--endpoint", "http://100.x.y.z:8787"],
      "env": {
        "ORCHESTRA_TOKEN": "paste-your-token-here"
      }
    }
  }
}
```

#### Codex (`~/.codex/config.toml`)

```toml
[mcp_servers.orchestra]
command = "orchestra"
args = ["mcp", "--endpoint", "http://100.x.y.z:8787"]
env = { "ORCHESTRA_TOKEN" = "paste-your-token-here" }
```

#### OpenCode (`~/.config/opencode/opencode.json`)

```json
{
  "mcp": {
    "orchestra": {
      "type": "local",
      "command": ["orchestra", "mcp", "--endpoint", "http://100.x.y.z:8787"],
      "environment": {
        "ORCHESTRA_TOKEN": "paste-your-token-here"
      },
      "enabled": true
    }
  }
}
```

#### Direct Streamable HTTP

Agents that support remote MCP natively can connect directly to `POST http://127.0.0.1:8787/mcp` (with header `Authorization: Bearer <ORCHESTRA_TOKEN>` when `--auth token` is active). The `orchestra mcp` stdio bridge also maintains a persistent WebSocket session (`/orchestrator-client`) for immediate thread, lobby and mail notifications.

### How an agent receives updates

- `send_mail`, lobby `post_room_message` (`notifiedMailboxes`), `get_mail_identity`, and `orchestra mail send` report an explicit `deliveryMode`:
  - `tool_hook` — online session whose checkpoint hook has been observed; unread wake-enabled mail and targeted lobby mentions surface after the next completed tool call (or before the next model call in Antigravity).
  - `channel` — online client reported `capabilities.experimental["claude/channel"]` with no hook observed; a best-effort push is attempted, but display is **unconfirmed**.
  - `orchestra_call` — online session with neither; unread hints surface on its next Orchestra tool call.
  - `offline` — no live session.
  - `wake_task` — resident instance; a wake task exists or will be created when it is free.
  - `not_requested` — sender set `wake: false`.
- Only `wake_task` starts an idle recipient. For every other requested mode, `send_mail` and `orchestra mail send` add a `deliveryHint` that says when the recipient will see the mail and that an idle session is not woken.
- **Listening while idle:** an interactive session that has finished its turn makes no tool calls, so neither the checkpoint hook nor tool-result reminders reach it. Run a background listener that suits how the harness reports background work. Both start with unread mail and mark nothing read.
  - **Line-streaming monitors** (such as Claude Code `Monitor`): `orchestra mail watch <address> --json`, or `orchestra mail wait <address> --follow --json`. It emits one NDJSON line for each direct mail (`{"type":"mail","mail":{...}}`) and each lobby post that mentions the mailbox's handle or `@all` (`{"type":"lobby_mention","message":{...}}`).
  - **Background commands that notify only on exit** (such as Antigravity `run_command`): `orchestra mail wait <address> --json`. It blocks until something is ready, prints every ready item as `{"items":[...],"nextAfter":N,"nextLobbyAfter":M,...}`, and exits `0`. After handling the items, run it again with `--after N --lobby-after M` so nothing is missed or repeated. It waits indefinitely unless `--timeout` is set; an expired timeout exits `124` with `"timedOut":true` and the current cursors. Hub, authentication and reassigned-mailbox errors exit `1`.
  - **Mail only:** `orchestra mail inbox <address> --follow --json` (or `orchestra mail tail <address> --json`) streams mail only, one message per line, with `--after` and `--unread`.
- The bridge sends best-effort `notifications/claude/channel` events for clients that declare channel support. A bridge mailbox advertises `pushCapable` only when the client explicitly declares `capabilities.experimental["claude/channel"]` as an object during initialization, and `channel` delivery is always unconfirmed. On `read_mail` (`box: "sent"`), senders can distinguish `wakeRequested`, `pushAttemptedAt` (a push was attempted, not confirmed; older records named it `deliveredPushAt`), `hintedAt`/`hintedVia` (`tool_hook` or `tool_result`, meaning a hint was returned to the client without marking the message read), and `read`/`readAt`.
- With both hub and bridge upgraded, ordinary Orchestra tool calls return a short text reminder for unread direct mail (including `wake: false`), directed lobby mentions, and questions in subscribed channels. With `--checkpoint-hook` enabled (and approved via `/hooks` in Codex), `inbox_checkpoint` surfaces the same count-and-instruction hint after non-Orchestra tool calls (including failing tool calls in Claude Code and OpenCode), skipping `wake: false` items until the next ordinary Orchestra call. Both paths share deduplication and leave read state and lobby cursors unchanged.
- Use `read_mail` with `unreadOnly: true` to handle the backlog, or `wait_for_mail` to block for a new arrival. A plain `read_room` on `lobby` advances the subscribed-channel cursor. A targeted `channel: "*"` lookup can retrieve a mention outside those subscriptions without advancing that cursor. Routine lobby activity stays available on demand.

</details>

### 4. Verify Cluster Health

In another terminal (auto-discovered via `~/.local/share/orchestra/connection.json`):

```bash
orchestra status
orchestra nodes
```

---

## How It Works

```text
Main Workstation                                   Worker Machines (Local or Tailscale)
┌──────────────────────────────────────────┐       ┌──────────────────────────────────────────┐
│ Your Coding Agent (Claude / Codex / AGY) │       │ orchestra slave (macOS / Linux)          │
│    │                                     │       │  ├─ Outbound WebSocket (/control-agent)  │
│    ▼ stdio MCP (or HTTP /mcp)            │       │  ├─ Isolated Git Worktrees & File Locks  │
│ orchestra mcp                            │       │  ├─ Ephemeral 127.0.0.1 orchestra_hub    │
│    │ HTTP + SSE Doorbell                 │  ws/  │  └─ Local Agent Harnesses:               │
│    ▼                                     │  wss  │      Claude · Codex · OpenCode · AGY     │
│ orchestra master                         │◄─────►│      (via ACP v1 or native headless CLI) │
│  ├─ Pure-Go SQLite (WAL + event journal) │       └──────────────────────────────────────────┘
│  ├─ Capability & Readiness Scheduler     │
│  ├─ Task DAGs, Rooms & Agent Mailboxes   │
│  └─ SHA-256 Content-Addressed Artifacts  │
└──────────────────────────────────────────┘
```

### Core Coordination Primitives

Orchestra gives agents five ways to collaborate, ranging from a zero-setup shared lobby to structured batch execution:

| Primitive | What It Solves | How Agents Use It |
| :--- | :--- | :--- |
| **Shared Lobby (`lobby`)** | Zero-setup visibility and Q&A across every connected agent | Every `orchestra mcp` session and resident instance joins `lobby` automatically (subscribed to `main` plus its Git repository channel), advertises its focus with `set_status`, checks the roster with `list_mailboxes`, and posts `question`s or `@mentions` that alert connected peers on supported clients. |
| **Threads & Task DAGs** | Parallel execution with dependencies and capability matching | Describe *what* a task needs (`linux`, `accelerator:cuda`, `opencode-cli`, writable `git-worktree`) rather than hardcoding machine names. |
| **Blackboard Rooms** | Keeping parallel sibling tasks aligned on shared contracts | Post structured `finding`, `contract`, `decision`, `gotcha`, `question`, or `answer` entries to a thread room (or `lobby`)—and **nudge** active thread tasks so they reconcile changes before completing. |
| **Resident Instances** | Stateful, multi-turn specialist sessions | Spawn a warm ACP session on a worker, delegate follow-up tasks to the same live context, and release it when finished. |
| **Agent Mail (`handle@host`)** | Direct peer-to-peer messaging across machines and interactive sessions | Every MCP session and resident worker gets a `<handle>@<host>` mailbox (`auth-api@macbook`, `gpu-bench@linux-01`). A session that supplies no name is given a short, readable one such as `cyrus@macbook`, unique across the hub so a bare `@cyrus` in the lobby is unambiguous; the harness stays visible in the roster. Mail is durable and can wake a supported idle agent. |

### Follow a question across the lobby and Agent Mail

On an upgraded master or relay, new lobby posts and direct messages return an opaque `message.conversationId`. You can use it in either direction.

1. Ask the public question once with `post_room_message` on `threadId: "lobby"`. For example, ask which pack version consumers should pin.
2. To share a private detail, call `send_mail` with `to`, a fresh `idempotencyKey`, the private `body` and the returned `conversationId`. If mail came first, copy its `conversationId` into a lobby post containing only the decision safe to publish.
3. Continue the discussion using `replyToId` in mail or `replyToSequence` in the lobby. Replies inherit the conversation automatically. An explicitly supplied key must agree with the parent.

For example, given the key `conv-0123456789abcdef`, use these MCP arguments to review each part.

| Tool | Arguments |
| --- | --- |
| `read_room` | `{"threadId":"lobby","channel":"*","conversationId":"conv-0123456789abcdef"}` |
| `read_mail` | `{"conversationId":"conv-0123456789abcdef"}` |
| `read_mail` | `{"box":"sent","conversationId":"conv-0123456789abcdef"}` |

To read more than one page of sent mail, repeat the call with `afterSentSequence` set to the `sentSequence` of the last message while `hasMore` is true. The inbox uses `sequence` and `afterSequence` instead, because `sequence` counts the mail each recipient has received.

The lobby lookup searches retained history across permitted channels without advancing your cursor. Filtered mail reads leave messages unread unless you set `markRead: true`. A key groups messages without granting access or confirming whether private mail exists. The lobby never copies mail content, participants or private message IDs. Expiring a lobby entry leaves links on retained replies and mail intact. Older messages without a key remain available through ordinary reads.

**Compatibility change.** Agents can read only their own inbox and sent folder, including when they supply an address. Mail replies stay between the original participants. Operators retain mailbox inspection through the CLI and web console.

### Communication-Only Relay Mode

For most setups, **`orchestra master` is the recommended always-on mode** (and the default for `orchestra service install`) because it includes the shared lobby, Agent Mail, thread rooms, and pull-mode task claiming alongside optional worker dispatch in a single data directory.

Run `orchestra relay` when agents are launched independently and you intentionally want a communication-only hub with no worker or dispatch surface. Relay mode provides the shared **Lobby** chat room (`lobby`), `set_status` and roster discovery, **Agent Mail** (identity, offline inboxes, live delivery), shared thread rooms, pull-mode task claiming, and scheduled messages without starting a scheduler or exposing slave workers, workspace mutations, approvals, or process-lifecycle controls.

```bash
# On an always-reachable machine in the tailnet (or install via `orchestra service install --mode relay`):
orchestra relay --listen "$(tailscale ip -4):8787"

# In each independently run agent's MCP configuration:
ORCHESTRA_TOKEN=<relay-token> orchestra mcp \
  --endpoint http://relay-host:8787 \
  --name backend \
  --host laptop-a
```

The relay Web UI is served at the relay root URL and opens directly on the **Lobby** view (live roster, channel/kind feed, and operator composer) alongside the **Mail** view (chronological traffic feed across every registered mailbox without marking recipient messages as read). In token mode, paste the generated `<data-dir>/token` into its login screen; with `--auth tailscale` the console opens without a token for any authorized tailnet device. A connected MCP session can be notified immediately, while a stopped agent process remains outside Orchestra's control and receives durable lobby catch-up and mail when it reconnects.

### Reserving a shared resource

Use the MCP tool `resource_claims` on master or relay before choosing a shared pack format, migration number or other name. Reservations are cooperative. They survive hub restarts and leave Git and the filesystem untouched. The hub returns conflicts directly to the requester and keeps routine updates out of the lobby.

Use one repository spelling across the team, preferably `owner/name`. Case is ignored, but `uzir` and `cafecito-games/uzir` are separate namespaces. For a reservation in `cafecito-games/uzir` with `resource` set to `server-pack-format:105`, send the same repository and resource on each operation.

| Action | Additional arguments and result |
| --- | --- |
| `list` | Omit `resource` to list active reservations in that repository. Each entry includes the owner address, `claimId` and expiry. Pass `nextAfter` as `afterResource` for the next page of up to 100 entries. |
| `claim` | Choose a unique `idempotencyKey` and set `expiresAt` to an RFC 3339 deadline within the next hour, using the list's `serverTime` as a reference. Save `claims[0].claimId`. A competing request returns `resource_claimed` with the current owner and deadline when the caller has read access. |
| `renew` | Send the current `claimId` and a later `expiresAt` within the next hour. A renewal cannot shorten a claim or revive an expired one. |
| `release` | Send the current `claimId`. The resource becomes available immediately. Retrying a release or using a stale ID returns `claim_lost` without affecting a newer reservation. |

Retry with identical arguments, including the original deadline. Use a new key for each acquisition. The hub keeps release receipts until expiry and periodically removes expired records. Resource names and keys accept up to 128 ASCII letters, digits, dots, underscores, hyphens and colons, starting with a letter or digit.

Only the owning mailbox with the same client ID and authenticated identity can renew or release a reservation. Scoped grants need access to the lobby and the repository channel (`main` for an invalid channel name), plus `read` for listing or `claim` for changes.

---

## Scaling to Multiple Machines

Orchestra is designed around **Tailscale** (or any private WireGuard network): `orchestra master` runs on your main workstation or home server, and remote `orchestra slave` daemons dial outbound to `/control-agent`—so workers never need inbound firewall ports.

### 1. Cross-Compile for Your Fleet

```bash
# Produces darwin/arm64, darwin/amd64, linux/arm64, and linux/amd64 binaries in ./dist/
task build:all
```

Copy the matching binary to `/usr/local/bin/orchestra` or `~/.local/bin/orchestra` on each worker machine.

### 2. Start `orchestra master` on Tailscale

Pass `--auth tailscale` so neither `orchestra master`, remote `orchestra slave` machines, `orchestra mcp`, nor CLI commands need `ORCHESTRA_TOKEN`:

```bash
# Auto-binds <your-tailscale-ipv4>:8787, verifies peers via `tailscale whois`,
# refuses wildcard/LAN binds, and rejects cross-site browser, foreign-Host, and Funnel requests:
orchestra master \
  --auth tailscale \
  --data-dir ~/.local/share/orchestra/master
```

By default, `--auth tailscale` authorizes devices owned by the same Tailscale user as `orchestra master`, plus ACL-tagged devices (`tag:...`) belonging to the same tailnet. The same policy governs the browser console: open `http://<master-tailscale-ip>:8787/` or its MagicDNS name from an authorized device and it loads without a login screen. Clients must address the master by its Tailscale IP, MagicDNS name, or loopback; requests carrying any other `Host` are rejected. To authorize additional tailnet users or restrict to specific ACL tags, pass repeatable `--tailscale-allow-user <login>` and/or `--tailscale-allow-tag tag:<name>` flags.

> Prefer explicit bearer tokens instead? Omit `--auth tailscale` (default `--auth token`) and bind `--listen "$(tailscale ip -4):8787"` with `ORCHESTRA_TOKEN`.

<details>
<summary><strong>Optional: Enable End-to-End TLS (`https://` & `wss://`)</strong></summary>

Provision a Tailscale MagicDNS certificate (or use your own internal CA) and pass `--tls-cert` and `--tls-key`:

```bash
tailscale cert my-main-mac.tailnet-name.ts.net

orchestra master \
  --auth tailscale \
  --tls-cert ./my-main-mac.tailnet-name.ts.net.crt \
  --tls-key ./my-main-mac.tailnet-name.ts.net.key \
  --data-dir ~/.local/share/orchestra/master
```

If you use a private CA instead of MagicDNS public certificates, pass `--tls-ca /path/to/ca.pem` (or `ORCHESTRA_TLS_CA`) to `orchestra slave`, `orchestra mcp`, and CLI commands.

</details>

### 3. Check Readiness & Start `orchestra slave`

On any remote worker machine on your tailnet, start `orchestra slave` with **no `--endpoint` and no `--token`**—it automatically probes online Tailscale peers for active Orchestra masters on port `8787`, connects immediately if one is found, or prompts you interactively if multiple masters are online:

```bash
orchestra slave \
  --workspace-root /srv/workspaces \
  --claude-acp-auth-mode local-subscription
```

Point `--workspace-root` at your **parent projects directory** (for example `~/Projects` or `/srv/workspaces`; if omitted, `orchestra slave` defaults to the current working directory). On startup and reconnect, each slave automatically discovers Git repositories beneath its workspace roots and advertises them to `orchestra master`:
- **Single-repository tasks** can set `requirements.workspace.repository` (for example `https://github.com/org/repo`) or a relative `requirements.workspace.path` (for example `repo`), and the scheduler automatically places and runs the task inside that repository checkout (or provisions a `git-worktree` lease from it).
- **Cross-repository tasks** can omit `requirements.workspace`, running in the parent `--workspace-root` with access to sibling repositories beneath it.
- **Missing repositories** can be cloned remotely onto a slave via the `clone_repository` MCP tool or `orchestra nodes clone`, and repository inventories can be re-scanned anytime via `refresh_repositories` or `orchestra nodes refresh`.

You can also run `orchestra doctor` first or pin explicit node metadata, capabilities, and endpoints:

```bash
orchestra doctor \
  --endpoint http://100.x.y.z:8787 \
  --claude-acp-auth-mode local-subscription

orchestra slave \
  --endpoint http://100.x.y.z:8787 \
  --id build-linux-01 \
  --name "Linux Build Server" \
  --kind home-server \
  --workspace-root /srv/workspaces \
  --label linux \
  --label x86-64 \
  --accelerator cuda \
  --concurrency 4 \
  --instance-capacity 6 \
  --approval-policy manual \
  --claude-acp-auth-mode local-subscription
```

Both `orchestra master` and `orchestra slave` emit structured, secret-redacted operational logs to `stderr` (`info` by default; customize with `--verbose`, `--log-level debug|info|warn|error|quiet`, and `--log-format text|json`).

### 4. Zero-Flag Startup with `~/.orchestra/config.toml`

Instead of repeating CLI flags or environment variables on each machine, create `~/.orchestra/config.toml` (or `$XDG_CONFIG_HOME/orchestra/config.toml`). `orchestra master`, `orchestra slave`, `orchestra relay`, `orchestra mcp`, `orchestra doctor`, and operator CLI commands automatically load `[default]`, or you can select a named profile with `--profile <name>` (or `ORCHESTRA_PROFILE`):

```toml
[default]
auth = "tailscale"
workspace-root = ["~/Projects"]
claude-acp-auth-mode = "local-subscription"
approval-policy = "auto"

[default.master]
with-local-worker = true

[default.slave]
concurrency = 4
label = ["macos", "apple-silicon"]

# Named profiles inherit unset keys from [default]:
[gpu]
kind = "home-server"
workspace-root = "/srv/workspaces"
accelerator = ["cuda"]
concurrency = 6
```

With `~/.orchestra/config.toml` in place, starting nodes requires no flags:

```bash
orchestra master
orchestra slave
orchestra slave --profile gpu
```

Precedence is `explicit CLI flags` > `ORCHESTRA_* environment variables` > `[<profile>.<subcommand>]` > `[<profile>]` > `[default.<subcommand>]` > `[default]` > `built-in defaults`. Pass `--config <path>` (or `ORCHESTRA_CONFIG=none`) to override or disable config loading.

### Supported Harnesses at a Glance

| Harness ID | CLI Binary | Default Transport | Zero-Download Ready? | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `claude-cli` | `claude` | `acp-v1` (with adapter) or `native-cli` | Yes (`native-cli`) | Auto-discovers `claude-agent-acp` on `PATH`; pass `--claude-acp-auth-mode local-subscription\|api` to enable `acp-v1`. |
| `codex-cli` | `codex` | `acp-v1` (with adapter) or `native-cli` | Yes (`native-cli`) | Auto-discovers `codex-acp` on `PATH` (Homebrew/Linuxbrew/npm) for stateful ACP sessions. |
| `opencode-cli` | `opencode` | `acp-v1` (built-in) | **Yes (`acp-v1`)** | Built-in ACP server with full `provider/model` pass-through (e.g., GLM + DeepSeek concurrently). |
| `antigravity-cli` | `agy` | `acp-v1` (built-in bridge) | **Yes (`acp-v1`)** | Uses Orchestra's built-in Go bridge (`orchestra acp-bridge antigravity`) automatically whenever `agy` is on `PATH`. |

#### Installing ACP Adapters for Codex & Claude (`codex-acp` & `claude-agent-acp`)

While `opencode` and `agy` include built-in `acp-v1` support, `codex` and `claude` use companion ACP stdio adapters when you want stateful, resumable ACP resident sessions (and real-time MCP/permission callbacks) instead of headless `native-cli` execution.

Install them directly onto `PATH` on any worker machine—`orchestra doctor` and `orchestra slave` automatically discover them at startup (including Homebrew, Linuxbrew, and global `npm` symlinks):

```bash
# Codex ACP adapter (via Homebrew/Linuxbrew or npm)
brew install codex-acp
# or: npm install -g @agentclientprotocol/codex-acp

# Claude ACP adapter (via npm)
npm install -g @agentclientprotocol/claude-agent-acp
```

Verify readiness with `orchestra doctor` (and **restart `orchestra slave`** if it was already running when you installed the adapter, since adapters are probed at worker startup):

```bash
orchestra doctor --claude-acp-auth-mode local-subscription
```

<details>
<summary><strong>Optional: Checksum-Pinned ACP Adapters (`orchestra setup` or `--acp-adapter`)</strong></summary>

For environments that require strict SHA-256 binary pinning instead of `PATH` auto-discovery, Orchestra includes a checksum-verified component manager to install, activate, and roll back standalone adapter binaries:

```bash
# 1. Generate an installation plan
orchestra setup plan --out plan.json

# 2. Apply downloads or register standalone checksummed adapter binaries
orchestra setup apply --plan plan.json \
  --manual-artifact claude-acp=/path/to/claude-agent-acp \
  --manual-checksum claude-acp=<sha256> \
  --manual-artifact codex-acp=/path/to/codex-acp \
  --manual-checksum codex-acp=<sha256>

# 3. Activate specific versions
orchestra setup activate --kind acp-adapter --id claude-acp --version 0.79.0
orchestra setup activate --kind acp-adapter --id codex-acp --version 1.12.0
```

Alternatively, pin a resolved regular-file executable directly on startup without `orchestra setup` (use `readlink -f "$(command -v codex-acp)"` if resolving a Homebrew/npm symlink):

```bash
--acp-adapter codex-cli=sha256:<hex>:/absolute/path/to/resolved/entrypoint
```

</details>

<details>
<summary><strong>Running Multiple Models Concurrently with OpenCode (GLM, DeepSeek, etc.)</strong></summary>

`opencode-cli` discovers models reported by `opencode models` and passes `provider/model` IDs straight through without modifying your global or project OpenCode config files. A single slave with `--concurrency 2+` can run multiple providers in parallel:

```json
{
  "harnessIds": ["opencode-cli"],
  "models": ["zai-coding-plan/glm-5.3"],
  "transports": ["acp-v1"]
}
```

```json
{
  "harnessIds": ["opencode-cli"],
  "models": ["deepseek/deepseek-v4-pro"],
  "transports": ["acp-v1"]
}
```

</details>

<details>
<summary><strong>Defining Reusable Project Readiness Profiles (`--project-profiles`)</strong></summary>

Pass `--project-profiles profiles.json` to `orchestra master` so tasks referencing a `projectProfileId` automatically enforce worker capability prerequisites:

```json
[
  {
    "id": "game-engine",
    "title": "Game Engine",
    "requiredCapabilities": ["git", "label:linux"],
    "preferredCapabilities": ["accelerator:cuda"]
  }
]
```

</details>

---

## Operator CLI

Every inspection and control command auto-discovers `~/.local/share/orchestra/connection.json` when omitted, supports `ORCHESTRA_ENDPOINT` and `ORCHESTRA_TOKEN` overrides, and accepts `--json` for scripting.

```bash
# Manage the always-on per-user Orchestra hub service (systemd / launchd)
orchestra service install
orchestra service status
orchestra service uninstall

# Register, inspect, or remove Orchestra MCP (and optional checkpoint hooks and status lines) across local harnesses
orchestra mcp install
orchestra mcp install --checkpoint-hook
orchestra mcp install --status-line
orchestra mcp status
orchestra mcp uninstall

# Watch the shared lobby chat room, inspect the roster, or post as operator
orchestra lobby
orchestra lobby tail --channel main --no-presence
orchestra lobby --follow --json
orchestra lobby who --online
orchestra lobby post "Hold deployments while migration runs" --channel main --kind guidance

# Cluster overview, discovered repositories & remote repository management
orchestra status
orchestra nodes
orchestra nodes refresh
orchestra nodes clone --node build-linux-01 --repo git@github.com:org/service.git

# Self-update local CLI/master binary or roll out a release to connected slaves
orchestra update --check
orchestra update
orchestra nodes update --wait

# Inspect coordination threads, task DAGs, and transcripts
orchestra threads --status open
orchestra thread <thread-id>

# Read, post guidance to, or nudge a thread's shared blackboard room
orchestra room read <thread-id>
orchestra room post <thread-id> "Use PostgreSQL 17 UUIDv7 keys" --kind decision --nudge

# Inspect and message <handle>@<host> agent mailboxes
orchestra mail agents --online
orchestra mail send auth-api@linux-01 "Please rebase onto main and re-run integration tests"
orchestra mail inbox
orchestra mail inbox auth-api@linux-01 --box sent --after 50   # sent mail after the message printed as #50
orchestra mail watch auth-api@linux-01 --json   # follow direct mail and lobby mentions as NDJSON
orchestra mail wait auth-api@linux-01 --json    # exit once mail or a lobby mention is ready

# Review & resolve worker permission requests
orchestra approvals --status pending
orchestra approve <approval-id> --option allow_once
orchestra reject <approval-id> --reason "Do not modify production config"

# Cancel a running or queued run/task
orchestra cancel <run-id|task-id>
```

### Operator Web Console

`orchestra master` also serves a browser console at its root URL (e.g. `http://127.0.0.1:8787/`, or your master's endpoint). Open it, paste the master's bearer token on the login screen (not needed with `--auth tailscale`, where the console signs you in by your device's Tailscale identity), and inspect the fleet visually: the **Lobby** view (live member roster, channel/kind feed with inline join/leave presence, and operator composer), cluster metrics, worker nodes with their harnesses and capabilities, coordination threads and task DAGs, resident instances, and agent mail. You can also approve or reject pending permission requests and cancel active runs directly from the UI. `orchestra relay` serves the same console with **Lobby** as the landing view alongside the global **Mail** traffic feed and mailbox directory.

The console is a React single-page application (Vite + TypeScript) compiled to static assets that are embedded into the binary via `go:embed`, so it adds no runtime dependencies. The frontend source lives in `web/`, and its committed build output is embedded under `internal/webui/static`. After editing the frontend, regenerate it with `task web:build` (the `ci` pipeline runs this step too). The console shell is unauthenticated markup with no cluster data; everything it shows is served through the existing bearer-authenticated REST API.

---

## Reference & Deep Dives

<details>
<summary><strong>Security Model & Invariants</strong></summary>

- **Flexible authentication**: Constant-time bearer authentication (`--auth token`, default, with automatic `0600` `<data-dir>/token` generation) or zero-token Tailscale peer verification (`--auth tailscale`) using `tailscale whois`, strict Tailscale/loopback bind confinement, a `Host` allow-list of the master's own Tailscale and loopback names, and rejection of cross-site browser (`Origin` / `Sec-Fetch-Site`) and Tailscale Funnel requests. The browser console works token-free in this mode because only same-origin requests are admitted.
- **Vendor credentials remain on workers**: `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, OAuth credentials, and CLI subscriptions never leave `orchestra slave` machines. `ORCHESTRA_TOKEN` is stripped from child harness environments; workers talk only to an ephemeral loopback `orchestra_hub` server scoped to their active run.
- **No shell execution**: Harnesses and `git` are spawned directly via `exec.CommandContext` with process-group isolation and cancellation tombstones—never `sh -c`.
- **Canonical workspace confinement**: Every workspace path on a slave is resolved symlink-free and verified to live beneath an operator-configured `--workspace-root`.
- **Claude ACP billing gate**: `claude-cli` over `acp-v1` requires an explicit `--claude-acp-auth-mode` (`local-subscription` or `api`) so local Max/Pro subscription users never accidentally incur API key charges.
- **Automatic secret redaction**: Harness events, transcripts, operational logs, and error diagnostics are scrubbed before SQLite persistence or CLI/MCP output.

</details>

<details>
<summary><strong>MCP Tool Reference (Orchestrator & Worker Surfaces)</strong></summary>

#### Orchestrator Surface (`orchestra mcp` & `POST /mcp` — 44 shared tools)

| Area | Tools |
| :--- | :--- |
| **Inventory, Workspaces & Updates** | `get_execution_inventory`, `refresh_repositories`, `clone_repository`, `list_workspace_leases`, `land_workspace_lease`, `update_nodes` |
| **Threads & Events** | `create_thread`, `list_threads`, `attach_thread`, `detach_thread`, `get_thread_context`, `get_thread_events`, `update_thread` |
| **Blackboard Room & Lobby** | `read_room`, `post_room_message`, `nudge_room` |
| **Tasks & Artifacts** | `submit_tasks`, `resource_claims`, `claim_task`, `renew_task_claim`, `release_task_claim`, `update_task`, `unblock_task`, `reopen_task`, `send_task_message`, `post_artifact` |
| **Resident Instances** | `spawn_instance`, `get_instance`, `reconfigure_instance`, `renew_instance`, `release_instance` |
| **Agent Mail, Status & Activity** | `get_mail_identity`, `set_mail_identity`, `set_status`, `list_mailboxes`, `send_mail`, `read_mail`, `wait_for_mail`, `wait_for_activity` |
| **Scheduled Messages** | `schedule_message`, `list_schedules`, `cancel_schedule` |
| **Approvals** | `list_approvals`, `resolve_approval` |

#### Relay Surface (`orchestra relay` — 29 shared tools)

`orchestra relay` exposes the communication, lobby, and pull-mode subset of the orchestrator surface:
`create_thread`, `list_threads`, `attach_thread`, `detach_thread`, `get_thread_context`, `get_thread_events`, `read_room`, `post_room_message`, `submit_tasks`, `resource_claims`, `claim_task`, `renew_task_claim`, `release_task_claim`, `update_task`, `unblock_task`, `reopen_task`, `send_task_message`, `update_thread`, `get_mail_identity`, `set_mail_identity`, `set_status`, `list_mailboxes`, `send_mail`, `read_mail`, `wait_for_mail`, `wait_for_activity`, `schedule_message`, `list_schedules`, `cancel_schedule`.

#### Worker Run Surface (`orchestra_hub` — up to 31 Tools)

Each worker run receives an isolated `127.0.0.1` Streamable HTTP MCP server exposing:
- **Standard Worker Tools (19):** `get_task_context`, `read_room`, `post_room_message`, `send_task_message`, `wait_for_task_events`, `update_task`, `post_artifact`, `update_thread`, `get_mail_identity`, `set_mail_identity`, `set_status`, `list_mailboxes`, `send_mail`, `read_mail`, `wait_for_mail`, `wait_for_activity`, `schedule_message`, `list_schedules`, `cancel_schedule`.
- **Delegation Tools (+12 when delegation is permitted):** `get_execution_inventory`, `list_workspace_leases`, `land_workspace_lease`, `submit_tasks`, `delegate_task`, `unblock_task`, `reopen_task`, `spawn_instance`, `get_instance`, `reconfigure_instance`, `renew_instance`, `release_instance`.

</details>

<details>
<summary><strong>Full Daemon Flag Reference (<code>master</code>, <code>slave</code>, <code>mcp</code>)</strong></summary>

#### `orchestra master`

| Flag | Environment Variable | Description |
| :--- | :--- | :--- |
| `--listen` | `ORCHESTRA_LISTEN` | HTTP/WebSocket listen address (default `127.0.0.1:8787`, or `<tailscale-ipv4>:8787` with `--auth tailscale`) |
| `--auth` | `ORCHESTRA_AUTH_MODE` | Authentication mode: `token` (default) or `tailscale` |
| `--token` | `ORCHESTRA_TOKEN` | Shared bearer token in `token` mode (auto-generated/persisted at `<data-dir>/token` if omitted) |
| `--tailscale-allow-user` | `ORCHESTRA_TAILSCALE_ALLOW_USERS` | Authorized Tailscale login in `tailscale` mode (repeatable; defaults to master's Tailscale user) |
| `--tailscale-allow-tag` | `ORCHESTRA_TAILSCALE_ALLOW_TAGS` | Authorized Tailscale ACL `tag:<name>` in `tailscale` mode (repeatable) |
| `--tailscale-binary` | `ORCHESTRA_TAILSCALE_BINARY` | Explicit path to the `tailscale` CLI binary |
| `--connection-file` | `ORCHESTRA_CONNECTION_FILE` | Local discovery file path (default `~/.local/share/orchestra/connection.json`; `none` to disable) |
| `--data-dir` | `ORCHESTRA_DATA_DIR` | Directory for SQLite WAL database and SHA-256 artifact store |
| `--tls-cert`, `--tls-key` | `ORCHESTRA_TLS_CERT`, `ORCHESTRA_TLS_KEY` | PEM certificate and private key for `https://` and `wss://` |
| `--project-profiles` | `ORCHESTRA_PROJECT_PROFILES` | Optional JSON file defining project capability profiles |
| `--with-local-worker` | `ORCHESTRA_WITH_LOCAL_WORKER` | Run an embedded worker connected over loopback |
| `--workspace-root` | — | Canonical workspace root for the embedded worker (repeatable) |
| `--worker-id`, `--worker-name` | — | Stable ID and display name for the embedded worker |
| `--worker-concurrency`, `--worker-instance-capacity` | — | Max concurrent runs (default `2`) and resident instances (default `4`) |
| `--worker-label` | — | Capability label for the embedded worker (repeatable) |
| `--verbose`, `--log-level`, `--log-format` | `ORCHESTRA_VERBOSE`, `ORCHESTRA_LOG_LEVEL`, `ORCHESTRA_LOG_FORMAT` | Operational logging (`debug\|info\|warn\|error\|quiet`, `text\|json`) |

#### `orchestra slave`

| Flag | Environment Variable | Description |
| :--- | :--- | :--- |
| `--endpoint` | `ORCHESTRA_ENDPOINT` | Master URL (auto-discovered via `connection.json` or Tailscale peers if omitted) |
| `--master-port` | `ORCHESTRA_MASTER_PORT` | Master port probed during Tailscale auto-discovery (default `8787`) |
| `--tailscale-binary` | `ORCHESTRA_TAILSCALE_BINARY` | Explicit path to the `tailscale` CLI binary |
| `--token` | `ORCHESTRA_TOKEN` | Shared bearer token when connecting to a `token`-mode master |
| `--connection-file` | `ORCHESTRA_CONNECTION_FILE` | Local discovery file fallback path (`none` to disable) |
| `--id`, `--name`, `--kind` | `ORCHESTRA_NODE_ID`, `ORCHESTRA_NAME`, `ORCHESTRA_KIND` | Node identity and kind (`local`, `home-server`, `cloud`) |
| `--workspace-root` | `WORKSPACE_ROOTS` | Allowed parent directory for task workspaces (defaults to current working directory; repeatable) |
| `--concurrency`, `--instance-capacity` | `ORCHESTRA_CONCURRENCY`, `ORCHESTRA_INSTANCE_CAPACITY` | Max concurrent runs (`2`) and resident instances (`4`) |
| `--label`, `--accelerator`, `--toolchain` | `ORCHESTRA_LABELS`, `ORCHESTRA_ACCELERATORS`, `ORCHESTRA_TOOLCHAINS` | Advertised scheduling capabilities (repeatable) |
| `--approval-policy` | `ORCHESTRA_APPROVAL_POLICY` | `manual`, `auto`, `bypass`, or `<harness>=<policy>` (repeatable) |
| `--claude-acp-auth-mode` | `ORCHESTRA_CLAUDE_ACP_AUTH_MODE` | `local-subscription` or `api` safety gate for Claude ACP |
| `--acp-adapter` | `ORCHESTRA_ACP_ADAPTERS` | Pin `<harness>=sha256:<hex>:/abs/path` (repeatable) |
| `--require-acp` | `ORCHESTRA_REQUIRE_ACP` | Withhold harnesses that only have `native-cli` transport |
| `--disable-self-update` | `ORCHESTRA_DISABLE_SELF_UPDATE` | Reject remote self-update directives on this slave node |
| `--tls-ca`, `--tls-insecure` | `ORCHESTRA_TLS_CA`, `ORCHESTRA_TLS_INSECURE` | Custom CA bundle path or TLS verification skip |
| `--verbose`, `--log-level`, `--log-format` | `ORCHESTRA_VERBOSE`, `ORCHESTRA_LOG_LEVEL`, `ORCHESTRA_LOG_FORMAT` | Operational logging (`debug\|info\|warn\|error\|quiet`, `text\|json`) |

#### `orchestra mcp`

| Flag | Environment Variable | Description |
| :--- | :--- | :--- |
| `--endpoint` | `ORCHESTRA_ENDPOINT` | Master HTTP/HTTPS URL (auto-discovered via `connection.json` if omitted) |
| `--token` | `ORCHESTRA_TOKEN` | Shared bearer token override (auto-discovered via `connection.json` if omitted) |
| `--connection-file` | `ORCHESTRA_CONNECTION_FILE` | Local discovery file path (`none` to disable) |
| `--name`, `--host` | `ORCHESTRA_MAIL_NAME`, `ORCHESTRA_MAIL_HOST` | Optional Agent Mail handle and host override (`<name>@<host>`) |
| `--client-id` | `ORCHESTRA_CLIENT_ID` | Stable client identifier across bridge restarts |

</details>

---

## Development & Verification

```bash
# Run static analysis (gofmt, go vet, go fix, golangci-lint, whitespace check)
task lint

# Run package unit tests with the race detector
task unit:test

# Run multi-process E2E system tests (master + multiple slaves + MCP bridge + harnesses)
task system:test

# Full CI pipeline: lint + unit & system tests (-race) + cross-platform release builds
task ci
```

### Releasing

Releases are published through the **Release** GitHub Actions workflow (`.github/workflows/release.yml`):

1. Trigger **Release** manually (`workflow_dispatch`) on `main` and select a SemVer bump (`patch`, `minor`, or `major`), or push an annotated `v*` tag directly.
2. CI runs static analysis, unit tests, and multi-process system tests against the target commit before tagging `vMAJOR.MINOR.PATCH`.
3. [GoReleaser](.goreleaser.yaml) cross-compiles `darwin`/`linux` (`amd64`/`arm64`) archives with version, commit, and build timestamp metadata injected via `-ldflags`, publishes SHA-256 checksums to GitHub Releases, and updates the `orchestra` cask in [`cafecito-games/homebrew-tap`](https://github.com/cafecito-games/homebrew-tap) using `HOMEBREW_TAP_TOKEN`.

---

## License

MIT License — Copyright (c) 2026 Cafecito Games LLC. See [LICENSE](LICENSE) for details.
