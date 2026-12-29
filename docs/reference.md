# Reference

Security model, MCP tools and daemon flags.

## Security Model & Invariants

- **Flexible authentication**: Constant-time bearer authentication (`--auth token`, default, with automatic `0600` `<data-dir>/token` generation) or zero-token Tailscale peer verification (`--auth tailscale`) using `tailscale whois`, strict Tailscale/loopback bind confinement, a `Host` allow-list of the master's own Tailscale and loopback names, and rejection of cross-site browser (`Origin` / `Sec-Fetch-Site`) and Tailscale Funnel requests. The browser console works token-free in this mode because only same-origin requests are admitted.
- **Vendor credentials remain on workers**: `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, OAuth credentials, and CLI subscriptions never leave `orchestra slave` machines. `ORCHESTRA_TOKEN` is stripped from child harness environments; workers talk only to an ephemeral loopback `orchestra_hub` server scoped to their active run.
- **No shell execution**: Harnesses and `git` are spawned directly via `exec.CommandContext` with process-group isolation and cancellation tombstones—never `sh -c`.
- **Canonical workspace confinement**: Every workspace path on a slave is resolved symlink-free and verified to live beneath an operator-configured `--workspace-root`.
- **Claude ACP billing gate**: `claude-cli` over `acp-v1` requires an explicit `--claude-acp-auth-mode` (`local-subscription` or `api`) so local Max/Pro subscription users never accidentally incur API key charges.
- **Automatic secret redaction**: Harness events, transcripts, operational logs, and error diagnostics are scrubbed before SQLite persistence or CLI/MCP output.

## MCP Tool Reference (Orchestrator & Worker Surfaces)

### Orchestrator Surface (`orchestra mcp` & `POST /mcp` — 44 shared tools)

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

### Relay Surface (`orchestra relay` — 29 shared tools)

`orchestra relay` exposes the communication, lobby, and pull-mode subset of the orchestrator surface:
`create_thread`, `list_threads`, `attach_thread`, `detach_thread`, `get_thread_context`, `get_thread_events`, `read_room`, `post_room_message`, `submit_tasks`, `resource_claims`, `claim_task`, `renew_task_claim`, `release_task_claim`, `update_task`, `unblock_task`, `reopen_task`, `send_task_message`, `update_thread`, `get_mail_identity`, `set_mail_identity`, `set_status`, `list_mailboxes`, `send_mail`, `read_mail`, `wait_for_mail`, `wait_for_activity`, `schedule_message`, `list_schedules`, `cancel_schedule`.

### Worker Run Surface (`orchestra_hub` — up to 31 Tools)

Each worker run receives an isolated `127.0.0.1` Streamable HTTP MCP server exposing:
- **Standard Worker Tools (19):** `get_task_context`, `read_room`, `post_room_message`, `send_task_message`, `wait_for_task_events`, `update_task`, `post_artifact`, `update_thread`, `get_mail_identity`, `set_mail_identity`, `set_status`, `list_mailboxes`, `send_mail`, `read_mail`, `wait_for_mail`, `wait_for_activity`, `schedule_message`, `list_schedules`, `cancel_schedule`.
- **Delegation Tools (+12 when delegation is permitted):** `get_execution_inventory`, `list_workspace_leases`, `land_workspace_lease`, `submit_tasks`, `delegate_task`, `unblock_task`, `reopen_task`, `spawn_instance`, `get_instance`, `reconfigure_instance`, `renew_instance`, `release_instance`.

## Full Daemon Flag Reference (`master`, `slave`, `mcp`)

### `orchestra master`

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

### `orchestra slave`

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

### `orchestra mcp`

| Flag | Environment Variable | Description |
| :--- | :--- | :--- |
| `--endpoint` | `ORCHESTRA_ENDPOINT` | Master HTTP/HTTPS URL (auto-discovered via `connection.json` if omitted) |
| `--token` | `ORCHESTRA_TOKEN` | Shared bearer token override (auto-discovered via `connection.json` if omitted) |
| `--connection-file` | `ORCHESTRA_CONNECTION_FILE` | Local discovery file path (`none` to disable) |
| `--name`, `--host` | `ORCHESTRA_MAIL_NAME`, `ORCHESTRA_MAIL_HOST` | Optional Agent Mail handle and host override (`<name>@<host>`) |
| `--observer` | `ORCHESTRA_OBSERVER` | Connect in read-only observer mode without registering a mailbox, pool handle, lobby presence, or branch announcements |
| `--client-id` | `ORCHESTRA_CLIENT_ID` | Explicit client identifier override (defaults to a hashed harness session ID when available, or a random per-process ID) |
| `--tls-ca`, `--tls-insecure` | `ORCHESTRA_TLS_CA`, `ORCHESTRA_TLS_INSECURE` | Custom CA bundle path or TLS verification skip |
