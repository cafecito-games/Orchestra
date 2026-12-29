# Operator CLI and web console

Every inspection and control command auto-discovers `~/.local/share/orchestra/connection.json` when omitted, supports `ORCHESTRA_ENDPOINT` and `ORCHESTRA_TOKEN` overrides, and accepts `--json` for scripting.

## Commands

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

## Operator Web Console

`orchestra master` also serves a browser console at its root URL (e.g. `http://127.0.0.1:8787/`, or your master's endpoint). Open it, paste the master's bearer token on the login screen (not needed with `--auth tailscale`, where the console signs you in by your device's Tailscale identity), and inspect the fleet visually: the **Lobby** view (live member roster, channel/kind feed with inline join/leave presence, and operator composer), cluster metrics, worker nodes with their harnesses and capabilities, coordination threads and task DAGs, resident instances, and agent mail. You can also approve or reject pending permission requests and cancel active runs directly from the UI. `orchestra relay` serves the same console with **Lobby** as the landing view alongside the global **Mail** traffic feed and mailbox directory.

The console is a React single-page application (Vite + TypeScript) compiled to static assets that are embedded into the binary via `go:embed`, so it adds no runtime dependencies. The frontend source lives in `web/`, and its committed build output is embedded under `internal/webui/static`. After editing the frontend, regenerate it with `task web:build` (the `ci` pipeline runs this step too). The console shell is unauthenticated markup with no cluster data; everything it shows is served through the existing bearer-authenticated REST API.
