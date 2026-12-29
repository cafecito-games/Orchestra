# Repository Guidelines

Orchestra is one Go binary that coordinates coding agents across machines. `orchestra master` is the hub, `orchestra relay` is a hub without workers, `orchestra slave` runs agents on a worker machine, and `orchestra mcp` connects a coding agent to the hub. See [docs/concepts.md](docs/concepts.md) for the architecture.

## Commands

You need Go 1.27+, golangci-lint v2 and [Task](https://taskfile.dev/). Changes to `web/` also need Node.js and npm.

| Command | Use it to |
| :--- | :--- |
| `go test -race ./internal/store/...` | Test one package while you work |
| `task fmt` | Format Go code |
| `task lint` | Check formatting, `go.mod` tidiness, `go vet`, `go fix`, golangci-lint and whitespace |
| `task unit:test` | Run all unit tests with the race detector |
| `task system:test` | Run the multi-process tests (takes a few minutes) |
| `task test` | Run the unit and system tests |
| `task build` | Build `bin/orchestra` |
| `task web:build` | Rebuild the web console into `internal/webui/static/` |
| `task run:master -- --help` | Run the hub from source, with flags after `--` |
| `task ci` | Run lint, all tests, the web build and every release build |

Before opening a pull request, run `task lint` and `task test`. Use `task ci` for changes that affect releases.

## Where things live

`cmd/orchestra` is a thin entry point. The code is in `internal/`:

| Area | Packages |
| :--- | :--- |
| Hub | `orchestrator` (scheduling, tasks, rooms, mail, HTTP API), `store` (SQLite persistence) |
| Shared types | `protocol` (domain types, wire messages, tool names, redaction) |
| Workers | `slave` (hub connection), `harness` (runs each coding agent), `workspace` (Git worktrees and leases), `mcpserver` (tools offered to a running agent) |
| Agent protocol | `acp` (client), `acpadapter` (pinned adapters), `antigravityacp` (built-in Antigravity bridge) |
| Agent connection | `mcpbridge` (`orchestra mcp`), `subscriptions` (contract watches) |
| Command line and setup | `cli`, `localstate` (config, discovery and agent config files), `service` (systemd and launchd), `setup`, `readiness`, `selfupdate` |
| Security and logging | `tailscaleauth`, `safepath`, `activitylog` |
| Web console | `webui` (embeds the build), with React source in `web/` |

User guides are in `docs/`, and the skill that teaches agents to use Orchestra is in `skills/orchestra/`.

## Changes that touch several places

- **MCP tools:** hub and worker tool names are listed in `internal/protocol/wire.go`. Add the definition and handler in `internal/orchestrator/`, and in `internal/mcpserver/tools.go` if workers get the tool. Decide whether relay mode should offer it. Update the tool lists and counts in `docs/reference.md`.
- **Stored records:** a new collection in `internal/store/` needs a name, a map in `State`, and code to initialize, save and load it. Data written by earlier releases must still load.
- **Wire messages:** hubs, workers and bridges can run different versions. Add optional fields, and advertise new hub features with a `ServerCapability` constant so older peers keep working.
- **Web console:** edit `web/`, run `task web:build`, and commit the output with the source. CI fails if they differ. Never edit `internal/webui/static/` by hand.
- **Flags, commands and visible behavior:** update the matching guide in `docs/`. Keep the README short. Update `skills/orchestra/` if agents should act differently.

## Code style

- Follow standard Go conventions and keep `task lint` clean.
- Use full words in names, such as `position` rather than `pos`. Common short forms such as `id` are fine.
- Use comments to explain why, or to document an API. Leave out task numbers, progress notes and mentions of AI.
- Keep packages small and focused. `protocol` and `store` must not import the hub or worker packages.
- Put platform-specific code in suffixed files such as `process_unix.go` or `lock_other.go`.
- Start processes with `exec.CommandContext` and an argument list. Never go through a shell.

## Tests

- Unit tests sit beside the code. Name them `TestFeature` or `TestFeature_Scenario`, and use a table when cases share behavior.
- Use testify: `require` for setup and errors, `assert` for value checks.
- Add a regression test for changes to concurrency, persistence, transport, process lifecycle or authentication.
- **Don't wait on real time.** For timers and timeouts, use `testing/synctest` with an in-memory server from `httptest.NewTestServer`. In `internal/orchestrator`, use the `newInMemoryServer` helper. `synctest.Sleep` moves the fake clock, and `synctest.Wait` lets goroutines settle.
- A `synctest` test can't call `t.Run` inside the bubble or wait on a held mutex, and shouldn't use real sockets or processes. For those, poll with `require.Eventually` rather than sleeping.
- The macOS temporary directory is behind a symlink. Resolve paths with `filepath.EvalSymlinks` before comparing them.
- Multi-process tests are in `internal/systemtest/` behind the `system` build tag. They run a scripted fake agent from `fakeharness/`, never a real one.

## Security

- Never commit tokens, credentials, `.env` files, TLS keys or runtime data.
- Vendor credentials stay on worker machines and never reach the hub.
- Keep authentication on every endpoint that returns data, and compare tokens in constant time.
- Redact secrets before storing, logging or returning agent output.
- Keep workspace paths inside the configured roots, with symlinks resolved first.

## Commits and pull requests

- Work on a branch. Write a short, imperative, sentence-style subject that describes the outcome, such as `Make sent mail pageable with a per-sender sequence`.
- Keep each commit focused.
- In the pull request, explain why the change is needed and what behaves differently. Link related issues and list the commands you ran.
- Call out protocol, security and compatibility effects. Include output or screenshots only when they show something the operator would see.
