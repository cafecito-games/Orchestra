# Running on multiple machines

Orchestra is designed around **Tailscale** (or any private WireGuard network): `orchestra master` runs on your main workstation or home server, and remote `orchestra slave` daemons dial outbound to `/control-agent`—so workers never need inbound firewall ports.

## Cross-Compile for Your Fleet

```bash
# Produces darwin/arm64, darwin/amd64, linux/arm64, and linux/amd64 binaries in ./dist/
task build:all
```

Copy the matching binary to `/usr/local/bin/orchestra` or `~/.local/bin/orchestra` on each worker machine.

## Start `orchestra master` on Tailscale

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

## Optional: Enable End-to-End TLS (`https://` & `wss://`)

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

## Check Readiness & Start `orchestra slave`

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

## Zero-Flag Startup with `~/.orchestra/config.toml`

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
