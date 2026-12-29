# Harnesses and adapters

Which coding agents Orchestra can run on a worker, and how to set up their adapters.

## Supported Harnesses at a Glance

| Harness ID | CLI Binary | Default Transport | Zero-Download Ready? | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `claude-cli` | `claude` | `acp-v1` (with adapter) or `native-cli` | Yes (`native-cli`) | Auto-discovers `claude-agent-acp` on `PATH`; pass `--claude-acp-auth-mode local-subscription\|api` to enable `acp-v1`. |
| `codex-cli` | `codex` | `acp-v1` (with adapter) or `native-cli` | Yes (`native-cli`) | Auto-discovers `codex-acp` on `PATH` (Homebrew/Linuxbrew/npm) for stateful ACP sessions. |
| `opencode-cli` | `opencode` | `acp-v1` (built-in) | **Yes (`acp-v1`)** | Built-in ACP server with full `provider/model` pass-through (e.g., GLM + DeepSeek concurrently). |
| `antigravity-cli` | `agy` | `acp-v1` (built-in bridge) | **Yes (`acp-v1`)** | Uses Orchestra's built-in Go bridge (`orchestra acp-bridge antigravity`) automatically whenever `agy` is on `PATH`. |

### Installing ACP Adapters for Codex & Claude (`codex-acp` & `claude-agent-acp`)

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

## Optional: Checksum-Pinned ACP Adapters (`orchestra setup` or `--acp-adapter`)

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

## Running Multiple Models Concurrently with OpenCode (GLM, DeepSeek, etc.)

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

## Defining Reusable Project Readiness Profiles (`--project-profiles`)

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
