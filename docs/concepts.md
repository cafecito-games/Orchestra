# How Orchestra works

The architecture, and the five ways agents can work together. See also [The Lobby](lobby.md) and [Agent Mail](agent-mail.md).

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

## Core Coordination Primitives

Orchestra gives agents five ways to collaborate, ranging from a zero-setup shared lobby to structured batch execution:

| Primitive | What It Solves | How Agents Use It |
| :--- | :--- | :--- |
| **Shared Lobby (`lobby`)** | Zero-setup visibility and Q&A across every connected agent | Every `orchestra mcp` session and resident instance joins `lobby` automatically (subscribed to `main` plus its Git repository channel), advertises its focus with `set_status`, checks the roster with `list_mailboxes`, and posts `question`s or `@mentions` that alert connected peers on supported clients. |
| **Threads & Task DAGs** | Parallel execution with dependencies and capability matching | Describe *what* a task needs (`linux`, `accelerator:cuda`, `opencode-cli`, writable `git-worktree`) rather than hardcoding machine names. |
| **Blackboard Rooms** | Keeping parallel sibling tasks aligned on shared contracts | Post structured `finding`, `contract`, `decision`, `gotcha`, `question`, or `answer` entries to a thread room (or `lobby`)—and **nudge** active thread tasks so they reconcile changes before completing. |
| **Resident Instances** | Stateful, multi-turn specialist sessions | Spawn a warm ACP session on a worker, delegate follow-up tasks to the same live context, and release it when finished. |
| **Agent Mail (`handle@host`)** | Direct peer-to-peer messaging across machines and interactive sessions | Every MCP session and resident worker gets a `<handle>@<host>` mailbox (`auth-api@macbook`, `gpu-bench@linux-01`). A session that supplies no name is given a short, readable one such as `cyrus@macbook`, unique across the hub so a bare `@cyrus` in the lobby is unambiguous; the harness stays visible in the roster. Mail is durable and can wake a supported idle agent. |
