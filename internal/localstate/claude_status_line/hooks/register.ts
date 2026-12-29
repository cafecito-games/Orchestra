import type { EngineInterface, Register } from 'claude-code'

import { ORCHESTRA_BINARY } from './command'

const REFRESH_INTERVAL_MILLISECONDS = 15_000
// The MCP server connects shortly after the session starts.
const STARTUP_REFRESH_MILLISECONDS = [0, 2_000, 5_000]
const COMMAND_TIMEOUT_MILLISECONDS = 5_000

let isRefreshing = false
let isRefreshQueued = false

export const register: Register = on => {
  on('session.start', async ($, e, next) => {
    const started = await next(e)
    if (e.isInteractive) {
      $.clock.every(REFRESH_INTERVAL_MILLISECONDS, () => void refresh($))
      for (const delay of STARTUP_REFRESH_MILLISECONDS) {
        $.clock.after(delay, () => void refresh($))
      }
    }
    return started
  })

  on('tool.call', { tool: /^mcp__orchestra__/ }, async ($, e, next) => {
    const result = await next(e)
    void refresh($)
    return result
  })
}

async function refresh($: EngineInterface): Promise<void> {
  if (isRefreshing) {
    isRefreshQueued = true
    return
  }
  isRefreshing = true
  try {
    do {
      isRefreshQueued = false
      $.ui.status(await readStatusLine($))
    } while (isRefreshQueued)
  } finally {
    isRefreshing = false
  }
}

// This runs a command instead of calling an Orchestra MCP tool: a tool call
// would trigger the user's tool hooks, and the Orchestra checkpoint hook among
// them would consume unread hints meant for the agent.
async function readStatusLine($: EngineInterface): Promise<string | undefined> {
  try {
    const sessionId = (await $.session.id().catch(() => '')).trim()
    const options = sessionId
      ? { timeoutMs: COMMAND_TIMEOUT_MILLISECONDS, stdin: JSON.stringify({ session_id: sessionId }) }
      : { timeoutMs: COMMAND_TIMEOUT_MILLISECONDS }
    const { exitCode, stdout } = await $.process.run([ORCHESTRA_BINARY, 'mcp', 'statusline', 'claude'], options)
    return exitCode === 0 ? stdout.trim() || undefined : undefined
  } catch {
    return undefined
  }
}
