package mcpbridge

import (
	"context"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	checkpointClientOpenCode      = "opencode"
	checkpointEventSessionContext = "session.context"
	openCodeMetaSessionIDKey      = "ai.opencode/sessionID"
)

// openCodeSessionState tracks OpenCode session ownership for a single stdio
// bridge process. OpenCode shares one local MCP bridge per directory across
// sessions and subagents and identifies the caller via
// _meta["ai.opencode/sessionID"]. Guarded by bridge.mailMutex.
type openCodeSessionState struct {
	checkpointOwner string
	toolOwner       string
	ambiguous       bool
}

func openCodeMetaSessionID(meta mcp.Meta) string {
	if len(meta) == 0 {
		return ""
	}
	raw, ok := meta[openCodeMetaSessionIDKey].(string)
	if !ok {
		return ""
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw {
		return ""
	}
	return trimmed
}

func validateOpenCodeInboxCheckpoint(input inboxCheckpointInput, meta mcp.Meta) bool {
	if input.Event != checkpointEventSessionContext {
		return false
	}
	if input.SessionID == nil {
		return false
	}
	argSessionID := strings.TrimSpace(*input.SessionID)
	if argSessionID == "" || argSessionID != *input.SessionID {
		return false
	}
	metaSessionID := openCodeMetaSessionID(meta)
	if metaSessionID == "" {
		return false
	}
	return argSessionID == metaSessionID
}

// observeOpenCodeToolSession updates OpenCode session ownership whenever an
// ordinary Orchestra tool call carries _meta["ai.opencode/sessionID"].
func (bridge *Bridge) observeOpenCodeToolSession(meta mcp.Meta) {
	sessionID := openCodeMetaSessionID(meta)
	if sessionID == "" {
		return
	}

	clearHubHook := false
	bridge.mailMutex.Lock()
	state := &bridge.openCodeSession
	switch {
	case state.toolOwner == "":
		state.toolOwner = sessionID
		// If another session previously bound uncommitted checkpoints or caused
		// checkpoint-only ambiguity, transfer exclusive ownership to the sole
		// session actively using Orchestra tools and clear any hook claim made
		// on behalf of the other session until this owner checkpoints itself.
		if state.checkpointOwner != "" && state.checkpointOwner != sessionID {
			state.checkpointOwner = ""
			if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
				bridge.mailRegistration.CheckpointHook = false
				clearHubHook = true
			}
		}
		state.ambiguous = false
	case state.toolOwner != sessionID:
		// Multiple OpenCode sessions are actively using the same Orchestra
		// mailbox on one bridge process; fail closed for checkpoints.
		state.ambiguous = true
		if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
			bridge.mailRegistration.CheckpointHook = false
			clearHubHook = true
		}
	}
	bridge.mailMutex.Unlock()

	if clearHubHook {
		go bridge.clearOpenCodeCheckpointHook()
	}
}

// authorizeOpenCodeCheckpointSession enforces single-session checkpoint
// ownership on a shared OpenCode bridge. Returns allowed=false whenever another
// session owns the mailbox or multiple uncommitted sessions share the bridge.
func (bridge *Bridge) authorizeOpenCodeCheckpointSession(sessionID string) (allowed bool, clearHubHook bool) {
	if sessionID == "" {
		return false, false
	}

	bridge.mailMutex.Lock()
	defer bridge.mailMutex.Unlock()

	state := &bridge.openCodeSession
	if state.ambiguous {
		if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
			bridge.mailRegistration.CheckpointHook = false
			return false, true
		}
		return false, false
	}
	if state.toolOwner != "" {
		return state.toolOwner == sessionID, false
	}
	if state.checkpointOwner == "" {
		state.checkpointOwner = sessionID
		return true, false
	}
	if state.checkpointOwner == sessionID {
		return true, false
	}

	// Two distinct top-level sessions are calling inbox_checkpoint on the same
	// bridge while neither has exclusively claimed the mailbox via an Orchestra
	// tool call: fail closed and retract tool_hook mode.
	state.ambiguous = true
	if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
		bridge.mailRegistration.CheckpointHook = false
		return false, true
	}
	return false, false
}

// isOpenCodeCheckpointSessionAllowedLocked verifies that sessionID still owns
// checkpoints on this bridge. Callers must hold bridge.mailMutex.
func (bridge *Bridge) isOpenCodeCheckpointSessionAllowedLocked(sessionID string) bool {
	if sessionID == "" {
		return false
	}
	state := &bridge.openCodeSession
	if state.ambiguous {
		return false
	}
	if state.toolOwner != "" {
		return state.toolOwner == sessionID
	}
	return state.checkpointOwner == sessionID
}

func (bridge *Bridge) clearOpenCodeCheckpointHook() {
	if !bridge.isConnected() {
		return
	}
	bridge.mailMutex.Lock()
	if bridge.mailRegistration.CheckpointHook {
		bridge.mailMutex.Unlock()
		return
	}
	registration := bridge.mailRegistration
	registration.CheckpointHook = false
	bridge.mailMutex.Unlock()

	clearContext, cancel := context.WithTimeout(context.Background(), checkpointWriteTimeout)
	defer cancel()
	bridge.identifyMailboxWithRegistration(clearContext, registration)
}
