package mcpbridge

import (
	"context"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	checkpointClientOpenCode         = "opencode"
	checkpointEventSessionContext    = "session.context"
	openCodeMetaSessionIDKey         = "ai.opencode/sessionID"
	defaultOpenCodeSessionIdleWindow = 5 * time.Minute
	maxTrackedOpenCodeSessions       = 256
)

// openCodeSessionState tracks active OpenCode session ownership for a single
// stdio bridge process. OpenCode shares one local MCP bridge per directory
// across sessions and subagents and identifies callers via
// _meta["ai.opencode/sessionID"]. Activity entries expire after idleWindow so
// successive sessions in a long-lived background service recover cleanly.
// Guarded by bridge.mailMutex.
type openCodeSessionState struct {
	nowFunc            func() time.Time
	idleWindow         time.Duration
	checkpointActivity map[string]time.Time
	toolActivity       map[string]time.Time
	subagentSessions   map[string]time.Time
}

func (state *openCodeSessionState) now() time.Time {
	if state.nowFunc != nil {
		return state.nowFunc()
	}
	return time.Now()
}

func (state *openCodeSessionState) window() time.Duration {
	if state.idleWindow > 0 {
		return state.idleWindow
	}
	return defaultOpenCodeSessionIdleWindow
}

func pruneSessionActivityMap(entries map[string]time.Time, cutoff time.Time) {
	for sessionID, lastSeen := range entries {
		if lastSeen.Before(cutoff) {
			delete(entries, sessionID)
		}
	}
	for len(entries) > maxTrackedOpenCodeSessions {
		var oldestID string
		var oldestTime time.Time
		for sessionID, lastSeen := range entries {
			if oldestID == "" || lastSeen.Before(oldestTime) {
				oldestID = sessionID
				oldestTime = lastSeen
			}
		}
		if oldestID == "" {
			break
		}
		delete(entries, oldestID)
	}
}

func (state *openCodeSessionState) pruneLocked(now time.Time) {
	cutoff := now.Add(-state.window())
	pruneSessionActivityMap(state.checkpointActivity, cutoff)
	pruneSessionActivityMap(state.toolActivity, cutoff)
	pruneSessionActivityMap(state.subagentSessions, cutoff)
}

func (state *openCodeSessionState) recordMapEntryLocked(target *map[string]time.Time, sessionID string, now time.Time) {
	if *target == nil {
		*target = map[string]time.Time{}
	}
	(*target)[sessionID] = now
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

func validateOpenCodeInboxCheckpoint(input inboxCheckpointInput, meta mcp.Meta) (isSubagent bool, valid bool) {
	if input.Event != checkpointEventSessionContext {
		return false, false
	}
	if input.SessionID == nil {
		return false, false
	}
	argSessionID := strings.TrimSpace(*input.SessionID)
	if argSessionID == "" || argSessionID != *input.SessionID {
		return false, false
	}
	metaSessionID := openCodeMetaSessionID(meta)
	if metaSessionID == "" || argSessionID != metaSessionID {
		return false, false
	}
	if input.ParentSessionID != nil && strings.TrimSpace(*input.ParentSessionID) != "" {
		return true, true
	}
	return false, true
}

// noteOpenCodeSubagentSession records an OpenCode child session so that
// ordinary Orchestra tool calls from that subagent never steal ownership from
// or trigger ambiguity against its parent session.
func (bridge *Bridge) noteOpenCodeSubagentSession(sessionID string) {
	if sessionID == "" {
		return
	}
	bridge.mailMutex.Lock()
	state := &bridge.openCodeSession
	now := state.now()
	state.pruneLocked(now)
	state.recordMapEntryLocked(&state.subagentSessions, sessionID, now)
	delete(state.toolActivity, sessionID)
	delete(state.checkpointActivity, sessionID)
	bridge.mailMutex.Unlock()
}

// observeOpenCodeToolSession updates active OpenCode session ownership whenever
// an ordinary Orchestra tool call carries _meta["ai.opencode/sessionID"]. It
// returns sessionID when that session is the sole non-subagent OpenCode session
// active on this bridge.
func (bridge *Bridge) observeOpenCodeToolSession(meta mcp.Meta) string {
	sessionID := openCodeMetaSessionID(meta)
	if sessionID == "" {
		return ""
	}

	clearHubHook := false
	soleSessionID := ""
	bridge.mailMutex.Lock()
	state := &bridge.openCodeSession
	now := state.now()
	state.pruneLocked(now)

	if _, isSubagent := state.subagentSessions[sessionID]; isSubagent {
		state.subagentSessions[sessionID] = now
		bridge.mailMutex.Unlock()
		return ""
	}

	hadOtherToolOwner := false
	for existingID := range state.toolActivity {
		if existingID != sessionID {
			hadOtherToolOwner = true
			break
		}
	}
	hadOtherCheckpointOwner := false
	for existingID := range state.checkpointActivity {
		if existingID != sessionID {
			hadOtherCheckpointOwner = true
			break
		}
	}
	hadSelfCheckpoint := false
	if _, ok := state.checkpointActivity[sessionID]; ok {
		hadSelfCheckpoint = true
	}

	state.recordMapEntryLocked(&state.toolActivity, sessionID, now)
	if !hadOtherToolOwner && !hadOtherCheckpointOwner {
		soleSessionID = sessionID
	}

	// Retract any hook claim when multiple active sessions share Orchestra tools,
	// or when an uncommitted checkpoint owner loses exclusive ownership to a
	// different session that has not yet checkpointed itself.
	if hadOtherToolOwner || (hadOtherCheckpointOwner && !hadSelfCheckpoint) {
		if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
			bridge.mailRegistration.CheckpointHook = false
			clearHubHook = true
		}
	}
	bridge.mailMutex.Unlock()

	if clearHubHook {
		go bridge.clearOpenCodeCheckpointHook()
	}
	return soleSessionID
}

// authorizeOpenCodeCheckpointSession enforces single-session checkpoint
// ownership within the active idle window on a shared OpenCode bridge.
func (bridge *Bridge) authorizeOpenCodeCheckpointSession(sessionID string) (allowed bool, clearHubHook bool) {
	if sessionID == "" {
		return false, false
	}

	bridge.mailMutex.Lock()
	defer bridge.mailMutex.Unlock()

	state := &bridge.openCodeSession
	now := state.now()
	state.pruneLocked(now)

	if _, isSubagent := state.subagentSessions[sessionID]; isSubagent {
		state.subagentSessions[sessionID] = now
		return false, false
	}

	if len(state.toolActivity) > 1 {
		state.recordMapEntryLocked(&state.checkpointActivity, sessionID, now)
		if bridge.mailRegistration.CheckpointHook || (bridge.mailbox != nil && bridge.mailbox.CheckpointHook) {
			bridge.mailRegistration.CheckpointHook = false
			return false, true
		}
		return false, false
	}

	if len(state.toolActivity) == 1 {
		if _, ownsTool := state.toolActivity[sessionID]; ownsTool {
			// Refresh toolActivity so an active Orchestra session doing a long
			// stretch of non-Orchestra tool calls retains sole ownership.
			state.toolActivity[sessionID] = now
			state.recordMapEntryLocked(&state.checkpointActivity, sessionID, now)
			return true, false
		}
		// Another active top-level session exclusively owns Orchestra tools:
		// deny checkpoints to this session without retracting the owner's hook.
		return false, false
	}

	// No active Orchestra tool caller yet: allow only when this session is the
	// sole active top-level checkpoint session within the idle window.
	state.recordMapEntryLocked(&state.checkpointActivity, sessionID, now)
	if len(state.checkpointActivity) == 1 {
		return true, false
	}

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
	now := state.now()
	state.pruneLocked(now)

	if _, isSubagent := state.subagentSessions[sessionID]; isSubagent {
		return false
	}
	if len(state.toolActivity) > 1 {
		return false
	}
	if len(state.toolActivity) == 1 {
		_, ownsTool := state.toolActivity[sessionID]
		return ownsTool
	}
	if len(state.checkpointActivity) != 1 {
		return false
	}
	_, ownsCheckpoint := state.checkpointActivity[sessionID]
	return ownsCheckpoint
}

func (bridge *Bridge) clearOpenCodeCheckpointHook() {
	if !bridge.isConnected() {
		return
	}
	clearContext, cancel := context.WithTimeout(context.Background(), checkpointWriteTimeout)
	defer cancel()
	if !bridge.acquireIdentifySlot(clearContext) {
		return
	}
	defer bridge.releaseIdentifySlot()

	bridge.mailMutex.Lock()
	if bridge.mailRegistration.CheckpointHook {
		bridge.mailMutex.Unlock()
		return
	}
	registration := bridge.mailRegistration
	registration.CheckpointHook = false
	bridge.mailMutex.Unlock()

	bridge.identifyMailboxWithRegistrationLocked(clearContext, registration)
}
