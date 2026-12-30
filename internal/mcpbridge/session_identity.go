package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/coder/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

var errBridgeSessionSuperseded = errors.New("bridge session was superseded by a resumed connection")

func isSessionSupersededWebSocketError(err error) bool {
	return isPolicyViolationWebSocketError(err, protocol.WebSocketCloseReasonSessionSuperseded)
}

func isSessionOwnerMismatchWebSocketError(err error) bool {
	return isPolicyViolationWebSocketError(err, protocol.WebSocketCloseReasonSessionOwnerMismatch)
}

func isPolicyViolationWebSocketError(err error, reason string) bool {
	return err != nil &&
		websocket.CloseStatus(err) == websocket.StatusPolicyViolation &&
		strings.Contains(err.Error(), reason)
}

func (bridge *Bridge) markSessionSuperseded() {
	bridge.sessionSuperseded.Store(true)
	bridge.connectionMutex.Lock()
	if bridge.connection == nil {
		select {
		case <-bridge.connected:
		default:
			close(bridge.connected)
		}
	}
	bridge.connectionMutex.Unlock()
}

const (
	antigravityMetaConversationKey       = "antigravity.google/conversation_id"
	antigravityMetaParentConversationKey = "antigravity.google/parent_conversation_id"
	codexMetaThreadIDKey                 = "threadId"
)

func (bridge *Bridge) currentClientID() string {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.currentClientIDLocked()
}

func (bridge *Bridge) currentClientIDLocked() string {
	if bridge.clientID != "" {
		return bridge.clientID
	}
	return bridge.configuration.ClientID
}

func (bridge *Bridge) needsClientIDIdentify() bool {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.needsClientIDIdentifyLocked()
}

func (bridge *Bridge) needsClientIDIdentifyLocked() bool {
	if bridge.configuration.Observer || !bridge.hubSupportsSessionIdentity {
		return false
	}
	clientID := bridge.currentClientIDLocked()
	if bridge.mailbox == nil ||
		clientID == "" ||
		bridge.mailbox.ClientID == "" ||
		bridge.mailbox.ClientID == clientID {
		return false
	}
	return bridge.clientIDIdentifyAttemptedFor != clientID
}

func (bridge *Bridge) noteClientIDIdentifySent(sentClientID string) {
	if sentClientID == "" {
		return
	}
	bridge.mailMutex.Lock()
	if bridge.hubSupportsSessionIdentity && bridge.mailbox != nil && bridge.mailbox.ClientID != sentClientID {
		bridge.clientIDIdentifyAttemptedFor = sentClientID
	}
	bridge.mailMutex.Unlock()
}

func (bridge *Bridge) effectiveHarnessSlug() string {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return protocol.NormalizeHarnessMailSlug(bridge.mailRegistration.Harness)
}

func (bridge *Bridge) isCodexSubagentSeen() bool {
	bridge.connectGateMutex.Lock()
	defer bridge.connectGateMutex.Unlock()
	return bridge.codexSubagentSeen
}

func (bridge *Bridge) isAntigravityMultiRoot() bool {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.antigravityMultiRoot
}

// latchHarnessSessionID derives a hashed client ID from a verified single-session
// harness identifier when no explicit client ID was configured. Once latched to
// one session, observing a second distinct session on the same shared bridge
// marks the bridge ambiguous and leaves the first session's client ID intact.
func (bridge *Bridge) latchHarnessSessionID(harness string, rawSessionID string) bool {
	if bridge.configuration.Observer {
		return false
	}
	normalizedHarness := protocol.NormalizeHarnessMailSlug(harness)
	sanitizedSessionID, validSession := protocol.SanitizeHarnessSessionID(rawSessionID)
	if !validSession {
		return false
	}
	derivedClientID, validDerived := protocol.DeriveHarnessSessionClientID(normalizedHarness, sanitizedSessionID)
	if !validDerived {
		return false
	}

	bridge.mailMutex.Lock()
	defer bridge.mailMutex.Unlock()
	if !bridge.clientIDProvisional || bridge.sessionIdentityAmbiguous {
		return false
	}
	if bridge.latchedSessionKey != "" {
		if bridge.latchedSessionHarness == normalizedHarness && bridge.latchedSessionKey == sanitizedSessionID {
			return false
		}
		bridge.sessionIdentityAmbiguous = true
		return false
	}
	bridge.latchedSessionHarness = normalizedHarness
	bridge.latchedSessionKey = sanitizedSessionID
	changed := bridge.currentClientIDLocked() != derivedClientID
	bridge.clientID = derivedClientID
	return changed
}

func (bridge *Bridge) rebindHarnessSessionIdentity(
	operationContext context.Context,
	harness string,
	rawSessionID string,
) {
	if bridge.configuration.Observer {
		return
	}
	_ = bridge.latchHarnessSessionID(harness, rawSessionID)
	if bridge.needsClientIDIdentify() && bridge.isConnected() {
		bridge.identifyMailbox(operationContext)
	}
}

func (bridge *Bridge) observeToolCallSessionIdentity(operationContext context.Context, meta mcp.Meta) {
	if bridge.configuration.Observer {
		return
	}
	if soleOpenCodeSessionID := bridge.observeOpenCodeToolSession(meta); soleOpenCodeSessionID != "" {
		bridge.rebindHarnessSessionIdentity(operationContext, "opencode", soleOpenCodeSessionID)
	}

	bridge.noteAntigravityToolMeta(meta)
	if len(meta) > 0 {
		conversationID, _ := meta[antigravityMetaConversationKey].(string)
		rootConversationID, _ := meta[antigravityMetaRootConversationKey].(string)
		parentConversationID, _ := meta[antigravityMetaParentConversationKey].(string)
		conversationID = strings.TrimSpace(conversationID)
		rootConversationID = strings.TrimSpace(rootConversationID)
		parentConversationID = strings.TrimSpace(parentConversationID)
		if conversationID != "" &&
			rootConversationID != "" &&
			conversationID == rootConversationID &&
			parentConversationID == "" &&
			!bridge.isAntigravityMultiRoot() {
			bridge.rebindHarnessSessionIdentity(operationContext, "antigravity", rootConversationID)
		}
	}

	if len(meta) > 0 && !bridge.isCodexSubagentSeen() && bridge.effectiveHarnessSlug() == "codex" {
		if threadID, ok := meta[codexMetaThreadIDKey].(string); ok && strings.TrimSpace(threadID) != "" {
			bridge.rebindHarnessSessionIdentity(operationContext, "codex", threadID)
		}
	}
}

func (bridge *Bridge) observeCheckpointSessionIdentity(
	client string,
	rawArguments json.RawMessage,
	meta mcp.Meta,
) {
	switch client {
	case checkpointClientCodex:
		if threadID, ok := meta[codexMetaThreadIDKey].(string); ok {
			bridge.latchHarnessSessionID("codex", threadID)
		}
	case checkpointClientClaude:
		var input inboxCheckpointInput
		if len(rawArguments) > 0 && json.Unmarshal(rawArguments, &input) == nil {
			if input.AgentID != nil && *input.AgentID == "" && input.SessionID != nil {
				bridge.latchHarnessSessionID("claude", *input.SessionID)
			}
		}
	case checkpointClientOpenCode:
		if sessionID := openCodeMetaSessionID(meta); sessionID != "" {
			bridge.latchHarnessSessionID("opencode", sessionID)
		}
	}
}

func (bridge *Bridge) observeClaudeStatusSessionIdentity(operationContext context.Context, sessionID string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	bridge.rebindHarnessSessionIdentity(operationContext, "claude", sessionID)
}
