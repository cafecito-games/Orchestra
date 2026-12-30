package mcpbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const (
	checkpointClientCodex       = "codex"
	checkpointClientClaude      = "claude"
	checkpointEventPostToolUse  = "PostToolUse"
	checkpointEventPostToolFail = "PostToolUseFailure"
	checkpointWriteTimeout      = 2 * time.Second
)

type inboxCheckpointInput struct {
	Client          string  `json:"client"`
	Event           string  `json:"event"`
	SessionID       *string `json:"sessionId"`
	AgentID         *string `json:"agentId"`
	ParentSessionID *string `json:"parentSessionId"`
}

type checkpointHookResponse struct {
	HookSpecificOutput checkpointHookSpecificOutput `json:"hookSpecificOutput"`
}

type checkpointHookSpecificOutput struct {
	HookEventName     string `json:"hookEventName"`
	AdditionalContext string `json:"additionalContext"`
}

type renderedCheckpointHint struct {
	text               string
	mailboxID          string
	mailSequence       int64
	lobbySequence      int64
	nextMailCursor     int64
	nextLobbyCursor    int64
	advanceMailCursor  bool
	advanceLobbyCursor bool
}

func emptyCheckpointToolResult() *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: ""}},
	}
}

func inboxCheckpointTool() *mcp.Tool {
	return &mcp.Tool{
		Name:        "inbox_checkpoint",
		Description: "Internal hook checkpoint for Codex, Claude Code, and OpenCode tool hooks/plugins. Returns unread mail or targeted lobby hint JSON when pending, or empty text otherwise.",
		InputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"required":             []string{"client", "event"},
			"properties": map[string]any{
				"client":          map[string]any{"type": "string", "enum": []string{checkpointClientCodex, checkpointClientClaude, checkpointClientOpenCode}},
				"event":           map[string]any{"type": "string", "enum": []string{checkpointEventPostToolUse, checkpointEventPostToolFail, checkpointEventSessionContext}},
				"sessionId":       map[string]any{"type": "string"},
				"agentId":         map[string]any{"type": "string"},
				"parentSessionId": map[string]any{"type": "string"},
			},
		},
	}
}

func (bridge *Bridge) addInboxCheckpointTool(protocolServer *mcp.Server) {
	protocolServer.AddTool(inboxCheckpointTool(), bridge.handleInboxCheckpoint)
}

func validateInboxCheckpointCall(rawArguments json.RawMessage, meta mcp.Meta) (client string, event string, isSubagent bool, valid bool) {
	var input inboxCheckpointInput
	if len(rawArguments) == 0 || json.Unmarshal(rawArguments, &input) != nil {
		return "", "", false, false
	}
	switch input.Client {
	case checkpointClientCodex:
		if input.Event != checkpointEventPostToolUse {
			return "", "", false, false
		}
		if input.SessionID == nil || strings.TrimSpace(*input.SessionID) == "" {
			return "", "", false, false
		}
		threadID, ok := meta["threadId"].(string)
		if !ok || strings.TrimSpace(threadID) == "" {
			return "", "", false, false
		}
		if *input.SessionID != threadID {
			return checkpointClientCodex, input.Event, true, true
		}
		return checkpointClientCodex, input.Event, false, true
	case checkpointClientClaude:
		if input.Event != checkpointEventPostToolUse && input.Event != checkpointEventPostToolFail {
			return "", "", false, false
		}
		if input.AgentID == nil {
			return "", "", false, false
		}
		if *input.AgentID != "" {
			return checkpointClientClaude, input.Event, true, true
		}
		return checkpointClientClaude, input.Event, false, true
	case checkpointClientOpenCode:
		isSubagent, valid := validateOpenCodeInboxCheckpoint(input, meta)
		if !valid {
			return "", "", false, false
		}
		return checkpointClientOpenCode, input.Event, isSubagent, true
	default:
		return "", "", false, false
	}
}

func (bridge *Bridge) checkpointTimeout() time.Duration {
	if bridge.inboxCheckpointTimeout > 0 {
		return bridge.inboxCheckpointTimeout
	}
	return defaultInboxCheckpointTimeout
}

func (bridge *Bridge) handleInboxCheckpoint(operationContext context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if bridge.configuration.Observer || request == nil || request.Params == nil || operationContext.Err() != nil {
		return emptyCheckpointToolResult(), nil
	}
	client, event, isSubagent, valid := validateInboxCheckpointCall(request.Params.Arguments, request.Params.Meta)
	if !valid {
		return emptyCheckpointToolResult(), nil
	}
	if isSubagent {
		switch client {
		case checkpointClientCodex:
			bridge.noteCodexSubagentCheckpoint()
		case checkpointClientOpenCode:
			bridge.noteOpenCodeSubagentSession(openCodeMetaSessionID(request.Params.Meta))
		}
		return emptyCheckpointToolResult(), nil
	}

	var isAllowedLocked func() bool
	var onRetract func(protocol.ClientMailRegistration)
	if client == checkpointClientOpenCode {
		openCodeSessionID := openCodeMetaSessionID(request.Params.Meta)
		allowed, clearHubHook := bridge.authorizeOpenCodeCheckpointSession(openCodeSessionID)
		if clearHubHook {
			go bridge.clearOpenCodeCheckpointHook()
		}
		if !allowed {
			return emptyCheckpointToolResult(), nil
		}
		bridge.observeCheckpointSessionIdentity(client, request.Params.Arguments, request.Params.Meta)
		isAllowedLocked = func() bool {
			return bridge.isOpenCodeCheckpointSessionAllowedLocked(openCodeSessionID)
		}
		onRetract = func(protocol.ClientMailRegistration) {
			go bridge.clearOpenCodeCheckpointHook()
		}
	} else {
		bridge.observeCheckpointSessionIdentity(client, request.Params.Arguments, request.Params.Meta)
	}

	formatted, ok := bridge.evaluateCheckpointHook(operationContext, isAllowedLocked, onRetract, func(text string) (string, bool) {
		encoded, marshalErr := json.Marshal(checkpointHookResponse{
			HookSpecificOutput: checkpointHookSpecificOutput{
				HookEventName:     event,
				AdditionalContext: text,
			},
		})
		if marshalErr != nil {
			return "", false
		}
		return string(encoded), true
	})
	if !ok {
		return emptyCheckpointToolResult(), nil
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: formatted}},
	}, nil
}

// evaluateCheckpointHook runs the shared checkpoint-hook contract used by MCP
// tool hooks/plugins (Codex, Claude Code, OpenCode) and local bridge hook IPC
// (Antigravity).
func (bridge *Bridge) evaluateCheckpointHook(
	operationContext context.Context,
	isAllowedLocked func() bool,
	onRetract func(protocol.ClientMailRegistration),
	formatHint func(text string) (string, bool),
) (string, bool) {
	if bridge.configuration.Observer || operationContext.Err() != nil {
		return "", false
	}

	bridge.releaseHubConnectGate()

	checkpointContext, cancelCheckpoint := context.WithTimeout(operationContext, bridge.checkpointTimeout())
	defer cancelCheckpoint()

	connection, connectErr := bridge.awaitConnection(checkpointContext)
	if connectErr != nil || checkpointContext.Err() != nil {
		return "", false
	}

	if !bridge.acquireIdentifySlot(checkpointContext) {
		return "", false
	}
	identifySlotHeld := true
	releaseSlot := func() {
		if identifySlotHeld {
			identifySlotHeld = false
			bridge.releaseIdentifySlot()
		}
	}
	defer releaseSlot()

	bridge.mailMutex.Lock()
	if isAllowedLocked != nil && !isAllowedLocked() {
		bridge.mailMutex.Unlock()
		return "", false
	}
	rebindNeeded := bridge.needsClientIDIdentifyLocked()
	if !bridge.hubSupportsCheckpoint {
		registrationSnapshot := bridge.mailRegistration
		bridge.mailMutex.Unlock()
		if rebindNeeded {
			_ = bridge.identifyMailboxWithRegistrationLocked(checkpointContext, registrationSnapshot)
		}
		return "", false
	}
	needIdentify := bridge.mailbox == nil || !bridge.mailbox.CheckpointHook || !bridge.mailRegistration.CheckpointHook || rebindNeeded
	registrationWithHook := bridge.mailRegistration
	registrationWithHook.CheckpointHook = true
	bridge.mailMutex.Unlock()

	if needIdentify {
		identified := bridge.identifyMailboxWithRegistrationLocked(checkpointContext, registrationWithHook)
		var retractRegistration *protocol.ClientMailRegistration
		bridge.mailMutex.Lock()
		if isAllowedLocked != nil && !isAllowedLocked() {
			bridge.mailRegistration.CheckpointHook = false
			copyReg := bridge.mailRegistration
			retractRegistration = &copyReg
		} else if identified {
			bridge.mailRegistration.CheckpointHook = true
		}
		bridge.mailMutex.Unlock()
		releaseSlot()
		if retractRegistration != nil {
			if onRetract != nil {
				onRetract(*retractRegistration)
			}
			return "", false
		}
		if checkpointContext.Err() != nil || operationContext.Err() != nil {
			return "", false
		}
	} else {
		releaseSlot()
	}

	bridge.mailMutex.Lock()
	if !bridge.hubSupportsCheckpoint || (isAllowedLocked != nil && !isAllowedLocked()) {
		bridge.mailMutex.Unlock()
		return "", false
	}
	pendingGeneration := bridge.checkpointPendingGeneration
	clearedGeneration := bridge.checkpointClearedGeneration
	expectedMailboxID := ""
	if bridge.mailbox != nil {
		expectedMailboxID = bridge.mailbox.ID
	}
	bridge.mailMutex.Unlock()

	if expectedMailboxID == "" || pendingGeneration == clearedGeneration {
		return "", false
	}

	checkpoint, ok := bridge.fetchInboxCheckpoint(checkpointContext, connection)
	if !ok || checkpointContext.Err() != nil || operationContext.Err() != nil {
		return "", false
	}

	// Preview and format before committing cursor or pending generation so a
	// cancellation or formatting failure cannot permanently drop a hint.
	bridge.mailMutex.Lock()
	if isAllowedLocked != nil && !isAllowedLocked() {
		bridge.mailMutex.Unlock()
		return "", false
	}
	currentMailboxID := ""
	if bridge.mailbox != nil {
		currentMailboxID = bridge.mailbox.ID
	}
	if currentMailboxID == "" || currentMailboxID != expectedMailboxID {
		bridge.mailMutex.Unlock()
		return "", false
	}
	if checkpoint != nil && checkpoint.MailboxID != "" && checkpoint.MailboxID != currentMailboxID {
		bridge.mailMutex.Unlock()
		return "", false
	}
	var preview renderedCheckpointHint
	hasPreview := false
	if checkpoint != nil {
		preview, hasPreview = bridge.previewCheckpointHintLocked(*checkpoint, true)
	}
	bridge.mailMutex.Unlock()

	formatted := ""
	if hasPreview {
		var formatOK bool
		formatted, formatOK = formatHint(preview.text)
		if !formatOK {
			return "", false
		}
	}

	if bridge.beforeCommitCheckpoint != nil {
		bridge.beforeCommitCheckpoint()
	}

	bridge.mailMutex.Lock()
	if operationContext.Err() != nil || checkpointContext.Err() != nil {
		bridge.mailMutex.Unlock()
		return "", false
	}
	if isAllowedLocked != nil && !isAllowedLocked() {
		bridge.mailMutex.Unlock()
		return "", false
	}
	currentMailboxID = ""
	if bridge.mailbox != nil {
		currentMailboxID = bridge.mailbox.ID
	}
	if currentMailboxID == "" || currentMailboxID != expectedMailboxID {
		bridge.mailMutex.Unlock()
		return "", false
	}
	if checkpoint != nil && checkpoint.MailboxID != "" && checkpoint.MailboxID != currentMailboxID {
		bridge.mailMutex.Unlock()
		return "", false
	}
	var committed renderedCheckpointHint
	hasCommitted := false
	if checkpoint != nil {
		committed, hasCommitted = bridge.renderCheckpointHintLocked(operationContext, *checkpoint, true)
	}
	if bridge.checkpointPendingGeneration == pendingGeneration {
		bridge.checkpointClearedGeneration = pendingGeneration
	}
	bridge.mailMutex.Unlock()

	if !hasCommitted {
		return "", false
	}
	if committed.text != preview.text || formatted == "" {
		var formatOK bool
		formatted, formatOK = formatHint(committed.text)
		if !formatOK {
			return "", false
		}
	}

	go bridge.reportInboxHint(protocol.InboxHintReport{
		MailboxID:     committed.mailboxID,
		MailSequence:  committed.mailSequence,
		LobbySequence: committed.lobbySequence,
		Via:           protocol.HintViaToolHook,
	})

	return formatted, true
}

func (bridge *Bridge) fetchInboxCheckpoint(operationContext context.Context, connection *websocket.Conn) (*protocol.InboxCheckpoint, bool) {
	if operationContext.Err() != nil {
		return nil, false
	}
	response, ok := bridge.requestFromHub(operationContext, connection, "inbox.checkpoint")
	if !ok {
		return nil, false
	}
	return response.Checkpoint, true
}

// requestFromHub sends an argument-free request of messageType over connection
// and waits for its correlated reply until operationContext ends.
func (bridge *Bridge) requestFromHub(
	operationContext context.Context,
	connection *websocket.Conn,
	messageType string,
) (protocol.OrchestratorServerMessage, bool) {
	requestID := fmt.Sprintf("%s-%d", messageType, bridge.requestSequence.Add(1))
	responseChannel := make(chan protocol.OrchestratorServerMessage, 1)

	bridge.pendingMutex.Lock()
	bridge.pendingCalls[requestID] = responseChannel
	bridge.pendingMutex.Unlock()

	defer func() {
		bridge.pendingMutex.Lock()
		delete(bridge.pendingCalls, requestID)
		bridge.pendingMutex.Unlock()
	}()

	encoded, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:      messageType,
		RequestID: requestID,
		At:        time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return protocol.OrchestratorServerMessage{}, false
	}

	// Decouple WebSocket write context from hook deadline so a short timeout
	// cannot cause coder/websocket to close the shared connection.
	writeContext, cancelWrite := context.WithTimeout(context.Background(), checkpointWriteTimeout)
	writeErr := connection.Write(writeContext, websocket.MessageText, encoded)
	cancelWrite()
	if writeErr != nil {
		return protocol.OrchestratorServerMessage{}, false
	}

	select {
	case response := <-responseChannel:
		if response.Error != nil {
			return protocol.OrchestratorServerMessage{}, false
		}
		return response, true
	case <-operationContext.Done():
		return protocol.OrchestratorServerMessage{}, false
	}
}

func (bridge *Bridge) reportInboxHint(report protocol.InboxHintReport) {
	if report.MailboxID == "" || (report.MailSequence <= 0 && report.LobbySequence <= 0) {
		return
	}
	bridge.mailMutex.RLock()
	supported := bridge.hubSupportsCheckpoint
	bridge.mailMutex.RUnlock()
	if !supported {
		return
	}
	bridge.connectionMutex.Lock()
	connection := bridge.connection
	bridge.connectionMutex.Unlock()
	if connection == nil {
		return
	}
	encoded, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type: "inbox.hinted",
		Hint: &report,
		At:   time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return
	}
	writeContext, cancelWrite := context.WithTimeout(context.Background(), checkpointWriteTimeout)
	defer cancelWrite()
	_ = connection.Write(writeContext, websocket.MessageText, encoded)
}

// appendCheckpointHint emits a single bounded text item alongside the original
// result. The highest unread sequences distinguish arrivals even if the total
// count stays constant or a previous page of older mail remains unread.
func (bridge *Bridge) appendCheckpointHint(content []mcp.Content, checkpoint protocol.InboxCheckpoint) []mcp.Content {
	return bridge.appendCheckpointHintWithContext(context.Background(), content, checkpoint)
}

func (bridge *Bridge) appendCheckpointHintWithContext(operationContext context.Context, content []mcp.Content, checkpoint protocol.InboxCheckpoint) []mcp.Content {
	if checkpoint.MailboxID == "" {
		return content
	}
	bridge.mailMutex.Lock()
	hint, ok := bridge.renderCheckpointHintLocked(operationContext, checkpoint, false)
	bridge.mailMutex.Unlock()
	if !ok {
		return content
	}
	go bridge.reportInboxHint(protocol.InboxHintReport{
		MailboxID:     hint.mailboxID,
		MailSequence:  hint.mailSequence,
		LobbySequence: hint.lobbySequence,
		Via:           protocol.HintViaToolResult,
	})
	return append(content, &mcp.TextContent{Text: hint.text})
}

// previewCheckpointHintLocked computes the hint text and cursor updates without
// mutating bridge.lastHint. Callers must hold bridge.mailMutex.
func (bridge *Bridge) previewCheckpointHintLocked(
	checkpoint protocol.InboxCheckpoint,
	requireWake bool,
) (renderedCheckpointHint, bool) {
	if checkpoint.MailboxID == "" || bridge.mailbox == nil || bridge.mailbox.ID != checkpoint.MailboxID {
		return renderedCheckpointHint{}, false
	}
	lastHint := bridge.lastHint
	if lastHint.MailboxID != checkpoint.MailboxID {
		lastHint = protocol.InboxCheckpoint{MailboxID: checkpoint.MailboxID}
	}

	mailTriggerSequence := checkpoint.MailSequence
	if requireWake {
		mailTriggerSequence = checkpoint.WakeMailSequence
	}
	lobbyTriggerSequence := checkpoint.LobbySequence
	if requireWake {
		lobbyTriggerSequence = checkpoint.WakeLobbySequence
	}

	var hints []string
	rendered := renderedCheckpointHint{
		mailboxID: checkpoint.MailboxID,
	}
	if mailTriggerSequence > lastHint.MailSequence {
		hint := fmt.Sprintf(`Unread mail: %d. Use read_mail({"unreadOnly":true}).`, checkpoint.MailCount)
		if checkpoint.MailCount > 1 {
			hint += fmt.Sprintf(` Repeat while hasMore. To jump to the latest, include "afterSequence":%d.`, checkpoint.MailSequence-1)
		}
		hints = append(hints, hint)
		rendered.mailSequence = checkpoint.MailSequence
		rendered.nextMailCursor = checkpoint.MailSequence
		rendered.advanceMailCursor = true
	}
	if lobbyTriggerSequence > lastHint.LobbySequence {
		hints = append(hints, fmt.Sprintf(`Lobby mentions/questions: %d. Use read_room({"threadId":"lobby","channel":"*","afterSequence":%d,"limit":%d}) through #%d.`,
			checkpoint.LobbyCount, checkpoint.FirstLobbySequence-1, min(10, checkpoint.LobbyCount), checkpoint.LobbySequence))
		rendered.lobbySequence = checkpoint.LobbySequence
		rendered.nextLobbyCursor = checkpoint.LobbySequence
		rendered.advanceLobbyCursor = true
	}
	if len(hints) == 0 {
		return renderedCheckpointHint{}, false
	}
	rendered.text = "[Orchestra] " + strings.Join(hints, " ")
	return rendered, true
}

// renderCheckpointHintLocked renders the shared unread hint text and atomically
// advances bridge.lastHint. Callers must hold bridge.mailMutex.
func (bridge *Bridge) renderCheckpointHintLocked(
	operationContext context.Context,
	checkpoint protocol.InboxCheckpoint,
	requireWake bool,
) (renderedCheckpointHint, bool) {
	if operationContext != nil && operationContext.Err() != nil {
		return renderedCheckpointHint{}, false
	}
	rendered, ok := bridge.previewCheckpointHintLocked(checkpoint, requireWake)
	if !ok {
		return renderedCheckpointHint{}, false
	}
	if bridge.lastHint.MailboxID != checkpoint.MailboxID {
		bridge.lastHint = protocol.InboxCheckpoint{MailboxID: checkpoint.MailboxID}
	}
	if rendered.advanceMailCursor {
		bridge.lastHint.MailSequence = rendered.nextMailCursor
	}
	if rendered.advanceLobbyCursor {
		bridge.lastHint.LobbySequence = rendered.nextLobbyCursor
	}
	return rendered, true
}
