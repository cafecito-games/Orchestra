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
	hintReportWriteTimeout      = 250 * time.Millisecond
)

type inboxCheckpointInput struct {
	Client    string  `json:"client"`
	Event     string  `json:"event"`
	SessionID *string `json:"sessionId"`
	AgentID   *string `json:"agentId"`
}

type checkpointHookResponse struct {
	HookSpecificOutput checkpointHookSpecificOutput `json:"hookSpecificOutput"`
}

type checkpointHookSpecificOutput struct {
	HookEventName     string `json:"hookEventName"`
	AdditionalContext string `json:"additionalContext"`
}

type renderedCheckpointHint struct {
	text          string
	mailboxID     string
	mailSequence  int64
	lobbySequence int64
}

func emptyCheckpointToolResult() *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: ""}},
	}
}

func inboxCheckpointTool() *mcp.Tool {
	return &mcp.Tool{
		Name:        "inbox_checkpoint",
		Description: "Internal hook checkpoint for Codex and Claude Code tool hooks. Returns unread mail or targeted lobby hint JSON when pending, or empty text otherwise.",
		InputSchema: map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"required":             []string{"client", "event"},
			"properties": map[string]any{
				"client":    map[string]any{"type": "string", "enum": []string{checkpointClientCodex, checkpointClientClaude}},
				"event":     map[string]any{"type": "string", "enum": []string{checkpointEventPostToolUse, checkpointEventPostToolFail}},
				"sessionId": map[string]any{"type": "string"},
				"agentId":   map[string]any{"type": "string"},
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
	if request == nil || request.Params == nil || operationContext.Err() != nil {
		return emptyCheckpointToolResult(), nil
	}
	client, event, isSubagent, valid := validateInboxCheckpointCall(request.Params.Arguments, request.Params.Meta)
	if !valid {
		return emptyCheckpointToolResult(), nil
	}
	if isSubagent {
		if client == checkpointClientCodex {
			bridge.noteCodexSubagentCheckpoint()
		}
		return emptyCheckpointToolResult(), nil
	}

	bridge.releaseHubConnectGate()

	checkpointContext, cancelCheckpoint := context.WithTimeout(operationContext, bridge.checkpointTimeout())
	defer cancelCheckpoint()

	connection, connectErr := bridge.awaitConnection(checkpointContext)
	if connectErr != nil {
		return emptyCheckpointToolResult(), nil
	}

	bridge.mailMutex.Lock()
	if !bridge.hubSupportsCheckpoint {
		bridge.mailMutex.Unlock()
		return emptyCheckpointToolResult(), nil
	}
	needIdentify := false
	if !bridge.mailRegistration.CheckpointHook && operationContext.Err() == nil {
		bridge.mailRegistration.CheckpointHook = true
		needIdentify = true
	}
	bridge.mailMutex.Unlock()

	if needIdentify {
		bridge.identifyMailbox(checkpointContext)
		if operationContext.Err() != nil {
			return emptyCheckpointToolResult(), nil
		}
	}

	bridge.mailMutex.Lock()
	if !bridge.hubSupportsCheckpoint {
		bridge.mailMutex.Unlock()
		return emptyCheckpointToolResult(), nil
	}
	pendingGeneration := bridge.checkpointPendingGeneration
	clearedGeneration := bridge.checkpointClearedGeneration
	expectedMailboxID := ""
	if bridge.mailbox != nil {
		expectedMailboxID = bridge.mailbox.ID
	}
	bridge.mailMutex.Unlock()

	if expectedMailboxID == "" || pendingGeneration == clearedGeneration {
		return emptyCheckpointToolResult(), nil
	}

	checkpoint, ok := bridge.fetchInboxCheckpoint(checkpointContext, connection)
	if !ok || operationContext.Err() != nil {
		return emptyCheckpointToolResult(), nil
	}

	bridge.mailMutex.Lock()
	if operationContext.Err() != nil {
		bridge.mailMutex.Unlock()
		return emptyCheckpointToolResult(), nil
	}
	currentMailboxID := ""
	if bridge.mailbox != nil {
		currentMailboxID = bridge.mailbox.ID
	}
	if currentMailboxID == "" || currentMailboxID != expectedMailboxID {
		bridge.mailMutex.Unlock()
		return emptyCheckpointToolResult(), nil
	}
	if checkpoint != nil && checkpoint.MailboxID != "" && checkpoint.MailboxID != currentMailboxID {
		bridge.mailMutex.Unlock()
		return emptyCheckpointToolResult(), nil
	}
	if bridge.checkpointPendingGeneration == pendingGeneration {
		bridge.checkpointClearedGeneration = pendingGeneration
	}
	var hint renderedCheckpointHint
	hasHint := false
	if checkpoint != nil {
		hint, hasHint = bridge.renderCheckpointHintLocked(operationContext, *checkpoint, true)
	}
	bridge.mailMutex.Unlock()

	if !hasHint || operationContext.Err() != nil {
		return emptyCheckpointToolResult(), nil
	}

	bridge.reportInboxHint(operationContext, protocol.InboxHintReport{
		MailboxID:     hint.mailboxID,
		MailSequence:  hint.mailSequence,
		LobbySequence: hint.lobbySequence,
		Via:           protocol.HintViaToolHook,
	})

	encoded, marshalErr := json.Marshal(checkpointHookResponse{
		HookSpecificOutput: checkpointHookSpecificOutput{
			HookEventName:     event,
			AdditionalContext: hint.text,
		},
	})
	if marshalErr != nil {
		return emptyCheckpointToolResult(), nil
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(encoded)}},
	}, nil
}

func (bridge *Bridge) fetchInboxCheckpoint(operationContext context.Context, connection *websocket.Conn) (*protocol.InboxCheckpoint, bool) {
	requestID := fmt.Sprintf("checkpoint-%d", bridge.requestSequence.Add(1))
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
		Type:      "inbox.checkpoint",
		RequestID: requestID,
		At:        time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, false
	}

	if writeErr := connection.Write(operationContext, websocket.MessageText, encoded); writeErr != nil {
		return nil, false
	}

	select {
	case response := <-responseChannel:
		if response.Error != nil {
			return nil, false
		}
		return response.Checkpoint, true
	case <-operationContext.Done():
		return nil, false
	}
}

func (bridge *Bridge) reportInboxHint(operationContext context.Context, report protocol.InboxHintReport) {
	if operationContext != nil && operationContext.Err() != nil {
		return
	}
	if report.MailboxID == "" || (report.MailSequence <= 0 && report.LobbySequence <= 0) {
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
	baseContext := operationContext
	if baseContext == nil {
		baseContext = context.Background()
	}
	writeContext, cancelWrite := context.WithTimeout(baseContext, hintReportWriteTimeout)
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
	bridge.reportInboxHint(operationContext, protocol.InboxHintReport{
		MailboxID:     hint.mailboxID,
		MailSequence:  hint.mailSequence,
		LobbySequence: hint.lobbySequence,
		Via:           protocol.HintViaToolResult,
	})
	return append(content, &mcp.TextContent{Text: hint.text})
}

// renderCheckpointHintLocked renders the shared unread hint text and advances
// bridge.lastHint. Callers must hold bridge.mailMutex.
func (bridge *Bridge) renderCheckpointHintLocked(
	operationContext context.Context,
	checkpoint protocol.InboxCheckpoint,
	requireWake bool,
) (renderedCheckpointHint, bool) {
	if operationContext != nil && operationContext.Err() != nil {
		return renderedCheckpointHint{}, false
	}
	if checkpoint.MailboxID == "" || bridge.mailbox == nil || bridge.mailbox.ID != checkpoint.MailboxID {
		return renderedCheckpointHint{}, false
	}
	if bridge.lastHint.MailboxID != checkpoint.MailboxID {
		bridge.lastHint = protocol.InboxCheckpoint{MailboxID: checkpoint.MailboxID}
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
	var hintedMailSequence int64
	var hintedLobbySequence int64
	if mailTriggerSequence > bridge.lastHint.MailSequence {
		hint := fmt.Sprintf(`Unread mail: %d. Use read_mail({"unreadOnly":true}).`, checkpoint.MailCount)
		if checkpoint.MailCount > 1 {
			hint += fmt.Sprintf(` Repeat while hasMore. To jump to the latest, include "afterSequence":%d.`, checkpoint.MailSequence-1)
		}
		hints = append(hints, hint)
		bridge.lastHint.MailSequence = checkpoint.MailSequence
		hintedMailSequence = checkpoint.MailSequence
	}
	if lobbyTriggerSequence > bridge.lastHint.LobbySequence {
		hints = append(hints, fmt.Sprintf(`Lobby mentions/questions: %d. Use read_room({"threadId":"lobby","channel":"*","afterSequence":%d,"limit":%d}) through #%d.`,
			checkpoint.LobbyCount, checkpoint.FirstLobbySequence-1, min(10, checkpoint.LobbyCount), checkpoint.LobbySequence))
		bridge.lastHint.LobbySequence = checkpoint.LobbySequence
		hintedLobbySequence = checkpoint.LobbySequence
	}
	if len(hints) == 0 {
		return renderedCheckpointHint{}, false
	}
	return renderedCheckpointHint{
		text:          "[Orchestra] " + strings.Join(hints, " "),
		mailboxID:     checkpoint.MailboxID,
		mailSequence:  hintedMailSequence,
		lobbySequence: hintedLobbySequence,
	}, true
}
