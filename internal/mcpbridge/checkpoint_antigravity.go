package mcpbridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const (
	AntigravityHookEndpointPath        = "/checkpoint"
	antigravityHookEventPreInvocation  = "PreInvocation"
	antigravityMetaRootConversationKey = "antigravity.google/root_conversation_id"
	antigravityHookRequestMaxBytes     = 64 * 1024
	antigravityClearIdentifyTimeout    = 2 * time.Second
)

// AntigravityHookRequest is sent by `orchestra mcp hook antigravity` over the
// bridge's authenticated loopback HTTP endpoint.
type AntigravityHookRequest struct {
	HostPID            int    `json:"hostPid"`
	ConversationID     string `json:"conversationId"`
	RootConversationID string `json:"rootConversationId"`
	Event              string `json:"event"`
	InvocationNum      int    `json:"invocationNum"`
}

// AntigravityHookResponse is returned by the bridge's local checkpoint endpoint.
type AntigravityHookResponse struct {
	BridgePID int    `json:"bridgePid"`
	HostPID   int    `json:"hostPid"`
	Hint      string `json:"hint,omitempty"`
}

func (bridge *Bridge) antigravityRegistryDir() string {
	if trimmed := strings.TrimSpace(bridge.configuration.AntigravityHookDir); trimmed != "" {
		if localstate.IsDisabledConnectionFilePath(trimmed) {
			return ""
		}
		return trimmed
	}
	return localstate.AntigravityBridgeRegistryDirForConnectionFile(bridge.configuration.ConnectionFilePath)
}

func (bridge *Bridge) antigravityBridgePID() int {
	if bridge.configuration.AntigravityBridgePID > 0 {
		return bridge.configuration.AntigravityBridgePID
	}
	return os.Getpid()
}

func (bridge *Bridge) antigravityHostPID() int {
	bridge.mailMutex.RLock()
	hostPID := bridge.mailRegistration.ProcessID
	bridge.mailMutex.RUnlock()
	return hostPID
}

func (bridge *Bridge) currentHostParentPID() int {
	if bridge.parentPIDFunc != nil {
		return bridge.parentPIDFunc()
	}
	// When ProcessID was injected explicitly (for example in unit tests), keep
	// matching that injected host PID unless a custom parentPIDFunc is supplied.
	if bridge.configuration.ProcessID > 0 {
		return bridge.configuration.ProcessID
	}
	return os.Getppid()
}

// AntigravityHookRecord returns the active local hook IPC registration record,
// if the Antigravity checkpoint endpoint has been started.
func (bridge *Bridge) AntigravityHookRecord() (localstate.AntigravityBridgeRecord, bool) {
	return bridge.antigravityHook.record()
}

func (bridge *Bridge) ensureAntigravityCheckpointServer() {
	bridgePID := bridge.antigravityBridgePID()
	hostPID := bridge.antigravityHostPID()
	bridge.antigravityHook.start(bridge.antigravityRegistryDir(), bridgePID, hostPID, func(mux *http.ServeMux, token string) {
		mux.HandleFunc(AntigravityHookEndpointPath, func(writer http.ResponseWriter, request *http.Request) {
			bridge.handleAntigravityHookHTTP(writer, request, token, bridgePID, hostPID)
		})
		mux.HandleFunc(StatusEndpointPath, func(writer http.ResponseWriter, request *http.Request) {
			bridge.handleStatusHTTP(writer, request, token, bridgePID, hostPID)
		})
	})
}

func (bridge *Bridge) noteAntigravityToolMeta(meta mcp.Meta) {
	if len(meta) == 0 {
		return
	}
	rawRoot, ok := meta[antigravityMetaRootConversationKey].(string)
	if !ok {
		return
	}
	rootID := strings.TrimSpace(rawRoot)
	if rootID == "" {
		return
	}
	bridge.observeAntigravityRootConversation(rootID)
}

// observeAntigravityRootConversation latches the bridge to a single Antigravity
// root conversation ID. If a second distinct root conversation ID ever appears
// (for example in a shared `agy server`, Agent View /new, or Antigravity App),
// the bridge permanently marks itself ambiguous, clears checkpointHook on the
// hub, and fails closed for all future hook calls.
func (bridge *Bridge) observeAntigravityRootConversation(rootConversationID string) bool {
	trimmedRoot := strings.TrimSpace(rootConversationID)
	if trimmedRoot == "" {
		return true
	}
	var clearRegistration *protocol.ClientMailRegistration

	bridge.mailMutex.Lock()
	if bridge.antigravityMultiRoot {
		bridge.mailMutex.Unlock()
		return true
	}
	if bridge.antigravityRootConversationID == "" {
		bridge.antigravityRootConversationID = trimmedRoot
		bridge.mailMutex.Unlock()
		return false
	}
	if bridge.antigravityRootConversationID == trimmedRoot {
		bridge.mailMutex.Unlock()
		return false
	}
	bridge.antigravityMultiRoot = true
	bridge.mailRegistration.CheckpointHook = false
	if bridge.antigravityRetractAttempts < 2 {
		bridge.antigravityRetractAttempts++
		copyReg := bridge.mailRegistration
		clearRegistration = &copyReg
	}
	bridge.mailMutex.Unlock()

	if clearRegistration != nil && bridge.isConnected() {
		go bridge.clearAntigravityCheckpointHookOnHub(*clearRegistration)
	}
	return true
}

func (bridge *Bridge) clearAntigravityCheckpointHookOnHub(registration protocol.ClientMailRegistration) {
	registration.CheckpointHook = false
	clearContext, cancel := context.WithTimeout(context.Background(), antigravityClearIdentifyTimeout)
	defer cancel()
	_ = bridge.identifyMailboxWithRegistration(clearContext, registration)
}

func (bridge *Bridge) handleAntigravityHookHTTP(
	writer http.ResponseWriter,
	request *http.Request,
	expectedToken string,
	bridgePID int,
	hostPID int,
) {
	if !authorizeLoopbackRequest(writer, request, expectedToken) {
		return
	}

	writeResponse := func(hint string) {
		encoded, err := json.Marshal(AntigravityHookResponse{
			BridgePID: bridgePID,
			HostPID:   hostPID,
			Hint:      hint,
		})
		if err != nil {
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write(encoded)
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(request.Body, antigravityHookRequestMaxBytes+1))
	if readErr != nil || len(bodyBytes) > antigravityHookRequestMaxBytes {
		writeResponse("")
		return
	}
	var hookRequest AntigravityHookRequest
	if json.Unmarshal(bodyBytes, &hookRequest) != nil {
		writeResponse("")
		return
	}
	if hookRequest.Event != antigravityHookEventPreInvocation {
		writeResponse("")
		return
	}
	if hookRequest.HostPID <= 0 || hookRequest.HostPID != hostPID || bridge.currentHostParentPID() != hostPID {
		writeResponse("")
		return
	}
	conversationID := strings.TrimSpace(hookRequest.ConversationID)
	rootConversationID := strings.TrimSpace(hookRequest.RootConversationID)
	if conversationID == "" || rootConversationID == "" || conversationID != rootConversationID {
		// Subagents (conversationId != rootConversationId) and incomplete
		// payloads fail closed and leave pending state untouched for the main agent.
		writeResponse("")
		return
	}
	if bridge.observeAntigravityRootConversation(rootConversationID) {
		writeResponse("")
		return
	}

	hint, ok := bridge.evaluateCheckpointHook(
		request.Context(),
		func() bool { return !bridge.antigravityMultiRoot },
		func(reg protocol.ClientMailRegistration) { go bridge.clearAntigravityCheckpointHookOnHub(reg) },
		func(text string) (string, bool) { return text, true },
	)
	if !ok {
		writeResponse("")
		return
	}
	writeResponse(hint)
}
