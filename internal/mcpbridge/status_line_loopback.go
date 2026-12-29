package mcpbridge

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

const StatusEndpointPath = "/status"

// StatusRequest is sent by `orchestra mcp statusline`. ConversationID is set
// only by Antigravity, once its first conversation has started.
type StatusRequest struct {
	HostPID        int    `json:"hostPid"`
	ConversationID string `json:"conversationId"`
}

type StatusResponse struct {
	BridgePID int    `json:"bridgePid"`
	HostPID   int    `json:"hostPid"`
	Text      string `json:"text,omitempty"`
}

// ensureClaudeStatusServer lets the Claude Code status plugin read the status
// from a command. Calling the MCP tool from the plugin would run the user's tool
// hooks, including the checkpoint hook that delivers unread hints to the agent.
func (bridge *Bridge) ensureClaudeStatusServer() {
	bridgePID := bridge.antigravityBridgePID()
	hostPID := bridge.antigravityHostPID()
	registryDir := localstate.ClaudeBridgeRegistryDir(bridge.antigravityRegistryDir())
	bridge.claudeStatus.start(registryDir, bridgePID, hostPID, func(mux *http.ServeMux, token string) {
		mux.HandleFunc(StatusEndpointPath, func(writer http.ResponseWriter, request *http.Request) {
			bridge.handleStatusHTTP(writer, request, token, bridgePID, hostPID)
		})
	})
}

func (bridge *Bridge) handleStatusHTTP(
	writer http.ResponseWriter,
	request *http.Request,
	expectedToken string,
	bridgePID int,
	hostPID int,
) {
	if !authorizeLoopbackRequest(writer, request, expectedToken) {
		return
	}
	response := StatusResponse{BridgePID: bridgePID, HostPID: hostPID}
	var statusRequest StatusRequest
	body, readErr := io.ReadAll(io.LimitReader(request.Body, antigravityHookRequestMaxBytes+1))
	if readErr == nil && len(body) <= antigravityHookRequestMaxBytes &&
		json.Unmarshal(body, &statusRequest) == nil &&
		statusRequest.HostPID == hostPID && bridge.currentHostParentPID() == hostPID &&
		bridge.servesAntigravityConversation(statusRequest.ConversationID) {
		response.Text = bridge.sessionStatusSnapshot(request.Context()).Text()
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	_, _ = writer.Write(encoded)
}

// servesAntigravityConversation reports whether this bridge's identity belongs
// to conversationID. Unlike observeAntigravityRootConversation it never latches
// the bridge to a conversation.
func (bridge *Bridge) servesAntigravityConversation(conversationID string) bool {
	conversationID = strings.TrimSpace(conversationID)
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	if bridge.antigravityMultiRoot {
		return false
	}
	return conversationID == "" || bridge.antigravityRootConversationID == "" ||
		conversationID == bridge.antigravityRootConversationID
}
