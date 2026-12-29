package mcpbridge

import (
	"encoding/json"
	"io"
	"net/http"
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

// handleStatusHTTP answers with the status text. servesConversation, when set,
// can withhold it from a conversation this bridge does not represent.
func (bridge *Bridge) handleStatusHTTP(
	writer http.ResponseWriter,
	request *http.Request,
	expectedToken string,
	bridgePID int,
	hostPID int,
	servesConversation func(conversationID string) bool,
) {
	if !authorizeLoopbackRequest(writer, request, expectedToken) {
		return
	}
	response := StatusResponse{BridgePID: bridgePID, HostPID: hostPID}
	var statusRequest StatusRequest
	body, readErr := io.ReadAll(io.LimitReader(request.Body, loopbackRequestMaxBytes+1))
	if readErr == nil && len(body) <= loopbackRequestMaxBytes &&
		json.Unmarshal(body, &statusRequest) == nil &&
		statusRequest.HostPID == hostPID && bridge.currentHostParentPID() == hostPID &&
		(servesConversation == nil || servesConversation(statusRequest.ConversationID)) {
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
