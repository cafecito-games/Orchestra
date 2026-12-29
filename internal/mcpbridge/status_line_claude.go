package mcpbridge

import (
	"net/http"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

func (bridge *Bridge) claudeRegistryDir() string {
	if trimmed := strings.TrimSpace(bridge.configuration.ClaudeBridgeDir); trimmed != "" {
		return trimmed
	}
	return localstate.ClaudeBridgeRegistryDirForConnectionFile(bridge.configuration.ConnectionFilePath)
}

// ensureClaudeStatusServer lets the Claude Code status plugin read the status
// from a command. Calling the MCP tool from the plugin would run the user's tool
// hooks, including the checkpoint hook that delivers unread hints to the agent.
func (bridge *Bridge) ensureClaudeStatusServer() {
	bridgePID := bridge.bridgePID()
	hostPID := bridge.hostPID()
	bridge.claudeStatus.start(bridge.claudeRegistryDir(), bridgePID, hostPID, func(mux *http.ServeMux, token string) {
		mux.HandleFunc(StatusEndpointPath, func(writer http.ResponseWriter, request *http.Request) {
			bridge.handleStatusHTTP(writer, request, token, bridgePID, hostPID, func(conversationID string) bool {
				bridge.observeClaudeStatusSessionIdentity(request.Context(), conversationID)
				return true
			})
		})
	})
}
