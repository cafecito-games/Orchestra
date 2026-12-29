package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
)

// statusLineTimeout covers the whole command and leaves room for process startup
// within the 1.5 seconds a harness should wait for its status line.
const statusLineTimeout = 1300 * time.Millisecond

func runMCPStatusLine(
	operationContext context.Context,
	arguments []string,
	standardInput io.Reader,
	standardOutput io.Writer,
	standardError io.Writer,
	lookupEnvironment func(string) (string, bool),
) int {
	if len(arguments) == 0 || hasHelpFlag(arguments) {
		fmt.Fprintln(standardOutput, "Usage: orchestra mcp statusline <antigravity|claude>")
		return 0
	}
	registryDirectory := localstate.ResolveAntigravityBridgeRegistryDir(lookupEnvironment)
	readConversationID := func() string { return "" }
	switch strings.Join(arguments, " ") {
	case localstate.HarnessTargetAntigravity:
		readConversationID = func() string { return antigravityConversationID(standardInput) }
	case localstate.HarnessTargetClaude:
		registryDirectory = localstate.ClaudeBridgeRegistryDir(registryDirectory)
	default:
		fmt.Fprintf(standardError, "orchestra mcp statusline: unknown target %q (expected antigravity or claude)\n", strings.Join(arguments, " "))
		return 2
	}
	deadlineContext, cancel := context.WithTimeout(operationContext, statusLineTimeout)
	defer cancel()
	// Reading input and finding the host process cannot be cancelled, so they
	// run apart from the deadline. The process exits soon after it passes.
	result := make(chan string, 1)
	go func() {
		conversationID := readConversationID()
		result <- bridgeStatusLine(deadlineContext, registryDirectory, localstate.ResolveHookHostPID(), conversationID)
	}()
	select {
	case text := <-result:
		if text != "" {
			fmt.Fprintln(standardOutput, text)
		}
	case <-deadlineContext.Done():
	}
	return 0
}

// antigravityConversationID returns "" for unreadable input, which the bridge
// treats as a session without a conversation.
func antigravityConversationID(standardInput io.Reader) string {
	rawInput, err := io.ReadAll(io.LimitReader(standardInput, antigravityHookStdinMaxBytes+1))
	if err != nil || len(rawInput) > antigravityHookStdinMaxBytes {
		return ""
	}
	var payload struct {
		ConversationID string `json:"conversation_id"`
	}
	if json.Unmarshal(rawInput, &payload) != nil {
		return ""
	}
	return payload.ConversationID
}

// bridgeStatusLine returns "" for every failure, because harnesses disable or
// report a status line command that keeps failing.
func bridgeStatusLine(operationContext context.Context, registryDirectory string, hostPID int, conversationID string) string {
	matches, err := localstate.FindAntigravityBridgesForHost(registryDirectory, hostPID)
	if err != nil || len(matches) != 1 {
		return ""
	}
	var response mcpbridge.StatusResponse
	request := mcpbridge.StatusRequest{HostPID: hostPID, ConversationID: conversationID}
	if !postToAntigravityBridge(operationContext, matches[0], mcpbridge.StatusEndpointPath, request, &response) {
		return ""
	}
	if response.BridgePID != matches[0].BridgePID || response.HostPID != hostPID {
		return ""
	}
	return response.Text
}
