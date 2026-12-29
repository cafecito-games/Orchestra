package mcpbridge

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const ObserverEnvironmentVariable = localstate.ObserverEnvironmentVariable

const observerBridgeInstructions = "Orchestra connects coding agents across machines. " +
	"This session is connected in read-only observer mode: it has no Agent Mail mailbox, does not appear in the lobby roster, " +
	"and cannot call set_status, post_room_message, send_mail, or other mutating tools. " +
	"You can inspect active peer agents with list_mailboxes and read the shared lobby (threadId \"lobby\") or thread rooms with read_room, " +
	"list_threads, get_thread_context, and get_thread_events. " + protocol.LobbyHistoryInstructions

// ParseObserverValue interprets ORCHESTRA_OBSERVER boolean strings.
// Empty input returns false with no error.
func ParseObserverValue(raw string) (bool, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "":
		return false, nil
	case "1", "true", "yes":
		return true, nil
	case "0", "false", "no":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s %q: expected 1, true, yes, 0, false, or no", ObserverEnvironmentVariable, strings.TrimSpace(raw))
	}
}

func (bridge *Bridge) protocolInstructions() string {
	if bridge.configuration.Observer {
		return observerBridgeInstructions
	}
	return bridgeInstructions
}

func (bridge *Bridge) supportsHubObserver() bool {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.hubSupportsObserver
}

func observerBridgeToolError(action string) *protocol.HubRPCError {
	return &protocol.HubRPCError{
		Code:    "forbidden",
		Message: fmt.Sprintf("observer sessions cannot %s; start orchestra mcp without --observer", action),
	}
}

func checkObserverBridgeToolAllowed(toolName string, rawArguments json.RawMessage) *protocol.HubRPCError {
	switch toolName {
	case "read_room",
		"list_mailboxes",
		"list_threads",
		"get_thread_context",
		"get_thread_events",
		"list_schedules",
		"get_execution_inventory",
		"list_workspace_leases",
		"get_instance",
		"list_approvals":
		return nil
	case "resource_claims":
		var parsed struct {
			Action string `json:"action"`
		}
		if len(rawArguments) == 0 || json.Unmarshal(rawArguments, &parsed) != nil || parsed.Action != "list" {
			if trimmed := strings.TrimSpace(parsed.Action); trimmed != "" {
				return observerBridgeToolError("call resource_claims (" + trimmed + ")")
			}
			return observerBridgeToolError("call resource_claims")
		}
		return nil
	default:
		return observerBridgeToolError("call " + toolName)
	}
}
