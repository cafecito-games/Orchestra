package orchestrator

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func isObserverRegistration(message protocol.OrchestratorClientMessage) bool {
	return message.Observer || (message.Mail != nil && message.Mail.Observer)
}

func parseObserverHeader(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func observerForbiddenError(action string) *OperationError {
	return forbiddenError(fmt.Sprintf("observer sessions cannot %s; start orchestra mcp without --observer", action))
}

func checkObserverToolAllowed(caller CallerIdentity, toolName string, rawArguments json.RawMessage) error {
	if !caller.Observer {
		return nil
	}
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
		if len(rawArguments) == 0 {
			return observerForbiddenError("call resource_claims")
		}
		if json.Unmarshal(rawArguments, &parsed) == nil && parsed.Action != "list" {
			if trimmed := strings.TrimSpace(parsed.Action); trimmed != "" {
				return observerForbiddenError("call resource_claims (" + trimmed + ")")
			}
			return observerForbiddenError("call resource_claims")
		}
		return nil
	default:
		return observerForbiddenError("call " + toolName)
	}
}
