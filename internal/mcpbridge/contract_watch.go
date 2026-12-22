package mcpbridge

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/subscriptions"
)

func contractWatchTool() orchestrator.MCPToolDefinition {
	return orchestrator.MCPToolDefinition{
		Name:        "watch_contract",
		Description: "Inspect inherited repository subscriptions (list), add or replace a temporary dependency watch by id (add), or remove it by id (remove). Add requires id, repository and events. Paths filter contract_changed events and annotate other milestones. Use issue with untilMerged for an issue watch that ends at merge. Temporary watches last only for this stdio process.",
		InputSchema: map[string]any{"type": "object", "additionalProperties": false, "required": []string{"action"}, "properties": map[string]any{
			"action":      map[string]any{"type": "string", "enum": []string{"list", "add", "remove"}},
			"id":          map[string]any{"type": "string", "description": "A lowercase handle for a temporary watch."},
			"repository":  map[string]any{"type": "string", "description": "Exact producer repository, preferably owner/name."},
			"issue":       map[string]any{"type": "integer", "minimum": 1},
			"events":      map[string]any{"type": "array", "minItems": 1, "items": map[string]any{"type": "string", "enum": protocol.ContractEventNames}},
			"paths":       map[string]any{"type": "array", "maxItems": protocol.MaxContractPaths, "items": map[string]any{"type": "string"}, "description": "Exact file names or directory/** relative to the producer repository."},
			"untilMerged": map[string]any{"type": "boolean"},
		}},
	}
}

type bridgeContracts struct {
	mu      sync.Mutex
	target  [32]byte
	state   protocol.ContractWatchState
	pending []string
}

func (contracts *bridgeContracts) registration(ctx context.Context, home, directory, endpoint, token string) *protocol.ContractWatchState {
	contracts.mu.Lock()
	defer contracts.mu.Unlock()
	target := sha256.Sum256([]byte(endpoint + "\x00" + token))
	if target != contracts.target {
		// A discovered hub or grant may change. Never forward temporary watches,
		// pending notifications or a cached cursor across that boundary.
		contracts.target = target
		contracts.pending = nil
		contracts.state = protocol.ContractWatchState{}
		entries, err := subscriptions.Load(ctx, home, directory)
		if err != nil {
			contracts.pending = []string{"Static subscriptions unavailable. Run orchestra subscriptions validate in this workspace."}
		} else {
			for _, entry := range entries {
				contracts.state.Subscriptions = append(contracts.state.Subscriptions, entry.ContractWatch)
			}
		}
	}
	state := contracts.state
	return &state
}

func (bridge *Bridge) receiveContractUpdate(message protocol.OrchestratorServerMessage) {
	update := message.ContractUpdate
	stream := &bridge.contracts
	stream.mu.Lock()
	if message.Type == "welcome" && (update == nil || message.Error != nil) && len(stream.state.Subscriptions) > 0 {
		stream.pending = []string{"Dependency subscriptions unavailable. Check hub version and lobby read access."}
	}
	if update == nil {
		stream.mu.Unlock()
		return
	}
	if update.Watches != nil {
		stream.state.Subscriptions = *update.Watches
	}
	stream.state.AfterSequence = &update.ThroughSequence
	var urgent []string
	for _, notice := range update.Notices {
		stream.enqueue(notice.Summary)
		if notice.Urgent {
			urgent = append(urgent, notice.Summary)
		}
	}
	stream.mu.Unlock()
	if registration, _ := bridge.snapshotMailRegistration(); len(urgent) > 0 && registration.PushCapable {
		bridge.emitDoorbellNotification(protocol.DoorbellNotification{
			ThreadID: protocol.LobbyThreadID, ThreadTitle: "Dependencies", Urgent: true, OccurredAt: time.Now().UTC().Format(time.RFC3339Nano),
			Summary: protocol.TruncateUTF8Head(strings.Join(urgent, "\n"), 1600),
		})
	}
}

// enqueue requires the caller to hold mu.
func (contracts *bridgeContracts) enqueue(summary string) {
	if len(contracts.pending) >= protocol.MaxContractNotices {
		contracts.pending = slices.Delete(contracts.pending, 0, 1)
	}
	contracts.pending = append(contracts.pending, summary)
}

func (contracts *bridgeContracts) appendHints(content []mcp.Content) []mcp.Content {
	contracts.mu.Lock()
	defer contracts.mu.Unlock()
	if len(contracts.pending) == 0 {
		return content
	}
	count := min(4, len(contracts.pending))
	hint := "[Orchestra dependencies]\n" + strings.Join(contracts.pending[:count], "\n")
	contracts.pending = slices.Delete(contracts.pending, 0, count)
	return append(content, &mcp.TextContent{Text: hint})
}
