package mcpbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

const (
	subscriptionFile     = ".orchestra-subscriptions.json"
	maxSubscriptionBytes = 32 * 1024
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

// Only read a fixed, regular file from the Git worktree containing this
// workspace. A config file cannot name other files, commands or endpoints.
func readSubscriptions(directory string) ([]protocol.ContractWatch, error) {
	if directory == "" {
		return nil, nil
	}
	git, err := workspace.FindGit()
	if err != nil {
		return nil, nil
	}
	raw, err := git.RunWithTimeout(context.Background(), gitInspectionTimeout, directory, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, nil
	}
	rootPath, err := filepath.EvalSymlinks(strings.TrimSuffix(string(raw), "\n"))
	if err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	canonical, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return nil, err
	}
	relative, err := filepath.Rel(rootPath, canonical)
	if err != nil || !filepath.IsLocal(relative) {
		return nil, errors.New("workspace is outside checkout")
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(subscriptionFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSubscriptionBytes {
		return nil, errors.New("expected a regular subscription file of at most 32 KiB")
	}
	file, err := root.Open(subscriptionFile)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if current, statErr := file.Stat(); statErr != nil || !os.SameFile(info, current) {
		return nil, errors.New("subscription file changed during open")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxSubscriptionBytes+1))
	if err != nil || len(data) > maxSubscriptionBytes {
		return nil, errors.New("cannot read subscriptions")
	}
	var config struct {
		Subscriptions []protocol.ContractWatch `json:"subscriptions"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&config) != nil || decoder.Decode(new(any)) != io.EOF || config.Subscriptions == nil {
		return nil, errors.New("invalid subscription configuration")
	}
	for _, watch := range config.Subscriptions {
		if watch.ID != "" {
			return nil, errors.New("repository subscriptions cannot define temporary IDs")
		}
	}
	return config.Subscriptions, protocol.ValidateContractWatches(config.Subscriptions)
}

func (contracts *bridgeContracts) registration(directory, endpoint, token string) *protocol.ContractWatchState {
	contracts.mu.Lock()
	defer contracts.mu.Unlock()
	target := sha256.Sum256([]byte(endpoint + "\x00" + token))
	if target != contracts.target {
		// A discovered hub or grant may change. Never forward temporary watches,
		// pending notifications or a cached cursor across that boundary.
		contracts.target = target
		contracts.pending = nil
		contracts.state = protocol.ContractWatchState{}
		watches, err := readSubscriptions(directory)
		if err != nil {
			contracts.pending = []string{"Invalid " + subscriptionFile + " ignored. Check the file format, paths and size."}
		} else {
			contracts.state.Subscriptions = watches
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
