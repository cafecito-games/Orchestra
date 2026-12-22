package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/subscriptions"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

const watchConfig = `{"subscriptions":[{"repository":"org/engine","paths":["api/**"],"events":["contract_changed","ci_failing"]}]}`

func subscriptionRepository(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	git, err := workspace.FindGit()
	require.NoError(t, err)
	_, err = git.Run(t.Context(), directory, "init", "-b", "main")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, subscriptions.LegacyFile), []byte(watchConfig), 0o600))
	return directory
}

func TestContractWatchConfig(t *testing.T) {
	directory := subscriptionRepository(t)
	file := filepath.Join(directory, subscriptions.LegacyFile)
	nested := filepath.Join(directory, "pkg")
	require.NoError(t, os.Mkdir(nested, 0o700))
	watches, err := subscriptions.Load(t.Context(), "", nested)
	require.NoError(t, err)
	require.Len(t, watches, 1)
	assert.Equal(t, "org/engine", watches[0].Repository)
	for name, contents := range map[string]string{
		"trailing data":     watchConfig + "{}",
		"path traversal":    strings.Replace(watchConfig, "api/**", "../secret", 1),
		"invalid glob":      strings.Replace(watchConfig, "api/**", "api/*.go", 1),
		"absolute path":     strings.Replace(watchConfig, "api/**", "/api", 1),
		"unsupported event": strings.Replace(watchConfig, "ci_failing", "other", 1),
		"invalid ID":        strings.Replace(watchConfig, `"paths"`, `"id":"fake","paths"`, 1),
		"URL":               strings.Replace(watchConfig, "org/engine", "https://host/api", 1),
		"invalid issue":     strings.Replace(watchConfig, `"paths"`, `"issue":-1,"paths"`, 1),
		"oversize":          watchConfig + strings.Repeat(" ", subscriptions.MaxBytes),
		"unknown field":     strings.Replace(watchConfig, "paths", "path", 1),
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(file, []byte(contents), 0o600))
			_, err := subscriptions.Load(t.Context(), "", directory)
			require.Error(t, err)
		})
	}
	require.NoError(t, os.Remove(file))
	outside := filepath.Join(t.TempDir(), "outside")
	require.NoError(t, os.WriteFile(outside, []byte(watchConfig), 0o600))
	require.NoError(t, os.Symlink(outside, file))
	_, err = subscriptions.Load(t.Context(), "", directory)
	require.Error(t, err)
	var contracts bridgeContracts
	registration := contracts.registration(t.Context(), "", directory, "local", "token")
	assert.Empty(t, registration.Subscriptions)
	require.Len(t, contracts.appendHints(nil), 1)
	assert.Empty(t, contracts.appendHints(nil))
}

func TestContractWatchCheckpointAndReconnect(t *testing.T) {
	opened, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer opened.Close()
	hub, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: opened, Mode: orchestrator.ServiceModeRelay, Token: "test-dependency-hub"})
	require.NoError(t, err)
	defer hub.Close()
	server := httptest.NewServer(hub.Handler())
	defer server.Close()
	operator := orchestrator.CallerIdentity{Kind: "operator"}
	grant, err := hub.CreateAccessGrant(operator, orchestrator.CreateAccessGrantInput{Scope: protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead}, ThreadIDs: []string{"lobby"}, RoomChannels: []string{"engine"}}})
	require.NoError(t, err)
	bridge := NewBridge(Configuration{Endpoint: server.URL, Token: grant.Token, Workspace: subscriptionRepository(t)})
	connect := func() func() {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); bridge.maintainWebSocketLoop(ctx) }()
		stop := func() { cancel(); <-done }
		t.Cleanup(stop)
		wait, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelWait()
		_, err := bridge.awaitConnection(wait)
		require.NoError(t, err)
		return stop
	}
	stop := connect()
	local, remote := mcp.NewInMemoryTransports()
	protocolServer, err := bridge.newProtocolServer().Connect(t.Context(), local, nil)
	require.NoError(t, err)
	defer protocolServer.Close()
	client, err := mcp.NewClient(&mcp.Implementation{Name: "consumer", Version: "1"}, nil).Connect(t.Context(), remote, nil)
	require.NoError(t, err)
	defer client.Close()

	call := func(name string, args string) *mcp.CallToolResult {
		t.Helper()
		result, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: json.RawMessage(args)})
		require.NoError(t, err)
		return result
	}
	add := `{"action":"add","id":"issue-42","repository":"org/engine","issue":42,"events":["contract_changed","merged"],"paths":["api/**"],"untilMerged":true}`
	result := call("watch_contract", add)
	require.False(t, result.IsError, "%v", result.Content[0])
	assert.Contains(t, result.Content[0].(*mcp.TextContent).Text, "issue-42")
	// Only inherited watches on readable channels are discoverable.
	other := strings.NewReplacer("org/engine", "org/other", "issue-42", "other").Replace(add)
	require.False(t, call("watch_contract", other).IsError)
	announce := func(channel, repository string) []string {
		t.Helper()
		posted, err := hub.PostRoomMessage(orchestrator.CallerIdentity{Kind: "orchestrator-client", ClientID: "producer", SessionID: "publisher"},
			orchestrator.PostRoomMessageInput{ThreadID: "lobby", Channel: channel, Kind: "contract", Body: "Starting work",
				IdempotencyKey: channel + repository, Blocks: []protocol.StructuredBlock{{
					Schema: "contract-event", Version: 1, Data: map[string]any{"repository": repository, "event": "implementing", "issue": 42},
				}}})
		require.NoError(t, err)
		return posted.InterestedConsumers
	}
	assert.Empty(t, announce("private", "org/engine"))
	assert.Empty(t, announce("engine", "org/other"))
	assert.Equal(t, []string{bridge.Mailbox().Address}, announce("engine", "org/engine"))
	post := func(key, channel, event string) {
		t.Helper()
		_, err := hub.PostRoomMessage(operator, orchestrator.PostRoomMessageInput{ThreadID: "lobby", Channel: channel, IdempotencyKey: key, Kind: "contract", Body: "producer update", Blocks: []protocol.StructuredBlock{
			{Schema: "contract-event", Version: 1, Data: map[string]any{"repository": "org/engine", "event": event, "issue": 42, "paths": []string{"api/v1.go"}, "commit": strings.Repeat("a", 40)}},
		}})
		require.NoError(t, err)
	}
	post("hidden", "private", "merged")
	post("change", "engine", "contract_changed")
	post("change", "engine", "contract_changed")
	result = call("get_mail_identity", "{}")
	require.False(t, result.IsError)
	require.Len(t, result.Content, 2)
	assert.NotNil(t, result.StructuredContent)
	hint := result.Content[1].(*mcp.TextContent).Text
	assert.Contains(t, hint, "[Orchestra dependencies]")
	assert.Equal(t, 1, strings.Count(hint, "org/engine#42 contract_changed"))
	assert.NotContains(t, hint, "merged")
	assert.Len(t, call("get_mail_identity", "{}").Content, 1)
	stop()
	post("offline", "engine", "merged")
	stop = connect()
	defer stop()
	result = call("watch_contract", `{"action":"list"}`)
	require.False(t, result.IsError)
	require.Len(t, result.Content, 2)
	assert.Contains(t, result.Content[1].(*mcp.TextContent).Text, "org/engine#42 merged "+strings.Repeat("a", 40))
	assert.NotContains(t, result.Content[0].(*mcp.TextContent).Text, "issue-42")
	mailbox := bridge.Mailbox()
	require.NotNil(t, mailbox)
	require.NoError(t, opened.Read(func(state *store.State) error {
		assert.Zero(t, state.Mailboxes[mailbox.ID].LobbyReadSequence)
		return nil
	}))
	_, err = hub.RevokeAccessGrant(operator, grant.Grant.ID)
	require.NoError(t, err)
	post("after-revocation", "engine", "contract_changed")
	assert.True(t, call("watch_contract", add).IsError)
	assert.Empty(t, bridge.contracts.appendHints(nil))
}

func TestContractWatchBoundedQueue(t *testing.T) {
	bridge := NewBridge(Configuration{Workspace: t.TempDir()})
	directory := t.TempDir()
	bridge.contracts.registration(t.Context(), "", directory, "host", "grant")
	for i := range 50 {
		bridge.receiveContractUpdate(protocol.OrchestratorServerMessage{ContractUpdate: &protocol.ContractUpdate{ThroughSequence: int64(i), Notices: []protocol.ContractNotice{{Summary: strconv.Itoa(i)}}}})
	}
	assert.Len(t, bridge.contracts.pending, protocol.MaxContractNotices)
	hints := bridge.contracts.appendHints(nil)
	require.Len(t, hints, 1)
	assert.Equal(t, "[Orchestra dependencies]\n34\n35\n36\n37", hints[0].(*mcp.TextContent).Text)
	registration := bridge.contracts.registration(t.Context(), "", directory, "host", "new-grant")
	assert.Nil(t, registration.AfterSequence)
	assert.Empty(t, bridge.contracts.appendHints(nil))
}
