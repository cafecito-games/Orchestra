package mcpbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/subscriptions"
)

func TestParseConfiguration_ObserverPrecedence(t *testing.T) {
	t.Parallel()

	homeDirectory := t.TempDir()
	configPath := filepath.Join(homeDirectory, ".orchestra", "config.toml")
	require.NoError(t, os.MkdirAll(filepath.Dir(configPath), 0o700))
	require.NoError(t, os.WriteFile(configPath, []byte(`
[observer-profile.mcp]
observer = true
`), 0o600))

	cases := []struct {
		name        string
		arguments   []string
		environment map[string]string
		expected    bool
		expectError bool
	}{
		{
			name:      "default off",
			arguments: nil,
			expected:  false,
		},
		{
			name:      "cli flag enables observer",
			arguments: []string{"--observer"},
			expected:  true,
		},
		{
			name:        "env 1 enables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "1"},
			expected:    true,
		},
		{
			name:        "env true enables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "TRUE"},
			expected:    true,
		},
		{
			name:        "env yes enables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "yes"},
			expected:    true,
		},
		{
			name:        "env 0 disables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "0"},
			expected:    false,
		},
		{
			name:        "env false disables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "false"},
			expected:    false,
		},
		{
			name:        "env no disables observer",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "No"},
			expected:    false,
		},
		{
			name:        "invalid env returns error",
			environment: map[string]string{"ORCHESTRA_OBSERVER": "maybe"},
			expectError: true,
		},
		{
			name:        "cli false overrides env 1",
			arguments:   []string{"--observer=false"},
			environment: map[string]string{"ORCHESTRA_OBSERVER": "1"},
			expected:    false,
		},
		{
			name:        "cli true overrides env 0",
			arguments:   []string{"--observer"},
			environment: map[string]string{"ORCHESTRA_OBSERVER": "0"},
			expected:    true,
		},
		{
			name:        "cli false overrides invalid env",
			arguments:   []string{"--observer=false"},
			environment: map[string]string{"ORCHESTRA_OBSERVER": "invalid"},
			expected:    false,
		},
		{
			name:      "toml profile enables observer",
			arguments: []string{"--profile", "observer-profile"},
			environment: map[string]string{
				"HOME": homeDirectory,
			},
			expected: true,
		},
		{
			name:      "env 0 overrides toml profile observer",
			arguments: []string{"--profile", "observer-profile"},
			environment: map[string]string{
				"HOME":               homeDirectory,
				"ORCHESTRA_OBSERVER": "0",
			},
			expected: false,
		},
		{
			name:      "cli false overrides toml profile observer",
			arguments: []string{"--profile", "observer-profile", "--observer=false"},
			environment: map[string]string{
				"HOME": homeDirectory,
			},
			expected: false,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			lookup := func(key string) (string, bool) {
				if testCase.environment == nil {
					return "", false
				}
				value, found := testCase.environment[key]
				return value, found
			}
			configuration, err := ParseConfiguration(testCase.arguments, lookup)
			if testCase.expectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, testCase.expected, configuration.Observer)
		})
	}
}

func TestObserverBridge_IssueBranchCreatesNoMailboxPresenceOrImplementingEvent(t *testing.T) {
	_, runGit := contractTestRepo(t, "Uzir")
	worktree := filepath.Join(t.TempDir(), "worktree-issue-113")
	runGit("worktree", "add", "-b", "issue-113", worktree)
	require.NoError(t, os.MkdirAll(filepath.Join(worktree, ".orchestra"), 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(worktree, ".orchestra", "subscriptions.yaml"),
		[]byte("subscriptions:\n  boveda: {repository: cafecito-games/boveda, events: [contract_changed]}\n"),
		0o600,
	))
	loadedSubscriptions, err := subscriptions.Load(t.Context(), "", worktree)
	require.NoError(t, err)
	require.Len(t, loadedSubscriptions, 1)
	assert.Equal(t, "cafecito-games/boveda", loadedSubscriptions[0].Repository)

	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "observer-bridge-token",
	})
	require.NoError(t, err)
	defer service.Close()

	_, err = service.PostRoomMessage(
		orchestrator.CallerIdentity{Kind: "operator", OperatorID: "ops"},
		orchestrator.PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "uzir",
			Kind:           "guidance",
			IdempotencyKey: "seed-guidance-1",
			Body:           "Keep review threads out of the lobby roster.",
		},
	)
	require.NoError(t, err)

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	hookDirectory := t.TempDir()
	claudeDirectory := t.TempDir()
	bridge := NewBridge(Configuration{
		Workspace:          worktree,
		Endpoint:           server.URL,
		Token:              "observer-bridge-token",
		ClientID:           "codex-observer",
		MailName:           "reviewer",
		MailHost:           "fabrica",
		Observer:           true,
		AntigravityHookDir: hookDirectory,
		ClaudeBridgeDir:    claudeDirectory,
	})
	bridge.codexConnectDelay = 10 * time.Millisecond

	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	bridgeContext, cancelBridge := context.WithCancel(t.Context())
	defer cancelBridge()

	bridgeDone := make(chan error, 1)
	go func() {
		defer stdoutWriter.Close()
		bridgeDone <- bridge.Run(bridgeContext, stdinReader, stdoutWriter)
	}()

	lines := make(chan map[string]any, 32)
	go func() {
		scanner := bufio.NewScanner(stdoutReader)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			var parsed map[string]any
			if json.Unmarshal(scanner.Bytes(), &parsed) == nil {
				lines <- parsed
			}
		}
	}()

	sendRequest := func(payload map[string]any) {
		t.Helper()
		encoded, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		_, writeErr := stdinWriter.Write(append(encoded, '\n'))
		require.NoError(t, writeErr)
	}

	awaitResponse := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-lines:
				if identifier, ok := message["id"].(float64); ok && identifier == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
			}
		}
	}

	// Initialize as Codex MCP client and verify observer instructions.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "codex-mcp-client", "version": "0.180.0"},
		},
	})
	initializeResponse := awaitResponse(1)
	initializeResult := initializeResponse["result"].(map[string]any)
	instructions := initializeResult["instructions"].(string)
	assert.Contains(t, instructions, "read-only observer mode")
	assert.NotContains(t, instructions, "Call set_status when starting")

	// Checkpoint hook and status line stay quiet and create no mailbox or loopback registry entries.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "inbox_checkpoint",
			"arguments": map[string]any{
				"client":    "codex",
				"event":     "PostToolUse",
				"sessionId": "thread-review-1",
			},
			"_meta": map[string]any{"threadId": "thread-review-1"},
		},
	})
	checkpointResponse := awaitResponse(2)
	checkpointContent := checkpointResponse["result"].(map[string]any)["content"].([]any)
	require.Len(t, checkpointContent, 1)
	assert.Empty(t, checkpointContent[0].(map[string]any)["text"])

	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "session_status",
			"arguments": map[string]any{},
		},
	})
	statusResponse := awaitResponse(3)
	statusContent := statusResponse["result"].(map[string]any)["content"].([]any)
	require.Len(t, statusContent, 1)
	assert.Empty(t, statusContent[0].(map[string]any)["text"])

	// Reading the lobby succeeds and sees seeded guidance.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "read_room",
			"arguments": map[string]any{"threadId": protocol.LobbyThreadID},
		},
	})
	readResponse := awaitResponse(4)
	readResult := readResponse["result"].(map[string]any)
	assert.NotEqual(t, true, readResult["isError"])
	structuredRead := readResult["structuredContent"].(map[string]any)
	messages := structuredRead["messages"].([]any)
	require.Len(t, messages, 1)
	assert.Equal(t, "Keep review threads out of the lobby roster.", messages[0].(map[string]any)["body"])

	// Listing mailboxes succeeds and shows zero observer entries.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "list_mailboxes",
			"arguments": map[string]any{
				"includeHidden":   true,
				"includeReleased": true,
			},
		},
	})
	listResponse := awaitResponse(5)
	listResult := listResponse["result"].(map[string]any)
	assert.NotEqual(t, true, listResult["isError"])
	assert.Empty(t, listResult["structuredContent"].(map[string]any)["mailboxes"])

	// Write and mailbox tools including local file post_artifact are rejected with forbidden.
	localArtifact := filepath.Join(t.TempDir(), "review.md")
	require.NoError(t, os.WriteFile(localArtifact, []byte("findings"), 0o600))
	for index, writeCall := range []struct {
		name      string
		arguments map[string]any
	}{
		{
			name: "post_room_message",
			arguments: map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "obs-post",
				"kind":           "guidance",
				"body":           "should fail",
			},
		},
		{
			name:      "set_status",
			arguments: map[string]any{"summary": "reviewing"},
		},
		{
			name:      "get_mail_identity",
			arguments: map[string]any{},
		},
		{
			name: "post_artifact",
			arguments: map[string]any{
				"threadId": protocol.LobbyThreadID,
				"filePath": localArtifact,
			},
		},
	} {
		requestID := float64(10 + index)
		sendRequest(map[string]any{
			"jsonrpc": "2.0",
			"id":      requestID,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      writeCall.name,
				"arguments": writeCall.arguments,
			},
		})
		errorResponse := awaitResponse(requestID)
		callResult := errorResponse["result"].(map[string]any)
		assert.Equal(t, true, callResult["isError"], "expected %s to fail", writeCall.name)
		errorText := callResult["content"].([]any)[0].(map[string]any)["text"].(string)
		assert.Contains(t, errorText, `"code":"forbidden"`)
	}

	assert.Nil(t, bridge.Mailbox())
	_, hasHookRecord := bridge.AntigravityHookRecord()
	assert.False(t, hasHookRecord)
	claudeEntries, err := os.ReadDir(claudeDirectory)
	require.NoError(t, err)
	assert.Empty(t, claudeEntries)

	// Verify static worktree subscriptions in .orchestra/subscriptions.yaml were suppressed by observer mode.
	bovedaContract, err := service.PostRoomMessage(
		orchestrator.CallerIdentity{Kind: "operator", OperatorID: "ops"},
		orchestrator.PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "main",
			Kind:           "contract",
			IdempotencyKey: "boveda-implementing-1",
			Body:           "Implementing cafecito-games/boveda#7",
			Blocks: []protocol.StructuredBlock{{
				Schema:  protocol.BlockSchemaContractEvent,
				Version: 1,
				Data: map[string]any{
					"event":      "implementing",
					"repository": "cafecito-games/boveda",
					"branch":     "issue-7",
					"issue":      7,
				},
			}},
		},
	)
	require.NoError(t, err)
	assert.Empty(t, bovedaContract.InterestedConsumers)

	require.NoError(t, stdinWriter.Close())
	require.NoError(t, <-bridgeDone)

	// Verify the hub recorded zero mailboxes, zero presence entries, and zero observer implementing events.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Empty(t, state.Mailboxes)
		lobbyMessages := state.RoomMessages[protocol.LobbyThreadID]
		require.Len(t, lobbyMessages, 2)
		assert.Equal(t, "guidance", lobbyMessages[0].Kind)
		assert.Equal(t, "boveda-implementing-1", state.RoomMessageReceipts["operator:ops\x00lobby\x00boveda-implementing-1"].IdempotencyKey)
		return nil
	}))
}

func TestObserverBridge_LegacyHubFallbackSuppressesBranchAnnouncementWritesAndNotifications(t *testing.T) {
	_, runGit := contractTestRepo(t, "Uzir")
	worktree := filepath.Join(t.TempDir(), "legacy-issue-113")
	runGit("worktree", "add", "-b", "issue-113", worktree)

	var registerObserverFlag atomic.Bool
	var registerMailObserverFlag atomic.Bool
	var registerPushCapableFlag atomic.Bool
	var receivedToolCalls atomic.Int32

	legacyMailbox := &protocol.AgentMailbox{
		ID:         "mbox-legacy",
		Address:    "legacy@fabrica",
		Handle:     "legacy",
		Host:       "fabrica",
		Kind:       "mcp-session",
		Status:     "online",
		Repository: "Uzir",
		Branch:     "issue-113",
	}

	legacyServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/orchestrator-client" {
			http.NotFound(writer, request)
			return
		}
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer connection.Close(websocket.StatusNormalClosure, "closed")

		_, payload, err := connection.Read(request.Context())
		if err != nil {
			return
		}
		var registration protocol.OrchestratorClientMessage
		if json.Unmarshal(payload, &registration) != nil {
			return
		}
		registerObserverFlag.Store(registration.Observer)
		if registration.Mail != nil {
			registerMailObserverFlag.Store(registration.Mail.Observer)
			registerPushCapableFlag.Store(registration.Mail.PushCapable)
		}

		// Simulate an older hub that ignores Observer, omits ServerCapabilityObserver,
		// and returns a non-nil Mailbox and ContractUpdate in welcome.
		welcomeBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:            "welcome",
			ProtocolVersion: protocol.ProtocolVersion,
			ClientID:        registration.ClientID,
			SessionID:       registration.SessionID,
			Capabilities:    []string{protocol.ServerCapabilityInboxCheckpoint},
			Mailbox:         legacyMailbox,
			ContractUpdate: &protocol.ContractUpdate{
				ThroughSequence: 1,
				Notices:         []protocol.ContractNotice{{Summary: "legacy contract notice", Urgent: true}},
			},
		})
		if connection.Write(request.Context(), websocket.MessageText, welcomeBytes) != nil {
			return
		}

		// Push unsolicited doorbell and mail.received frames to verify the observer bridge drops them.
		doorbellBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type: "doorbell",
			Doorbell: &protocol.DoorbellNotification{
				ThreadID:        protocol.LobbyThreadID,
				ThreadTitle:     "Lobby",
				ThroughSequence: 2,
				Summary:         "legacy doorbell",
				Urgent:          true,
				OccurredAt:      "2026-12-29T00:00:00Z",
			},
		})
		_ = connection.Write(request.Context(), websocket.MessageText, doorbellBytes)

		mailBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type: "mail.received",
			Mail: &protocol.MailNotification{
				MailboxAddress: "legacy@fabrica",
				Message: protocol.MailMessage{
					ID:          "mail-legacy-1",
					FromAddress: "peer@fabrica",
					ToAddress:   "legacy@fabrica",
					Body:        "legacy mail push",
				},
				OccurredAt: "2026-12-29T00:00:00Z",
			},
		})
		_ = connection.Write(request.Context(), websocket.MessageText, mailBytes)

		for {
			_, incomingBytes, readErr := connection.Read(request.Context())
			if readErr != nil {
				return
			}
			var incoming protocol.OrchestratorClientMessage
			if json.Unmarshal(incomingBytes, &incoming) != nil {
				continue
			}
			if incoming.Type == "tool.call" {
				receivedToolCalls.Add(1)
				replyBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "tool.result",
					RequestID: incoming.RequestID,
					Mailbox:   legacyMailbox,
					Result:    json.RawMessage(`{"messages":[],"claims":[]}`),
				})
				_ = connection.Write(request.Context(), websocket.MessageText, replyBytes)
			}
		}
	}))
	defer legacyServer.Close()

	bridge := NewBridge(Configuration{
		Workspace: worktree,
		Endpoint:  legacyServer.URL,
		ClientID:  "legacy-observer",
		Observer:  true,
	})

	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	bridgeContext, cancelBridge := context.WithCancel(t.Context())
	defer cancelBridge()

	bridgeDone := make(chan error, 1)
	go func() {
		defer stdoutWriter.Close()
		bridgeDone <- bridge.Run(bridgeContext, stdinReader, stdoutWriter)
	}()

	var channelPushCount atomic.Int32
	lines := make(chan map[string]any, 32)
	go func() {
		scanner := bufio.NewScanner(stdoutReader)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			var parsed map[string]any
			if json.Unmarshal(scanner.Bytes(), &parsed) == nil {
				if method, _ := parsed["method"].(string); method == "notifications/claude/channel" {
					channelPushCount.Add(1)
				}
				lines <- parsed
			}
		}
	}()

	sendRequest := func(payload map[string]any) {
		t.Helper()
		encoded, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		_, writeErr := stdinWriter.Write(append(encoded, '\n'))
		require.NoError(t, writeErr)
	}

	awaitResponse := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-lines:
				if identifier, ok := message["id"].(float64); ok && identifier == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
			}
		}
	}

	// Declare experimental claude/channel capability on initialize; observer mode must still register PushCapable=false.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities": map[string]any{
				"experimental": map[string]any{
					"claude/channel": map[string]any{},
				},
			},
			"clientInfo": map[string]any{"name": "claude-code", "version": "2.1.358"},
		},
	})
	_ = awaitResponse(1)

	_, err := bridge.awaitConnection(t.Context())
	require.NoError(t, err)
	assert.True(t, registerObserverFlag.Load())
	assert.True(t, registerMailObserverFlag.Load())
	assert.False(t, registerPushCapableFlag.Load())
	assert.Nil(t, bridge.Mailbox())

	// Write calls (including non-list resource_claims) are blocked locally before reaching the legacy hub.
	for index, writeCall := range []struct {
		name      string
		arguments map[string]any
	}{
		{
			name:      "post_room_message",
			arguments: map[string]any{"threadId": "lobby", "idempotencyKey": "k1", "kind": "guidance", "body": "hi"},
		},
		{
			name:      "resource_claims",
			arguments: map[string]any{"action": "unknown", "repository": "cafecito-games/uzir"},
		},
		{
			name:      "resource_claims",
			arguments: map[string]any{},
		},
	} {
		requestID := float64(10 + index)
		sendRequest(map[string]any{
			"jsonrpc": "2.0",
			"id":      requestID,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      writeCall.name,
				"arguments": writeCall.arguments,
			},
		})
		reply := awaitResponse(requestID)
		assert.Equal(t, true, reply["result"].(map[string]any)["isError"])
	}
	assert.Equal(t, int32(0), receivedToolCalls.Load())

	// Read calls (read_room and resource_claims action="list") forward normally, do not store legacy Mailbox,
	// and do not append legacy contract notices.
	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      20,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "read_room",
			"arguments": map[string]any{"threadId": "lobby"},
		},
	})
	readReply := awaitResponse(20)
	readResult := readReply["result"].(map[string]any)
	assert.NotEqual(t, true, readResult["isError"])
	assert.Len(t, readResult["content"].([]any), 1)

	sendRequest(map[string]any{
		"jsonrpc": "2.0",
		"id":      21,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "resource_claims",
			"arguments": map[string]any{"action": "list", "repository": "cafecito-games/uzir"},
		},
	})
	listClaimsReply := awaitResponse(21)
	assert.NotEqual(t, true, listClaimsReply["result"].(map[string]any)["isError"])

	assert.Equal(t, int32(2), receivedToolCalls.Load())
	assert.Nil(t, bridge.Mailbox())
	assert.Equal(t, int32(0), channelPushCount.Load())

	require.NoError(t, stdinWriter.Close())
	require.NoError(t, <-bridgeDone)
}
