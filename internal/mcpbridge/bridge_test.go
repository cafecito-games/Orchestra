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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/slave"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func TestToolDefinitionsForRelayScopes(t *testing.T) {
	definitions := toolDefinitionsForScopes(protocol.RelayToolNames)
	names := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		names = append(names, definition.Name)
	}
	assert.Equal(t, protocol.RelayToolNames, names)
}

func TestStdioBridgeInitializeToolsCallArtifactUploadAndDoorbell(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store:            openedStore,
		Token:            "bridge-token",
		DoorbellDebounce: 25 * time.Millisecond,
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	bridge := NewBridge(Configuration{
		Endpoint: server.URL,
		Token:    "bridge-token",
		ClientID: "claude-desktop",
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

	sendLine := func(payload string) {
		t.Helper()
		_, writeErr := stdinWriter.Write([]byte(payload + "\n"))
		require.NoError(t, writeErr)
	}

	readResponseByID := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-lines:
				if idValue, ok := message["id"].(float64); ok && idValue == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
			}
		}
	}

	sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"bridge-test","version":"1.0.0"}}}`)
	initializeResponse := readResponseByID(1)
	initializeJSON, _ := json.Marshal(initializeResponse)
	assert.Contains(t, string(initializeJSON), "claude/channel")

	sendLine(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	listResponse := readResponseByID(2)
	listRawBytes, marshalErr := json.Marshal(listResponse)
	require.NoError(t, marshalErr)
	assert.NotContains(t, string(listRawBytes), `"outputSchema":null`)
	listResult := listResponse["result"].(map[string]any)
	toolsSlice := listResult["tools"].([]any)
	assert.Len(t, toolsSlice, len(protocol.OrchestratorToolNames)+3) // watch_contract, inbox_checkpoint, and session_status are stdio-only
	bridgeToolsByName := map[string]map[string]any{}
	for _, rawTool := range toolsSlice {
		toolMap := rawTool.(map[string]any)
		if outputSchema, hasKey := toolMap["outputSchema"]; hasKey {
			assert.NotNil(t, outputSchema, "tool %s must not emit null outputSchema", toolMap["name"])
		}
		bridgeToolsByName[toolMap["name"].(string)] = toolMap
	}
	_, bridgeCreateHasOutput := bridgeToolsByName["create_thread"]["outputSchema"]
	assert.False(t, bridgeCreateHasOutput)
	_, bridgeContextOutputIsObject := bridgeToolsByName["get_thread_context"]["outputSchema"].(map[string]any)
	assert.True(t, bridgeContextOutputIsObject)
	_, bridgeApprovalsOutputIsObject := bridgeToolsByName["list_approvals"]["outputSchema"].(map[string]any)
	assert.True(t, bridgeApprovalsOutputIsObject)

	sendLine(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_thread","arguments":{"title":"Bridge Test Thread","attach":true}}}`)
	createResponse := readResponseByID(3)
	structured := createResponse["result"].(map[string]any)["structuredContent"].(map[string]any)
	threadObject := structured["thread"].(map[string]any)
	threadID := threadObject["id"].(string)
	assert.True(t, strings.HasPrefix(threadID, "thread-"))

	localArtifactPath := filepath.Join(t.TempDir(), "notes.md")
	require.NoError(t, os.WriteFile(localArtifactPath, []byte("# Design Notes\nVerified via MCP bridge.\n"), 0o600))

	postCall, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "post_artifact",
			"arguments": map[string]any{
				"threadId": threadID,
				"filePath": localArtifactPath,
				"summary":  "Design notes markdown",
			},
		},
	})
	sendLine(string(postCall))
	artifactResponse := readResponseByID(4)
	artifactText, _ := json.Marshal(artifactResponse)
	assert.Contains(t, string(artifactText), `"uploaded":true`)

	_, err = service.UpdateThread(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "cli"}, orchestrator.UpdateThreadInput{
		ThreadID: threadID,
		Summary:  new("Trigger doorbell from operator"),
	})
	require.NoError(t, err)

	deadline := time.After(3 * time.Second)
	foundDoorbell := false
	for !foundDoorbell {
		select {
		case message := <-lines:
			if method, _ := message["method"].(string); method == "notifications/claude/channel" {
				foundDoorbell = true
			}
		case <-deadline:
			require.Fail(t, "timed out waiting for notifications/claude/channel doorbell")
		}
	}

	_ = stdinWriter.Close()
	require.NoError(t, <-bridgeDone)
}

func TestStdioBridgeAgentMailIdentityRenameAndLiveChannelPush(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "mail-bridge-token",
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	type liveBridgeClient struct {
		stdinWriter *io.PipeWriter
		lines       chan map[string]any
		done        chan error
	}

	startClient := func(configuration Configuration) *liveBridgeClient {
		bridge := NewBridge(configuration)
		stdinReader, stdinWriter := io.Pipe()
		stdoutReader, stdoutWriter := io.Pipe()

		bridgeContext, cancelBridge := context.WithCancel(context.Background())
		doneChannel := make(chan error, 1)
		go func() {
			defer stdoutWriter.Close()
			doneChannel <- bridge.Run(bridgeContext, stdinReader, stdoutWriter)
		}()

		linesChannel := make(chan map[string]any, 32)
		go func() {
			scanner := bufio.NewScanner(stdoutReader)
			scanner.Buffer(make([]byte, 64*1024), 1024*1024)
			for scanner.Scan() {
				var parsed map[string]any
				if json.Unmarshal(scanner.Bytes(), &parsed) == nil {
					linesChannel <- parsed
				}
			}
		}()

		t.Cleanup(func() {
			_ = stdinWriter.Close()
			cancelBridge()
			<-doneChannel
		})

		return &liveBridgeClient{
			stdinWriter: stdinWriter,
			lines:       linesChannel,
			done:        doneChannel,
		}
	}

	sendRPC := func(client *liveBridgeClient, payload any) {
		t.Helper()
		encoded, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		_, writeErr := client.stdinWriter.Write(append(encoded, '\n'))
		require.NoError(t, writeErr)
	}

	readByID := func(client *liveBridgeClient, expectedID float64, bufferedNotifications *[]map[string]any) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-client.lines:
				if idValue, ok := message["id"].(float64); ok && idValue == expectedID {
					return message
				}
				if bufferedNotifications != nil {
					*bufferedNotifications = append(*bufferedNotifications, message)
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
				return nil
			}
		}
	}

	claudeClient := startClient(Configuration{
		Endpoint:  server.URL,
		Token:     "mail-bridge-token",
		ClientID:  "mcp-client-alpha",
		MailName:  "claude1234",
		MailHost:  "fabrica",
		Workspace: "/workspaces/frontend",
		ProcessID: 1234,
	})
	codexClient := startClient(Configuration{
		Endpoint:  server.URL,
		Token:     "mail-bridge-token",
		ClientID:  "mcp-client-beta",
		MailName:  "codex345",
		MailHost:  "bunker",
		Workspace: "/workspaces/backend",
		ProcessID: 345,
	})

	var claudeNotifications []map[string]any
	sendRPC(claudeClient, map[string]any{
		"jsonrpc": "2.0",
		"id":      "discover-1",
		"method":  "server/discover",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion": "2026-07-28",
				"io.modelcontextprotocol/clientInfo": map[string]string{
					"name":    "claude-code",
					"version": "2.1.314",
				},
			},
		},
	})
	sendRPC(claudeClient, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{"experimental": map[string]any{"claude/channel": map[string]any{}}},
			"clientInfo":      map[string]string{"name": "", "version": "1.0.0"},
		},
	})
	_ = readByID(claudeClient, 1, &claudeNotifications)

	sendRPC(codexClient, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]string{"name": "codex-mcp-client", "version": "1.0.0"},
		},
	})
	_ = readByID(codexClient, 1, nil)

	claudeRequestID := float64(10)
	require.Eventually(t, func() bool {
		claudeRequestID++
		sendRPC(claudeClient, map[string]any{
			"jsonrpc": "2.0",
			"id":      claudeRequestID,
			"method":  "tools/call",
			"params":  map[string]any{"name": "get_mail_identity", "arguments": map[string]any{}},
		})
		response := readByID(claudeClient, claudeRequestID, &claudeNotifications)
		resultMap, _ := response["result"].(map[string]any)
		structured, _ := resultMap["structuredContent"].(map[string]any)
		mailboxObject, _ := structured["mailbox"].(map[string]any)
		return mailboxObject["address"] == "claude1234@fabrica" && mailboxObject["pushCapable"] == true
	}, 3*time.Second, 50*time.Millisecond)

	codexRequestID := float64(10)
	require.Eventually(t, func() bool {
		codexRequestID++
		sendRPC(codexClient, map[string]any{
			"jsonrpc": "2.0",
			"id":      codexRequestID,
			"method":  "tools/call",
			"params":  map[string]any{"name": "get_mail_identity", "arguments": map[string]any{}},
		})
		response := readByID(codexClient, codexRequestID, nil)
		resultMap, _ := response["result"].(map[string]any)
		structured, _ := resultMap["structuredContent"].(map[string]any)
		mailboxObject, _ := structured["mailbox"].(map[string]any)
		return mailboxObject["address"] == "codex345@bunker" && mailboxObject["pushCapable"] != true
	}, 3*time.Second, 50*time.Millisecond)

	claudeRequestID++
	sendRPC(claudeClient, map[string]any{
		"jsonrpc": "2.0",
		"id":      claudeRequestID,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "set_mail_identity",
			"arguments": map[string]any{"name": "ui-lead"},
		},
	})
	renameResponse := readByID(claudeClient, claudeRequestID, &claudeNotifications)
	renameStructured := renameResponse["result"].(map[string]any)["structuredContent"].(map[string]any)
	renamedMailbox := renameStructured["mailbox"].(map[string]any)
	assert.Equal(t, "ui-lead@fabrica", renamedMailbox["address"])

	codexRequestID++
	sendRPC(codexClient, map[string]any{
		"jsonrpc": "2.0",
		"id":      codexRequestID,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "send_mail",
			"arguments": map[string]any{
				"idempotencyKey": "bridge-mail-1",
				"to":             "claude1234@fabrica",
				"subject":        "Schema updated",
				"body":           "Updated GraphQL schema on bunker; ready for UI codegen.",
			},
		},
	})
	sendResponse := readByID(codexClient, codexRequestID, nil)
	sendResult := sendResponse["result"].(map[string]any)
	assert.NotEqual(t, true, sendResult["isError"])
	sent := sendResult["structuredContent"].(map[string]any)["message"].(map[string]any)
	assert.NotEmpty(t, sent["pushAttemptedAt"])
	assert.Equal(t, false, sent["read"])

	checkMailNotification := func(candidate map[string]any) bool {
		t.Helper()
		if method, _ := candidate["method"].(string); method != "notifications/claude/channel" {
			return false
		}
		parameters, _ := candidate["params"].(map[string]any)
		metadata, _ := parameters["meta"].(map[string]any)
		if metadata["kind"] != "agent_mail" {
			return false
		}
		assert.Equal(t, "codex345@bunker", metadata["from"])
		assert.Equal(t, "ui-lead@fabrica", metadata["to"])
		contentText, _ := parameters["content"].(string)
		assert.Contains(t, contentText, "Updated GraphQL schema on bunker")
		return true
	}

	foundMailPush := slices.ContainsFunc(claudeNotifications, checkMailNotification)
	deadline := time.After(4 * time.Second)
	for !foundMailPush {
		select {
		case incoming := <-claudeClient.lines:
			if checkMailNotification(incoming) {
				foundMailPush = true
			}
		case <-deadline:
			require.Fail(t, "timed out waiting for notifications/claude/channel agent_mail push")
		}
	}

	// The receiving client ignores channel notifications. Only the next
	// successful tool result should alert it, even after a dispatched push.
	call := func(client *liveBridgeClient, id float64, name string, args map[string]any) []any {
		t.Helper()
		sendRPC(client, map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "tools/call",
			"params": map[string]any{"name": name, "arguments": args},
		})
		result := readByID(client, id, nil)["result"].(map[string]any)
		require.NotEqual(t, true, result["isError"])
		content := result["content"].([]any)
		original, err := json.Marshal(result["structuredContent"])
		require.NoError(t, err)
		assert.JSONEq(t, string(original), content[0].(map[string]any)["text"].(string))
		return content
	}
	hint := call(claudeClient, 1001, "list_threads", map[string]any{})
	require.Len(t, hint, 2)
	assert.Contains(t, hint[1].(map[string]any)["text"], "Unread mail: 1")
	assert.Len(t, call(claudeClient, 1002, "list_threads", map[string]any{}), 1)
	inbox := call(claudeClient, 1003, "read_mail", map[string]any{"unreadOnly": true})
	assert.Contains(t, inbox[0].(map[string]any)["text"], "Updated GraphQL schema")

	operator := orchestrator.CallerIdentity{Kind: "operator", OperatorID: "ops"}
	direct, err := service.SendMail(operator, orchestrator.SendMailInput{
		IdempotencyKey: "missed", To: "codex345@bunker", Body: "Private question",
	})
	require.NoError(t, err)
	assert.Empty(t, direct.Message.PushAttemptedAt)
	_, err = service.PostRoomMessage(operator, orchestrator.PostRoomMessageInput{
		ThreadID: protocol.LobbyThreadID, IdempotencyKey: "question", Kind: "question", Body: "Who owns this?",
	})
	require.NoError(t, err)
	hint = call(codexClient, 1004, "list_threads", map[string]any{})
	require.Len(t, hint, 2)
	text := hint[1].(map[string]any)["text"].(string)
	assert.Contains(t, text, "read_mail")
	assert.Contains(t, text, "read_room")
	assert.NotContains(t, text, "Private question")
	assert.NotContains(t, text, "Who owns this?")
	assert.Len(t, call(codexClient, 1005, "list_threads", map[string]any{}), 1)
	wait := call(codexClient, 1006, "wait_for_mail", map[string]any{"timeoutMilliseconds": 10})
	assert.Contains(t, wait[0].(map[string]any)["text"], "Private question")
	read := call(codexClient, 1007, "read_room", map[string]any{"threadId": protocol.LobbyThreadID})
	assert.Contains(t, read[0].(map[string]any)["text"], "Who owns this?")
}

func TestStdioBridgeErrorHandlingAndResilience(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "test-bridge-token",
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	bridge := NewBridge(Configuration{
		Endpoint: server.URL,
		Token:    "test-bridge-token",
		ClientID: "claude-desktop",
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

	sendLine := func(payload string) {
		t.Helper()
		_, writeErr := stdinWriter.Write([]byte(payload + "\n"))
		require.NoError(t, writeErr)
	}

	readResponseByID := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-lines:
				if idValue, ok := message["id"].(float64); ok && idValue == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
				return nil
			}
		}
	}

	sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"bridge-test","version":"1.0.0"}}}`)
	initResp := readResponseByID(1)
	require.NotNil(t, initResp)

	// 1. Invalid JSON-RPC stdin frame recovery without crashing
	sendLine(`{"jsonrpc":"2.0","id":99,"method":"unknown/invalid_method","params":{}}`)
	invalidResponse := readResponseByID(99)
	assert.NotNil(t, invalidResponse)
	assert.NotNil(t, invalidResponse["error"])

	sendLine(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
	listResponse := readResponseByID(2)
	assert.NotNil(t, listResponse)
	assert.NotNil(t, listResponse["result"])

	// 2. post_artifact with missing local file
	sendLine(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"post_artifact","arguments":{"filePath":"/tmp/nonexistent-file-xyz-12345.md"}}}`)
	missingFileResponse := readResponseByID(3)
	assert.NotNil(t, missingFileResponse)
	missingResult, _ := missingFileResponse["result"].(map[string]any)
	assert.Equal(t, true, missingResult["isError"])
	contentList, _ := missingResult["content"].([]any)
	require.NotEmpty(t, contentList)
	firstContent, _ := contentList[0].(map[string]any)
	assert.Contains(t, firstContent["text"], "filePath must name an existing regular file")

	_ = stdinWriter.Close()
	require.NoError(t, <-bridgeDone)
}

type testCustomRoundTripper struct {
	base     http.RoundTripper
	override func(*http.Request) (*http.Response, error)
}

func (tripper testCustomRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	if tripper.override != nil {
		if response, err := tripper.override(request); response != nil || err != nil {
			return response, err
		}
	}
	base := tripper.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(request)
}

func TestStdioBridgeMasterHTTPErrorPropagation(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "test-bridge-token",
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	customHTTPClient := &http.Client{
		Transport: testCustomRoundTripper{
			override: func(request *http.Request) (*http.Response, error) {
				if request.Method == http.MethodPut && strings.Contains(request.URL.Path, "/content") {
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       io.NopCloser(strings.NewReader("internal storage failure")),
						Header:     make(http.Header),
					}, nil
				}
				return nil, nil
			},
		},
	}

	bridge := NewBridge(Configuration{
		Endpoint:   server.URL,
		Token:      "test-bridge-token",
		ClientID:   "claude-desktop",
		HTTPClient: customHTTPClient,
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

	sendLine := func(payload string) {
		t.Helper()
		_, writeErr := stdinWriter.Write([]byte(payload + "\n"))
		require.NoError(t, writeErr)
	}

	readResponseByID := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case message := <-lines:
				if idValue, ok := message["id"].(float64); ok && idValue == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
				return nil
			}
		}
	}

	sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"bridge-test","version":"1.0.0"}}}`)
	initResp := readResponseByID(1)
	require.NotNil(t, initResp)

	sendLine(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_thread","arguments":{"title":"HTTP Error Thread"}}}`)
	createResp := readResponseByID(2)
	structured := createResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	threadObject := structured["thread"].(map[string]any)
	threadID := threadObject["id"].(string)

	localArtifactPath := filepath.Join(t.TempDir(), "upload_fail.txt")
	require.NoError(t, os.WriteFile(localArtifactPath, []byte("some content"), 0o600))

	postCall, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "post_artifact",
			"arguments": map[string]any{
				"threadId": threadID,
				"filePath": localArtifactPath,
				"summary":  "test upload",
			},
		},
	})
	sendLine(string(postCall))
	uploadFailResponse := readResponseByID(3)
	require.NotNil(t, uploadFailResponse)
	uploadResult, _ := uploadFailResponse["result"].(map[string]any)
	assert.Equal(t, true, uploadResult["isError"])
	contentList, _ := uploadResult["content"].([]any)
	require.NotEmpty(t, contentList)
	firstContent, _ := contentList[0].(map[string]any)
	assert.Contains(t, firstContent["text"], "artifact upload returned HTTP 500")

	sendLine(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"send_mail","arguments":{"to":""}}}`)
	rpcErrorResponse := readResponseByID(4)
	require.NotNil(t, rpcErrorResponse)
	rpcResult, _ := rpcErrorResponse["result"].(map[string]any)
	assert.Equal(t, true, rpcResult["isError"])

	_ = stdinWriter.Close()
	require.NoError(t, <-bridgeDone)
}

func TestBridgeAutoDiscoversAndHotReloadsConnectionFile(t *testing.T) {
	temporaryHome := t.TempDir()
	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}

	configuration, err := ParseConfiguration(nil, lookupEnvironment)
	require.NoError(t, err)
	assert.False(t, configuration.EndpointExplicit)
	assert.False(t, configuration.TokenExplicit)
	require.NotEmpty(t, configuration.ConnectionFilePath)

	bridge := NewBridge(configuration)
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()

	bridgeContext, cancelBridge := context.WithCancel(t.Context())
	defer cancelBridge()

	go func() {
		defer stdoutWriter.Close()
		_ = bridge.Run(bridgeContext, stdinReader, stdoutWriter)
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

	sendLine := func(payload string) {
		t.Helper()
		_, writeErr := stdinWriter.Write([]byte(payload + "\n"))
		require.NoError(t, writeErr)
	}
	readResponseByID := func(expectedID float64) map[string]any {
		t.Helper()
		deadline := time.After(8 * time.Second)
		for {
			select {
			case message := <-lines:
				if idValue, ok := message["id"].(float64); ok && idValue == expectedID {
					return message
				}
			case <-deadline:
				require.Failf(t, "timeout", "timed out waiting for response id %v", expectedID)
				return nil
			}
		}
	}

	sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"antigravity","version":"1.0.0"}}}`)
	_ = readResponseByID(1)

	firstStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer firstStore.Close()
	firstService, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: firstStore,
		Token: "first-dynamic-token",
	})
	require.NoError(t, err)
	defer firstService.Close()
	firstServer := httptest.NewServer(firstService.Handler())

	require.NoError(t, localstate.WriteConnectionState(configuration.ConnectionFilePath, localstate.ConnectionState{
		Endpoint: firstServer.URL,
		Token:    "first-dynamic-token",
	}))

	sendLine(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_thread","arguments":{"title":"First Dynamic Master"}}}`)
	firstCreate := readResponseByID(2)
	assert.NotEqual(t, true, firstCreate["result"].(map[string]any)["isError"])

	firstServer.Close()

	secondStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer secondStore.Close()
	secondService, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: secondStore,
		Token: "second-rotated-token",
	})
	require.NoError(t, err)
	defer secondService.Close()
	secondServer := httptest.NewServer(secondService.Handler())
	defer secondServer.Close()

	require.NoError(t, localstate.WriteConnectionState(configuration.ConnectionFilePath, localstate.ConnectionState{
		Endpoint: secondServer.URL,
		Token:    "second-rotated-token",
	}))

	sendLine(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_thread","arguments":{"title":"Second Dynamic Master"}}}`)
	secondCreate := readResponseByID(3)
	assert.NotEqual(t, true, secondCreate["result"].(map[string]any)["isError"])
}

func TestBridgeReconnectDropsInsecureTLSClientWhenSwitchingToStrictRemoteMaster(t *testing.T) {
	temporaryHome := t.TempDir()
	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}

	connectionFilePath := localstate.ResolveConnectionFilePath(lookupEnvironment)
	require.NotEmpty(t, connectionFilePath)

	localTLSServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer localTLSServer.Close()

	// Seed local master connection.json with TLSInsecure=true so ParseConfiguration
	// initializes configuration.HTTPClient with InsecureSkipVerify=true.
	require.NoError(t, localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:    localTLSServer.URL,
		AuthMode:    "token",
		Token:       "local-insecure-token",
		TLSInsecure: true,
		ProcessID:   os.Getpid(),
		Source:      localstate.ConnectionSourceMaster,
	}))

	configuration, err := ParseConfiguration(nil, lookupEnvironment)
	require.NoError(t, err)
	assert.False(t, configuration.TLSExplicit)
	require.NotNil(t, configuration.HTTPClient)

	bridge := NewBridge(configuration)

	initialEndpoint, initialToken, initialClient := bridge.resolveConnectionTarget()
	assert.Equal(t, localTLSServer.URL, initialEndpoint)
	assert.Equal(t, "local-insecure-token", initialToken)
	require.NotNil(t, initialClient)
	initialTransport, ok := initialClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.NotNil(t, initialTransport.TLSClientConfig)
	assert.True(t, initialTransport.TLSClientConfig.InsecureSkipVerify)

	// Stop the local insecure TLS master and advertise a remote HTTPS master
	// with strict TLS verification (TLSInsecure=false, TLSCACert="").
	localTLSServer.Close()

	remoteSelfSignedServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer remoteSelfSignedServer.Close()

	slaveConnectionPath := localstate.SlaveConnectionFilePath(connectionFilePath)
	require.NoError(t, localstate.WriteConnectionState(slaveConnectionPath, localstate.ConnectionState{
		Endpoint:    remoteSelfSignedServer.URL,
		AuthMode:    "tailscale",
		Token:       "",
		TLSCACert:   "",
		TLSInsecure: false,
		ProcessID:   os.Getpid(),
		Source:      localstate.ConnectionSourceSlave,
	}))

	reconnectedEndpoint, reconnectedToken, reconnectedClient := bridge.resolveConnectionTarget()
	assert.Equal(t, remoteSelfSignedServer.URL, reconnectedEndpoint)
	assert.Empty(t, reconnectedToken, "must not leak previous local master token to remote tailscale master")
	require.NotNil(t, reconnectedClient)

	if transport, hasTransport := reconnectedClient.Transport.(*http.Transport); hasTransport && transport != nil && transport.TLSClientConfig != nil {
		assert.False(t, transport.TLSClientConfig.InsecureSkipVerify)
	}

	// Verify the reconnected HTTP client enforces TLS certificate verification against an untrusted cert.
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, remoteSelfSignedServer.URL, nil)
	require.NoError(t, err)
	response, dialErr := reconnectedClient.Do(request)
	if response != nil {
		_ = response.Body.Close()
	}
	require.Error(t, dialErr, "strict remote target must reject untrusted TLS certificate rather than reusing InsecureSkipVerify")
}

func TestBridgeDoesNotLeakTokenForControlAgentEndpointAndSurvivesMissingDiscoveredCA(t *testing.T) {
	temporaryHome := t.TempDir()
	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}
	connectionFilePath := localstate.ResolveConnectionFilePath(lookupEnvironment)
	require.NotEmpty(t, connectionFilePath)

	// 1. Discovered Master A is at https://gateway.example/orchestra with a bearer token.
	require.NoError(t, localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:  "https://gateway.example/orchestra",
		AuthMode:  "token",
		Token:     "master-a-secret-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	// Explicit --endpoint pointing at wss://gateway.example/orchestra/control-agent or
	// https://gateway.example/orchestra/orchestrator-client must NOT match Master A
	// (orchestratorClientWebSocketURLFromEndpoint appends /orchestrator-client unconditionally).
	for _, differentEndpoint := range []string{
		"wss://gateway.example/orchestra/control-agent",
		"https://gateway.example/orchestra/orchestrator-client",
		"wss://gateway.example/orchestra/orchestrator-client",
	} {
		mismatchedConfig, parseErr := ParseConfiguration(
			[]string{"--endpoint", differentEndpoint},
			lookupEnvironment,
		)
		require.NoError(t, parseErr)
		assert.Empty(t, mismatchedConfig.Token, "must not borrow Master A token for %s", differentEndpoint)
	}

	// Matching base URL (with trailing slash / wss scheme) DOES inherit Master A's token.
	matchingConfig, err := ParseConfiguration(
		[]string{"--endpoint", "wss://gateway.example/orchestra/"},
		lookupEnvironment,
	)
	require.NoError(t, err)
	assert.Equal(t, "master-a-secret-token", matchingConfig.Token)

	// 2. A stale discovered slave record referencing a deleted/nonexistent CA file must NOT crash ParseConfiguration.
	require.NoError(t, os.Remove(connectionFilePath))
	missingCAPath := filepath.Join(t.TempDir(), "deleted-ca.pem")
	staleSlavePath := localstate.SlaveProcessConnectionFilePath(connectionFilePath, 99999997)
	require.NoError(t, localstate.WriteConnectionState(staleSlavePath, localstate.ConnectionState{
		Endpoint:  "https://100.77.10.50:8787",
		AuthMode:  "token",
		Token:     "stale-slave-token",
		TLSCACert: missingCAPath,
		ProcessID: 99999997,
		Source:    localstate.ConnectionSourceSlave,
	}))

	startupConfig, err := ParseConfiguration(nil, lookupEnvironment)
	require.NoError(t, err, "stale discovered CA file must not fail orchestra mcp startup")
	assert.False(t, startupConfig.TLSExplicit)

	// Explicit --tls-ca pointing to a missing file MUST still fail fast.
	_, explicitErr := ParseConfiguration([]string{"--tls-ca", missingCAPath}, lookupEnvironment)
	require.Error(t, explicitErr)
}

func TestResolveHTTPURLFromEndpoint_PreservesReverseProxyPrefix(t *testing.T) {
	testCases := []struct {
		name     string
		endpoint string
		target   string
		expected string
	}{
		{
			name:     "prepends reverse-proxy prefix for root-relative artifact upload path",
			endpoint: "https://gateway.example/orchestra",
			target:   "/api/artifacts/art-1/content?upload=1",
			expected: "https://gateway.example/orchestra/api/artifacts/art-1/content?upload=1",
		},
		{
			name:     "prepends reverse-proxy prefix with trailing slash and wss scheme",
			endpoint: "wss://gateway.example/orchestra/",
			target:   "/api/artifacts/art-2/content",
			expected: "https://gateway.example/orchestra/api/artifacts/art-2/content",
		},
		{
			name:     "unconditionally prepends /api reverse-proxy prefix before /api/artifacts path",
			endpoint: "https://gateway.example/api",
			target:   "/api/artifacts/art-3/content",
			expected: "https://gateway.example/api/api/artifacts/art-3/content",
		},
		{
			name:     "root endpoint without prefix",
			endpoint: "http://127.0.0.1:8787",
			target:   "/api/artifacts/art-4/content",
			expected: "http://127.0.0.1:8787/api/artifacts/art-4/content",
		},
		{
			name:     "preserves percent-escaped path prefix such as %2F",
			endpoint: "https://gateway.example/team%2Fa",
			target:   "/api/artifacts/art-6/content",
			expected: "https://gateway.example/team%2Fa/api/artifacts/art-6/content",
		},
		{
			name:     "preserves trailing %2F in base path without stripping it",
			endpoint: "https://gateway.example/team%2F",
			target:   "/api/artifacts/art-7/content",
			expected: "https://gateway.example/team%2F/api/artifacts/art-7/content",
		},
		{
			name:     "absolute target URL unchanged",
			endpoint: "https://gateway.example/orchestra",
			target:   "https://storage.example/upload/art-5",
			expected: "https://storage.example/upload/art-5",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			resolved, err := resolveHTTPURLFromEndpoint(testCase.endpoint, testCase.target)
			require.NoError(t, err)
			assert.Equal(t, testCase.expected, resolved)
		})
	}

	// Verify orchestratorClientWebSocketURLFromEndpoint preserves percent-escaped prefixes.
	wsEscaped, err := orchestratorClientWebSocketURLFromEndpoint("https://gateway.example/team%2Fa")
	require.NoError(t, err)
	assert.Equal(t, "wss://gateway.example/team%2Fa/orchestrator-client", wsEscaped)

	wsTrailingEscaped, err := orchestratorClientWebSocketURLFromEndpoint("https://gateway.example/team%2F/")
	require.NoError(t, err)
	assert.Equal(t, "wss://gateway.example/team%2F/orchestrator-client", wsTrailingEscaped)
}

func TestInvokePostArtifact_PinsTargetSessionAcrossFailover(t *testing.T) {
	temporaryHome := t.TempDir()
	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}
	connectionFilePath := localstate.ResolveConnectionFilePath(lookupEnvironment)

	var masterBUploads atomic.Int32
	masterB := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPut || strings.HasPrefix(request.URL.Path, "/api/artifacts/") {
			masterBUploads.Add(1)
		}
		writer.WriteHeader(http.StatusNotFound)
	}))
	defer masterB.Close()

	var masterAUploads atomic.Int32
	var masterAUploadAuth atomic.Value
	masterA := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/api/artifacts/art-pinned/content" && request.Method == http.MethodPut {
			masterAUploads.Add(1)
			masterAUploadAuth.Store(request.Header.Get("Authorization"))
			writer.Header().Set("Content-Type", "application/json")
			_, _ = writer.Write([]byte(`{"artifact":{"id":"art-pinned"}}`))
			return
		}
		if request.URL.Path != "/orchestrator-client" {
			http.NotFound(writer, request)
			return
		}
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer func() {
			_ = connection.Close(websocket.StatusNormalClosure, "done")
		}()

		// Complete register/welcome handshake.
		_, _, readErr := connection.Read(request.Context())
		if readErr != nil {
			return
		}
		welcomeMessage, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:      "welcome",
			SessionID: "sess-master-a",
		})
		if writeErr := connection.Write(request.Context(), websocket.MessageText, welcomeMessage); writeErr != nil {
			return
		}

		for {
			_, payload, err := connection.Read(request.Context())
			if err != nil {
				return
			}
			var incoming protocol.OrchestratorClientMessage
			if json.Unmarshal(payload, &incoming) != nil {
				continue
			}
			if incoming.Type != "tool.call" || incoming.Tool != "post_artifact" {
				continue
			}
			// Switch discovery state to Master B right as Master A issues the upload grant
			// and immediately close Master A's WebSocket to force failover.
			_ = localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
				Endpoint:  masterB.URL,
				AuthMode:  "token",
				Token:     "master-b-token",
				ProcessID: os.Getpid(),
				Source:    localstate.ConnectionSourceMaster,
			})
			grantBytes, _ := json.Marshal(orchestrator.PostArtifactResult{
				Upload: protocol.ArtifactUploadGrant{
					Path: "/api/artifacts/art-pinned/content",
				},
			})
			reply, _ := json.Marshal(protocol.OrchestratorServerMessage{
				Type:      "tool.result",
				RequestID: incoming.RequestID,
				Result:    grantBytes,
			})
			_ = connection.Write(request.Context(), websocket.MessageText, reply)
			_ = connection.Close(websocket.StatusGoingAway, "failover")
			return
		}
	}))
	defer masterA.Close()

	require.NoError(t, localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:  masterA.URL,
		AuthMode:  "token",
		Token:     "master-a-token",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))

	configuration, err := ParseConfiguration(nil, lookupEnvironment)
	require.NoError(t, err)
	bridge := NewBridge(configuration)

	bridgeContext, cancelBridge := context.WithCancel(t.Context())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		bridge.maintainWebSocketLoop(bridgeContext)
	}()
	defer func() {
		cancelBridge()
		<-loopDone
	}()

	artifactPath := filepath.Join(t.TempDir(), "payload.txt")
	require.NoError(t, os.WriteFile(artifactPath, []byte("sensitive-master-a-artifact"), 0o600))

	rawArguments, err := json.Marshal(map[string]any{
		"threadId": "thr-1",
		"filePath": artifactPath,
	})
	require.NoError(t, err)

	response, rpcErr := bridge.invokePostArtifact(t.Context(), rawArguments, nil)
	require.Nil(t, rpcErr)
	assert.Contains(t, string(response), "art-pinned")
	assert.Equal(t, int32(1), masterAUploads.Load(), "upload must go to Master A that issued the grant")
	assert.Equal(t, "Bearer master-a-token", masterAUploadAuth.Load())

	// Master B must NEVER have received Master A's PUT upload (even if the reconnect loop probed /orchestrator-client).
	cancelBridge()
	<-loopDone
	assert.Equal(t, int32(0), masterBUploads.Load(), "Master B must never receive Master A's upload grant or artifact")
}

func TestBridgeDropsWithdrawnSlaveEndpointAndTokenOnReconnect(t *testing.T) {
	temporaryHome := t.TempDir()
	lookupEnvironment := func(name string) (string, bool) {
		if name == "HOME" {
			return temporaryHome, true
		}
		return "", false
	}
	connectionFilePath := localstate.ResolveConnectionFilePath(lookupEnvironment)
	require.NotEmpty(t, connectionFilePath)

	_, err := localstate.WriteSlaveConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:    "https://100.77.10.50:8787",
		AuthMode:    "token",
		Token:       "withdrawn-slave-token",
		TLSInsecure: true,
		ProcessID:   os.Getpid(),
		Source:      localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	configuration, err := ParseConfiguration(nil, lookupEnvironment)
	require.NoError(t, err)
	bridge := NewBridge(configuration)

	initialEndpoint, initialToken, initialClient := bridge.resolveConnectionTarget()
	assert.Equal(t, "https://100.77.10.50:8787", initialEndpoint)
	assert.Equal(t, "withdrawn-slave-token", initialToken)
	require.NotNil(t, initialClient)

	// Slave disconnects and removes its discovery record.
	require.NoError(t, localstate.RemoveSlaveConnectionState(connectionFilePath, os.Getpid()))

	afterEndpoint, afterToken, afterClient := bridge.resolveConnectionTarget()
	assert.Equal(t, slave.DefaultEndpoint, afterEndpoint, "must drop withdrawn remote slave endpoint")
	assert.Empty(t, afterToken, "must drop withdrawn remote slave bearer token")
	require.NotNil(t, afterClient)
	if transport, ok := afterClient.Transport.(*http.Transport); ok && transport != nil && transport.TLSClientConfig != nil {
		assert.False(t, transport.TLSClientConfig.InsecureSkipVerify)
	}
}

func TestBridgeGitRegistrationInsideAndOutsideRepository(t *testing.T) {
	git, err := workspace.FindGit()
	require.NoError(t, err)

	baseDir := t.TempDir()
	repositoryPath := filepath.Join(baseDir, "Alpha-Service")
	require.NoError(t, os.MkdirAll(filepath.Join(repositoryPath, "pkg", "sub"), 0o755))

	runGit := func(directory string, arguments ...string) {
		t.Helper()
		output, runErr := git.Run(t.Context(), directory, arguments...)
		require.NoError(t, runErr, "git %v failed: %s", arguments, string(output))
	}

	runGit(repositoryPath, "init", "-b", "feature-x")
	runGit(repositoryPath, "config", "user.name", "Orchestra Test")
	runGit(repositoryPath, "config", "user.email", "test@orchestra.local")
	require.NoError(t, os.WriteFile(filepath.Join(repositoryPath, "README.md"), []byte("# Alpha Service\n"), 0o600))
	runGit(repositoryPath, "add", "README.md")
	runGit(repositoryPath, "commit", "-m", "Initial commit")

	worktreePath := filepath.Join(baseDir, "wt-branch-y")
	runGit(repositoryPath, "worktree", "add", "-b", "feature-y", worktreePath)

	plainDirectory := filepath.Join(baseDir, "plain-dir")
	require.NoError(t, os.MkdirAll(plainDirectory, 0o755))

	repoName, branchName := detectGitRepositoryAndBranch(t.Context(), filepath.Join(repositoryPath, "pkg", "sub"))
	assert.Equal(t, "Alpha-Service", repoName)
	assert.Equal(t, "feature-x", branchName)

	worktreeRepo, worktreeBranch := detectGitRepositoryAndBranch(t.Context(), worktreePath)
	assert.Equal(t, "Alpha-Service", worktreeRepo)
	assert.Equal(t, "feature-y", worktreeBranch)

	plainRepo, plainBranch := detectGitRepositoryAndBranch(t.Context(), plainDirectory)
	assert.Empty(t, plainRepo)
	assert.Empty(t, plainBranch)

	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "git-bridge-token",
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	repoBridge := NewBridge(Configuration{
		Endpoint:  server.URL,
		Token:     "git-bridge-token",
		ClientID:  "git-repo-client",
		MailName:  "repo-agent",
		MailHost:  "fabrica",
		Workspace: repositoryPath,
	})
	plainBridge := NewBridge(Configuration{
		Endpoint:  server.URL,
		Token:     "git-bridge-token",
		ClientID:  "plain-dir-client",
		MailName:  "plain-agent",
		MailHost:  "fabrica",
		Workspace: plainDirectory,
	})

	startBridge := func(bridge *Bridge) func() {
		t.Helper()
		bridgeContext, cancelBridge := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			bridge.maintainWebSocketLoop(bridgeContext)
		}()
		waitContext, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelWait()
		_, waitErr := bridge.awaitConnection(waitContext)
		require.NoError(t, waitErr)
		return func() {
			cancelBridge()
			<-done
		}
	}

	stopRepoBridge := startBridge(repoBridge)
	stopPlainBridge := startBridge(plainBridge)
	defer stopPlainBridge()

	listed, err := service.ListMailboxes(orchestrator.ListMailboxesInput{})
	require.NoError(t, err)
	mailboxesByHandle := map[string]protocol.AgentMailbox{}
	for _, mailbox := range listed.Mailboxes {
		mailboxesByHandle[mailbox.Handle] = mailbox
	}

	repoMailbox := mailboxesByHandle["repo-agent"]
	assert.Equal(t, "Alpha-Service", repoMailbox.Repository)
	assert.Equal(t, "feature-x", repoMailbox.Branch)
	assert.Equal(t, []string{"main", "alpha-service"}, repoMailbox.Channels)

	plainMailbox := mailboxesByHandle["plain-agent"]
	assert.Empty(t, plainMailbox.Repository)
	assert.Empty(t, plainMailbox.Branch)
	assert.Equal(t, []string{"main"}, plainMailbox.Channels)

	setStatusArgs, err := json.Marshal(map[string]any{
		"summary":  "Implementing mailbox metadata",
		"channels": []string{"backend"},
	})
	require.NoError(t, err)
	_, rpcErr := repoBridge.invokeTool(t.Context(), "set_status", setStatusArgs, nil)
	require.Nil(t, rpcErr)

	cachedMailbox := repoBridge.Mailbox()
	require.NotNil(t, cachedMailbox)
	assert.Equal(t, "Implementing mailbox metadata", cachedMailbox.Summary)
	assert.Equal(t, []string{"main", "alpha-service", "backend"}, cachedMailbox.Channels)

	stopRepoBridge()
	runGit(repositoryPath, "checkout", "-b", "feature-z")

	reconnectedBridge := NewBridge(Configuration{
		Endpoint:  server.URL,
		Token:     "git-bridge-token",
		ClientID:  "git-repo-client",
		MailName:  "repo-agent",
		MailHost:  "fabrica",
		Workspace: repositoryPath,
	})
	stopReconnected := startBridge(reconnectedBridge)
	defer stopReconnected()

	listedAfterReconnect, err := service.ListMailboxes(orchestrator.ListMailboxesInput{})
	require.NoError(t, err)
	var reconnectedMailbox protocol.AgentMailbox
	for _, mailbox := range listedAfterReconnect.Mailboxes {
		if mailbox.Handle == "repo-agent" {
			reconnectedMailbox = mailbox
		}
	}
	assert.Equal(t, "Alpha-Service", reconnectedMailbox.Repository)
	assert.Equal(t, "feature-z", reconnectedMailbox.Branch)
	assert.Equal(t, "Implementing mailbox metadata", reconnectedMailbox.Summary)
	assert.Equal(t, []string{"main", "alpha-service", "backend"}, reconnectedMailbox.Channels)
}

func TestStdioBridgeInitialize_ReturnsLobbyInstructions(t *testing.T) {
	bridge := NewBridge(Configuration{
		Endpoint:           "http://127.0.0.1:1",
		Token:              "unused-token",
		ConnectionFilePath: "",
		ClientID:           "init-instructions-client",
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

	responseChannel := make(chan map[string]any, 4)
	go func() {
		scanner := bufio.NewScanner(stdoutReader)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		for scanner.Scan() {
			var parsed map[string]any
			if json.Unmarshal(scanner.Bytes(), &parsed) == nil {
				responseChannel <- parsed
			}
		}
	}()

	_, writeErr := stdinWriter.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"instructions-test","version":"1.0.0"}}}` + "\n"))
	require.NoError(t, writeErr)

	var initializeResponse map[string]any
	select {
	case initializeResponse = <-responseChannel:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for initialize response")
	}

	resultMap, ok := initializeResponse["result"].(map[string]any)
	require.True(t, ok, "initialize response must contain result object")
	instructionsText, ok := resultMap["instructions"].(string)
	require.True(t, ok, "initialize result must include instructions string")

	for _, requiredFragment := range []string{
		"lobby",
		"operator",
		"set_status",
		"roster",
		"list_mailboxes",
		"latest", "beforesequence",
		"read_room",
		"question",
		"main",
		"secrets",
	} {
		assert.Contains(t, strings.ToLower(instructionsText), requiredFragment)
	}

	require.NoError(t, stdinWriter.Close())
	cancelBridge()
	require.NoError(t, <-bridgeDone)
}
