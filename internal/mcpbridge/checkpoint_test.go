package mcpbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestInboxCheckpoint_DeduplicateConcurrentCalls(t *testing.T) {
	bridge := &Bridge{}
	checkpoint := protocol.InboxCheckpoint{MailboxID: "a", MailCount: 99, MailSequence: 101, WakeMailSequence: 101, FirstLobbySequence: 505, LobbyCount: 4, LobbySequence: 540, WakeLobbySequence: 540}
	bridge.storeMailbox(protocol.AgentMailbox{ID: "b"})
	assert.Empty(t, bridge.appendCheckpointHint(nil, checkpoint))
	bridge.storeMailbox(protocol.AgentMailbox{ID: "a"})

	var group sync.WaitGroup
	var total atomic.Int32
	for range 16 {
		group.Go(func() {
			if len(bridge.appendCheckpointHint(nil, checkpoint)) != 0 {
				total.Add(1)
			}
		})
	}
	group.Wait()
	assert.Equal(t, int32(1), total.Load())
	checkpoint.MailSequence++
	checkpoint.WakeMailSequence++
	next := bridge.appendCheckpointHint(nil, checkpoint)
	require.Len(t, next, 1)
	assert.Contains(t, next[0].(*mcp.TextContent).Text, `"afterSequence":101`)
	assert.NotContains(t, next[0].(*mcp.TextContent).Text, "read_room")
	checkpoint.MailSequence--
	checkpoint.WakeMailSequence--
	assert.Empty(t, bridge.appendCheckpointHint(nil, checkpoint))
}

func TestInboxCheckpoint_SharedDeduplicationHookAndOrdinaryCall(t *testing.T) {
	bridge := &Bridge{}
	bridge.storeMailbox(protocol.AgentMailbox{ID: "mbox-1"})
	checkpoint := protocol.InboxCheckpoint{
		MailboxID:        "mbox-1",
		MailCount:        2,
		MailSequence:     5,
		WakeMailSequence: 5,
	}

	var wg sync.WaitGroup
	var hints atomic.Int32
	for index := range 16 {
		requireWake := index%2 == 0
		wg.Go(func() {
			bridge.mailMutex.Lock()
			_, ok := bridge.renderCheckpointHintLocked(context.Background(), checkpoint, requireWake)
			bridge.mailMutex.Unlock()
			if ok {
				hints.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int32(1), hints.Load())
}

func TestInboxCheckpoint_WakeFalseAndCancellation(t *testing.T) {
	bridge := &Bridge{}
	bridge.storeMailbox(protocol.AgentMailbox{ID: "mbox-1"})

	// wake: false mail does not trigger hook hint, but triggers ordinary call hint.
	passive := protocol.InboxCheckpoint{
		MailboxID:        "mbox-1",
		MailCount:        1,
		MailSequence:     3,
		WakeMailSequence: 0,
	}
	bridge.mailMutex.Lock()
	_, hookOK := bridge.renderCheckpointHintLocked(context.Background(), passive, true)
	bridge.mailMutex.Unlock()
	assert.False(t, hookOK)

	// Cancelled context does not advance cursor.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	wakeCheckpoint := protocol.InboxCheckpoint{
		MailboxID:        "mbox-1",
		MailCount:        2,
		MailSequence:     4,
		WakeMailSequence: 4,
	}
	bridge.mailMutex.Lock()
	_, cancelledOK := bridge.renderCheckpointHintLocked(cancelledCtx, wakeCheckpoint, true)
	bridge.mailMutex.Unlock()
	assert.False(t, cancelledOK)
	assert.Equal(t, int64(0), bridge.lastHint.MailSequence)

	// Now a live hook call succeeds and advances cursor to full MailSequence (including passive mail).
	mixedCheckpoint := protocol.InboxCheckpoint{
		MailboxID:        "mbox-1",
		MailCount:        3,
		MailSequence:     5,
		WakeMailSequence: 4,
	}
	bridge.mailMutex.Lock()
	hint, ok := bridge.renderCheckpointHintLocked(context.Background(), mixedCheckpoint, true)
	bridge.mailMutex.Unlock()
	require.True(t, ok)
	assert.Contains(t, hint.text, "Unread mail: 3.")
	assert.Contains(t, hint.text, `"afterSequence":4`)
	assert.Equal(t, int64(5), bridge.lastHint.MailSequence)

	// Another wake: false mail (#6) does not trigger hook, but triggers ordinary call.
	afterPassive := protocol.InboxCheckpoint{
		MailboxID:        "mbox-1",
		MailCount:        4,
		MailSequence:     6,
		WakeMailSequence: 4,
	}
	bridge.mailMutex.Lock()
	_, hookAfterPassive := bridge.renderCheckpointHintLocked(context.Background(), afterPassive, true)
	bridge.mailMutex.Unlock()
	assert.False(t, hookAfterPassive)

	ordinary := bridge.appendCheckpointHint(nil, afterPassive)
	require.Len(t, ordinary, 1)
	assert.Contains(t, ordinary[0].(*mcp.TextContent).Text, "Unread mail: 4.")
}

func TestValidateInboxCheckpointCall(t *testing.T) {
	testCases := []struct {
		name           string
		args           string
		meta           mcp.Meta
		expectedClient string
		expectedEvent  string
		expectedSub    bool
		expectedValid  bool
	}{
		{
			name:           "codex main agent",
			args:           `{"client":"codex","event":"PostToolUse","sessionId":"thread-1"}`,
			meta:           mcp.Meta{"threadId": "thread-1"},
			expectedClient: "codex",
			expectedEvent:  "PostToolUse",
			expectedSub:    false,
			expectedValid:  true,
		},
		{
			name:           "codex subagent",
			args:           `{"client":"codex","event":"PostToolUse","sessionId":"thread-parent"}`,
			meta:           mcp.Meta{"threadId": "thread-child"},
			expectedClient: "codex",
			expectedEvent:  "PostToolUse",
			expectedSub:    true,
			expectedValid:  true,
		},
		{
			name:          "codex rejects PostToolUseFailure",
			args:          `{"client":"codex","event":"PostToolUseFailure","sessionId":"thread-1"}`,
			meta:          mcp.Meta{"threadId": "thread-1"},
			expectedValid: false,
		},
		{
			name:          "codex rejects missing sessionId",
			args:          `{"client":"codex","event":"PostToolUse"}`,
			meta:          mcp.Meta{"threadId": "thread-1"},
			expectedValid: false,
		},
		{
			name:          "codex rejects missing meta threadId",
			args:          `{"client":"codex","event":"PostToolUse","sessionId":"thread-1"}`,
			meta:          mcp.Meta{},
			expectedValid: false,
		},
		{
			name:           "claude main agent PostToolUse",
			args:           `{"client":"claude","event":"PostToolUse","agentId":""}`,
			expectedClient: "claude",
			expectedEvent:  "PostToolUse",
			expectedSub:    false,
			expectedValid:  true,
		},
		{
			name:           "claude main agent PostToolUseFailure",
			args:           `{"client":"claude","event":"PostToolUseFailure","agentId":""}`,
			expectedClient: "claude",
			expectedEvent:  "PostToolUseFailure",
			expectedSub:    false,
			expectedValid:  true,
		},
		{
			name:           "claude subagent",
			args:           `{"client":"claude","event":"PostToolUse","agentId":"sub-42"}`,
			expectedClient: "claude",
			expectedEvent:  "PostToolUse",
			expectedSub:    true,
			expectedValid:  true,
		},
		{
			name:          "claude rejects absent agentId",
			args:          `{"client":"claude","event":"PostToolUse"}`,
			expectedValid: false,
		},
		{
			name:          "unknown client",
			args:          `{"client":"antigravity","event":"PostToolUse"}`,
			expectedValid: false,
		},
		{
			name:          "unknown event",
			args:          `{"client":"claude","event":"Stop","agentId":""}`,
			expectedValid: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			client, event, isSubagent, valid := validateInboxCheckpointCall(json.RawMessage(testCase.args), testCase.meta)
			assert.Equal(t, testCase.expectedValid, valid)
			assert.Equal(t, testCase.expectedClient, client)
			assert.Equal(t, testCase.expectedEvent, event)
			assert.Equal(t, testCase.expectedSub, isSubagent)
		})
	}
}

type bridgeHarness struct {
	bridge      *Bridge
	stdinWriter *io.PipeWriter
	lines       chan map[string]any
	nextID      atomic.Int64
}

func startBridgeHarness(t *testing.T, config Configuration, mutateBridge func(*Bridge)) *bridgeHarness {
	t.Helper()
	bridge := NewBridge(config)
	if mutateBridge != nil {
		mutateBridge(bridge)
	}
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		defer stdoutWriter.Close()
		done <- bridge.Run(ctx, stdinReader, stdoutWriter)
	}()
	lines := make(chan map[string]any, 64)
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
	t.Cleanup(func() {
		_ = stdinWriter.Close()
		cancel()
		<-done
	})
	return &bridgeHarness{bridge: bridge, stdinWriter: stdinWriter, lines: lines}
}

func (harness *bridgeHarness) callRPCNoAssert(method string, params map[string]any) (map[string]any, error) {
	id := harness.nextID.Add(1)
	encoded, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}
	if _, err = harness.stdinWriter.Write(append(encoded, '\n')); err != nil {
		return nil, err
	}
	deadline := time.After(5 * time.Second)
	for {
		select {
		case message := <-harness.lines:
			if idFloat, ok := message["id"].(float64); ok && int64(idFloat) == id {
				return message, nil
			}
		case <-deadline:
			return nil, fmt.Errorf("timed out waiting for response id %d (%s)", id, method)
		}
	}
}

func (harness *bridgeHarness) callRPC(t *testing.T, method string, params map[string]any) map[string]any {
	t.Helper()
	response, err := harness.callRPCNoAssert(method, params)
	require.NoError(t, err)
	return response
}

func (harness *bridgeHarness) initialize(t *testing.T, clientName string) {
	t.Helper()
	resp := harness.callRPC(t, "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": clientName, "version": "1.0.0"},
	})
	require.Nil(t, resp["error"])
}

func (harness *bridgeHarness) callCheckpoint(t *testing.T, args map[string]any, meta map[string]any) string {
	t.Helper()
	params := map[string]any{
		"name":      "inbox_checkpoint",
		"arguments": args,
	}
	if meta != nil {
		params["_meta"] = meta
	}
	resp := harness.callRPC(t, "tools/call", params)
	require.Nil(t, resp["error"])
	result, _ := resp["result"].(map[string]any)
	assert.NotEqual(t, true, result["isError"])
	assert.Nil(t, result["structuredContent"])
	content, _ := result["content"].([]any)
	require.Len(t, content, 1)
	first, _ := content[0].(map[string]any)
	text, _ := first["text"].(string)
	return text
}

func TestInboxCheckpoint_ExactHookJSONSubagentsAndHubDown(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: openedStore, Token: "tok"})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	operator := orchestrator.CallerIdentity{Kind: "operator", OperatorID: "ops"}

	// 1. Claude Code: immediate connection, PostToolUse & PostToolUseFailure JSON, subagent leaves hint pending.
	claude := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "claude-hook-client",
		MailName: "claude-main",
		MailHost: "work",
	}, nil)
	claude.initialize(t, "claude-code")
	require.Eventually(t, func() bool { return claude.bridge.Mailbox() != nil }, 3*time.Second, 20*time.Millisecond)
	claudeMailbox := claude.bridge.Mailbox()

	// Send direct mail before first checkpoint.
	firstMail, err := service.SendMail(operator, orchestrator.SendMailInput{
		IdempotencyKey: "claude-mail-1",
		To:             claudeMailbox.Address,
		Subject:        "Secret Subject",
		Body:           "Secret Body",
	})
	require.NoError(t, err)

	// Subagent checkpoint returns empty text and leaves main agent's hint pending.
	subText := claude.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": "sub-1"}, nil)
	assert.Empty(t, subText)

	// Main agent PostToolUseFailure echoes PostToolUseFailure and returns exact hook JSON.
	hookText := claude.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUseFailure", "agentId": ""}, nil)
	require.NotEmpty(t, hookText)
	var parsedHook checkpointHookResponse
	require.NoError(t, json.Unmarshal([]byte(hookText), &parsedHook))
	assert.Equal(t, "PostToolUseFailure", parsedHook.HookSpecificOutput.HookEventName)
	assert.Contains(t, parsedHook.HookSpecificOutput.AdditionalContext, "[Orchestra] Unread mail: 1.")
	assert.NotContains(t, hookText, "Secret Subject")
	assert.NotContains(t, hookText, "Secret Body")

	// Repeated checkpoint returns empty text.
	assert.Empty(t, claude.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))

	// Hub recorded checkpointHook = true and hintedAt / hintedVia = tool_hook without marking read.
	require.Eventually(t, func() bool {
		sent, readErr := service.ReadMail(operator, orchestrator.ReadMailInput{Box: "sent"})
		if readErr != nil || len(sent.Messages) == 0 {
			return false
		}
		for _, message := range sent.Messages {
			if message.ID == firstMail.Message.ID {
				return message.HintedAt != "" && message.HintedVia == protocol.HintViaToolHook && !message.Read
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)

	// Subsequent mail reports deliveryMode = tool_hook.
	secondMail, err := service.SendMail(operator, orchestrator.SendMailInput{
		IdempotencyKey: "claude-mail-2",
		To:             claudeMailbox.Address,
		Body:           "Follow up",
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeToolHook, secondMail.DeliveryMode)

	// 2. Hub down: returns empty text within limit and turn continues.
	downBridge := startBridgeHarness(t, Configuration{
		Endpoint: "http://127.0.0.1:1",
		ClientID: "down-client",
	}, func(bridge *Bridge) {
		bridge.inboxCheckpointTimeout = 150 * time.Millisecond
	})
	downBridge.initialize(t, "claude-code")
	started := time.Now()
	assert.Empty(t, downBridge.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))
	assert.Less(t, time.Since(started), time.Second)
}

func TestInboxCheckpoint_CodexDelayedConnectionAndSubagentIsolation(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: openedStore, Token: "tok"})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	// Case A: Codex subagent checkpoint as first call keeps bridge disconnected with zero mailbox/presence.
	subagent := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "codex-subagent-client",
		MailName: "codex-sub",
		MailHost: "work",
	}, func(bridge *Bridge) {
		bridge.codexConnectDelay = 150 * time.Millisecond
	})
	subagent.initialize(t, "codex-mcp-client")
	assert.Empty(t, subagent.callCheckpoint(t, map[string]any{
		"client":    "codex",
		"event":     "PostToolUse",
		"sessionId": "parent-thread",
	}, map[string]any{"threadId": "child-thread"}))

	time.Sleep(300 * time.Millisecond)
	assert.Nil(t, subagent.bridge.Mailbox(), "subagent must not connect or register a mailbox")
	listed, err := service.ListMailboxes(orchestrator.ListMailboxesInput{})
	require.NoError(t, err)
	assert.Empty(t, listed.Mailboxes)

	// If subagent explicitly calls an Orchestra tool, it connects and gets its own mailbox.
	resp := subagent.callRPC(t, "tools/call", map[string]any{"name": "get_mail_identity", "arguments": map[string]any{}})
	require.Nil(t, resp["error"])
	require.NotNil(t, subagent.bridge.Mailbox())

	// Case B: Codex main agent with no tool calls connects after codexConnectDelay.
	idleCodex := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "codex-idle-client",
		MailName: "codex-idle",
		MailHost: "work",
	}, func(bridge *Bridge) {
		bridge.codexConnectDelay = 150 * time.Millisecond
	})
	idleCodex.initialize(t, "codex-mcp-client")
	assert.Nil(t, idleCodex.bridge.Mailbox(), "Codex must hold hub connection immediately after initialize")
	require.Eventually(t, func() bool { return idleCodex.bridge.Mailbox() != nil }, 2*time.Second, 20*time.Millisecond)

	// Case C: Codex main-agent inbox_checkpoint connects at once (well before 5s delay).
	fastCodex := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "codex-fast-client",
		MailName: "codex-fast",
		MailHost: "work",
	}, func(bridge *Bridge) {
		bridge.codexConnectDelay = 5 * time.Second
	})
	fastCodex.initialize(t, "codex-mcp-client")
	started := time.Now()
	assert.Empty(t, fastCodex.callCheckpoint(t, map[string]any{
		"client":    "codex",
		"event":     "PostToolUse",
		"sessionId": "main-thread",
	}, map[string]any{"threadId": "main-thread"}))
	assert.Less(t, time.Since(started), 2*time.Second)
	require.NotNil(t, fastCodex.bridge.Mailbox())
}

func TestInboxCheckpoint_ZeroHubTrafficOldHubPendingRaceAndReconnect(t *testing.T) {
	// Custom WS stub server to deterministically test:
	// 1. Old hub without inbox.checkpoint capability -> zero checkpoint requests, no checkpointHook.
	// 2. 100 checkpoints with nothing pending -> zero hub requests.
	// 3. Pending-generation race: mail.received arrives while inbox.checkpoint is in flight.
	// 4. Mailbox change during inbox.checkpoint -> response discarded, stays pending.
	// 5. Reconnect marks inbox pending so dropped notification surfaces once.
	var checkpointRequests atomic.Int32
	var identifyWithHook atomic.Int32
	var hintedMessages atomic.Int32
	var advertiseCapability atomic.Bool
	var stallNextCheckpoint atomic.Bool
	var stallStarted chan struct{}
	var releaseStall chan struct{}
	var nextCheckpointResponse atomic.Pointer[protocol.InboxCheckpoint]
	var sessionCounter atomic.Int32
	var activeWS atomic.Pointer[websocket.Conn]
	var switchMailboxOnCheckpoint atomic.Bool

	wsServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		activeWS.Store(conn)

		_, rawReg, err := conn.Read(request.Context())
		if err != nil {
			return
		}
		var reg protocol.OrchestratorClientMessage
		_ = json.Unmarshal(rawReg, &reg)

		sessionNum := sessionCounter.Add(1)
		mailbox := &protocol.AgentMailbox{
			ID:      "mbox-main",
			Address: "agent@work",
			Handle:  "agent",
			Host:    "work",
			Kind:    "mcp-session",
			Status:  "online",
		}
		var capabilities []string
		if advertiseCapability.Load() {
			capabilities = []string{protocol.ServerCapabilityInboxCheckpoint}
		}
		welcomeBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:            "welcome",
			ProtocolVersion: protocol.ProtocolVersion,
			ClientID:        reg.ClientID,
			SessionID:       fmt.Sprintf("sess-%d", sessionNum),
			Mailbox:         mailbox,
			Capabilities:    capabilities,
		})
		_ = conn.Write(request.Context(), websocket.MessageText, welcomeBytes)

		for {
			_, payload, readErr := conn.Read(request.Context())
			if readErr != nil {
				return
			}
			var msg protocol.OrchestratorClientMessage
			if json.Unmarshal(payload, &msg) != nil {
				continue
			}
			switch msg.Type {
			case "mail.identify":
				if msg.Mail != nil && msg.Mail.CheckpointHook {
					identifyWithHook.Add(1)
					mailbox.CheckpointHook = true
				}
				respBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "mail.identified",
					RequestID: msg.RequestID,
					Mailbox:   mailbox,
				})
				_ = conn.Write(request.Context(), websocket.MessageText, respBytes)
			case "inbox.hinted":
				hintedMessages.Add(1)
			case "inbox.checkpoint":
				checkpointRequests.Add(1)
				if stallNextCheckpoint.CompareAndSwap(true, false) {
					close(stallStarted)
					<-releaseStall
				}
				if switchMailboxOnCheckpoint.CompareAndSwap(true, false) {
					mailbox.ID = "mbox-switched"
					idBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
						Type:    "mail.identified",
						Mailbox: mailbox,
					})
					_ = conn.Write(request.Context(), websocket.MessageText, idBytes)
				}
				respBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:       "inbox.checkpoint",
					RequestID:  msg.RequestID,
					Checkpoint: nextCheckpointResponse.Load(),
				})
				_ = conn.Write(request.Context(), websocket.MessageText, respBytes)
			}
		}
	}))
	defer wsServer.Close()

	// 1. Old hub (no inbox.checkpoint capability): returns empty text, sends 0 requests, never sets checkpointHook, never sends inbox.hinted.
	advertiseCapability.Store(false)
	oldHubClient := startBridgeHarness(t, Configuration{Endpoint: wsServer.URL, ClientID: "old-hub-client"}, nil)
	oldHubClient.initialize(t, "claude-code")
	require.Eventually(t, func() bool { return oldHubClient.bridge.Mailbox() != nil }, 2*time.Second, 10*time.Millisecond)
	assert.Empty(t, oldHubClient.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))
	oldHubClient.bridge.appendCheckpointHint(nil, protocol.InboxCheckpoint{MailboxID: "mbox-main", MailCount: 1, MailSequence: 1})
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, int32(0), checkpointRequests.Load())
	assert.Equal(t, int32(0), identifyWithHook.Load())
	assert.Equal(t, int32(0), hintedMessages.Load())

	// 2. Upgraded hub: first checkpoint clears welcome pending, next 100 checkpoints send ZERO hub requests.
	advertiseCapability.Store(true)
	checkpointRequests.Store(0)
	identifyWithHook.Store(0)

	client := startBridgeHarness(t, Configuration{Endpoint: wsServer.URL, ClientID: "new-hub-client"}, nil)
	client.initialize(t, "claude-code")
	require.Eventually(t, func() bool { return client.bridge.Mailbox() != nil }, 2*time.Second, 10*time.Millisecond)

	assert.Empty(t, client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))
	assert.Equal(t, int32(1), checkpointRequests.Load())
	assert.Equal(t, int32(1), identifyWithHook.Load())

	for range 100 {
		assert.Empty(t, client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))
	}
	assert.Equal(t, int32(1), checkpointRequests.Load(), "100 checkpoints with nothing pending must send zero hub requests")

	// 3. Pending-generation race: mail.received arrives while inbox.checkpoint is in flight.
	stallStarted = make(chan struct{})
	releaseStall = make(chan struct{})
	stallNextCheckpoint.Store(true)
	nextCheckpointResponse.Store(&protocol.InboxCheckpoint{
		MailboxID:        "mbox-main",
		MailCount:        1,
		MailSequence:     1,
		WakeMailSequence: 1,
	})
	client.bridge.markInboxPending()

	type rawCallResult struct {
		response map[string]any
		err      error
	}
	firstResult := make(chan rawCallResult, 1)
	go func() {
		response, callErr := client.callRPCNoAssert("tools/call", map[string]any{
			"name":      "inbox_checkpoint",
			"arguments": map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""},
		})
		firstResult <- rawCallResult{response: response, err: callErr}
	}()
	<-stallStarted
	// Concurrent arrival bumps pending generation while first request is in flight!
	mailMsgBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
		Type: "mail.received",
		Mail: &protocol.MailNotification{
			MailboxAddress: "agent@work",
			Message:        protocol.MailMessage{ID: "mail-2", Sequence: 2},
		},
	})
	require.NoError(t, activeWS.Load().Write(t.Context(), websocket.MessageText, mailMsgBytes))
	// Give bridge read loop a moment to process mail.received.
	time.Sleep(40 * time.Millisecond)
	close(releaseStall)

	firstCall := <-firstResult
	require.NoError(t, firstCall.err)
	require.Nil(t, firstCall.response["error"])
	firstContent := firstCall.response["result"].(map[string]any)["content"].([]any)
	require.Len(t, firstContent, 1)
	firstHook := firstContent[0].(map[string]any)["text"].(string)
	assert.Contains(t, firstHook, "Unread mail: 1.")

	// Because pendingGen changed during the in-flight request, the next checkpoint MUST query the hub again!
	nextCheckpointResponse.Store(&protocol.InboxCheckpoint{
		MailboxID:        "mbox-main",
		MailCount:        2,
		MailSequence:     2,
		WakeMailSequence: 2,
	})
	secondHook := client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Contains(t, secondHook, "Unread mail: 2.")
	assert.Equal(t, int32(3), checkpointRequests.Load())

	// 4. Reconnect with dropped notification: close server WS, let bridge reconnect, verify hint surfaces once.
	nextCheckpointResponse.Store(&protocol.InboxCheckpoint{
		MailboxID:        "mbox-main",
		MailCount:        3,
		MailSequence:     3,
		WakeMailSequence: 3,
	})
	beforeSessions := sessionCounter.Load()
	_ = activeWS.Load().Close(websocket.StatusInternalError, "simulated drop")
	require.Eventually(t, func() bool { return sessionCounter.Load() > beforeSessions }, 3*time.Second, 20*time.Millisecond)
	// Wait briefly for welcome to finish processing.
	require.Eventually(t, func() bool { return client.bridge.isConnected() }, 3*time.Second, 20*time.Millisecond)

	reconnectHook := client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Contains(t, reconnectHook, "Unread mail: 3.")
	assert.Empty(t, client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))

	// 5. Mailbox changed during request: response discarded, cursor unchanged, stays pending.
	nextCheckpointResponse.Store(&protocol.InboxCheckpoint{
		MailboxID:        "mbox-main",
		MailCount:        4,
		MailSequence:     4,
		WakeMailSequence: 4,
	})
	switchMailboxOnCheckpoint.Store(true)
	client.bridge.markInboxPending()
	discarded := client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Empty(t, discarded)
	// Because mailbox switched and pending stayed dirty, next checkpoint queries the hub for mbox-switched.
	nextCheckpointResponse.Store(&protocol.InboxCheckpoint{
		MailboxID:        "mbox-switched",
		MailCount:        1,
		MailSequence:     1,
		WakeMailSequence: 1,
	})
	switchedHook := client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Contains(t, switchedHook, "Unread mail: 1.")
}

func TestInboxCheckpoint_DiscoverOnlyClients(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: openedStore, Token: "tok"})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	// Non-Codex client sending only server/discover connects immediately without initialize.
	claudeDiscover := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "discover-claude",
		MailName: "discover-claude",
		MailHost: "work",
	}, nil)
	encodedDiscover, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "discover-1",
		"method":  "server/discover",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/clientInfo": map[string]string{"name": "claude-code", "version": "2.1.357"},
			},
		},
	})
	require.NoError(t, err)
	_, err = claudeDiscover.stdinWriter.Write(append(encodedDiscover, '\n'))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return claudeDiscover.bridge.Mailbox() != nil }, 2*time.Second, 20*time.Millisecond)

	// Codex client sending only server/discover holds connection until codexConnectDelay.
	codexDiscover := startBridgeHarness(t, Configuration{
		Endpoint: server.URL,
		Token:    "tok",
		ClientID: "discover-codex",
		MailName: "discover-codex",
		MailHost: "work",
	}, func(bridge *Bridge) {
		bridge.codexConnectDelay = 150 * time.Millisecond
	})
	encodedCodexDiscover, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "discover-2",
		"method":  "server/discover",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/clientInfo": map[string]string{"name": "codex-mcp-client", "version": "0.179.0"},
			},
		},
	})
	require.NoError(t, err)
	_, err = codexDiscover.stdinWriter.Write(append(encodedCodexDiscover, '\n'))
	require.NoError(t, err)
	assert.Nil(t, codexDiscover.bridge.Mailbox(), "Codex discover-only must hold connection during delay")
	require.Eventually(t, func() bool { return codexDiscover.bridge.Mailbox() != nil }, 2*time.Second, 20*time.Millisecond)
}

func TestInboxCheckpoint_StalledIdentifySurvivesSharedWSAndRetriesAndLateCancel(t *testing.T) {
	var wsAcceptCount atomic.Int32
	var identifyCalls atomic.Int32
	var stallFirstIdentify atomic.Bool
	stallFirstIdentify.Store(true)
	var hintedCount atomic.Int32

	wsServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "done")
		wsAcceptCount.Add(1)

		_, rawReg, err := conn.Read(request.Context())
		if err != nil {
			return
		}
		var reg protocol.OrchestratorClientMessage
		_ = json.Unmarshal(rawReg, &reg)

		mailbox := protocol.AgentMailbox{
			ID:      "mbox-shared",
			Address: "shared@work",
			Handle:  "shared",
			Host:    "work",
			Kind:    "mcp-session",
			Status:  "online",
		}
		welcomeBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:            "welcome",
			ProtocolVersion: protocol.ProtocolVersion,
			ClientID:        reg.ClientID,
			SessionID:       "sess-shared",
			Mailbox:         &mailbox,
			Capabilities:    []string{protocol.ServerCapabilityInboxCheckpoint},
		})
		_ = conn.Write(request.Context(), websocket.MessageText, welcomeBytes)

		for {
			_, payload, readErr := conn.Read(request.Context())
			if readErr != nil {
				return
			}
			var msg protocol.OrchestratorClientMessage
			if json.Unmarshal(payload, &msg) != nil {
				continue
			}
			switch msg.Type {
			case "mail.identify":
				if msg.Mail != nil && msg.Mail.CheckpointHook {
					identifyCalls.Add(1)
					if stallFirstIdentify.CompareAndSwap(true, false) {
						// Drop/ignore the first checkpointHook mail.identify so it stalls past
						// the 120ms checkpoint timeout without blocking subsequent WS reads.
						continue
					}
					mailbox.CheckpointHook = true
				}
				respBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "mail.identified",
					RequestID: msg.RequestID,
					Mailbox:   &mailbox,
				})
				_ = conn.Write(request.Context(), websocket.MessageText, respBytes)
			case "inbox.checkpoint":
				respBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "inbox.checkpoint",
					RequestID: msg.RequestID,
					Checkpoint: &protocol.InboxCheckpoint{
						MailboxID:        "mbox-shared",
						MailCount:        1,
						MailSequence:     1,
						WakeMailSequence: 1,
					},
				})
				_ = conn.Write(request.Context(), websocket.MessageText, respBytes)
			case "inbox.hinted":
				hintedCount.Add(1)
			}
		}
	}))
	defer wsServer.Close()

	client := startBridgeHarness(t, Configuration{
		Endpoint: wsServer.URL,
		ClientID: "shared-ws-client",
	}, func(bridge *Bridge) {
		bridge.inboxCheckpointTimeout = 120 * time.Millisecond
	})
	client.initialize(t, "claude-code")
	require.Eventually(t, func() bool { return client.bridge.Mailbox() != nil }, 2*time.Second, 10*time.Millisecond)

	// 1. First checkpoint hits stalled mail.identify -> returns empty text, shared WS stays open!
	assert.Empty(t, client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil))
	assert.Equal(t, int32(1), wsAcceptCount.Load(), "expired checkpoint timeout must not tear down shared WebSocket")
	assert.Equal(t, int32(1), identifyCalls.Load())
	assert.True(t, client.bridge.isConnected())

	// 2. Late cancellation between preview/marshal and commit must not advance cursor or send inbox.hinted.
	callCtx, cancelCall := context.WithCancel(t.Context())
	client.bridge.beforeCommitCheckpoint = func() {
		cancelCall()
	}
	cancelledResult, err := client.bridge.handleInboxCheckpoint(callCtx, &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{
			Name:      "inbox_checkpoint",
			Arguments: json.RawMessage(`{"client":"claude","event":"PostToolUse","agentId":""}`),
		},
	})
	require.NoError(t, err)
	require.Len(t, cancelledResult.Content, 1)
	assert.Empty(t, cancelledResult.Content[0].(*mcp.TextContent).Text)
	assert.Equal(t, int32(2), identifyCalls.Load(), "second checkpoint must retry mail.identify after first timed out")
	assert.Equal(t, int32(0), hintedCount.Load(), "cancelled checkpoint must not emit inbox.hinted")
	assert.Equal(t, int32(1), wsAcceptCount.Load(), "shared WebSocket must remain open across cancellation")

	// 3. Subsequent live checkpoint still surfaces the un-dropped hint and emits inbox.hinted once.
	client.bridge.beforeCommitCheckpoint = nil
	liveText := client.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Contains(t, liveText, "Unread mail: 1.")
	require.Eventually(t, func() bool { return hintedCount.Load() == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), wsAcceptCount.Load())
}
