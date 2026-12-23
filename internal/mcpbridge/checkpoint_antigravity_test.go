package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func postAntigravityCheckpoint(
	t *testing.T,
	record localstate.AntigravityBridgeRecord,
	req AntigravityHookRequest,
) (int, AntigravityHookResponse) {
	t.Helper()
	return postAntigravityCheckpointWithToken(t, record.Address, record.Token, req)
}

func postAntigravityCheckpointWithToken(
	t *testing.T,
	address string,
	token string,
	req AntigravityHookRequest,
) (int, AntigravityHookResponse) {
	t.Helper()
	payload, err := json.Marshal(req)
	require.NoError(t, err)
	httpReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+address+AntigravityHookEndpointPath, bytes.NewReader(payload))
	require.NoError(t, err)
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true},
	}
	resp, err := client.Do(httpReq)
	require.NoError(t, err)
	defer resp.Body.Close()
	var parsed AntigravityHookResponse
	if resp.StatusCode == http.StatusOK {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
	}
	return resp.StatusCode, parsed
}

func TestAntigravityCheckpoint_EndToEndAndZeroIdleTraffic(t *testing.T) {
	dataStore, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataStore.Close() })

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: dataStore, Token: "secret-token"})
	require.NoError(t, err)
	httpServer := httptest.NewServer(service.Handler())
	t.Cleanup(httpServer.Close)

	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	workspaceDir := t.TempDir()

	// Non-Antigravity bridge (Claude) must NOT start an Antigravity IPC server or write a record.
	claudeHarness := startBridgeHarness(t, Configuration{
		Endpoint:           httpServer.URL,
		Token:              "secret-token",
		ClientID:           "claude-peer",
		Workspace:          workspaceDir,
		ProcessID:          11111,
		AntigravityHookDir: registryDir,
	}, nil)
	claudeHarness.initialize(t, "claude-code")
	_, hasClaudeRecord := claudeHarness.bridge.AntigravityHookRecord()
	assert.False(t, hasClaudeRecord, "non-Antigravity client must not start Antigravity IPC server")

	// Antigravity bridge starts IPC server and registers a 0600 record upon initialize.
	hostPID := 22222
	agyHarness := startBridgeHarness(t, Configuration{
		Endpoint:           httpServer.URL,
		Token:              "secret-token",
		ClientID:           "agy-session-1",
		MailName:           "agy-main",
		Workspace:          workspaceDir,
		ProcessID:          hostPID,
		AntigravityHookDir: registryDir,
	}, nil)
	agyHarness.initialize(t, "antigravity-client")

	record, hasRecord := agyHarness.bridge.AntigravityHookRecord()
	require.True(t, hasRecord)
	assert.Equal(t, hostPID, record.HostPID)
	assert.Equal(t, os.Getpid(), record.BridgePID)
	recordPath := localstate.AntigravityBridgeRecordPath(registryDir, record.BridgePID)
	require.FileExists(t, recordPath)

	// Wait for full hub registration (including applyToolScopes completion).
	require.Eventually(t, func() bool {
		return agyHarness.bridge.isConnected() && agyHarness.bridge.Mailbox() != nil &&
			claudeHarness.bridge.isConnected() && claudeHarness.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	agyMailbox := agyHarness.bridge.Mailbox()
	require.NotNil(t, agyMailbox)

	// Before any hook is observed, get_mail_identity reports orchestra_call with Antigravity guidance.
	identityResp := agyHarness.callRPC(t, "tools/call", map[string]any{
		"name":      "get_mail_identity",
		"arguments": map[string]any{},
		"_meta": map[string]any{
			"antigravity.google/conversation_id":      "conv-root-1",
			"antigravity.google/root_conversation_id": "conv-root-1",
		},
	})
	require.Nil(t, identityResp["error"])
	identityResult := identityResp["result"].(map[string]any)
	identityStructured := identityResult["structuredContent"].(map[string]any)
	assert.Equal(t, string(protocol.DeliveryModeOrchestraCall), identityStructured["deliveryMode"])
	assert.Contains(t, identityStructured["deliveryHint"], "orchestra mcp install --harness antigravity --checkpoint-hook")

	// First valid main-agent PreInvocation observes hook -> marks tool_hook on hub, empty hint when nothing unread.
	status, firstResp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID:            hostPID,
		ConversationID:     "conv-root-1",
		RootConversationID: "conv-root-1",
		Event:              "PreInvocation",
		InvocationNum:      0,
	})
	assert.Equal(t, http.StatusOK, status)
	assert.Empty(t, firstResp.Hint)

	require.Eventually(t, func() bool {
		mb := agyHarness.bridge.Mailbox()
		return mb != nil && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Sender sends direct mail with private subject & body; deliveryMode must now be tool_hook.
	senderCaller := orchestrator.CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "claude-peer",
		SessionID: claudeHarness.bridge.sessionID,
	}
	privateSubject := "TOP_SECRET_SUBJECT_AGY"
	privateBody := "TOP_SECRET_BODY_AGY"
	sentMail, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "agy-unit-mail-1",
		To:             agyMailbox.Address,
		Subject:        privateSubject,
		Body:           privateBody,
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeToolHook, sentMail.DeliveryMode)

	// Next PreInvocation surfaces hint once without subject, body, or sender.
	var deliveredHint string
	require.Eventually(t, func() bool {
		code, resp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
			HostPID:            hostPID,
			ConversationID:     "conv-root-1",
			RootConversationID: "conv-root-1",
			Event:              "PreInvocation",
			InvocationNum:      1,
		})
		if code == http.StatusOK && resp.Hint != "" {
			deliveredHint = resp.Hint
			return true
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)
	assert.Contains(t, deliveredHint, "[Orchestra] Unread mail: 1.")
	assert.NotContains(t, deliveredHint, privateSubject)
	assert.NotContains(t, deliveredHint, privateBody)

	// Repeat PreInvocation returns empty hint.
	code, repeatResp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID:            hostPID,
		ConversationID:     "conv-root-1",
		RootConversationID: "conv-root-1",
		Event:              "PreInvocation",
		InvocationNum:      2,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, repeatResp.Hint)

	// Verify hintedAt/hintedVia = tool_hook and read = false on hub.
	require.Eventually(t, func() bool {
		sentBox, readErr := service.ReadMail(senderCaller, orchestrator.ReadMailInput{Box: "sent"})
		if readErr != nil {
			return false
		}
		for _, message := range sentBox.Messages {
			if message.ID == sentMail.Message.ID {
				return message.HintedAt != "" && message.HintedVia == protocol.HintViaToolHook && !message.Read
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)

	// wake: false mail does NOT trigger hook hint.
	wakeFalse := false
	passiveMail, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "agy-unit-passive-1",
		To:             agyMailbox.Address,
		Body:           "passive note",
		Wake:           &wakeFalse,
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeNotRequested, passiveMail.DeliveryMode)
	time.Sleep(100 * time.Millisecond)
	code, passiveResp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID:            hostPID,
		ConversationID:     "conv-root-1",
		RootConversationID: "conv-root-1",
		Event:              "PreInvocation",
		InvocationNum:      3,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, passiveResp.Hint)

	// 100 idle checkpoints issue 0 hub requests (pending generation already cleared).
	seqBefore := agyHarness.bridge.requestSequence.Load()
	for index := range 100 {
		statusCode, idleResp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
			HostPID:            hostPID,
			ConversationID:     "conv-root-1",
			RootConversationID: "conv-root-1",
			Event:              "PreInvocation",
			InvocationNum:      4 + index,
		})
		require.Equal(t, http.StatusOK, statusCode)
		require.Empty(t, idleResp.Hint)
	}
	assert.Equal(t, seqBefore, agyHarness.bridge.requestSequence.Load(), "100 idle checkpoints must send 0 hub requests")

	// Shutdown removes the bridge registration file.
	agyHarness.bridge.stopAntigravityCheckpointServer()
	_, statErr := os.Stat(recordPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestAntigravityCheckpoint_SubagentTwoSessionsAndMultiRootFailClosed(t *testing.T) {
	dataStore, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataStore.Close() })

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: dataStore, Token: "secret-token"})
	require.NoError(t, err)
	httpServer := httptest.NewServer(service.Handler())
	t.Cleanup(httpServer.Close)

	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	sharedWorkspace := t.TempDir()

	// Two concurrent Antigravity bridges in the SAME workspace with distinct host PIDs.
	hostA, hostB := 30001, 30002
	bridgeA := startBridgeHarness(t, Configuration{
		Endpoint:             httpServer.URL,
		Token:                "secret-token",
		ClientID:             "agy-client-a",
		MailName:             "agy-alpha",
		Workspace:            sharedWorkspace,
		ProcessID:            hostA,
		AntigravityBridgePID: 90001,
		AntigravityHookDir:   registryDir,
	}, nil)
	bridgeB := startBridgeHarness(t, Configuration{
		Endpoint:             httpServer.URL,
		Token:                "secret-token",
		ClientID:             "agy-client-b",
		MailName:             "agy-beta",
		Workspace:            sharedWorkspace,
		ProcessID:            hostB,
		AntigravityBridgePID: 90002,
		AntigravityHookDir:   registryDir,
	}, nil)
	bridgeA.initialize(t, "antigravity-client")
	bridgeB.initialize(t, "antigravity-client")

	require.Eventually(t, func() bool {
		return bridgeA.bridge.isConnected() && bridgeA.bridge.Mailbox() != nil &&
			bridgeB.bridge.isConnected() && bridgeB.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	recA, okA := bridgeA.bridge.AntigravityHookRecord()
	require.True(t, okA)
	recB, okB := bridgeB.bridge.AntigravityHookRecord()
	require.True(t, okB)

	// Send mail ONLY to Session A.
	senderB := orchestrator.CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "agy-client-b",
		SessionID: bridgeB.bridge.sessionID,
	}
	_, err = service.SendMail(senderB, orchestrator.SendMailInput{
		IdempotencyKey: "agy-two-session-mail-a",
		To:             bridgeA.bridge.Mailbox().Address,
		Body:           "for alpha only",
	})
	require.NoError(t, err)

	// Subagent of Session A (conversationId != rootConversationId) gets empty hint,
	// does NOT mark tool_hook, and leaves pending mail for Session A's main agent.
	code, subResp := postAntigravityCheckpoint(t, recA, AntigravityHookRequest{
		HostPID:            hostA,
		ConversationID:     "conv-a-subagent",
		RootConversationID: "conv-a-root",
		Event:              "PreInvocation",
		InvocationNum:      0,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, subResp.Hint)
	assert.False(t, bridgeA.bridge.Mailbox().CheckpointHook, "subagent checkpoint must not mark tool_hook")

	// Session B's main agent sees NO hint (Session A's mail never leaks to Session B).
	code, bResp := postAntigravityCheckpoint(t, recB, AntigravityHookRequest{
		HostPID:            hostB,
		ConversationID:     "conv-b-root",
		RootConversationID: "conv-b-root",
		Event:              "PreInvocation",
		InvocationNum:      0,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, bResp.Hint)

	// Session A's main agent receives its pending mail hint once.
	var hintA string
	require.Eventually(t, func() bool {
		statusCode, resp := postAntigravityCheckpoint(t, recA, AntigravityHookRequest{
			HostPID:            hostA,
			ConversationID:     "conv-a-root",
			RootConversationID: "conv-a-root",
			Event:              "PreInvocation",
			InvocationNum:      1,
		})
		if statusCode == http.StatusOK && resp.Hint != "" {
			hintA = resp.Hint
			return true
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)
	assert.Contains(t, hintA, "Unread mail: 1.")
	require.Eventually(t, func() bool {
		return bridgeA.bridge.Mailbox().CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Subagent calling an ordinary MCP tool with same root_conversation_id does NOT trigger ambiguity.
	subToolResp := bridgeA.callRPC(t, "tools/call", map[string]any{
		"name":      "get_mail_identity",
		"arguments": map[string]any{},
		"_meta": map[string]any{
			"antigravity.google/conversation_id":        "conv-a-subagent",
			"antigravity.google/parent_conversation_id": "conv-a-root",
			"antigravity.google/root_conversation_id":   "conv-a-root",
		},
	})
	require.Nil(t, subToolResp["error"])
	assert.True(t, bridgeA.bridge.Mailbox().CheckpointHook)

	// Multi-root ambiguity: a second distinct root conversation hits Session A's bridge
	// (e.g. shared `agy server`, Agent View /new, or Antigravity App).
	_, err = service.SendMail(senderB, orchestrator.SendMailInput{
		IdempotencyKey: "agy-two-session-mail-a-2",
		To:             bridgeA.bridge.Mailbox().Address,
		Body:           "second mail for alpha",
	})
	require.NoError(t, err)
	time.Sleep(80 * time.Millisecond)

	code, secondRootResp := postAntigravityCheckpoint(t, recA, AntigravityHookRequest{
		HostPID:            hostA,
		ConversationID:     "conv-second-root",
		RootConversationID: "conv-second-root",
		Event:              "PreInvocation",
		InvocationNum:      0,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, secondRootResp.Hint, "second root conversation must fail closed without leaking first root's mail")

	// Bridge must clear CheckpointHook on hub back to false (orchestra_call) and fail closed for conv-a-root too.
	require.Eventually(t, func() bool {
		mb := bridgeA.bridge.Mailbox()
		return mb != nil && !mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	code, afterAmbiguousResp := postAntigravityCheckpoint(t, recA, AntigravityHookRequest{
		HostPID:            hostA,
		ConversationID:     "conv-a-root",
		RootConversationID: "conv-a-root",
		Event:              "PreInvocation",
		InvocationNum:      2,
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, afterAmbiguousResp.Hint)

	// Verify multi-root detection via MCP tools/call _meta also latches fail-closed on Session B.
	toolSecondRoot := bridgeB.callRPC(t, "tools/call", map[string]any{
		"name":      "get_mail_identity",
		"arguments": map[string]any{},
		"_meta": map[string]any{
			"antigravity.google/conversation_id":      "conv-b-other-root",
			"antigravity.google/root_conversation_id": "conv-b-other-root",
		},
	})
	require.Nil(t, toolSecondRoot["error"])
	require.Eventually(t, func() bool {
		mb := bridgeB.bridge.Mailbox()
		return mb != nil && !mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)
}

func TestAntigravityCheckpoint_AuthHostPIDHubDownAndReconnect(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	hostPID := 44444
	var liveParentPID atomic.Int64
	liveParentPID.Store(int64(hostPID))

	var mu sync.Mutex
	var activeConn *websocket.Conn
	var pendingCheckpoint *protocol.InboxCheckpoint
	var stallCheckpoint atomic.Bool
	var connectionCount atomic.Int32

	fakeHub := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		connectionCount.Add(1)
		mu.Lock()
		activeConn = conn
		mu.Unlock()
		defer func() {
			mu.Lock()
			if activeConn == conn {
				activeConn = nil
			}
			mu.Unlock()
			_ = conn.CloseNow()
		}()

		_, regPayload, err := conn.Read(request.Context())
		if err != nil {
			return
		}
		var reg protocol.OrchestratorClientMessage
		if json.Unmarshal(regPayload, &reg) != nil {
			return
		}
		welcomeBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:         "welcome",
			Capabilities: []string{protocol.ServerCapabilityInboxCheckpoint},
			Mailbox: &protocol.AgentMailbox{
				ID:             "mbox-agy",
				Address:        "antigravity@local",
				Handle:         "antigravity",
				Harness:        "antigravity",
				Kind:           "mcp-session",
				Status:         "online",
				CheckpointHook: reg.Mail != nil && reg.Mail.CheckpointHook,
			},
		})
		_ = conn.Write(request.Context(), websocket.MessageText, welcomeBytes)

		for {
			_, raw, readErr := conn.Read(request.Context())
			if readErr != nil {
				return
			}
			var msg protocol.OrchestratorClientMessage
			if json.Unmarshal(raw, &msg) != nil {
				continue
			}
			switch msg.Type {
			case "mail.identify":
				replyBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "mail.identified",
					RequestID: msg.RequestID,
					Mailbox: &protocol.AgentMailbox{
						ID:             "mbox-agy",
						Address:        "antigravity@local",
						Handle:         "antigravity",
						Harness:        "antigravity",
						Kind:           "mcp-session",
						Status:         "online",
						CheckpointHook: msg.Mail != nil && msg.Mail.CheckpointHook,
					},
				})
				_ = conn.Write(request.Context(), websocket.MessageText, replyBytes)
			case "inbox.checkpoint":
				if stallCheckpoint.Load() {
					// Simulate a stalled/slow response without blocking subsequent reads on the shared WS.
					continue
				}
				mu.Lock()
				cp := pendingCheckpoint
				mu.Unlock()
				replyBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:       "inbox.checkpoint",
					RequestID:  msg.RequestID,
					Checkpoint: cp,
				})
				_ = conn.Write(request.Context(), websocket.MessageText, replyBytes)
			}
		}
	}))
	t.Cleanup(fakeHub.Close)

	harness := startBridgeHarness(t, Configuration{
		Endpoint:           fakeHub.URL,
		ClientID:           "agy-resilience",
		ProcessID:          hostPID,
		AntigravityHookDir: registryDir,
	}, func(b *Bridge) {
		b.inboxCheckpointTimeout = 120 * time.Millisecond
		b.parentPIDFunc = func() int { return int(liveParentPID.Load()) }
	})
	harness.initialize(t, "antigravity-client")
	require.Eventually(t, func() bool { return harness.bridge.Mailbox() != nil }, 3*time.Second, 20*time.Millisecond)

	record, ok := harness.bridge.AntigravityHookRecord()
	require.True(t, ok)

	// 1. Missing or invalid token returns 401.
	code, _ := postAntigravityCheckpointWithToken(t, record.Address, "", AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusUnauthorized, code)

	code, _ = postAntigravityCheckpointWithToken(t, record.Address, "wrong-token", AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusUnauthorized, code)

	// 2. Wrong hostPID or wrong event fails closed.
	code, resp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID + 1, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)

	code, resp = postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PostToolUse",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)

	// 3. Reparented bridge (original host died) fails closed.
	liveParentPID.Store(1)
	code, resp = postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)
	liveParentPID.Store(int64(hostPID))

	// 4. Slow hub times out cleanly without closing shared WS, and leaves pending state intact.
	mu.Lock()
	pendingCheckpoint = &protocol.InboxCheckpoint{
		MailboxID:        "mbox-agy",
		MailCount:        1,
		MailSequence:     10,
		WakeMailSequence: 10,
	}
	mu.Unlock()
	stallCheckpoint.Store(true)
	code, resp = postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)
	assert.Equal(t, int32(1), connectionCount.Load(), "slow checkpoint must not tear down shared WS")

	// Once hub responds again, pending hint surfaces once.
	stallCheckpoint.Store(false)
	code, resp = postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Contains(t, resp.Hint, "Unread mail: 1.")

	// 5. Simulate WS drop + reconnect while mail #11 arrived offline; reconnect marks pending and surfaces once.
	mu.Lock()
	pendingCheckpoint = &protocol.InboxCheckpoint{
		MailboxID:        "mbox-agy",
		MailCount:        2,
		MailSequence:     11,
		WakeMailSequence: 11,
	}
	connToDrop := activeConn
	mu.Unlock()
	require.NotNil(t, connToDrop)
	_ = connToDrop.CloseNow()

	require.Eventually(t, func() bool {
		return connectionCount.Load() >= 2 && harness.bridge.isConnected()
	}, 5*time.Second, 20*time.Millisecond)

	var reconnectHint string
	require.Eventually(t, func() bool {
		statusCode, r := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
			HostPID: hostPID, ConversationID: "c1", RootConversationID: "c1", Event: "PreInvocation",
		})
		if statusCode == http.StatusOK && r.Hint != "" {
			reconnectHint = r.Hint
			return true
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)
	assert.Contains(t, reconnectHint, "Unread mail: 2.")
}

func TestAntigravityCheckpoint_ConfigProfileConnectionFileAndTildeHookDir(t *testing.T) {
	homeDir := t.TempDir()
	profileConnectionFile := filepath.Join(t.TempDir(), "custom-profile", "connection.json")
	configFile := filepath.Join(homeDir, ".orchestra", "config.toml")
	require.NoError(t, os.MkdirAll(filepath.Dir(configFile), 0o755))
	require.NoError(t, os.WriteFile(configFile, []byte("[default.mcp]\nconnection-file = \""+filepath.ToSlash(profileConnectionFile)+"\"\n"), 0o600))

	lookupProfileEnv := func(key string) (string, bool) {
		switch key {
		case "HOME":
			return homeDir, true
		default:
			return "", false
		}
	}
	parsedProfileCfg, err := ParseConfiguration([]string{"--config", configFile}, lookupProfileEnv)
	require.NoError(t, err)
	expectedRegistry := localstate.ResolveAntigravityBridgeRegistryDir(lookupProfileEnv)
	assert.Equal(t, expectedRegistry, parsedProfileCfg.AntigravityHookDir,
		"bridge and hook must resolve identical registry directory even when profile sets connection-file")
	assert.Equal(t, filepath.Join(homeDir, ".local", "share", "orchestra", "antigravity-bridges"), parsedProfileCfg.AntigravityHookDir)

	lookupTildeEnv := func(key string) (string, bool) {
		switch key {
		case "HOME":
			return homeDir, true
		case localstate.AntigravityHookDirEnvironmentVariable:
			return "~/custom-agy-hooks", true
		default:
			return "", false
		}
	}
	parsedTildeCfg, err := ParseConfiguration([]string{"--config", "none"}, lookupTildeEnv)
	require.NoError(t, err)
	expectedTilde := filepath.Join(homeDir, "custom-agy-hooks")
	assert.Equal(t, expectedTilde, parsedTildeCfg.AntigravityHookDir)
	assert.Equal(t, expectedTilde, localstate.ResolveAntigravityBridgeRegistryDir(lookupTildeEnv))

	// Explicit ORCHESTRA_ANTIGRAVITY_HOOK_DIR=none must disable IPC rather than falling back to ConnectionFilePath.
	lookupDisabledEnv := func(key string) (string, bool) {
		switch key {
		case "HOME":
			return homeDir, true
		case localstate.AntigravityHookDirEnvironmentVariable:
			return "none", true
		default:
			return "", false
		}
	}
	parsedDisabledCfg, err := ParseConfiguration([]string{"--config", "none"}, lookupDisabledEnv)
	require.NoError(t, err)
	assert.Empty(t, NewBridge(parsedDisabledCfg).antigravityRegistryDir())
}

func TestAntigravityCheckpoint_LateIdentifyRetractionRace(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	hostPID := 44555

	var hubMutex sync.Mutex
	hubCheckpointHook := false
	releaseFirstIdentify := make(chan struct{})
	firstIdentifySeen := make(chan struct{}, 1)
	var identifyCalls atomic.Int32

	fakeHub := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()

		_, _, err = conn.Read(request.Context())
		if err != nil {
			return
		}
		welcomeBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
			Type:         "welcome",
			Capabilities: []string{protocol.ServerCapabilityInboxCheckpoint},
			Mailbox: &protocol.AgentMailbox{
				ID:      "mbox-late",
				Address: "antigravity@local",
				Handle:  "antigravity",
				Harness: "antigravity",
				Kind:    "mcp-session",
				Status:  "online",
			},
		})
		_ = conn.Write(request.Context(), websocket.MessageText, welcomeBytes)

		for {
			_, raw, readErr := conn.Read(request.Context())
			if readErr != nil {
				return
			}
			var msg protocol.OrchestratorClientMessage
			if json.Unmarshal(raw, &msg) != nil {
				continue
			}
			if msg.Type == "mail.identify" {
				callNum := identifyCalls.Add(1)
				requestedHook := msg.Mail != nil && msg.Mail.CheckpointHook
				if callNum == 1 {
					select {
					case firstIdentifySeen <- struct{}{}:
					default:
					}
					// Delay the hub's reply past the hook's 100ms timeout so
					// the late mail.identified(CheckpointHook:true) arrives AFTER
					// multi-root ambiguity has already latched.
					go func(reqID string, hookVal bool) {
						<-releaseFirstIdentify
						hubMutex.Lock()
						hubCheckpointHook = hookVal
						hubMutex.Unlock()
						replyBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
							Type:      "mail.identified",
							RequestID: reqID,
							Mailbox: &protocol.AgentMailbox{
								ID:             "mbox-late",
								Address:        "antigravity@local",
								Handle:         "antigravity",
								Harness:        "antigravity",
								Kind:           "mcp-session",
								Status:         "online",
								CheckpointHook: hookVal,
							},
						})
						_ = conn.Write(request.Context(), websocket.MessageText, replyBytes)
					}(msg.RequestID, requestedHook)
					continue
				}
				hubMutex.Lock()
				hubCheckpointHook = requestedHook
				hubMutex.Unlock()
				replyBytes, _ := json.Marshal(protocol.OrchestratorServerMessage{
					Type:      "mail.identified",
					RequestID: msg.RequestID,
					Mailbox: &protocol.AgentMailbox{
						ID:             "mbox-late",
						Address:        "antigravity@local",
						Handle:         "antigravity",
						Harness:        "antigravity",
						Kind:           "mcp-session",
						Status:         "online",
						CheckpointHook: requestedHook,
					},
				})
				_ = conn.Write(request.Context(), websocket.MessageText, replyBytes)
			}
		}
	}))
	t.Cleanup(fakeHub.Close)

	harness := startBridgeHarness(t, Configuration{
		Endpoint:           fakeHub.URL,
		ClientID:           "agy-late-race",
		ProcessID:          hostPID,
		AntigravityHookDir: registryDir,
	}, func(b *Bridge) {
		b.inboxCheckpointTimeout = 100 * time.Millisecond
	})
	harness.initialize(t, "antigravity-client")
	require.Eventually(t, func() bool {
		return harness.bridge.isConnected() && harness.bridge.Mailbox() != nil
	}, 3*time.Second, 20*time.Millisecond)

	record, ok := harness.bridge.AntigravityHookRecord()
	require.True(t, ok)

	// 1. First root hook starts mail.identify(true), which stalls past 100ms timeout.
	code, resp := postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "root-1", RootConversationID: "root-1", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)
	<-firstIdentifySeen

	// 2. Second root arrives BEFORE the delayed identify(true) reply lands.
	code, resp = postAntigravityCheckpoint(t, record, AntigravityHookRequest{
		HostPID: hostPID, ConversationID: "root-2", RootConversationID: "root-2", Event: "PreInvocation",
	})
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, resp.Hint)

	// 3. Release the delayed mail.identified(CheckpointHook: true) reply.
	close(releaseFirstIdentify)

	// Bridge must observe the late CheckpointHook:true in storeMailbox and retract it to false on the hub.
	require.Eventually(t, func() bool {
		hubMutex.Lock()
		hubState := hubCheckpointHook
		hubMutex.Unlock()
		mb := harness.bridge.Mailbox()
		return !hubState && mb != nil && !mb.CheckpointHook && identifyCalls.Load() >= 2
	}, 3*time.Second, 20*time.Millisecond)
}
