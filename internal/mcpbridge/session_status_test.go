package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestSessionStatusSnapshot_Text(t *testing.T) {
	testCases := []struct {
		name     string
		snapshot SessionStatusSnapshot
		expected string
	}{
		{name: "nothing to show", expected: ""},
		{name: "connecting", snapshot: SessionStatusSnapshot{State: StatusStateConnecting}, expected: "♪ orchestra connecting"},
		{name: "offline before identity", snapshot: SessionStatusSnapshot{State: StatusStateOffline}, expected: "♪ orchestra offline"},
		{name: "offline hides counts", snapshot: SessionStatusSnapshot{State: StatusStateOffline, Handle: "valentin", UnreadMail: new(3)}, expected: "♪ valentin · offline"},
		{name: "rejected", snapshot: SessionStatusSnapshot{State: StatusStateRejected, Handle: "valentin", UnreadMail: new(3)}, expected: "♪ valentin · rejected, restart session"},
		{name: "rejected before identity", snapshot: SessionStatusSnapshot{State: StatusStateRejected}, expected: "♪ orchestra rejected, restart session"},
		{name: "unknown counts", snapshot: SessionStatusSnapshot{State: StatusStateOnline, Handle: "valentin"}, expected: "♪ valentin · online"},
		{name: "zero counts", snapshot: SessionStatusSnapshot{State: StatusStateOnline, Handle: "valentin", UnreadMail: new(0), LobbyMention: new(0), LobbyUnread: new(0)}, expected: "♪ valentin · online"},
		{name: "all counts", snapshot: SessionStatusSnapshot{State: StatusStateOnline, Handle: "valentin", UnreadMail: new(2), LobbyMention: new(1), LobbyUnread: new(99)}, expected: "♪ valentin · online · ✉ 2 · @ 1 · lobby 99"},
		{name: "capped count", snapshot: SessionStatusSnapshot{State: StatusStateOnline, Handle: "valentin", LobbyUnread: new(100)}, expected: "♪ valentin · online · lobby 99+"},
		{name: "terminal escapes", snapshot: SessionStatusSnapshot{State: StatusStateOnline, Handle: "va\x1b[31m\nl\u202e"}, expected: "♪ va[31ml · online"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, testCase.snapshot.Text())
		})
	}
}

func TestRenderCodexStatusLine(t *testing.T) {
	online := SessionStatusSnapshot{State: StatusStateOnline, Handle: "valentin", UnreadMail: new(2)}
	testCases := []struct {
		name     string
		state    string
		snapshot SessionStatusSnapshot
		expected []string
	}{
		{
			name:     "full thread",
			state:    `{"thread":{"model":{"display_name":"gpt-6","reasoning_level":"high"},"agent":{"state":"working"},"usage":{"context":{"used_percentage":41.6}}}}`,
			snapshot: online,
			expected: []string{"gpt-6 high", "42% context used", "working", "♪ valentin · online · ✉ 2"},
		},
		{name: "partial thread", state: `{"thread":{"model":{"display_name":"gpt-6"}}}`, snapshot: online, expected: []string{"gpt-6", "♪ valentin · online · ✉ 2"}},
		{name: "no thread", state: `{}`, snapshot: online, expected: []string{"♪ valentin · online · ✉ 2"}},
		{name: "nothing at all", state: `{}`, expected: []string{}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var state codexStatusLineState
			require.NoError(t, json.Unmarshal([]byte(testCase.state), &state))
			rendered := renderCodexStatusLine(state, testCase.snapshot)
			texts := []string{}
			for _, child := range rendered.Children {
				texts = append(texts, child.(codexUIElement).Children[0].(string))
			}
			assert.Equal(t, testCase.expected, texts)
			encoded, err := json.Marshal(rendered)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), `"children":null`)
		})
	}
}

func TestSessionStatusCache_SharesRefreshAndHonorsFreshness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := &sessionStatusCache{}
		var fetches atomic.Int32
		release := make(chan struct{})
		fetch := func() (*protocol.SessionStatus, bool) {
			fetches.Add(1)
			<-release
			return &protocol.SessionStatus{Handle: "valentin"}, true
		}
		assert.Nil(t, cache.refresh(fetch), "an older hub is never asked")

		cache.recordWelcome(true)
		var readers sync.WaitGroup
		for range 16 {
			readers.Go(func() {
				if done := cache.refresh(fetch); done != nil {
					<-done
				}
			})
		}
		synctest.Wait()
		close(release)
		readers.Wait()
		assert.Equal(t, int32(1), fetches.Load())
		assert.Nil(t, cache.refresh(fetch), "a fresh status needs no request")

		cache.invalidate()
		failed := func() (*protocol.SessionStatus, bool) { fetches.Add(1); return nil, false }
		<-cache.refresh(failed)
		assert.Equal(t, "valentin", cache.status.Handle, "a failed refresh keeps the last status")
		assert.Nil(t, cache.refresh(failed), "a failing hub is not asked again until the status is stale")

		cache.attemptedAt = time.Now().Add(-sessionStatusFreshness)
		<-cache.refresh(fetch)
		assert.Equal(t, int32(3), fetches.Load())
	})
}

func (harness *bridgeHarness) statusText(t *testing.T) string {
	t.Helper()
	response := harness.callRPC(t, "tools/call", map[string]any{"name": SessionStatusToolName, "arguments": map[string]any{}})
	require.Nil(t, response["error"])
	result := response["result"].(map[string]any)
	content := result["content"].([]any)
	require.Len(t, content, 1, "a status read must never carry an unread hint")
	text, _ := content[0].(map[string]any)["text"].(string)
	return text
}

func TestSessionStatus_FollowsMailboxWithoutConsumingHints(t *testing.T) {
	dataStore, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataStore.Close() })
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: dataStore, Token: "secret-token"})
	require.NoError(t, err)
	httpServer := httptest.NewServer(service.Handler())
	t.Cleanup(httpServer.Close)

	registryDirectory := filepath.Join(t.TempDir(), "claude-bridges")
	harness := startBridgeHarness(t, Configuration{
		Endpoint: httpServer.URL, Token: "secret-token", ClientID: "claude", MailName: "valentin", Workspace: t.TempDir(), ProcessID: 111,
		AntigravityHookDir: "none", ClaudeBridgeDir: registryDirectory,
	}, nil)
	harness.initialize(t, "claude-code")
	require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · online" }, 5*time.Second, 20*time.Millisecond)

	record, hasRecord := harness.bridge.claudeStatus.record()
	require.True(t, hasRecord)
	require.FileExists(t, localstate.BridgeRecordPath(registryDirectory, record.BridgePID))
	statusRequest, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+record.Address+StatusEndpointPath, strings.NewReader(`{"hostPid":111}`))
	require.NoError(t, err)
	statusRequest.Header.Set("Authorization", "Bearer "+record.Token)
	statusResponse, err := http.DefaultClient.Do(statusRequest)
	require.NoError(t, err)
	defer statusResponse.Body.Close()
	var status StatusResponse
	require.NoError(t, json.NewDecoder(statusResponse.Body).Decode(&status))
	assert.Equal(t, "♪ valentin · online", status.Text)

	address := harness.bridge.Mailbox().Address
	_, err = service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "ops"}, orchestrator.SendMailInput{
		To: address, IdempotencyKey: "first", Body: "Ping",
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · online · ✉ 1" }, 5*time.Second, 20*time.Millisecond)

	hint := harness.callCheckpoint(t, map[string]any{"client": "claude", "event": "PostToolUse", "agentId": ""}, nil)
	assert.Contains(t, hint, "Unread mail: 1.")

	renamed := harness.callRPC(t, "tools/call", map[string]any{"name": "set_mail_identity", "arguments": map[string]any{"name": "clara"}})
	require.Nil(t, renamed["error"])
	assert.Equal(t, "♪ clara · online · ✉ 1", harness.statusText(t))

	resource := harness.callRPC(t, "resources/read", map[string]any{
		"uri": codexStatusLineURI,
		"_meta": map[string]any{codexStatusLineStateKey: map[string]any{
			"thread": map[string]any{"model": map[string]any{"display_name": "gpt-6"}},
		}},
	})
	contents := resource["result"].(map[string]any)["contents"].([]any)
	require.Len(t, contents, 1)
	content := contents[0].(map[string]any)
	assert.Equal(t, codexStatusLineMIMEType, content["mimeType"])
	assert.Contains(t, content["text"], "gpt-6")
	assert.Contains(t, content["text"], "♪ clara · online · ✉ 1")
}

func TestSessionStatus_DoesNotOpenCodexConnectionGate(t *testing.T) {
	harness := startBridgeHarness(t, Configuration{
		Endpoint: "http://127.0.0.1:1", ClientID: "codex", Workspace: t.TempDir(), ProcessID: 112,
	}, func(bridge *Bridge) { bridge.codexConnectDelay = time.Hour })
	harness.initialize(t, codexClientName)

	assert.Equal(t, "♪ orchestra connecting", harness.statusText(t))
	harness.bridge.noteCodexSubagentCheckpoint()
	assert.Empty(t, harness.statusText(t))

	harness.bridge.connectGateMutex.Lock()
	defer harness.bridge.connectGateMutex.Unlock()
	assert.False(t, harness.bridge.connectGateClosed)
}

func TestSessionStatus_OlderHubThenSlowHubThenOffline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var supportsStatus atomic.Bool
		var statusRequests atomic.Int32
		var hubStopped atomic.Bool
		connections := make(chan *websocket.Conn, 4)
		hub := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if hubStopped.Load() {
				writer.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				return
			}
			if _, _, err = connection.Read(request.Context()); err != nil {
				return
			}
			welcome := protocol.OrchestratorServerMessage{Type: "welcome", Mailbox: &protocol.AgentMailbox{ID: "mbox-1", Handle: "valentin"}}
			if supportsStatus.Load() {
				welcome.Capabilities = []string{protocol.ServerCapabilitySessionStatus}
			}
			encoded, _ := json.Marshal(welcome)
			_ = connection.Write(request.Context(), websocket.MessageText, encoded)
			connections <- connection
			for {
				_, payload, readErr := connection.Read(request.Context())
				if readErr != nil {
					return
				}
				if strings.Contains(string(payload), `"type":"session.status"`) {
					statusRequests.Add(1)
				}
			}
		}))
		hubClient := hub.Client()

		harness := startBridgeHarness(t, Configuration{Endpoint: hub.URL, HTTPClient: hubClient, ClientID: "claude", Workspace: t.TempDir(), ProcessID: 113}, nil)
		harness.initialize(t, "claude-code")
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · online" }, 5*time.Second, 20*time.Millisecond)
		assert.Zero(t, statusRequests.Load())

		supportsStatus.Store(true)
		_ = (<-connections).Close(websocket.StatusNormalClosure, "")
		var second *websocket.Conn
		select {
		case second = <-connections:
		case <-time.After(5 * time.Second):
			require.Fail(t, "bridge did not reconnect")
		}
		require.Eventually(t, func() bool { harness.statusText(t); return statusRequests.Load() == 1 }, 5*time.Second, 20*time.Millisecond)
		startedAt := time.Now()
		assert.Equal(t, "♪ valentin · online", harness.statusText(t))
		assert.LessOrEqual(t, time.Since(startedAt), 500*time.Millisecond, "an unanswered request must not hold up the display")

		hubStopped.Store(true)
		// The connection drops while a read waits for its refresh.
		require.Eventually(t, func() bool {
			harness.bridge.statusCache.mutex.Lock()
			defer harness.bridge.statusCache.mutex.Unlock()
			return harness.bridge.statusCache.refreshing == nil
		}, 2*sessionStatusRequestTimeout, 20*time.Millisecond)
		harness.bridge.statusCache.mutex.Lock()
		harness.bridge.statusCache.status = &protocol.SessionStatus{MailboxID: "mbox-1", Handle: "valentin", UnreadMailCount: 4}
		harness.bridge.statusCache.mutex.Unlock()
		harness.bridge.statusCache.invalidate()
		time.AfterFunc(50*time.Millisecond, func() { _ = second.CloseNow() })
		assert.Equal(t, "♪ valentin · offline", harness.statusText(t))
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · offline" }, 5*time.Second, 20*time.Millisecond)
	})
}

func TestSessionStatus_RejectedUntilAcceptedOrUnreachable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			hubRejects = iota
			hubAccepts
			hubFails
		)
		var behavior atomic.Int32
		connections := make(chan *websocket.Conn, 1)
		hub := httptest.NewTestServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			current := behavior.Load()
			if current == hubFails {
				writer.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			connection, err := websocket.Accept(writer, request, nil)
			if err != nil {
				return
			}
			if _, _, err = connection.Read(request.Context()); err != nil {
				return
			}
			if current == hubRejects {
				_ = connection.Close(websocket.StatusPolicyViolation, protocol.WebSocketCloseReasonSessionOwnerMismatch)
				return
			}
			encoded, _ := json.Marshal(protocol.OrchestratorServerMessage{Type: "welcome", Mailbox: &protocol.AgentMailbox{ID: "mbox-1", Handle: "valentin"}})
			_ = connection.Write(request.Context(), websocket.MessageText, encoded)
			connections <- connection
			_, _, _ = connection.Read(request.Context())
		}))

		harness := startBridgeHarness(t, Configuration{Endpoint: hub.URL, HTTPClient: hub.Client(), ClientID: "claude", Workspace: t.TempDir(), ProcessID: 114}, nil)
		harness.initialize(t, "claude-code")
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ orchestra rejected, restart session" }, 5*time.Second, 20*time.Millisecond)

		behavior.Store(hubAccepts)
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · online" }, 10*time.Second, 20*time.Millisecond, "the bridge must keep retrying after a rejection")

		behavior.Store(hubRejects)
		_ = (<-connections).CloseNow()
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · rejected, restart session" }, 10*time.Second, 20*time.Millisecond)

		behavior.Store(hubFails)
		require.Eventually(t, func() bool { return harness.statusText(t) == "♪ valentin · offline" }, 10*time.Second, 20*time.Millisecond)
	})
}

func TestSessionStatus_StartupGraceEndsOffline(t *testing.T) {
	bridge := NewBridge(Configuration{Workspace: t.TempDir()})
	assert.Equal(t, StatusStateConnecting, bridge.sessionStatusSnapshot(context.Background()).State)
	bridge.statusCache.startedAt = time.Now().Add(-sessionStatusStartupGrace)
	assert.Equal(t, StatusStateOffline, bridge.sessionStatusSnapshot(context.Background()).State)
}

func TestStatusEndpoint_AuthorizationAndConversationOwnership(t *testing.T) {
	const hostPID = 22333
	testCases := []struct {
		name           string
		token          string
		hostPID        int
		conversationID string
		root           string
		multiRoot      bool
		expectedCode   int
		expectedText   string
	}{
		{name: "before the first conversation", token: "secret", hostPID: hostPID, expectedCode: http.StatusOK, expectedText: "♪ orchestra connecting"},
		{name: "unclaimed bridge", token: "secret", hostPID: hostPID, conversationID: "one", expectedCode: http.StatusOK, expectedText: "♪ orchestra connecting"},
		{name: "own conversation", token: "secret", hostPID: hostPID, conversationID: "one", root: "one", expectedCode: http.StatusOK, expectedText: "♪ orchestra connecting"},
		{name: "other conversation", token: "secret", hostPID: hostPID, conversationID: "two", root: "one", expectedCode: http.StatusOK},
		{name: "shared bridge", token: "secret", hostPID: hostPID, conversationID: "one", root: "one", multiRoot: true, expectedCode: http.StatusOK},
		{name: "other host", token: "secret", hostPID: 1, expectedCode: http.StatusOK},
		{name: "wrong token", token: "guess", hostPID: hostPID, expectedCode: http.StatusUnauthorized},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			bridge := NewBridge(Configuration{Workspace: t.TempDir(), ProcessID: hostPID})
			bridge.antigravityRootConversationID = testCase.root
			bridge.antigravityMultiRoot = testCase.multiRoot
			body, err := json.Marshal(StatusRequest{HostPID: testCase.hostPID, ConversationID: testCase.conversationID})
			require.NoError(t, err)
			request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, StatusEndpointPath, strings.NewReader(string(body)))
			request.Header.Set("Authorization", "Bearer "+testCase.token)
			recorder := httptest.NewRecorder()
			bridge.handleStatusHTTP(recorder, request, "secret", 7, hostPID, bridge.servesAntigravityConversation)

			assert.Equal(t, testCase.expectedCode, recorder.Code)
			assert.Equal(t, testCase.root, bridge.antigravityRootConversationID, "a status read must not claim the bridge")
			if testCase.expectedCode == http.StatusOK {
				var response StatusResponse
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
				assert.Equal(t, StatusResponse{BridgePID: 7, HostPID: hostPID, Text: testCase.expectedText}, response)
			}
		})
	}
}

func TestSessionStatusCache_RenameDiscardsEarlierIdentity(t *testing.T) {
	bridge := NewBridge(Configuration{Workspace: t.TempDir()})
	bridge.statusCache.recordWelcome(true)
	bridge.storeMailbox(protocol.AgentMailbox{ID: "mbox-1", Handle: "valentin"})
	release := make(chan struct{})
	oldIdentity := &protocol.SessionStatus{MailboxID: "mbox-1", Handle: "valentin"}
	<-bridge.statusCache.refresh(func() (*protocol.SessionStatus, bool) { return oldIdentity, true })
	bridge.statusCache.invalidate()
	pending := bridge.statusCache.refresh(func() (*protocol.SessionStatus, bool) { <-release; return oldIdentity, true })

	bridge.storeMailbox(protocol.AgentMailbox{ID: "mbox-1", Handle: "clara"})
	assert.Equal(t, "♪ clara · offline", bridge.sessionStatusSnapshot(context.Background()).Text())
	close(release)
	<-pending
	assert.Equal(t, "♪ clara · offline", bridge.sessionStatusSnapshot(context.Background()).Text())
}
