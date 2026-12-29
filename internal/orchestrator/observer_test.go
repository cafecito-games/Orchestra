package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func dialObserverTestClient(
	t *testing.T,
	operationContext context.Context,
	serverURL string,
	httpClient *http.Client,
	token string,
	registration protocol.OrchestratorClientMessage,
) (*websocket.Conn, protocol.OrchestratorServerMessage) {
	t.Helper()
	webSocketURL := "ws" + strings.TrimPrefix(serverURL, "http") + "/orchestrator-client"
	headers := http.Header{}
	if token != "" {
		headers.Set("Authorization", "Bearer "+token)
	}
	connection, httpResponse, err := websocket.Dial(operationContext, webSocketURL, &websocket.DialOptions{
		HTTPHeader: headers,
		HTTPClient: httpClient,
	})
	if httpResponse != nil && httpResponse.Body != nil {
		_ = httpResponse.Body.Close()
	}
	require.NoError(t, err)

	registration.Type = "register"
	if registration.ProtocolVersion == "" {
		registration.ProtocolVersion = protocol.ProtocolVersion
	}
	encodedRegistration, err := json.Marshal(registration)
	require.NoError(t, err)
	require.NoError(t, connection.Write(operationContext, websocket.MessageText, encodedRegistration))

	_, welcomeBytes, err := connection.Read(operationContext)
	require.NoError(t, err)
	var welcome protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(welcomeBytes, &welcome))
	require.Equal(t, "welcome", welcome.Type)
	return connection, welcome
}

func callWebSocketTool(
	t *testing.T,
	operationContext context.Context,
	connection *websocket.Conn,
	requestID string,
	toolName string,
	arguments any,
) protocol.OrchestratorServerMessage {
	t.Helper()
	rawArguments := json.RawMessage(`{}`)
	if arguments != nil {
		encodedArguments, err := json.Marshal(arguments)
		require.NoError(t, err)
		rawArguments = encodedArguments
	}
	requestBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:              "tool.call",
		RequestID:         requestID,
		Tool:              toolName,
		Arguments:         rawArguments,
		IncludeCheckpoint: true,
	})
	require.NoError(t, err)
	require.NoError(t, connection.Write(operationContext, websocket.MessageText, requestBytes))

	for {
		_, payload, readErr := connection.Read(operationContext)
		require.NoError(t, readErr)
		var response protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(payload, &response))
		if response.RequestID == requestID {
			return response
		}
	}
}

func TestObserverSession_NoMailboxNoPresenceAndGracePeriodSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		gracePeriod := 5 * time.Second
		service, err := NewService(ServiceOptions{
			Mode:                       ServiceModeOrchestrator,
			Store:                      openedStore,
			Token:                      "observer-secret",
			LobbyPresenceGracePeriod:   gracePeriod,
			LobbyPresenceCheckInterval: time.Second,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		connection, welcome := dialObserverTestClient(t, t.Context(), server.URL, server.Client(), "observer-secret", protocol.OrchestratorClientMessage{
			ClientID:  "observer-client-1",
			SessionID: "observer-session-1",
			Observer:  true,
			Mail: &protocol.ClientMailRegistration{
				RequestedName: "reviewer",
				Host:          "workstation",
				Harness:       "codex-mcp-client",
				Repository:    "Orchestra",
				Branch:        "issue-113",
				Observer:      true,
			},
			ContractWatches: &protocol.ContractWatchState{
				Subscriptions: []protocol.ContractWatch{{
					Repository: "cafecito-games/orchestra",
					Events:     []string{"contract_changed"},
				}},
			},
		})
		assert.Nil(t, welcome.Mailbox)
		assert.Contains(t, welcome.Capabilities, protocol.ServerCapabilityObserver)

		for _, request := range []protocol.OrchestratorClientMessage{
			{
				Type:      "mail.identify",
				RequestID: "identify-1",
				ClientID:  "observer-client-1",
				SessionID: "observer-session-1",
				Mail: &protocol.ClientMailRegistration{
					Harness:        "codex-mcp-client",
					CheckpointHook: true,
					Observer:       true,
				},
			},
			{
				Type:      "inbox.checkpoint",
				RequestID: "checkpoint-1",
			},
			{
				Type:      "session.status",
				RequestID: "status-1",
			},
		} {
			encodedRequest, marshalErr := json.Marshal(request)
			require.NoError(t, marshalErr)
			require.NoError(t, connection.Write(t.Context(), websocket.MessageText, encodedRequest))
			_, replyBytes, readErr := connection.Read(t.Context())
			require.NoError(t, readErr)
			var reply protocol.OrchestratorServerMessage
			require.NoError(t, json.Unmarshal(replyBytes, &reply))
			assert.Nil(t, reply.Error)
			assert.Nil(t, reply.Mailbox)
			assert.Nil(t, reply.Checkpoint)
			assert.Nil(t, reply.SessionStatus)
		}

		roster, err := service.ListMailboxes(ListMailboxesInput{
			IncludeHidden:   true,
			IncludeReleased: true,
		})
		require.NoError(t, err)
		assert.Empty(t, roster.Mailboxes)
		assert.Empty(t, readOperatorLobbyPresenceMessages(t, service))

		require.NoError(t, connection.Close(websocket.StatusNormalClosure, "review complete"))
		synctest.Wait()

		time.Sleep(gracePeriod + 2*time.Second)
		synctest.Wait()
		assert.Equal(t, 0, service.processExpiredLobbyPresence())
		assert.Empty(t, readOperatorLobbyPresenceMessages(t, service))

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Empty(t, state.Mailboxes)
			return nil
		}))
	})
}

func TestObserverSession_PreservesPoolNamesAndExistingMailboxWithSameClientID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "pool-secret",
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		var expectedPoolHandle string
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			expectedPoolHandle = allocateFriendlyHandle(state, "shared-session:shared-client", "")
			return nil
		}))
		require.NotEmpty(t, expectedPoolHandle)

		observerConnection, observerWelcome := dialObserverTestClient(t, t.Context(), server.URL, server.Client(), "pool-secret", protocol.OrchestratorClientMessage{
			ClientID:  "shared-client",
			SessionID: "shared-session",
			Mail: &protocol.ClientMailRegistration{
				Host:     "workstation",
				Harness:  "codex-mcp-client",
				Observer: true,
			},
		})
		assert.Nil(t, observerWelcome.Mailbox)
		require.NoError(t, observerConnection.Close(websocket.StatusNormalClosure, "done"))
		synctest.Wait()

		primaryMailbox, err := service.RegisterClientMailbox("shared-client", "shared-session", &protocol.ClientMailRegistration{
			Host:    "workstation",
			Harness: "claude-code",
		})
		require.NoError(t, err)
		assert.Equal(t, expectedPoolHandle, primaryMailbox.Handle)
		assert.Equal(t, "online", primaryMailbox.Status)

		service.DisconnectClientMailbox("shared-session")

		secondObserver, secondWelcome := dialObserverTestClient(t, t.Context(), server.URL, server.Client(), "pool-secret", protocol.OrchestratorClientMessage{
			ClientID:  "shared-client",
			SessionID: "observer-session-2",
			Observer:  true,
			Mail: &protocol.ClientMailRegistration{
				RequestedName: expectedPoolHandle,
				Host:          "workstation",
				Harness:       "codex-mcp-client",
			},
		})
		assert.Nil(t, secondWelcome.Mailbox)
		require.NoError(t, secondObserver.Close(websocket.StatusNormalClosure, "done"))
		synctest.Wait()

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			require.Len(t, state.Mailboxes, 1)
			stored := state.Mailboxes[primaryMailbox.ID]
			assert.Equal(t, "offline", stored.Status)
			assert.Equal(t, "shared-session", stored.SessionID)
			return nil
		}))
	})
}

func TestObserverSession_ReadsRoomsAndRejectsWritesAndNotifications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "read-write-secret",
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		authorConnection, authorWelcome := dialObserverTestClient(t, t.Context(), server.URL, server.Client(), "read-write-secret", protocol.OrchestratorClientMessage{
			ClientID:  "author-client",
			SessionID: "author-session",
			Mail: &protocol.ClientMailRegistration{
				RequestedName: "author",
				Host:          "workstation",
				Harness:       "claude-code",
				Repository:    "Orchestra",
				Branch:        "issue-113",
			},
		})
		defer authorConnection.Close(websocket.StatusNormalClosure, "closing")
		require.NotNil(t, authorWelcome.Mailbox)

		authorCaller := CallerIdentity{
			Kind:      "orchestrator-client",
			ClientID:  "author-client",
			SessionID: "author-session",
		}
		_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "orchestra",
			Kind:           "decision",
			IdempotencyKey: "lobby-decision-1",
			Topic:          "Observer contract",
			Body:           "Observer sessions read rooms without joining the roster.",
		})
		require.NoError(t, err)

		createdThread, createdAttachment, err := service.CreateThread(authorCaller, CreateThreadInput{
			Title:  "Issue 113 coordination",
			Attach: true,
		})
		require.NoError(t, err)
		require.NotNil(t, createdAttachment)

		_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
			ThreadID:       createdThread.ID,
			Kind:           "finding",
			IdempotencyKey: "thread-finding-1",
			Body:           "Initial finding note",
		})
		require.NoError(t, err)

		_, err = service.ResourceClaims(authorCaller, ResourceClaimsInput{
			Action:         "claim",
			Repository:     "cafecito-games/orchestra",
			Resource:       "port:8787",
			IdempotencyKey: "claim-1",
			ExpiresAt:      service.now().UTC().Add(15 * time.Minute).Format(time.RFC3339Nano),
		})
		require.NoError(t, err)

		// Connect observer sharing clientID with the attached thread coordinator to verify
		// that observer reads do not advance the coordinator's room cursor.
		observerConnection, observerWelcome := dialObserverTestClient(t, t.Context(), server.URL, server.Client(), "read-write-secret", protocol.OrchestratorClientMessage{
			ClientID:  "author-client",
			SessionID: "observer-session",
			Observer:  true,
			Mail: &protocol.ClientMailRegistration{
				RequestedName: "ghost",
				Host:          "workstation",
				Harness:       "codex-mcp-client",
				Repository:    "Orchestra",
				Branch:        "issue-113",
				Observer:      true,
			},
		})
		defer observerConnection.Close(websocket.StatusNormalClosure, "closing")
		assert.Nil(t, observerWelcome.Mailbox)

		// 1. Read tools succeed without creating any mailbox.
		lobbyRead := callWebSocketTool(t, t.Context(), observerConnection, "req-read-lobby", "read_room", map[string]any{
			"threadId": protocol.LobbyThreadID,
		})
		require.Nil(t, lobbyRead.Error)
		assert.Nil(t, lobbyRead.Checkpoint)
		var lobbyReadResult ReadRoomResult
		require.NoError(t, json.Unmarshal(lobbyRead.Result, &lobbyReadResult))
		require.Len(t, lobbyReadResult.Messages, 1)
		assert.Equal(t, "Observer contract", lobbyReadResult.Messages[0].Topic)

		lobbyLatest := callWebSocketTool(t, t.Context(), observerConnection, "req-latest-lobby", "read_room", map[string]any{
			"threadId": protocol.LobbyThreadID,
			"latest":   true,
			"search":   "roster",
		})
		require.Nil(t, lobbyLatest.Error)
		var lobbyLatestResult ReadRoomResult
		require.NoError(t, json.Unmarshal(lobbyLatest.Result, &lobbyLatestResult))
		require.Len(t, lobbyLatestResult.Messages, 1)

		threadRead := callWebSocketTool(t, t.Context(), observerConnection, "req-read-thread", "read_room", map[string]any{
			"threadId": createdThread.ID,
		})
		require.Nil(t, threadRead.Error)
		var threadReadResult ReadRoomResult
		require.NoError(t, json.Unmarshal(threadRead.Result, &threadReadResult))
		require.Len(t, threadReadResult.Messages, 1)
		assert.Zero(t, threadReadResult.LastReadSequence)

		// Verify author's attachment cursor was not mutated by observer's read.
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			attachment, attached := state.ActiveAttachmentForThread(createdThread.ID)
			require.True(t, attached)
			assert.Equal(t, int64(1), attachment.LastReadRoomSequence)
			return nil
		}))

		rosterResponse := callWebSocketTool(t, t.Context(), observerConnection, "req-mailboxes", "list_mailboxes", map[string]any{
			"includeHidden":   true,
			"includeReleased": true,
		})
		require.Nil(t, rosterResponse.Error)
		var listedMailboxes ListMailboxesResult
		require.NoError(t, json.Unmarshal(rosterResponse.Result, &listedMailboxes))
		require.Len(t, listedMailboxes.Mailboxes, 1)
		assert.Equal(t, "author@workstation", listedMailboxes.Mailboxes[0].Address)

		for _, readCase := range []struct {
			requestID string
			toolName  string
			arguments map[string]any
		}{
			{requestID: "req-threads", toolName: "list_threads", arguments: map[string]any{}},
			{requestID: "req-context", toolName: "get_thread_context", arguments: map[string]any{"threadId": createdThread.ID}},
			{requestID: "req-events", toolName: "get_thread_events", arguments: map[string]any{"threadId": createdThread.ID}},
			{requestID: "req-schedules", toolName: "list_schedules", arguments: map[string]any{}},
			{requestID: "req-claims-list", toolName: "resource_claims", arguments: map[string]any{"action": "list", "repository": "cafecito-games/orchestra"}},
			{requestID: "req-inventory", toolName: "get_execution_inventory", arguments: map[string]any{}},
			{requestID: "req-leases", toolName: "list_workspace_leases", arguments: map[string]any{}},
			{requestID: "req-approvals", toolName: "list_approvals", arguments: map[string]any{}},
		} {
			reply := callWebSocketTool(t, t.Context(), observerConnection, readCase.requestID, readCase.toolName, readCase.arguments)
			assert.Nil(t, reply.Error, "expected read tool %s to succeed for observer", readCase.toolName)
		}

		// 2. Write, mailbox, and identity tools are rejected with forbidden and create no ghost mailbox.
		for _, writeCase := range []struct {
			requestID string
			toolName  string
			arguments map[string]any
		}{
			{requestID: "rej-identity", toolName: "get_mail_identity", arguments: map[string]any{}},
			{requestID: "rej-rename-self", toolName: "set_mail_identity", arguments: map[string]any{"name": "hijack"}},
			{requestID: "rej-rename-other", toolName: "set_mail_identity", arguments: map[string]any{"address": "author@workstation", "name": "hijack"}},
			{requestID: "rej-status", toolName: "set_status", arguments: map[string]any{"summary": "reviewing"}},
			{requestID: "rej-send-mail", toolName: "send_mail", arguments: map[string]any{"idempotencyKey": "m1", "to": "author@workstation", "body": "hello"}},
			{requestID: "rej-read-mail", toolName: "read_mail", arguments: map[string]any{}},
			{requestID: "rej-wait-mail", toolName: "wait_for_mail", arguments: map[string]any{"timeoutMilliseconds": 0}},
			{requestID: "rej-wait-activity", toolName: "wait_for_activity", arguments: map[string]any{"timeoutMilliseconds": 0}},
			{requestID: "rej-post-lobby", toolName: "post_room_message", arguments: map[string]any{"threadId": protocol.LobbyThreadID, "idempotencyKey": "p1", "kind": "guidance", "body": "nope"}},
			{requestID: "rej-post-thread", toolName: "post_room_message", arguments: map[string]any{"threadId": createdThread.ID, "idempotencyKey": "p2", "kind": "finding", "body": "nope"}},
			{requestID: "rej-nudge", toolName: "nudge_room", arguments: map[string]any{"threadId": createdThread.ID, "idempotencyKey": "n1"}},
			{requestID: "rej-schedule", toolName: "schedule_message", arguments: map[string]any{"idempotencyKey": "s1", "targetKind": "room", "threadId": protocol.LobbyThreadID, "body": "later", "inSeconds": 60}},
			{requestID: "rej-claim-res", toolName: "resource_claims", arguments: map[string]any{"action": "claim", "repository": "cafecito-games/orchestra", "resource": "port:9000", "idempotencyKey": "c2", "expiresAt": service.now().UTC().Add(10 * time.Minute).Format(time.RFC3339Nano)}},
			{requestID: "rej-attach", toolName: "attach_thread", arguments: map[string]any{"threadId": createdThread.ID}},
			{requestID: "rej-detach", toolName: "detach_thread", arguments: map[string]any{"threadId": createdThread.ID}},
			{requestID: "rej-create-thread", toolName: "create_thread", arguments: map[string]any{"title": "observer thread"}},
			{requestID: "rej-update-thread", toolName: "update_thread", arguments: map[string]any{"threadId": createdThread.ID, "summary": "edited"}},
			{requestID: "rej-claim-task", toolName: "claim_task", arguments: map[string]any{"timeoutMilliseconds": 0}},
			{requestID: "rej-watch-contract", toolName: "watch_contract", arguments: map[string]any{"action": "list"}},
		} {
			reply := callWebSocketTool(t, t.Context(), observerConnection, writeCase.requestID, writeCase.toolName, writeCase.arguments)
			require.NotNil(t, reply.Error, "expected %s to fail for observer", writeCase.toolName)
			assert.Equal(t, "forbidden", reply.Error.Code, "unexpected error code for %s", writeCase.toolName)
			assert.Contains(t, reply.Error.Message, "--observer")
		}

		// 3. Direct Go Service methods also reject observer CallerIdentity.
		observerCaller := CallerIdentity{
			Kind:      "orchestrator-client",
			ClientID:  "direct-observer-client",
			SessionID: "direct-observer-session",
			Observer:  true,
		}
		_, err = service.GetMailIdentity(observerCaller)
		require.Error(t, err)
		_, err = service.SendMail(observerCaller, SendMailInput{IdempotencyKey: "dm1", To: "author@workstation", Body: "hi"})
		require.Error(t, err)
		_, err = service.PostRoomMessage(observerCaller, PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, IdempotencyKey: "dp1", Kind: "guidance", Body: "hi",
		})
		require.Error(t, err)

		// 4. Observer is never a target for channel questions, @all, direct mail, or subscriber discovery.
		questionResult, err := service.PostRoomMessage(CallerIdentity{Kind: "operator", OperatorID: "ops"}, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "orchestra",
			Kind:           "question",
			IdempotencyKey: "ops-question-1",
			Body:           "@all @ghost who is editing issue-113?",
		})
		require.NoError(t, err)
		require.Len(t, questionResult.NotifiedMailboxes, 1)
		assert.Equal(t, "author@workstation", questionResult.NotifiedMailboxes[0].Address)

		contractResult, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "orchestra",
			Kind:           "contract",
			IdempotencyKey: "contract-start-1",
			Body:           "Implementing cafecito-games/orchestra#113",
			Blocks: []protocol.StructuredBlock{{
				Schema:  protocol.BlockSchemaContractEvent,
				Version: 1,
				Data: map[string]any{
					"event":      "implementing",
					"repository": "cafecito-games/orchestra",
					"branch":     "issue-113",
					"issue":      113,
				},
			}},
		})
		require.NoError(t, err)
		assert.Empty(t, contractResult.InterestedConsumers)

		_, sendToGhostErr := service.SendMail(authorCaller, SendMailInput{
			IdempotencyKey: "mail-ghost",
			To:             "ghost@workstation",
			Body:           "Are you there?",
		})
		require.Error(t, sendToGhostErr)
		assert.Contains(t, sendToGhostErr.Error(), "not_found")

		// Ping observer connection to verify no unsolicited doorbell or mail message was queued before pong.
		pingBytes, err := json.Marshal(protocol.OrchestratorClientMessage{Type: "ping"})
		require.NoError(t, err)
		require.NoError(t, observerConnection.Write(t.Context(), websocket.MessageText, pingBytes))
		_, pongBytes, err := observerConnection.Read(t.Context())
		require.NoError(t, err)
		var pongMessage protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(pongBytes, &pongMessage))
		assert.Equal(t, "pong", pongMessage.Type)

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Len(t, state.Mailboxes, 1)
			return nil
		}))
	})
}

func TestObserverSession_StreamableHTTPHeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "http-observer-secret",
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		postMCP := func(sessionID string, includeObserverHeader bool, payload map[string]any) (http.Header, map[string]any) {
			t.Helper()
			encodedPayload, marshalErr := json.Marshal(payload)
			require.NoError(t, marshalErr)
			request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/mcp", bytes.NewReader(encodedPayload))
			require.NoError(t, requestErr)
			request.Header.Set("Authorization", "Bearer http-observer-secret")
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Accept", "application/json, text/event-stream")
			if includeObserverHeader {
				request.Header.Set("X-Orchestra-Observer", "1")
			}
			if sessionID != "" {
				request.Header.Set("Mcp-Session-Id", sessionID)
			}
			response, doErr := server.Client().Do(request)
			require.NoError(t, doErr)
			defer response.Body.Close()
			var decoded map[string]any
			require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))
			return response.Header.Clone(), decoded
		}

		initializeHeaders, _ := postMCP("", true, map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params": map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{},
				"clientInfo":      map[string]any{"name": "http-observer", "version": "1.0.0"},
			},
		})
		sessionID := initializeHeaders.Get("Mcp-Session-Id")
		require.NotEmpty(t, sessionID)

		_, readReply := postMCP(sessionID, false, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "read_room",
				"arguments": map[string]any{"threadId": protocol.LobbyThreadID},
			},
		})
		readResult := readReply["result"].(map[string]any)
		assert.NotEqual(t, true, readResult["isError"])

		_, postReply := postMCP(sessionID, false, map[string]any{
			"jsonrpc": "2.0",
			"id":      3,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "post_room_message",
				"arguments": map[string]any{
					"threadId":       protocol.LobbyThreadID,
					"idempotencyKey": "http-post-1",
					"kind":           "guidance",
					"body":           "rejected",
				},
			},
		})
		postResult := postReply["result"].(map[string]any)
		assert.Equal(t, true, postResult["isError"])

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Empty(t, state.Mailboxes)
			return nil
		}))
	})
}
