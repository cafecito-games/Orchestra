package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/tailscaleauth"
)

type testMCPErrorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type testMCPJSONRPCResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Result  struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		IsError           bool            `json:"isError"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type testMCPHTTPResult struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func postRawMCPHTTP(
	t *testing.T,
	server *httptest.Server,
	sessionID string,
	bearerToken string,
	payload map[string]any,
) testMCPHTTPResult {
	t.Helper()
	bodyBytes, err := json.Marshal(payload)
	require.NoError(t, err)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/mcp", bytes.NewReader(bodyBytes))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	if sessionID != "" {
		request.Header.Set("Mcp-Session-Id", sessionID)
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
	}
	if bearerToken != "" {
		request.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	response, err := server.Client().Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	responseBody, readErr := io.ReadAll(response.Body)
	require.NoError(t, readErr)
	return testMCPHTTPResult{
		StatusCode: response.StatusCode,
		Header:     response.Header.Clone(),
		Body:       responseBody,
	}
}

func initializeMCPHTTPSession(t *testing.T, server *httptest.Server, bearerToken string) string {
	t.Helper()
	result := postRawMCPHTTP(t, server, "", bearerToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-06-18",
			"capabilities":    map[string]any{},
			"clientInfo": map[string]any{
				"name":    "coordinator-test",
				"version": "1.0.0",
			},
		},
	})
	require.Equal(t, http.StatusOK, result.StatusCode, string(result.Body))
	sessionID := result.Header.Get("Mcp-Session-Id")
	require.NotEmpty(t, sessionID)
	return sessionID
}

func callMCPHTTPTool(
	t *testing.T,
	server *httptest.Server,
	sessionID string,
	bearerToken string,
	requestID int,
	toolName string,
	arguments map[string]any,
) (testMCPHTTPResult, testMCPJSONRPCResponse, []byte) {
	t.Helper()
	result := postRawMCPHTTP(t, server, sessionID, bearerToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      requestID,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": arguments,
		},
	})
	var rpcResponse testMCPJSONRPCResponse
	if result.StatusCode == http.StatusOK {
		require.NoError(t, json.Unmarshal(result.Body, &rpcResponse), string(result.Body))
	}
	return result, rpcResponse, result.Body
}

func TestStreamableHTTPSessionExpiryReturns404AndSlidesOnActivity(t *testing.T) {
	t.Run("tokenless local mode slides TTL on active tool calls and returns 404 on expiry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			service, err := NewService(ServiceOptions{
				Store:             openedStore,
				MCPSessionTimeout: 120 * time.Millisecond,
			})
			require.NoError(t, err)
			defer service.Close()

			httpServer := newInMemoryServer(t, service.Handler())
			defer httpServer.Close()
			mcpEndpoint := httpServer.URL + "/mcp"

			sessionID := initializeMCPHTTPSession(t, httpServer, "")

			// Repeated active wait_for_activity calls spaced within the timeout must keep the session alive
			// well beyond the configured MCPSessionTimeout.
			for attempt := 1; attempt <= 6; attempt++ {
				synctest.Sleep(45 * time.Millisecond)
				response, rpcResponse, rawBody := callMCPHTTPTool(
					t,
					httpServer,
					sessionID,
					"",
					attempt+10,
					"wait_for_activity",
					map[string]any{"timeoutMilliseconds": 10},
				)
				require.Equal(t, http.StatusOK, response.StatusCode, "attempt %d failed: %s", attempt, string(rawBody))
				assert.False(t, rpcResponse.Result.IsError, string(rawBody))
			}

			// Sending a session ID with a trailing non-breaking space must return 404 without
			// falsely marking the exact live session ID as expired.
			mismatchedWhitespaceResponse, _, mismatchedWhitespaceBody := callMCPHTTPTool(
				t,
				httpServer,
				sessionID+"\u00a0",
				"",
				80,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusNotFound, mismatchedWhitespaceResponse.StatusCode, string(mismatchedWhitespaceBody))

			exactSessionResponse, exactSessionRPC, exactSessionBody := callMCPHTTPTool(
				t,
				httpServer,
				sessionID,
				"",
				81,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusOK, exactSessionResponse.StatusCode, string(exactSessionBody))
			assert.False(t, exactSessionRPC.Result.IsError, string(exactSessionBody))

			// Idling past MCPSessionTimeout must expire the session and return 404 Not Found on both
			// GET SSE and POST requests, never 401 or 200+EOF.
			synctest.Sleep(200 * time.Millisecond)

			expiredSSERequest, expiredSSEReqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, mcpEndpoint, nil)
			require.NoError(t, expiredSSEReqErr)
			expiredSSERequest.Header.Set("Accept", "text/event-stream")
			expiredSSERequest.Header.Set("Mcp-Session-Id", sessionID)
			expiredSSERequest.Header.Set("MCP-Protocol-Version", "2025-06-18")
			expiredSSEResponse, expiredSSEDoErr := httpServer.Client().Do(expiredSSERequest)
			require.NoError(t, expiredSSEDoErr)
			expiredSSEBody, expiredSSEReadErr := io.ReadAll(expiredSSEResponse.Body)
			_ = expiredSSEResponse.Body.Close()
			require.NoError(t, expiredSSEReadErr)
			require.Equal(t, http.StatusNotFound, expiredSSEResponse.StatusCode, string(expiredSSEBody))
			var expiredSSEError testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(expiredSSEBody, &expiredSSEError), string(expiredSSEBody))
			assert.Equal(t, "session_expired", expiredSSEError.Error.Code)

			expiredResponse, _, expiredBody := callMCPHTTPTool(
				t,
				httpServer,
				sessionID,
				"",
				99,
				"get_thread_context",
				map[string]any{"threadId": "thread-missing"},
			)
			require.Equal(t, http.StatusNotFound, expiredResponse.StatusCode, string(expiredBody))
			assert.Contains(t, expiredResponse.Header.Get("Content-Type"), "application/json")
			var expiredError testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(expiredBody, &expiredError), string(expiredBody))
			assert.Equal(t, "session_expired", expiredError.Error.Code)
			assert.Contains(t, strings.ToLower(expiredError.Error.Message), "re-initialize")

			unknownResponse, _, unknownBody := callMCPHTTPTool(
				t,
				httpServer,
				"unknown-session-id",
				"",
				100,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusNotFound, unknownResponse.StatusCode, string(unknownBody))
			var unknownError testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(unknownBody, &unknownError), string(unknownBody))
			assert.Equal(t, "session_expired", unknownError.Error.Code)
		})
	})

	t.Run("bearer token mode preserves 401 for bad auth and returns 404 for expired session", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			const bearerToken = "mcp-expiry-secret-token"
			service, err := NewService(ServiceOptions{
				Store:             openedStore,
				Token:             bearerToken,
				MCPSessionTimeout: 80 * time.Millisecond,
			})
			require.NoError(t, err)
			defer service.Close()

			httpServer := newInMemoryServer(t, service.Handler())
			defer httpServer.Close()

			sessionID := initializeMCPHTTPSession(t, httpServer, bearerToken)
			synctest.Sleep(150 * time.Millisecond)

			expiredResponse, _, expiredBody := callMCPHTTPTool(
				t,
				httpServer,
				sessionID,
				bearerToken,
				2,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusNotFound, expiredResponse.StatusCode, string(expiredBody))
			var expiredError testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(expiredBody, &expiredError), string(expiredBody))
			assert.Equal(t, "session_expired", expiredError.Error.Code)

			unauthorizedResponse, _, unauthorizedBody := callMCPHTTPTool(
				t,
				httpServer,
				sessionID,
				"wrong-token",
				3,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusUnauthorized, unauthorizedResponse.StatusCode, string(unauthorizedBody))
		})
	})

	t.Run("tailscale auth mode returns 404 on expired session for authorized peer and 401 for unauthorized peer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			verifier, err := tailscaleauth.NewVerifier(t.Context(), tailscaleauth.Options{
				CommandRunner: func(_ context.Context, _ string, arguments ...string) ([]byte, error) {
					if len(arguments) >= 2 && arguments[0] == "status" {
						return []byte(`{
						"MagicDNSSuffix": "tail999.ts.net",
						"Self": {
							"HostName": "master-mac",
							"DNSName": "master-mac.tail999.ts.net.",
							"UserID": 42,
							"TailscaleIPs": ["100.77.10.50"]
						},
						"User": {
							"42": {"ID": 42, "LoginName": "alice@example.com"}
						}
					}`), nil
					}
					if len(arguments) >= 3 && arguments[0] == "whois" {
						switch arguments[2] {
						case "100.77.10.60:51000":
							return []byte(`{
							"Node": {"Name": "coordinator.tail999.ts.net.", "Addresses": ["100.77.10.60/32"]},
							"UserProfile": {"ID": 42, "LoginName": "alice@example.com"}
						}`), nil
						case "100.77.10.99:52000":
							return []byte(`{
							"Node": {"Name": "guest.tail999.ts.net.", "Addresses": ["100.77.10.99/32"]},
							"UserProfile": {"ID": 99, "LoginName": "guest@example.com"}
						}`), nil
						}
					}
					return nil, io.EOF
				},
			})
			require.NoError(t, err)

			service, err := NewService(ServiceOptions{
				Store:             openedStore,
				TailscaleVerifier: verifier,
				MCPSessionTimeout: 80 * time.Millisecond,
			})
			require.NoError(t, err)
			defer service.Close()

			handler := service.Handler()

			sendTailscaleMCP := func(remoteAddress string, sessionID string, payload map[string]any) *httptest.ResponseRecorder {
				t.Helper()
				encoded, marshalErr := json.Marshal(payload)
				require.NoError(t, marshalErr)
				request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://100.77.10.50:8787/mcp", bytes.NewReader(encoded))
				request.RemoteAddr = remoteAddress
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Accept", "application/json, text/event-stream")
				if sessionID != "" {
					request.Header.Set("Mcp-Session-Id", sessionID)
					request.Header.Set("MCP-Protocol-Version", "2025-06-18")
				}
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)
				return recorder
			}

			initRecorder := sendTailscaleMCP("100.77.10.60:51000", "", map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "initialize",
				"params": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{},
					"clientInfo":      map[string]any{"name": "tailscale-coord", "version": "1.0.0"},
				},
			})
			require.Equal(t, http.StatusOK, initRecorder.Code, initRecorder.Body.String())
			sessionID := initRecorder.Header().Get("Mcp-Session-Id")
			require.NotEmpty(t, sessionID)

			synctest.Sleep(150 * time.Millisecond)

			expiredRecorder := sendTailscaleMCP("100.77.10.60:51000", sessionID, map[string]any{
				"jsonrpc": "2.0",
				"id":      2,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "list_threads",
					"arguments": map[string]any{},
				},
			})
			require.Equal(t, http.StatusNotFound, expiredRecorder.Code, expiredRecorder.Body.String())
			var expiredError testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(expiredRecorder.Body.Bytes(), &expiredError))
			assert.Equal(t, "session_expired", expiredError.Error.Code)

			guestRecorder := sendTailscaleMCP("100.77.10.99:52000", sessionID, map[string]any{
				"jsonrpc": "2.0",
				"id":      3,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "list_threads",
					"arguments": map[string]any{},
				},
			})
			require.Equal(t, http.StatusUnauthorized, guestRecorder.Code, guestRecorder.Body.String())
		})
	})

	t.Run("official go-sdk client maps 404 session_expired response to ErrSessionMissing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			service, err := NewService(ServiceOptions{
				Store:             openedStore,
				MCPSessionTimeout: 80 * time.Millisecond,
			})
			require.NoError(t, err)
			defer service.Close()

			httpServer := newInMemoryServer(t, service.Handler())
			defer httpServer.Close()

			client := mcp.NewClient(&mcp.Implementation{Name: "sdk-test-client", Version: "1.0.0"}, nil)
			session, err := client.Connect(
				t.Context(),
				&mcp.StreamableClientTransport{Endpoint: httpServer.URL + "/mcp", HTTPClient: httpServer.Client()},
				&mcp.ClientSessionOptions{ProtocolVersion: "2025-06-18"},
			)
			require.NoError(t, err)
			defer session.Close()

			synctest.Sleep(150 * time.Millisecond)

			_, listErr := session.ListTools(t.Context(), nil)
			require.Error(t, listErr)
			assert.ErrorIs(t, listErr, mcp.ErrSessionMissing)
		})
	})
}

func TestStreamableHTTPCoordinatorReattachEventCursorContinuity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Store:             openedStore,
			MCPSessionTimeout: 500 * time.Millisecond,
		})
		require.NoError(t, err)
		defer service.Close()

		httpServer := newInMemoryServer(t, service.Handler())
		defer httpServer.Close()

		// 1. Initialize session S1, create an attached thread, and obtain an eventCursor via wait_for_activity.
		firstSessionID := initializeMCPHTTPSession(t, httpServer, "")

		createResponse, createRPC, createBody := callMCPHTTPTool(
			t,
			httpServer,
			firstSessionID,
			"",
			2,
			"create_thread",
			map[string]any{
				"title":  "Long-running coordinator thread",
				"attach": true,
			},
		)
		require.Equal(t, http.StatusOK, createResponse.StatusCode, string(createBody))
		require.False(t, createRPC.Result.IsError, string(createBody))

		var created struct {
			Thread protocol.Thread `json:"thread"`
		}
		require.NoError(t, json.Unmarshal(createRPC.Result.StructuredContent, &created))
		threadID := created.Thread.ID
		require.NotEmpty(t, threadID)

		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "worker-sim"}
		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-1",
			Kind:           "finding",
			Body:           "Event before session expiry",
		})
		require.NoError(t, err)

		firstWaitResponse, firstWaitRPC, firstWaitBody := callMCPHTTPTool(
			t,
			httpServer,
			firstSessionID,
			"",
			3,
			"wait_for_activity",
			map[string]any{
				"threadId":            threadID,
				"timeoutMilliseconds": 0,
			},
		)
		require.Equal(t, http.StatusOK, firstWaitResponse.StatusCode, string(firstWaitBody))
		require.False(t, firstWaitRPC.Result.IsError, string(firstWaitBody))
		var firstWait WaitForActivityResult
		require.NoError(t, json.Unmarshal(firstWaitRPC.Result.StructuredContent, &firstWait))
		require.NotEmpty(t, firstWait.EventCursor)
		savedCursor := firstWait.EventCursor

		// 2. Let session S1 expire while new events commit to the thread.
		synctest.Sleep(650 * time.Millisecond)

		postTwo, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-2",
			Kind:           "finding",
			Body:           "Event during session expiry #1",
		})
		require.NoError(t, err)
		postThree, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-3",
			Kind:           "decision",
			Body:           "Event during session expiry #2",
		})
		require.NoError(t, err)

		// Calling get_thread_context with expired S1 must return 404 session_expired (not 401).
		expiredResponse, _, expiredBody := callMCPHTTPTool(
			t,
			httpServer,
			firstSessionID,
			"",
			4,
			"get_thread_context",
			map[string]any{"threadId": threadID},
		)
		require.Equal(t, http.StatusNotFound, expiredResponse.StatusCode, string(expiredBody))

		// 3. Re-initialize a fresh Mcp-Session-Id S2 and call attach_thread + get_thread_context.
		secondSessionID := initializeMCPHTTPSession(t, httpServer, "")
		require.NotEqual(t, firstSessionID, secondSessionID)

		attachResponse, attachRPC, attachBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			5,
			"attach_thread",
			map[string]any{"threadId": threadID},
		)
		require.Equal(t, http.StatusOK, attachResponse.StatusCode, string(attachBody))
		require.False(t, attachRPC.Result.IsError, string(attachBody))
		var attachResult struct {
			Attachment  protocol.ThreadAttachment `json:"attachment"`
			Cursor      string                    `json:"cursor"`
			EventCursor string                    `json:"eventCursor"`
		}
		require.NoError(t, json.Unmarshal(attachRPC.Result.StructuredContent, &attachResult))
		assert.Equal(t, secondSessionID, attachResult.Attachment.SessionID)
		assert.NotEmpty(t, attachResult.Cursor)
		assert.Equal(t, attachResult.Cursor, attachResult.EventCursor)

		contextResponse, contextRPC, contextBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			6,
			"get_thread_context",
			map[string]any{"threadId": threadID},
		)
		require.Equal(t, http.StatusOK, contextResponse.StatusCode, string(contextBody))
		require.False(t, contextRPC.Result.IsError, string(contextBody))
		var threadContext ThreadContextResponse
		require.NoError(t, json.Unmarshal(contextRPC.Result.StructuredContent, &threadContext))
		assert.NotEmpty(t, threadContext.EventCursor)

		// 4. Resume wait_for_activity on S2 passing the prior eventCursor from S1 without losing events.
		resumedWaitResponse, resumedWaitRPC, resumedWaitBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			7,
			"wait_for_activity",
			map[string]any{
				"threadId":            threadID,
				"eventCursor":         savedCursor,
				"eventTypes":          []string{"room.message_posted"},
				"timeoutMilliseconds": 200,
			},
		)
		require.Equal(t, http.StatusOK, resumedWaitResponse.StatusCode, string(resumedWaitBody))
		require.False(t, resumedWaitRPC.Result.IsError, string(resumedWaitBody))

		var resumedWait WaitForActivityResult
		require.NoError(t, json.Unmarshal(resumedWaitRPC.Result.StructuredContent, &resumedWait))
		assert.False(t, resumedWait.TimedOut)
		assert.Contains(t, resumedWait.WakeSources, "events")
		require.Len(t, resumedWait.Events, 2)
		assert.Equal(t, postTwo.Message.ID, resumedWait.Events[0].MessageID)
		assert.Equal(t, postThree.Message.ID, resumedWait.Events[1].MessageID)
		require.NotEmpty(t, resumedWait.EventCursor)
		assert.NotEqual(t, savedCursor, resumedWait.EventCursor)

		// Omitting threadId (resolved via active attachment) and passing the prior cursor also works.
		inferredThreadResponse, inferredThreadRPC, inferredThreadBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			8,
			"wait_for_activity",
			map[string]any{
				"eventCursor":         savedCursor,
				"eventTypes":          []string{"room.message_posted"},
				"timeoutMilliseconds": 0,
			},
		)
		require.Equal(t, http.StatusOK, inferredThreadResponse.StatusCode, string(inferredThreadBody))
		require.False(t, inferredThreadRPC.Result.IsError, string(inferredThreadBody))
		var inferredWait WaitForActivityResult
		require.NoError(t, json.Unmarshal(inferredThreadRPC.Result.StructuredContent, &inferredWait))
		assert.Equal(t, threadID, inferredWait.ThreadID)
		assert.Len(t, inferredWait.Events, 2)

		// get_thread_events on S2 also accepts the prior cursor from S1.
		eventsResponse, eventsRPC, eventsBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			9,
			"get_thread_events",
			map[string]any{
				"threadId": threadID,
				"cursor":   savedCursor,
				"types":    []string{"room.message_posted"},
			},
		)
		require.Equal(t, http.StatusOK, eventsResponse.StatusCode, string(eventsBody))
		require.False(t, eventsRPC.Result.IsError, string(eventsBody))
		var threadEvents ThreadEventsResponse
		require.NoError(t, json.Unmarshal(eventsRPC.Result.StructuredContent, &threadEvents))
		require.Len(t, threadEvents.Events, 2)
		assert.Equal(t, postTwo.Message.ID, threadEvents.Events[0].MessageID)
		assert.Equal(t, postThree.Message.ID, threadEvents.Events[1].MessageID)

		// 5. Subsequent events continue advancing cleanly using the newly issued S2 eventCursor.
		postFour, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-4",
			Kind:           "answer",
			Body:           "Event after re-attach",
		})
		require.NoError(t, err)

		followUpResponse, followUpRPC, followUpBody := callMCPHTTPTool(
			t,
			httpServer,
			secondSessionID,
			"",
			10,
			"wait_for_activity",
			map[string]any{
				"threadId":            threadID,
				"eventCursor":         resumedWait.EventCursor,
				"eventTypes":          []string{"room.message_posted"},
				"timeoutMilliseconds": 200,
			},
		)
		require.Equal(t, http.StatusOK, followUpResponse.StatusCode, string(followUpBody))
		require.False(t, followUpRPC.Result.IsError, string(followUpBody))
		var followUpWait WaitForActivityResult
		require.NoError(t, json.Unmarshal(followUpRPC.Result.StructuredContent, &followUpWait))
		require.Len(t, followUpWait.Events, 1)
		assert.Equal(t, postFour.Message.ID, followUpWait.Events[0].MessageID)

		// 6. Cursor handoff with labels + eventTypes:["room.message_posted"] and omitted afterRoomSequence
		// must still return matching labeled room events committed while disconnected.
		cursorBeforeLabeled, err := service.WaitForActivity(t.Context(), CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      secondSessionID,
			SessionID:     secondSessionID,
			PrincipalKind: protocol.PrincipalKindLocal,
			PrincipalID:   "local",
		}, WaitForActivityInput{
			ThreadID:            threadID,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, err)
		require.NotEmpty(t, cursorBeforeLabeled.EventCursor)

		synctest.Sleep(650 * time.Millisecond)

		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-5-other-label",
			Kind:           "finding",
			Labels:         map[string]string{"topic": "docs"},
			Body:           "Non-matching label message while disconnected",
		})
		require.NoError(t, err)
		labeledBuildPost, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       threadID,
			IdempotencyKey: "room-event-6-build-label",
			Kind:           "finding",
			Labels:         map[string]string{"topic": "build"},
			Body:           "Matching build label message while disconnected",
		})
		require.NoError(t, err)

		thirdSessionID := initializeMCPHTTPSession(t, httpServer, "")
		require.NotEqual(t, secondSessionID, thirdSessionID)
		attachThirdResp, attachThirdRPC, attachThirdBody := callMCPHTTPTool(
			t,
			httpServer,
			thirdSessionID,
			"",
			11,
			"attach_thread",
			map[string]any{"threadId": threadID},
		)
		require.Equal(t, http.StatusOK, attachThirdResp.StatusCode, string(attachThirdBody))
		require.False(t, attachThirdRPC.Result.IsError, string(attachThirdBody))

		labeledWaitResp, labeledWaitRPC, labeledWaitBody := callMCPHTTPTool(
			t,
			httpServer,
			thirdSessionID,
			"",
			12,
			"wait_for_activity",
			map[string]any{
				"threadId":            threadID,
				"eventCursor":         cursorBeforeLabeled.EventCursor,
				"labels":              []string{"topic=build"},
				"eventTypes":          []string{"room.message_posted"},
				"timeoutMilliseconds": 100,
			},
		)
		require.Equal(t, http.StatusOK, labeledWaitResp.StatusCode, string(labeledWaitBody))
		require.False(t, labeledWaitRPC.Result.IsError, string(labeledWaitBody))
		var labeledWait WaitForActivityResult
		require.NoError(t, json.Unmarshal(labeledWaitRPC.Result.StructuredContent, &labeledWait))
		assert.False(t, labeledWait.TimedOut)
		require.Len(t, labeledWait.Events, 1)
		assert.Equal(t, labeledBuildPost.Message.ID, labeledWait.Events[0].MessageID)
	})
}

func TestEventCursorReattachSecurityBoundaries(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "cursor-security-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	aliceSessionOne := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-alice-1",
		SessionID:     "sess-alice-1",
		PrincipalKind: protocol.PrincipalKindTailscaleUser,
		PrincipalID:   "alice@example.com",
	}
	aliceSessionTwo := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-alice-2",
		SessionID:     "sess-alice-2",
		PrincipalKind: protocol.PrincipalKindTailscaleUser,
		PrincipalID:   "alice@example.com",
	}
	bobSession := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-bob-1",
		SessionID:     "sess-bob-1",
		PrincipalKind: protocol.PrincipalKindTailscaleUser,
		PrincipalID:   "bob@example.com",
	}
	unattachedClient := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-unattached",
		SessionID:     "sess-unattached",
		PrincipalKind: protocol.PrincipalKindTailscaleUser,
		PrincipalID:   "alice@example.com",
	}

	threadAlpha, _, err := service.CreateThread(aliceSessionOne, CreateThreadInput{
		Title:  "Alpha Security Thread",
		Attach: true,
	})
	require.NoError(t, err)
	threadBeta, _, err := service.CreateThread(aliceSessionOne, CreateThreadInput{
		Title:  "Beta Security Thread",
		Attach: true,
	})
	require.NoError(t, err)

	aliceCursorAlpha, err := service.encodeThreadEventCursor(threadAlpha.ID, aliceSessionOne, aliceSessionOne.SourceKey(), 0)
	require.NoError(t, err)
	aliceCursorBeta, err := service.encodeThreadEventCursor(threadBeta.ID, aliceSessionOne, aliceSessionOne.SourceKey(), 0)
	require.NoError(t, err)

	nowText := service.nowUTC()
	mutateStore(t, openedStore, func(state *store.State, _ *store.Mutation) error {
		state.Nodes["node-alpha"] = protocol.ComputeNode{
			ID:       "node-alpha",
			Name:     "node-alpha",
			Kind:     "local",
			Platform: "darwin-arm64",
			Status:   "online",
			LastSeen: nowText,
		}
		state.Instances["inst-alpha-1"] = protocol.AgentInstance{
			ID:        "inst-alpha-1",
			ThreadID:  threadAlpha.ID,
			Handle:    "worker-1",
			Status:    "busy",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
		state.Instances["inst-alpha-2"] = protocol.AgentInstance{
			ID:        "inst-alpha-2",
			ThreadID:  threadAlpha.ID,
			Handle:    "worker-2",
			Status:    "busy",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
		state.Runs["run-alpha-1"] = protocol.Run{
			ID:         "run-alpha-1",
			ThreadID:   threadAlpha.ID,
			NodeID:     "node-alpha",
			InstanceID: "inst-alpha-1",
			Status:     "running",
			CreatedAt:  nowText,
		}
		state.Runs["run-alpha-2"] = protocol.Run{
			ID:         "run-alpha-2",
			ThreadID:   threadAlpha.ID,
			NodeID:     "node-alpha",
			InstanceID: "inst-alpha-2",
			Status:     "running",
			CreatedAt:  nowText,
		}
		return nil
	})

	workerRunOne := CallerIdentity{
		Kind:       "run",
		RunID:      "run-alpha-1",
		TaskID:     "task-alpha-1",
		ThreadID:   threadAlpha.ID,
		InstanceID: "inst-alpha-1",
	}
	workerRunTwo := CallerIdentity{
		Kind:       "run",
		RunID:      "run-alpha-2",
		TaskID:     "task-alpha-2",
		ThreadID:   threadAlpha.ID,
		InstanceID: "inst-alpha-2",
	}
	runOneCursor, err := service.encodeThreadEventCursor(threadAlpha.ID, workerRunOne, workerRunOne.SourceKey(), 0)
	require.NoError(t, err)

	t.Run("worker run cannot use coordinator cursor or another worker run cursor", func(t *testing.T) {
		_, waitErr := service.WaitForActivity(t.Context(), workerRunOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, waitErr, "invalid_request")
		assert.Contains(t, waitErr.Error(), "another caller")

		_, runTwoErr := service.WaitForActivity(t.Context(), workerRunTwo, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         runOneCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, runTwoErr, "invalid_request")
		assert.Contains(t, runTwoErr.Error(), "another caller")

		_, taskEventsErr := service.WaitForTaskEvents(t.Context(), workerRunTwo, WaitForTaskEventsInput{
			Cursor: runOneCursor,
		})
		assertOperationErrorCodeValue(t, taskEventsErr, "invalid_request")
		assert.Contains(t, taskEventsErr.Error(), "another caller")
	})

	t.Run("attached coordinator cannot use a worker run cursor", func(t *testing.T) {
		_, waitErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         runOneCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, waitErr, "invalid_request")
		assert.Contains(t, waitErr.Error(), "another caller")
	})

	t.Run("unattached client cannot use another caller cursor even with same principal", func(t *testing.T) {
		_, waitErr := service.WaitForActivity(t.Context(), unattachedClient, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, waitErr, "invalid_request")
		assert.Contains(t, waitErr.Error(), "another caller")
	})

	t.Run("cross-thread and tampered checksum cursors are always rejected", func(t *testing.T) {
		_, crossThreadErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorBeta,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, crossThreadErr, "invalid_request")
		assert.Contains(t, crossThreadErr.Error(), "another thread")

		_, tamperedErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha + "tampered",
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, tamperedErr, "invalid_request")
		assert.Contains(t, tamperedErr.Error(), "checksum")
	})

	t.Run("different verified principal attaching cannot resume alice cursor", func(t *testing.T) {
		_, _, attachErr := service.AttachThread(bobSession, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachErr)

		_, bobWaitErr := service.WaitForActivity(t.Context(), bobSession, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, bobWaitErr, "invalid_request")
		assert.Contains(t, bobWaitErr.Error(), "another caller")

		_, bobEventsErr := service.GetThreadEvents(bobSession, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   aliceCursorAlpha,
		})
		assertOperationErrorCodeValue(t, bobEventsErr, "invalid_request")
		assert.Contains(t, bobEventsErr.Error(), "another caller")
	})

	t.Run("same verified principal re-attaching resumes prior cursor while displaced session cannot use new cursor", func(t *testing.T) {
		_, aliceTwoCursor, attachErr := service.AttachThread(aliceSessionTwo, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachErr)

		resumed, waitErr := service.WaitForActivity(t.Context(), aliceSessionTwo, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, waitErr)
		assert.NotEmpty(t, resumed.EventCursor)

		_, displacedErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceTwoCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, displacedErr, "invalid_request")
		assert.Contains(t, displacedErr.Error(), "another caller")
	})

	t.Run("scoped access grant cannot resume coordinator or other grant cursor but can resume its own cursor across sessions", func(t *testing.T) {
		scope := &protocol.AccessGrantScope{
			ThreadIDs:    []string{threadAlpha.ID},
			RoomChannels: []string{"main"},
			Operations:   []string{protocol.AccessOpRead},
		}
		grantASessionOne := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "sess-grant-a-1",
			SessionID:     "sess-grant-a-1",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-alpha-1",
			Scope:         scope,
		}
		grantASessionTwo := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "sess-grant-a-2",
			SessionID:     "sess-grant-a-2",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-alpha-1",
			Scope:         scope,
		}
		grantBSession := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "sess-grant-b-1",
			SessionID:     "sess-grant-b-1",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-beta-2",
			Scope:         scope,
		}

		_, grantACursor, attachErr := service.AttachThread(grantASessionOne, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachErr)

		// Grant A cannot resume full-authority Alice's cursor.
		_, hijackCoordinatorErr := service.WaitForActivity(t.Context(), grantASessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         aliceCursorAlpha,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, hijackCoordinatorErr, "invalid_request")
		assert.Contains(t, hijackCoordinatorErr.Error(), "another caller")

		// Grant B attaching cannot resume Grant A's cursor.
		_, _, attachBErr := service.AttachThread(grantBSession, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachBErr)
		_, hijackGrantErr := service.WaitForActivity(t.Context(), grantBSession, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         grantACursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, hijackGrantErr, "invalid_request")
		assert.Contains(t, hijackGrantErr.Error(), "another caller")

		// Grant A reconnecting on a fresh session and re-attaching CAN resume its own prior cursor.
		_, _, reattachAErr := service.AttachThread(grantASessionTwo, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, reattachAErr)
		resumedGrant, resumeGrantErr := service.WaitForActivity(t.Context(), grantASessionTwo, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         grantACursor,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, resumeGrantErr)
		assert.NotEmpty(t, resumedGrant.EventCursor)
	})

	t.Run("distinct client IDs ending with colon keep distinct reader keys and cannot reuse each other's cursors", func(t *testing.T) {
		alphaColonCaller := CallerIdentity{
			Kind:      "orchestrator-client",
			ClientID:  "alpha:",
			SessionID: "sess-alpha-colon",
		}
		betaColonCaller := CallerIdentity{
			Kind:      "orchestrator-client",
			ClientID:  "beta:",
			SessionID: "sess-beta-colon",
		}

		alphaReaderKey := eventCursorReaderKey(alphaColonCaller, "orchestrator-client:default")
		betaReaderKey := eventCursorReaderKey(betaColonCaller, "orchestrator-client:default")
		assert.Equal(t, "orchestrator-client:alpha:", alphaReaderKey)
		assert.Equal(t, "orchestrator-client:beta:", betaReaderKey)
		assert.NotEqual(t, alphaReaderKey, betaReaderKey)

		alphaWait, alphaWaitErr := service.WaitForActivity(t.Context(), alphaColonCaller, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, alphaWaitErr)
		require.NotEmpty(t, alphaWait.EventCursor)

		decodedPayload, authenticated, decodeErr := protocol.DecodeAuthenticatedEventCursorPayload(alphaWait.EventCursor, threadAlpha.ID, service.cursorSigningKey)
		require.NoError(t, decodeErr)
		assert.True(t, authenticated)
		assert.Equal(t, "orchestrator-client:alpha:", decodedPayload.ReaderKey)

		// Unattached beta: session must be rejected when passing alpha:'s cursor.
		_, betaWaitErr := service.WaitForActivity(t.Context(), betaColonCaller, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         alphaWait.EventCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, betaWaitErr, "invalid_request")
		assert.Contains(t, betaWaitErr.Error(), "another caller")

		_, betaEventsErr := service.GetThreadEvents(betaColonCaller, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   alphaWait.EventCursor,
		})
		assertOperationErrorCodeValue(t, betaEventsErr, "invalid_request")
		assert.Contains(t, betaEventsErr.Error(), "another caller")
	})

	t.Run("authenticated Tailscale caller cannot resume cursor from pre-upgrade attachment missing principal metadata", func(t *testing.T) {
		legacyThread, _, legacyErr := service.CreateThread(aliceSessionOne, CreateThreadInput{
			Title:  "Pre-Upgrade Legacy Attachment Thread",
			Attach: false,
		})
		require.NoError(t, legacyErr)

		// Simulate a pre-upgrade persisted attachment record without PrincipalKind/PrincipalID.
		legacyClientID := "sess-legacy-alice"
		mutateStore(t, openedStore, func(state *store.State, _ *store.Mutation) error {
			state.Attachments["attach-legacy-1"] = protocol.ThreadAttachment{
				ID:              "attach-legacy-1",
				ThreadID:        legacyThread.ID,
				ClientID:        legacyClientID,
				SessionID:       legacyClientID,
				Status:          "attached",
				LastHeartbeatAt: nowText,
				CreatedAt:       nowText,
				UpdatedAt:       nowText,
			}
			return nil
		})

		legacyCursor, encodeErr := protocol.EncodeEventCursor(legacyThread.ID, "orchestrator-client:"+legacyClientID, 0)
		require.NoError(t, encodeErr)

		// Bob (an authenticated Tailscale user) attaches to the thread, displacing the pre-upgrade attachment.
		_, _, bobAttachErr := service.AttachThread(bobSession, AttachThreadInput{ThreadID: legacyThread.ID})
		require.NoError(t, bobAttachErr)

		// Fail-closed: Bob must NOT be allowed to resume the pre-upgrade attachment's cursor.
		_, bobWaitErr := service.WaitForActivity(t.Context(), bobSession, WaitForActivityInput{
			ThreadID:            legacyThread.ID,
			EventCursor:         legacyCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, bobWaitErr, "invalid_request")
		assert.Contains(t, bobWaitErr.Error(), "another caller")

		_, bobEventsErr := service.GetThreadEvents(bobSession, GetThreadEventsInput{
			ThreadID: legacyThread.ID,
			Cursor:   legacyCursor,
		})
		assertOperationErrorCodeValue(t, bobEventsErr, "invalid_request")
		assert.Contains(t, bobEventsErr.Error(), "another caller")
	})

	t.Run("distinct grants sharing client ID cannot hijack cursor directly or via attachment overwrite and re-attach", func(t *testing.T) {
		sharedScope := &protocol.AccessGrantScope{
			ThreadIDs:    []string{threadAlpha.ID},
			RoomChannels: []string{"main"},
			Operations:   []string{protocol.AccessOpRead},
		}
		grantAShared := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "shared",
			SessionID:     "sess-shared-a-1",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-shared-a",
			Scope:         sharedScope,
		}
		grantBShared := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "shared",
			SessionID:     "sess-shared-b-1",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-shared-b",
			Scope:         sharedScope,
		}
		grantBNew := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "b-new",
			SessionID:     "sess-shared-b-2",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-shared-b",
			Scope:         sharedScope,
		}
		grantANew := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "a-new",
			SessionID:     "sess-shared-a-2",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-shared-a",
			Scope:         sharedScope,
		}

		// Grant A attaches with shared client ID and saves its cursor.
		_, grantASharedCursor, attachAErr := service.AttachThread(grantAShared, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachAErr)
		require.NotEmpty(t, grantASharedCursor)

		// Grant B using the same shared client ID directly MUST be rejected.
		_, directHijackWaitErr := service.WaitForActivity(t.Context(), grantBShared, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         grantASharedCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, directHijackWaitErr, "invalid_request")
		assert.Contains(t, directHijackWaitErr.Error(), "another caller")

		_, directHijackEventsErr := service.GetThreadEvents(grantBShared, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   grantASharedCursor,
		})
		assertOperationErrorCodeValue(t, directHijackEventsErr, "invalid_request")
		assert.Contains(t, directHijackEventsErr.Error(), "another caller")

		// Grant B supersedes the shared client ID attachment, then re-attaches under b-new,
		// and submits Grant A's saved cursor: MUST still be rejected.
		_, _, attachBSharedErr := service.AttachThread(grantBShared, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachBSharedErr)
		_, _, attachBNewErr := service.AttachThread(grantBNew, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachBNewErr)

		_, reattachHijackWaitErr := service.WaitForActivity(t.Context(), grantBNew, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         grantASharedCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, reattachHijackWaitErr, "invalid_request")
		assert.Contains(t, reattachHijackWaitErr.Error(), "another caller")

		_, reattachHijackEventsErr := service.GetThreadEvents(grantBNew, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   grantASharedCursor,
		})
		assertOperationErrorCodeValue(t, reattachHijackEventsErr, "invalid_request")
		assert.Contains(t, reattachHijackEventsErr.Error(), "another caller")

		// Grant A re-attaching under a fresh client ID CAN still resume its own saved cursor.
		_, _, attachANewErr := service.AttachThread(grantANew, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachANewErr)
		resumedGrantA, resumeGrantAErr := service.WaitForActivity(t.Context(), grantANew, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         grantASharedCursor,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, resumeGrantAErr)
		assert.NotEmpty(t, resumedGrantA.EventCursor)
	})

	t.Run("pre-upgrade legacy cursor succeeds for matching reader key on Tailscale caller and CLI room wait", func(t *testing.T) {
		legacyTailscaleCursor, encodeErr := protocol.EncodeEventCursor(threadAlpha.ID, aliceSessionOne.SourceKey(), 0)
		require.NoError(t, encodeErr)

		// Same reader key on Tailscale caller continues working across upgrade without skipping events.
		waitResult, waitErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         legacyTailscaleCursor,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, waitErr)
		assert.NotEmpty(t, waitResult.EventCursor)

		eventsResult, eventsErr := service.GetThreadEvents(aliceSessionOne, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   legacyTailscaleCursor,
		})
		require.NoError(t, eventsErr)
		assert.NotEmpty(t, eventsResult.NextCursor)

		cliTailscaleCaller := CallerIdentity{
			Kind:          "operator",
			OperatorID:    "cli",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
		}
		legacyCLICursor, cliEncodeErr := protocol.EncodeEventCursor(threadAlpha.ID, cliTailscaleCaller.SourceKey(), 0)
		require.NoError(t, cliEncodeErr)
		roomWaitResult, roomWaitErr := service.WaitRoom(t.Context(), cliTailscaleCaller, WaitRoomInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         legacyCLICursor,
			TimeoutMilliseconds: 0,
		})
		require.NoError(t, roomWaitErr)
		assert.NotEmpty(t, roomWaitResult.EventCursor)

		// Cross-session handoff of a pre-upgrade authority-less cursor remains fail-closed.
		_, _, attachAliceTwoErr := service.AttachThread(aliceSessionTwo, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachAliceTwoErr)
		_, crossSessionLegacyErr := service.WaitForActivity(t.Context(), aliceSessionTwo, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         legacyTailscaleCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, crossSessionLegacyErr, "invalid_request")
		assert.Contains(t, crossSessionLegacyErr.Error(), "another caller")
	})

	t.Run("header-narrowed coordinator resumes saved eventCursor across HTTP MCP session re-attach", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			narrowedStore, openErr := store.Open(t.TempDir())
			require.NoError(t, openErr)
			defer narrowedStore.Close()

			const masterSecret = "header-narrowed-master-secret"
			narrowedService, serviceErr := NewService(ServiceOptions{
				Store:             narrowedStore,
				Token:             masterSecret,
				MCPSessionTimeout: 500 * time.Millisecond,
			})
			require.NoError(t, serviceErr)
			defer narrowedService.Close()

			operatorCaller := CallerIdentity{
				Kind:          "operator",
				OperatorID:    "cli",
				PrincipalKind: protocol.PrincipalKindToken,
				PrincipalID:   "master-token",
			}
			narrowedThread, _, threadErr := narrowedService.CreateThread(operatorCaller, CreateThreadInput{
				Title: "Header-Narrowed Reattach Thread",
			})
			require.NoError(t, threadErr)

			narrowedServer := newInMemoryServer(t, narrowedService.Handler())
			defer narrowedServer.Close()
			mcpEndpoint := narrowedServer.URL + "/mcp"

			postNarrowed := func(sessionID string, payload map[string]any) testMCPHTTPResult {
				t.Helper()
				encoded, marshalErr := json.Marshal(payload)
				require.NoError(t, marshalErr)
				request, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, mcpEndpoint, bytes.NewReader(encoded))
				require.NoError(t, reqErr)
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Accept", "application/json, text/event-stream")
				request.Header.Set("Authorization", "Bearer "+masterSecret)
				request.Header.Set("X-Orchestra-Scope-Ops", "read")
				if sessionID != "" {
					request.Header.Set("Mcp-Session-Id", sessionID)
					request.Header.Set("MCP-Protocol-Version", "2025-06-18")
				}
				response, doErr := narrowedServer.Client().Do(request)
				require.NoError(t, doErr)
				defer response.Body.Close()
				bodyBytes, readErr := io.ReadAll(response.Body)
				require.NoError(t, readErr)
				return testMCPHTTPResult{
					StatusCode: response.StatusCode,
					Header:     response.Header.Clone(),
					Body:       bodyBytes,
				}
			}

			initOne := postNarrowed("", map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "initialize",
				"params": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{},
					"clientInfo":      map[string]any{"name": "readonly-coord", "version": "1.0.0"},
				},
			})
			require.Equal(t, http.StatusOK, initOne.StatusCode, string(initOne.Body))
			sessionOne := initOne.Header.Get("Mcp-Session-Id")
			require.NotEmpty(t, sessionOne)

			attachOne := postNarrowed(sessionOne, map[string]any{
				"jsonrpc": "2.0",
				"id":      2,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "attach_thread",
					"arguments": map[string]any{"threadId": narrowedThread.ID},
				},
			})
			require.Equal(t, http.StatusOK, attachOne.StatusCode, string(attachOne.Body))
			var attachOneRPC testMCPJSONRPCResponse
			require.NoError(t, json.Unmarshal(attachOne.Body, &attachOneRPC))
			require.False(t, attachOneRPC.Result.IsError, string(attachOne.Body))
			var attachOnePayload struct {
				EventCursor string `json:"eventCursor"`
			}
			require.NoError(t, json.Unmarshal(attachOneRPC.Result.StructuredContent, &attachOnePayload))
			require.NotEmpty(t, attachOnePayload.EventCursor)
			savedCursor := attachOnePayload.EventCursor

			// Expire session 1 while a new room message is posted.
			synctest.Sleep(650 * time.Millisecond)
			postedAfterExpiry, postErr := narrowedService.PostRoomMessage(operatorCaller, PostRoomMessageInput{
				ThreadID:       narrowedThread.ID,
				IdempotencyKey: "narrowed-post-1",
				Kind:           "finding",
				Body:           "Committed while read-only coordinator reconnected",
			})
			require.NoError(t, postErr)

			// Re-initialize session 2 with the same X-Orchestra-Scope-Ops: read header and re-attach.
			initTwo := postNarrowed("", map[string]any{
				"jsonrpc": "2.0",
				"id":      3,
				"method":  "initialize",
				"params": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{},
					"clientInfo":      map[string]any{"name": "readonly-coord", "version": "1.0.0"},
				},
			})
			require.Equal(t, http.StatusOK, initTwo.StatusCode, string(initTwo.Body))
			sessionTwo := initTwo.Header.Get("Mcp-Session-Id")
			require.NotEmpty(t, sessionTwo)
			require.NotEqual(t, sessionOne, sessionTwo)

			attachTwo := postNarrowed(sessionTwo, map[string]any{
				"jsonrpc": "2.0",
				"id":      4,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "attach_thread",
					"arguments": map[string]any{"threadId": narrowedThread.ID},
				},
			})
			require.Equal(t, http.StatusOK, attachTwo.StatusCode, string(attachTwo.Body))

			resumedWait := postNarrowed(sessionTwo, map[string]any{
				"jsonrpc": "2.0",
				"id":      5,
				"method":  "tools/call",
				"params": map[string]any{
					"name": "wait_for_activity",
					"arguments": map[string]any{
						"threadId":            narrowedThread.ID,
						"eventCursor":         savedCursor,
						"eventTypes":          []string{"room.message_posted"},
						"timeoutMilliseconds": 100,
					},
				},
			})
			require.Equal(t, http.StatusOK, resumedWait.StatusCode, string(resumedWait.Body))
			var resumedWaitRPC testMCPJSONRPCResponse
			require.NoError(t, json.Unmarshal(resumedWait.Body, &resumedWaitRPC))
			require.False(t, resumedWaitRPC.Result.IsError, string(resumedWait.Body))
			var waitPayload WaitForActivityResult
			require.NoError(t, json.Unmarshal(resumedWaitRPC.Result.StructuredContent, &waitPayload))
			require.Len(t, waitPayload.Events, 1)
			assert.Equal(t, postedAfterExpiry.Message.ID, waitPayload.Events[0].MessageID)

			resumedEvents := postNarrowed(sessionTwo, map[string]any{
				"jsonrpc": "2.0",
				"id":      6,
				"method":  "tools/call",
				"params": map[string]any{
					"name": "get_thread_events",
					"arguments": map[string]any{
						"threadId": narrowedThread.ID,
						"cursor":   savedCursor,
						"types":    []string{"room.message_posted"},
					},
				},
			})
			require.Equal(t, http.StatusOK, resumedEvents.StatusCode, string(resumedEvents.Body))
			var resumedEventsRPC testMCPJSONRPCResponse
			require.NoError(t, json.Unmarshal(resumedEvents.Body, &resumedEventsRPC))
			require.False(t, resumedEventsRPC.Result.IsError, string(resumedEvents.Body))
			var eventsPayload ThreadEventsResponse
			require.NoError(t, json.Unmarshal(resumedEventsRPC.Result.StructuredContent, &eventsPayload))
			require.Len(t, eventsPayload.Events, 1)
			assert.Equal(t, postedAfterExpiry.Message.ID, eventsPayload.Events[0].MessageID)
		})
	})

	t.Run("MCP session is bound to creating grant and rejects cross-grant session hijacking over HTTP", func(t *testing.T) {
		grantStore, openErr := store.Open(t.TempDir())
		require.NoError(t, openErr)
		defer grantStore.Close()

		const masterSecret = "grant-session-binding-secret"
		grantService, serviceErr := NewService(ServiceOptions{
			Store:             grantStore,
			Token:             masterSecret,
			MCPSessionTimeout: 5 * time.Minute,
		})
		require.NoError(t, serviceErr)
		defer grantService.Close()

		adminCaller := CallerIdentity{
			Kind:          "operator",
			OperatorID:    "admin",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}
		targetThread, _, threadErr := grantService.CreateThread(adminCaller, CreateThreadInput{
			Title: "Grant Session Isolation Thread",
		})
		require.NoError(t, threadErr)

		grantScope := protocol.AccessGrantScope{
			ThreadIDs:    []string{targetThread.ID},
			RoomChannels: []string{"main"},
			Operations:   []string{protocol.AccessOpRead},
		}
		grantA, grantAErr := grantService.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label:      "grant-a",
			Scope:      grantScope,
			TTLSeconds: 3600,
		})
		require.NoError(t, grantAErr)
		grantB, grantBErr := grantService.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label:      "grant-b",
			Scope:      grantScope,
			TTLSeconds: 3600,
		})
		require.NoError(t, grantBErr)

		grantServer := httptest.NewServer(grantService.Handler())
		defer grantServer.Close()
		mcpEndpoint := grantServer.URL + "/mcp"

		// 1. Save an eventCursor in S1 under Grant A.
		sessionOne := initializeMCPHTTPSession(t, grantServer, grantA.Token)
		attachOneResp, attachOneRPC, attachOneBody := callMCPHTTPTool(
			t,
			grantServer,
			sessionOne,
			grantA.Token,
			2,
			"attach_thread",
			map[string]any{"threadId": targetThread.ID},
		)
		require.Equal(t, http.StatusOK, attachOneResp.StatusCode, string(attachOneBody))
		require.False(t, attachOneRPC.Result.IsError, string(attachOneBody))
		var attachOnePayload struct {
			EventCursor string `json:"eventCursor"`
		}
		require.NoError(t, json.Unmarshal(attachOneRPC.Result.StructuredContent, &attachOnePayload))
		require.NotEmpty(t, attachOnePayload.EventCursor)
		grantACursor := attachOnePayload.EventCursor

		// 2. Initialize S2 under Grant A.
		sessionTwo := initializeMCPHTTPSession(t, grantServer, grantA.Token)
		require.NotEqual(t, sessionOne, sessionTwo)

		// 3. Sending attach_thread or wait_for_activity on S2 authenticated under Grant B
		// MUST be rejected with 403 Forbidden before reaching tool execution.
		hijackAttachResp, _, hijackAttachBody := callMCPHTTPTool(
			t,
			grantServer,
			sessionTwo,
			grantB.Token,
			3,
			"attach_thread",
			map[string]any{"threadId": targetThread.ID},
		)
		require.Equal(t, http.StatusForbidden, hijackAttachResp.StatusCode, string(hijackAttachBody))
		var hijackAttachError testMCPErrorEnvelope
		require.NoError(t, json.Unmarshal(hijackAttachBody, &hijackAttachError))
		assert.Equal(t, "forbidden", hijackAttachError.Error.Code)

		hijackWaitResp, _, hijackWaitBody := callMCPHTTPTool(
			t,
			grantServer,
			sessionTwo,
			grantB.Token,
			4,
			"wait_for_activity",
			map[string]any{
				"threadId":            targetThread.ID,
				"eventCursor":         grantACursor,
				"timeoutMilliseconds": 0,
			},
		)
		require.Equal(t, http.StatusForbidden, hijackWaitResp.StatusCode, string(hijackWaitBody))
		var hijackWaitError testMCPErrorEnvelope
		require.NoError(t, json.Unmarshal(hijackWaitBody, &hijackWaitError))
		assert.Equal(t, "forbidden", hijackWaitError.Error.Code)

		// 4. Grant A itself can still attach and resume its own cursor on S2.
		validAttachResp, validAttachRPC, validAttachBody := callMCPHTTPTool(
			t,
			grantServer,
			sessionTwo,
			grantA.Token,
			5,
			"attach_thread",
			map[string]any{"threadId": targetThread.ID},
		)
		require.Equal(t, http.StatusOK, validAttachResp.StatusCode, string(validAttachBody))
		require.False(t, validAttachRPC.Result.IsError, string(validAttachBody))

		validWaitResp, validWaitRPC, validWaitBody := callMCPHTTPTool(
			t,
			grantServer,
			sessionTwo,
			grantA.Token,
			6,
			"wait_for_activity",
			map[string]any{
				"threadId":            targetThread.ID,
				"eventCursor":         grantACursor,
				"timeoutMilliseconds": 0,
			},
		)
		require.Equal(t, http.StatusOK, validWaitResp.StatusCode, string(validWaitBody))
		require.False(t, validWaitRPC.Result.IsError, string(validWaitBody))

		// 5. Concurrent session initializations across distinct grants must preserve every
		// live session's binding without dropping any session during pruning.
		const concurrentCount = 16
		sessionIDsA := make([]string, concurrentCount)
		sessionIDsB := make([]string, concurrentCount)
		var waitGroup sync.WaitGroup
		for index := range concurrentCount {
			waitGroup.Go(func() {
				sessionIDsA[index] = initializeMCPHTTPSession(t, grantServer, grantA.Token)
			})
			waitGroup.Go(func() {
				sessionIDsB[index] = initializeMCPHTTPSession(t, grantServer, grantB.Token)
			})
		}
		waitGroup.Wait()

		for index := range concurrentCount {
			crossBOnAResp, _, crossBOnABody := callMCPHTTPTool(
				t,
				grantServer,
				sessionIDsA[index],
				grantB.Token,
				100+index,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusForbidden, crossBOnAResp.StatusCode, "grant B used grant A session %d: %s", index, string(crossBOnABody))

			crossAOnBResp, _, crossAOnBBody := callMCPHTTPTool(
				t,
				grantServer,
				sessionIDsB[index],
				grantA.Token,
				200+index,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusForbidden, crossAOnBResp.StatusCode, "grant A used grant B session %d: %s", index, string(crossAOnBBody))

			ownAResp, ownARPC, ownABody := callMCPHTTPTool(
				t,
				grantServer,
				sessionIDsA[index],
				grantA.Token,
				300+index,
				"list_threads",
				map[string]any{},
			)
			require.Equal(t, http.StatusOK, ownAResp.StatusCode, string(ownABody))
			assert.False(t, ownARPC.Result.IsError, string(ownABody))
		}

		// 6. Subsumed/equivalent channel scopes and per-request X-Orchestra-Scope-* narrowing
		// on the same grant/session must succeed and enforce the current request's narrowed scope,
		// while a different grant on the same session still receives 403 Forbidden.
		subsumedChannelGrant, subsumedGrantErr := grantService.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label: "grant-subsumed-channels",
			Scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{targetThread.ID},
				RoomChannels: []string{"ops-*", "ops-main"},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost},
			},
			TTLSeconds: 3600,
		})
		require.NoError(t, subsumedGrantErr)

		subsumedSession := initializeMCPHTTPSession(t, grantServer, subsumedChannelGrant.Token)

		postToolWithHeaders := func(token string, sessionID string, toolName string, arguments map[string]any, extraHeaders map[string]string, requestID int) testMCPHTTPResult {
			t.Helper()
			encoded, marshalErr := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      requestID,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      toolName,
					"arguments": arguments,
				},
			})
			require.NoError(t, marshalErr)
			request, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, mcpEndpoint, bytes.NewReader(encoded))
			require.NoError(t, reqErr)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Accept", "application/json, text/event-stream")
			request.Header.Set("Authorization", "Bearer "+token)
			request.Header.Set("Mcp-Session-Id", sessionID)
			request.Header.Set("MCP-Protocol-Version", "2025-06-18")
			for headerName, headerValue := range extraHeaders {
				request.Header.Set(headerName, headerValue)
			}
			response, doErr := http.DefaultClient.Do(request)
			require.NoError(t, doErr)
			defer response.Body.Close()
			bodyBytes, readErr := io.ReadAll(response.Body)
			require.NoError(t, readErr)
			return testMCPHTTPResult{
				StatusCode: response.StatusCode,
				Header:     response.Header.Clone(),
				Body:       bodyBytes,
			}
		}

		// Calling list_threads with subsumed channel pattern ops-* and narrowed ops=read succeeds with 200.
		subsumedListResult := postToolWithHeaders(
			subsumedChannelGrant.Token,
			subsumedSession,
			"list_threads",
			map[string]any{},
			map[string]string{
				"X-Orchestra-Scope-Ops":      "read",
				"X-Orchestra-Scope-Channels": "ops-*",
			},
			401,
		)
		require.Equal(t, http.StatusOK, subsumedListResult.StatusCode, string(subsumedListResult.Body))
		var subsumedListRPC testMCPJSONRPCResponse
		require.NoError(t, json.Unmarshal(subsumedListResult.Body, &subsumedListRPC))
		assert.False(t, subsumedListRPC.Result.IsError, string(subsumedListResult.Body))

		// Calling a write tool on the same read+post session with X-Orchestra-Scope-Ops: read
		// MUST enforce the current request's narrowed read-only scope (forbidden).
		narrowedWriteResult := postToolWithHeaders(
			subsumedChannelGrant.Token,
			subsumedSession,
			"post_room_message",
			map[string]any{
				"threadId":       targetThread.ID,
				"idempotencyKey": "narrowed-write-blocked",
				"channel":        "ops-main",
				"kind":           "finding",
				"body":           "Should be rejected by per-request read-only narrowing",
			},
			map[string]string{
				"X-Orchestra-Scope-Ops": "read",
			},
			402,
		)
		require.Equal(t, http.StatusOK, narrowedWriteResult.StatusCode, string(narrowedWriteResult.Body))
		var narrowedWriteRPC testMCPJSONRPCResponse
		require.NoError(t, json.Unmarshal(narrowedWriteResult.Body, &narrowedWriteRPC))
		require.True(t, narrowedWriteRPC.Result.IsError, string(narrowedWriteResult.Body))
		require.NotEmpty(t, narrowedWriteRPC.Result.Content)
		assert.Contains(t, narrowedWriteRPC.Result.Content[0].Text, `"code":"forbidden"`)

		// Without the read-only narrowing header, the same session can still post to ops-main.
		allowedWriteResult := postToolWithHeaders(
			subsumedChannelGrant.Token,
			subsumedSession,
			"post_room_message",
			map[string]any{
				"threadId":       targetThread.ID,
				"idempotencyKey": "narrowed-write-allowed",
				"channel":        "ops-main",
				"kind":           "finding",
				"body":           "Allowed under session grant post scope",
			},
			nil,
			403,
		)
		require.Equal(t, http.StatusOK, allowedWriteResult.StatusCode, string(allowedWriteResult.Body))
		var allowedWriteRPC testMCPJSONRPCResponse
		require.NoError(t, json.Unmarshal(allowedWriteResult.Body, &allowedWriteRPC))
		assert.False(t, allowedWriteRPC.Result.IsError, string(allowedWriteResult.Body))

		// Different grant on the same session still fails with 403 Forbidden.
		differentGrantResult := postToolWithHeaders(
			grantB.Token,
			subsumedSession,
			"list_threads",
			map[string]any{},
			map[string]string{
				"X-Orchestra-Scope-Ops": "read",
			},
			404,
		)
		require.Equal(t, http.StatusForbidden, differentGrantResult.StatusCode, string(differentGrantResult.Body))
	})

	t.Run("forged cursor with mutated grantId and recomputed unkeyed SHA-256 is rejected", func(t *testing.T) {
		grantScope := &protocol.AccessGrantScope{
			ThreadIDs:    []string{threadAlpha.ID},
			RoomChannels: []string{"main"},
			Operations:   []string{protocol.AccessOpRead},
		}
		grantACaller := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "sess-forge-a",
			SessionID:     "sess-forge-a",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-forge-a",
			Scope:         grantScope,
		}
		grantBCaller := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      "sess-forge-b",
			SessionID:     "sess-forge-b",
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			GrantID:       "grant-forge-b",
			Scope:         grantScope,
		}

		_, grantACursor, attachAErr := service.AttachThread(grantACaller, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachAErr)
		require.True(t, strings.HasPrefix(grantACursor, "tev2."))

		// Decode Grant A's cursor payload and forge GrantID = grant-forge-b.
		originalPayload, authenticated, decodeErr := protocol.DecodeAuthenticatedEventCursorPayload(grantACursor, threadAlpha.ID, service.cursorSigningKey)
		require.NoError(t, decodeErr)
		require.True(t, authenticated)

		// 1. Forged tev1 cursor carrying mutated GrantID with recomputed unkeyed SHA-256.
		forgedTev1Cursor, forgeErr := protocol.EncodeScopedEventCursor(
			originalPayload.ThreadID,
			originalPayload.ReaderKey,
			protocol.EventCursorAuthority{
				PrincipalKind: grantBCaller.PrincipalKind,
				PrincipalID:   grantBCaller.PrincipalID,
				GrantID:       grantBCaller.GrantID,
			},
			originalPayload.Sequence,
		)
		require.NoError(t, forgeErr)

		// 2. Forged tev2 cursor carrying mutated GrantID with unkeyed SHA-256 tag (no server HMAC key).
		mutatedPayload := originalPayload
		mutatedPayload.GrantID = grantBCaller.GrantID
		mutatedBytes, marshalErr := json.Marshal(mutatedPayload)
		require.NoError(t, marshalErr)
		mutatedBase64 := base64.RawURLEncoding.EncodeToString(mutatedBytes)
		unkeyedSum := sha256.Sum256([]byte("tev2." + mutatedBase64))
		forgedTev2Cursor := "tev2." + mutatedBase64 + "." + hex.EncodeToString(unkeyedSum[:16])

		// 3. Forged unsigned tev1 cursor without authority claims carrying Grant A's ReaderKey.
		forgedLegacyCursor, legacyErr := protocol.EncodeEventCursor(originalPayload.ThreadID, originalPayload.ReaderKey, originalPayload.Sequence)
		require.NoError(t, legacyErr)

		// Grant B attaches and attempts to resume using each forged cursor.
		_, _, attachBErr := service.AttachThread(grantBCaller, AttachThreadInput{ThreadID: threadAlpha.ID})
		require.NoError(t, attachBErr)

		for _, forgedCase := range []struct {
			name   string
			cursor string
		}{
			{name: "forged tev1 with mutated grantId", cursor: forgedTev1Cursor},
			{name: "forged tev2 with invalid HMAC", cursor: forgedTev2Cursor},
			{name: "forged legacy tev1 cross-reader", cursor: forgedLegacyCursor},
		} {
			t.Run(forgedCase.name, func(t *testing.T) {
				_, waitErr := service.WaitForActivity(t.Context(), grantBCaller, WaitForActivityInput{
					ThreadID:            threadAlpha.ID,
					EventCursor:         forgedCase.cursor,
					TimeoutMilliseconds: 0,
				})
				assertOperationErrorCodeValue(t, waitErr, "invalid_request")

				_, eventsErr := service.GetThreadEvents(grantBCaller, GetThreadEventsInput{
					ThreadID: threadAlpha.ID,
					Cursor:   forgedCase.cursor,
				})
				assertOperationErrorCodeValue(t, eventsErr, "invalid_request")
			})
		}
	})

	t.Run("unsigned legacy cursor with future sequence beyond stream head is rejected and never promoted", func(t *testing.T) {
		futureLegacyCursor, encodeErr := protocol.EncodeEventCursor(threadAlpha.ID, aliceSessionOne.SourceKey(), 100)
		require.NoError(t, encodeErr)

		_, eventsErr := service.GetThreadEvents(aliceSessionOne, GetThreadEventsInput{
			ThreadID: threadAlpha.ID,
			Cursor:   futureLegacyCursor,
		})
		assertOperationErrorCodeValue(t, eventsErr, "invalid_request")
		assert.Contains(t, eventsErr.Error(), "exceeds thread event stream head")

		_, waitErr := service.WaitForActivity(t.Context(), aliceSessionOne, WaitForActivityInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         futureLegacyCursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, waitErr, "invalid_request")
		assert.Contains(t, waitErr.Error(), "exceeds thread event stream head")

		cliCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
		futureCLICursor, cliEncodeErr := protocol.EncodeEventCursor(threadAlpha.ID, cliCaller.SourceKey(), 100)
		require.NoError(t, cliEncodeErr)
		_, roomWaitErr := service.WaitRoom(t.Context(), cliCaller, WaitRoomInput{
			ThreadID:            threadAlpha.ID,
			EventCursor:         futureCLICursor,
			TimeoutMilliseconds: 0,
		})
		assertOperationErrorCodeValue(t, roomWaitErr, "invalid_request")
		assert.Contains(t, roomWaitErr.Error(), "exceeds thread event stream head")

		futureRunCursor, runEncodeErr := protocol.EncodeEventCursor(threadAlpha.ID, workerRunOne.SourceKey(), 100)
		require.NoError(t, runEncodeErr)
		_, taskEventsErr := service.WaitForTaskEvents(t.Context(), workerRunOne, WaitForTaskEventsInput{
			Cursor: futureRunCursor,
		})
		assertOperationErrorCodeValue(t, taskEventsErr, "invalid_request")
		assert.Contains(t, taskEventsErr.Error(), "exceeds thread event stream head")
	})
}

func TestWrapMCPHTTPHandler_UnwrittenPOSTOnClosedSessionReturns404(t *testing.T) {
	testCases := []struct {
		name               string
		removeFromLivePool bool
	}{
		{
			name:               "session already removed from live set",
			removeFromLivePool: true,
		},
		{
			name:               "session still transiently in live set while c.done closed",
			removeFromLivePool: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			liveSessions := map[string]struct{}{
				"sess-raced": {},
			}
			var liveMutex sync.Mutex

			stubHandler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.Header.Get("Mcp-Session-Id") == "" {
					writer.Header().Set("Mcp-Session-Id", "sess-raced")
					writer.Header().Set("Content-Type", "application/json")
					writer.WriteHeader(http.StatusOK)
					_, _ = writer.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
					return
				}
				// Simulate go-sdk servePOST racing session.Close(): sets response headers
				// and returns without writing body or status.
				writer.Header().Set("Cache-Control", "no-cache, no-transform")
				writer.Header().Set("Content-Type", "application/json")
				if testCase.removeFromLivePool {
					liveMutex.Lock()
					delete(liveSessions, "sess-raced")
					liveMutex.Unlock()
				}
			})

			wrappedHandler, _, _, clearBindings := wrapMCPHTTPHandler(stubHandler, 0, func() map[string]struct{} {
				liveMutex.Lock()
				defer liveMutex.Unlock()
				snapshot := make(map[string]struct{}, len(liveSessions))
				for sessionID := range liveSessions {
					snapshot[sessionID] = struct{}{}
				}
				return snapshot
			}, nil)
			defer clearBindings()

			auth := AuthContext{
				PrincipalKind: protocol.PrincipalKindLocal,
				PrincipalID:   "local",
				FullAuthority: true,
			}

			initRequest := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
			initRecorder := httptest.NewRecorder()
			wrappedHandler.ServeHTTP(initRecorder, initRequest)
			require.Equal(t, http.StatusOK, initRecorder.Code)
			require.Equal(t, "sess-raced", initRecorder.Header().Get("Mcp-Session-Id"))

			nonOwnerAuth := AuthContext{
				PrincipalKind: protocol.PrincipalKindToken,
				PrincipalID:   "other-principal",
				GrantID:       "grant-other",
			}
			nonOwnerRequest := httptest.NewRequestWithContext(withAuthContext(t.Context(), nonOwnerAuth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
			nonOwnerRequest.Header.Set("Mcp-Session-Id", "sess-raced")
			nonOwnerRecorder := httptest.NewRecorder()
			wrappedHandler.ServeHTTP(nonOwnerRecorder, nonOwnerRequest)
			require.Equal(t, http.StatusForbidden, nonOwnerRecorder.Code, nonOwnerRecorder.Body.String())

			racedRequest := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
			racedRequest.Header.Set("Mcp-Session-Id", "sess-raced")
			racedRecorder := httptest.NewRecorder()
			wrappedHandler.ServeHTTP(racedRecorder, racedRequest)

			require.Equal(t, http.StatusNotFound, racedRecorder.Code, racedRecorder.Body.String())
			assert.Contains(t, racedRecorder.Header().Get("Content-Type"), "application/json")
			var errorEnvelope testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(racedRecorder.Body.Bytes(), &errorEnvelope))
			assert.Equal(t, "session_expired", errorEnvelope.Error.Code)

			// A second owner POST arriving while sessionID is still transiently in liveSessions
			// must ALSO receive 404 session_expired rather than 403 Forbidden.
			secondRequest := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
			secondRequest.Header.Set("Mcp-Session-Id", "sess-raced")
			secondRecorder := httptest.NewRecorder()
			wrappedHandler.ServeHTTP(secondRecorder, secondRequest)

			require.Equal(t, http.StatusNotFound, secondRecorder.Code, secondRecorder.Body.String())
			var secondErrorEnvelope testMCPErrorEnvelope
			require.NoError(t, json.Unmarshal(secondRecorder.Body.Bytes(), &secondErrorEnvelope))
			assert.Equal(t, "session_expired", secondErrorEnvelope.Error.Code)
		})
	}
}

func TestWrapMCPHTTPHandler_CancelledInitializeClosesOrphanedSession(t *testing.T) {
	liveSessions := map[string]struct{}{}
	closedSessions := map[string]bool{}
	var stateMutex sync.Mutex
	var registerSession func(sessionID string, binding mcpSessionBinding)

	stubHandler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Mcp-Session-Id") == "" {
			stateMutex.Lock()
			liveSessions["sess-cancelled-init"] = struct{}{}
			stateMutex.Unlock()
			if recorder := mcpInitSessionRecorderFromContext(request.Context()); recorder != nil {
				_ = recorder.record("sess-cancelled-init")
			}
			registerSession("sess-cancelled-init", mcpSessionBindingFromContext(request.Context()))
			// Simulate client cancelling request before WriteHeader runs (e.g., while blocked on store lock).
			<-request.Context().Done()
			return
		}
		http.Error(writer, "session not found", http.StatusNotFound)
	})

	wrappedHandler, registerHook, _, clearBindings := wrapMCPHTTPHandler(
		stubHandler,
		50*time.Millisecond,
		func() map[string]struct{} {
			stateMutex.Lock()
			defer stateMutex.Unlock()
			snapshot := make(map[string]struct{}, len(liveSessions))
			for sessionID := range liveSessions {
				snapshot[sessionID] = struct{}{}
			}
			return snapshot
		},
		func(sessionID string) {
			stateMutex.Lock()
			closedSessions[sessionID] = true
			delete(liveSessions, sessionID)
			stateMutex.Unlock()
		},
	)
	registerSession = registerHook
	defer clearBindings()

	auth := AuthContext{
		PrincipalKind: protocol.PrincipalKindLocal,
		PrincipalID:   "local",
		FullAuthority: true,
	}

	initContext, cancelInit := context.WithCancel(withAuthContext(t.Context(), auth))
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancelInit()
	}()
	initRequest := httptest.NewRequestWithContext(initContext, http.MethodPost, "/mcp", strings.NewReader(`{}`))
	initRecorder := httptest.NewRecorder()
	wrappedHandler.ServeHTTP(initRecorder, initRequest)

	require.Eventually(t, func() bool {
		stateMutex.Lock()
		defer stateMutex.Unlock()
		return closedSessions["sess-cancelled-init"] && len(liveSessions) == 0
	}, 2*time.Second, 5*time.Millisecond, "interrupted initialize must close orphaned session")

	followUpRequest := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
	followUpRequest.Header.Set("Mcp-Session-Id", "sess-cancelled-init")
	followUpRecorder := httptest.NewRecorder()
	wrappedHandler.ServeHTTP(followUpRecorder, followUpRequest)
	require.Equal(t, http.StatusNotFound, followUpRecorder.Code, followUpRecorder.Body.String())
	var followUpError testMCPErrorEnvelope
	require.NoError(t, json.Unmarshal(followUpRecorder.Body.Bytes(), &followUpError))
	assert.Equal(t, "session_expired", followUpError.Error.Code)

	t.Run("real protocolServer middleware abort after HTTP cancellation does not self-deadlock", func(t *testing.T) {
		protocolServer := mcp.NewServer(
			&mcp.Implementation{Name: "deadlock-regression", Version: "1.0.0"},
			&mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}},
		)

		middlewareEntered := make(chan struct{})
		releaseMiddleware := make(chan struct{})
		var recordedSessionID string
		var recordedMutex sync.Mutex
		var registerHook func(sessionID string, binding mcpSessionBinding)
		var abortHook func(sessionID string)

		protocolServer.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(operationContext context.Context, method string, request mcp.Request) (mcp.Result, error) {
				result, err := next(operationContext, method, request)
				if method == "initialize" && err == nil && request != nil {
					close(middlewareEntered)
					<-releaseMiddleware
					if session := request.GetSession(); session != nil && session.ID() != "" {
						sessionID := session.ID()
						recordedMutex.Lock()
						recordedSessionID = sessionID
						recordedMutex.Unlock()
						if recorder := mcpInitSessionRecorderFromContext(operationContext); recorder != nil && recorder.record(sessionID) {
							abortHook(sessionID)
							return result, err
						}
						registerHook(sessionID, mcpSessionBindingFromContext(operationContext))
					}
				}
				return result, err
			}
		})

		streamableHandler := mcp.NewStreamableHTTPHandler(
			func(*http.Request) *mcp.Server { return protocolServer },
			&mcp.StreamableHTTPOptions{
				JSONResponse:        true,
				MaxRequestBodyBytes: 4 << 20,
				SessionTimeout:      0,
			},
		)
		liveSet := func() map[string]struct{} {
			live := map[string]struct{}{}
			for session := range protocolServer.Sessions() {
				if id := session.ID(); id != "" {
					live[id] = struct{}{}
				}
			}
			return live
		}
		closeTarget := func(targetID string) {
			for session := range protocolServer.Sessions() {
				if session.ID() == targetID {
					_ = session.Close()
					return
				}
			}
		}

		realWrapped, regFn, abortFn, clearFn := wrapMCPHTTPHandler(streamableHandler, 50*time.Millisecond, liveSet, closeTarget)
		registerHook = regFn
		abortHook = abortFn
		defer func() {
			clearFn()
			for session := range protocolServer.Sessions() {
				_ = session.Close()
			}
		}()

		initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"deadlock-client","version":"1.0.0"}}}`
		reqContext, cancelReq := context.WithCancel(withAuthContext(t.Context(), auth))
		req := httptest.NewRequestWithContext(reqContext, http.MethodPost, "/mcp", strings.NewReader(initBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		rec := httptest.NewRecorder()

		serveDone := make(chan struct{})
		go func() {
			realWrapped.ServeHTTP(rec, req)
			close(serveDone)
		}()

		<-middlewareEntered
		cancelReq()
		// Wait for ServeHTTP defer to run recorder.markCancelled() BEFORE releasing middleware.
		<-serveDone
		close(releaseMiddleware)

		// The session must be closed cleanly without deadlocking middleware or protocolServer.
		require.Eventually(t, func() bool {
			return len(liveSet()) == 0
		}, 2*time.Second, 10*time.Millisecond, "orphaned real MCP session must close asynchronously without deadlocking")

		recordedMutex.Lock()
		sessionID := recordedSessionID
		recordedMutex.Unlock()
		require.NotEmpty(t, sessionID)

		afterReq := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`))
		afterReq.Header.Set("Content-Type", "application/json")
		afterReq.Header.Set("Accept", "application/json, text/event-stream")
		afterReq.Header.Set("Mcp-Session-Id", sessionID)
		afterReq.Header.Set("MCP-Protocol-Version", "2025-06-18")
		afterRec := httptest.NewRecorder()
		realWrapped.ServeHTTP(afterRec, afterReq)
		require.Equal(t, http.StatusNotFound, afterRec.Code, afterRec.Body.String())
	})

	t.Run("cancelled initialize that still calls WriteHeader and Write aborts and closes session", func(t *testing.T) {
		writtenLiveSessions := map[string]struct{}{}
		writtenClosedSessions := map[string]bool{}
		var writtenMutex sync.Mutex

		writtenStub := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.Header.Get("Mcp-Session-Id") == "" {
				writtenMutex.Lock()
				writtenLiveSessions["sess-cancelled-after-write"] = struct{}{}
				writtenMutex.Unlock()
				<-request.Context().Done()
				// Even if the inner handler still writes headers/body after disconnect,
				// the wrapper must abort and close the orphaned session.
				writer.Header().Set("Mcp-Session-Id", "sess-cancelled-after-write")
				writer.Header().Set("Content-Type", "application/json")
				writer.WriteHeader(http.StatusOK)
				_, _ = writer.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
				return
			}
			http.Error(writer, "session not found", http.StatusNotFound)
		})

		writtenWrapped, _, _, writtenClear := wrapMCPHTTPHandler(
			writtenStub,
			50*time.Millisecond,
			func() map[string]struct{} {
				writtenMutex.Lock()
				defer writtenMutex.Unlock()
				snapshot := make(map[string]struct{}, len(writtenLiveSessions))
				for id := range writtenLiveSessions {
					snapshot[id] = struct{}{}
				}
				return snapshot
			},
			func(sessionID string) {
				writtenMutex.Lock()
				writtenClosedSessions[sessionID] = true
				delete(writtenLiveSessions, sessionID)
				writtenMutex.Unlock()
			},
		)
		defer writtenClear()

		cancelledCtx, cancel := context.WithCancel(withAuthContext(t.Context(), auth))
		cancel()
		cancelledReq := httptest.NewRequestWithContext(cancelledCtx, http.MethodPost, "/mcp", strings.NewReader(`{}`))
		cancelledRec := httptest.NewRecorder()
		writtenWrapped.ServeHTTP(cancelledRec, cancelledReq)

		require.Eventually(t, func() bool {
			writtenMutex.Lock()
			defer writtenMutex.Unlock()
			return writtenClosedSessions["sess-cancelled-after-write"] && len(writtenLiveSessions) == 0
		}, 2*time.Second, 5*time.Millisecond, "cancelled initialize that wrote response must still abort and close session")

		followReq := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodPost, "/mcp", strings.NewReader(`{}`))
		followReq.Header.Set("Mcp-Session-Id", "sess-cancelled-after-write")
		followRec := httptest.NewRecorder()
		writtenWrapped.ServeHTTP(followRec, followReq)
		require.Equal(t, http.StatusNotFound, followRec.Code, followRec.Body.String())
		var followErr testMCPErrorEnvelope
		require.NoError(t, json.Unmarshal(followRec.Body.Bytes(), &followErr))
		assert.Equal(t, "session_expired", followErr.Error.Code)
	})

	t.Run("expired and pruned session ID returns 404 directly without calling inner handler on GET SSE", func(t *testing.T) {
		innerInvokedOnPrunedGET := false
		prunedStub := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.Method == http.MethodGet && request.Header.Get("Mcp-Session-Id") == "sess-pruned" {
				innerInvokedOnPrunedGET = true
				// Simulate a stale transport map entry that would otherwise return 200+EOF on SSE GET.
				writer.Header().Set("Content-Type", "text/event-stream")
				writer.WriteHeader(http.StatusOK)
				return
			}
			http.Error(writer, "session not found", http.StatusNotFound)
		})

		prunedWrapped, _, _, prunedClear := wrapMCPHTTPHandler(
			prunedStub,
			50*time.Millisecond,
			func() map[string]struct{} { return map[string]struct{}{} },
			nil,
		)
		defer prunedClear()

		getReq := httptest.NewRequestWithContext(withAuthContext(t.Context(), auth), http.MethodGet, "/mcp", nil)
		getReq.Header.Set("Accept", "text/event-stream")
		getReq.Header.Set("Mcp-Session-Id", "sess-pruned")
		getRec := httptest.NewRecorder()
		prunedWrapped.ServeHTTP(getRec, getReq)

		assert.False(t, innerInvokedOnPrunedGET, "wrapper must short-circuit unknown/pruned non-live session before invoking inner handler")
		require.Equal(t, http.StatusNotFound, getRec.Code, getRec.Body.String())
		var getErr testMCPErrorEnvelope
		require.NoError(t, json.Unmarshal(getRec.Body.Bytes(), &getErr))
		assert.Equal(t, "session_expired", getErr.Error.Code)
	})
}

func TestEventCursorPersistsAcrossServiceRestart(t *testing.T) {
	dataDirectory := t.TempDir()

	storeOne, err := store.Open(dataDirectory)
	require.NoError(t, err)

	serviceOne, err := NewService(ServiceOptions{
		Store: storeOne,
		Token: "restart-cursor-secret",
	})
	require.NoError(t, err)

	coordinatorSessionOne := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-before-restart",
		SessionID:     "sess-before-restart",
		PrincipalKind: protocol.PrincipalKindToken,
		PrincipalID:   "master-token",
	}
	operatorCaller := CallerIdentity{
		Kind:          "operator",
		OperatorID:    "cli",
		PrincipalKind: protocol.PrincipalKindToken,
		PrincipalID:   "master-token",
	}

	thread, _, err := serviceOne.CreateThread(coordinatorSessionOne, CreateThreadInput{
		Title:  "Persistent Cursor Thread",
		Attach: true,
	})
	require.NoError(t, err)

	_, err = serviceOne.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "before-restart-1",
		Kind:           "finding",
		Body:           "Message before restart",
	})
	require.NoError(t, err)

	initialActivity, err := serviceOne.WaitForActivity(t.Context(), coordinatorSessionOne, WaitForActivityInput{
		ThreadID:            thread.ID,
		TimeoutMilliseconds: 0,
	})
	require.NoError(t, err)
	require.NotEmpty(t, initialActivity.EventCursor)

	initialRoomWait, err := serviceOne.WaitRoom(t.Context(), operatorCaller, WaitRoomInput{
		ThreadID:            thread.ID,
		TimeoutMilliseconds: 0,
	})
	require.NoError(t, err)
	require.NotEmpty(t, initialRoomWait.EventCursor)

	// Shut down service and store completely to simulate a master restart.
	serviceOne.Close()
	require.NoError(t, storeOne.Close())

	storeTwo, err := store.Open(dataDirectory)
	require.NoError(t, err)
	defer storeTwo.Close()

	serviceTwo, err := NewService(ServiceOptions{
		Store: storeTwo,
		Token: "restart-cursor-secret",
	})
	require.NoError(t, err)
	defer serviceTwo.Close()

	postAfterRestart, err := serviceTwo.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "after-restart-2",
		Kind:           "decision",
		Body:           "Message after restart",
	})
	require.NoError(t, err)

	// Coordinator re-attaches on a new session after restart and resumes from its pre-restart cursor.
	coordinatorSessionTwo := CallerIdentity{
		Kind:          "orchestrator-client",
		ClientID:      "sess-after-restart",
		SessionID:     "sess-after-restart",
		PrincipalKind: protocol.PrincipalKindToken,
		PrincipalID:   "master-token",
	}
	_, _, err = serviceTwo.AttachThread(coordinatorSessionTwo, AttachThreadInput{ThreadID: thread.ID})
	require.NoError(t, err)

	resumedActivity, err := serviceTwo.WaitForActivity(t.Context(), coordinatorSessionTwo, WaitForActivityInput{
		ThreadID:            thread.ID,
		EventCursor:         initialActivity.EventCursor,
		EventTypes:          []string{"room.message_posted"},
		TimeoutMilliseconds: 0,
	})
	require.NoError(t, err)
	require.Len(t, resumedActivity.Events, 1)
	assert.Equal(t, postAfterRestart.Message.ID, resumedActivity.Events[0].MessageID)

	// CLI operator resumes WaitRoom from its pre-restart cursor as well.
	afterOne := int64(1)
	resumedRoomWait, err := serviceTwo.WaitRoom(t.Context(), operatorCaller, WaitRoomInput{
		ThreadID:            thread.ID,
		AfterSequence:       &afterOne,
		EventCursor:         initialRoomWait.EventCursor,
		TimeoutMilliseconds: 0,
	})
	require.NoError(t, err)
	require.Len(t, resumedRoomWait.Messages, 1)
	assert.Equal(t, postAfterRestart.Message.ID, resumedRoomWait.Messages[0].ID)
}
