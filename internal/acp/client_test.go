package acp_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestACPClientPromptPermissionsAndResume(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	var eventsMutex sync.Mutex
	var events []protocol.HarnessEvent

	secretValue := "super-secret-mcp-token-xyz"
	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID:   "run-1",
		Secrets: []string{secretValue},
		Events: func(event protocol.HarnessEvent) {
			eventsMutex.Lock()
			events = append(events, event)
			eventsMutex.Unlock()
		},
		Permission: func(requestContext context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
			assert.Equal(t, "Execute tool", request.Title)
			return acp.PermissionDecision{OptionID: "allow-1"}, nil
		},
	})

	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		writeJSON := func(payload any) {
			encoded, err := json.Marshal(payload)
			if err != nil {
				return
			}
			_, _ = adapterWriter.Write(append(encoded, '\n'))
		}
		for scanner.Scan() {
			var frame struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
				return
			}
			switch frame.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"protocolVersion": 1,
						"agentCapabilities": map[string]any{
							"loadSession": true,
							"mcpCapabilities": map[string]any{
								"http": true,
							},
							"sessionCapabilities": map[string]any{
								"resume": map[string]any{},
								"close":  map[string]any{},
							},
						},
						"agentInfo": map[string]any{
							"name":    "claude-acp",
							"version": "1.2.3",
						},
					},
				})
			case "session/new":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"sessionId": "session-abc",
						"configOptions": []any{
							map[string]any{
								"id":           "model",
								"type":         "select",
								"currentValue": "claude-sonnet-4-6",
								"options": []any{
									map[string]any{"value": "claude-sonnet-4-6"},
									map[string]any{"value": "claude-opus-4-6"},
								},
							},
						},
					},
				})
			case "session/set_config_option":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"configOptions": []any{
							map[string]any{
								"id":           "model",
								"type":         "select",
								"currentValue": "claude-opus-4-6",
								"options": []any{
									map[string]any{"value": "claude-sonnet-4-6"},
									map[string]any{"value": "claude-opus-4-6"},
								},
							},
						},
					},
				})
			case "session/prompt":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-abc",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-1",
							"title":         "Execute tool",
							"kind":          "execute",
							"status":        "in_progress",
						},
					},
				})
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "perm-req-1",
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-abc",
						"toolCall": map[string]any{
							"toolCallId": "tc-1",
							"title":      "Execute tool",
							"kind":       "execute",
						},
						"options": []any{
							map[string]any{"optionId": "allow-1", "name": "Allow once", "kind": "allow_once"},
							map[string]any{"optionId": "reject-1", "name": "Reject", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-abc",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content": map[string]any{
								"type": "text",
								"text": "Completed with token " + secretValue,
							},
						},
					},
				})
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage": map[string]any{
							"inputTokens":  120,
							"outputTokens": 45,
						},
					},
				})
			case "session/close":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result":  map[string]any{},
				})
				return
			}
		}
	}()

	workingDirectory := t.TempDir()
	result, err := client.Run(context.Background(), acp.SessionRequest{
		WorkingDirectory: workingDirectory,
		Prompt:           "Run tests",
		MCPServer: &acp.MCPServer{
			Name:        "orchestra_hub",
			URL:         "http://127.0.0.1:9999/mcp",
			BearerToken: secretValue,
		},
		Configuration: []acp.ConfigurationSelection{
			{ID: "model", Value: "claude-opus-4-6", Requirement: acp.ConfigurationRequested},
		},
	})
	require.NoError(t, err)
	client.Close()
	client.Wait()

	require.Equal(t, "session-abc", result.SessionID)
	require.Equal(t, "end_turn", result.StopReason)
	require.NotContains(t, result.Text, secretValue)
	require.Contains(t, result.Text, "[redacted]")

	eventsMutex.Lock()
	defer eventsMutex.Unlock()
	require.NotEmpty(t, events)
	for index, event := range events {
		require.Equal(t, int64(index+1), event.Sequence)
		require.NoError(t, event.Validate())
	}
}

func TestStderrTailRedaction(t *testing.T) {
	secret := "orchestra-secret-123456"
	tail := acp.NewStderrTail(64, []string{secret})
	_, err := tail.Write([]byte("error connecting with " + secret + " on port 8787\n"))
	require.NoError(t, err)
	output := tail.String()
	require.NotContains(t, output, secret)
	require.Contains(t, output, "[redacted]")
}

func TestClientRejectsAdapterVersionMismatch(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID:                "run-1",
		ExpectedAgentVersion: "2.0.0",
	})

	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		for scanner.Scan() {
			var frame struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			if frame.Method == "initialize" {
				encoded, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"protocolVersion": 1,
						"agentInfo": map[string]any{
							"name":    "claude-acp",
							"version": "1.0.0",
						},
					},
				})
				_, _ = adapterWriter.Write(append(encoded, '\n'))
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "hello",
	})
	require.ErrorIs(t, err, acp.ErrAdapterVersionMismatch)
	client.Close()
	client.Wait()
}

func TestClientRejectsMissingHTTPCapabilityWhenMCPServerRequested(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID: "run-1",
	})

	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		for scanner.Scan() {
			var frame struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			if frame.Method == "initialize" {
				encoded, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"protocolVersion": 1,
						"agentCapabilities": map[string]any{
							"mcpCapabilities": map[string]any{
								"http": false,
							},
						},
					},
				})
				_, _ = adapterWriter.Write(append(encoded, '\n'))
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "hello",
		MCPServer: &acp.MCPServer{
			Name: "test-hub",
			URL:  "http://localhost:8080",
		},
	})
	require.ErrorIs(t, err, acp.ErrMissingCapability)
	client.Close()
	client.Wait()
}

func TestClientConfigurationSelectionRejection(t *testing.T) {
	testCases := []struct {
		name        string
		requirement acp.ConfigurationRequirement
		expectedErr error
	}{
		{
			name:        "policy requirement returns missing capability",
			requirement: acp.ConfigurationPolicy,
			expectedErr: acp.ErrMissingCapability,
		},
		{
			name:        "requested requirement returns configuration rejected",
			requirement: acp.ConfigurationRequested,
			expectedErr: acp.ErrConfigurationRejected,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			clientReader, adapterWriter := io.Pipe()
			adapterReader, clientWriter := io.Pipe()

			client := acp.NewClient(clientReader, clientWriter, acp.Options{
				RunID: "run-config",
			})

			go func() {
				defer adapterWriter.Close()
				scanner := bufio.NewScanner(adapterReader)
				for scanner.Scan() {
					var frame struct {
						ID     json.RawMessage `json:"id"`
						Method string          `json:"method"`
					}
					if json.Unmarshal(scanner.Bytes(), &frame) != nil {
						return
					}
					switch frame.Method {
					case "initialize":
						encoded, _ := json.Marshal(map[string]any{
							"jsonrpc": "2.0",
							"id":      frame.ID,
							"result": map[string]any{
								"protocolVersion": 1,
							},
						})
						_, _ = adapterWriter.Write(append(encoded, '\n'))
					case "session/new":
						encoded, _ := json.Marshal(map[string]any{
							"jsonrpc": "2.0",
							"id":      frame.ID,
							"result": map[string]any{
								"sessionId":     "session-1",
								"configOptions": []any{},
							},
						})
						_, _ = adapterWriter.Write(append(encoded, '\n'))
					}
				}
			}()

			_, err := client.Run(t.Context(), acp.SessionRequest{
				WorkingDirectory: t.TempDir(),
				Prompt:           "hello",
				Configuration: []acp.ConfigurationSelection{
					{ID: "unknown_option", Value: "val", Requirement: testCase.requirement},
				},
			})
			require.ErrorIs(t, err, testCase.expectedErr)
			client.Close()
			client.Wait()
		})
	}
}

func TestClientPromptCancelGraceExpired(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID:             "run-cancel",
		CancelGracePeriod: 25 * time.Millisecond,
	})

	operationContext, cancel := context.WithCancel(t.Context())

	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		for scanner.Scan() {
			var frame struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			switch frame.Method {
			case "initialize":
				encoded, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"protocolVersion": 1,
					},
				})
				_, _ = adapterWriter.Write(append(encoded, '\n'))
			case "session/new":
				encoded, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame.ID,
					"result": map[string]any{
						"sessionId": "session-1",
					},
				})
				_, _ = adapterWriter.Write(append(encoded, '\n'))
			case "session/prompt":
				cancel()
			}
		}
	}()

	_, err := client.Run(operationContext, acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "run long task",
	})
	require.ErrorIs(t, err, acp.ErrCancelGraceExpired)
	client.Close()
	client.Wait()
}

func TestClientLocalPermissionSkipsPermissionRequestedEvent(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	var events []protocol.HarnessEvent
	var escalatedRequests []acp.PermissionRequest
	var localRequests []acp.PermissionRequest

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID: "run-local-permission",
		Events: func(event protocol.HarnessEvent) {
			events = append(events, event)
		},
		LocalPermission: func(request acp.PermissionRequest) (acp.PermissionDecision, bool) {
			localRequests = append(localRequests, request)
			if request.Kind == "read" {
				return acp.PermissionDecision{OptionID: "allow-read"}, true
			}
			return acp.PermissionDecision{}, false
		},
		Permission: func(_ context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
			escalatedRequests = append(escalatedRequests, request)
			return acp.PermissionDecision{OptionID: "reject-write"}, nil
		},
	})

	var responsePayloads []map[string]any
	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		send := func(message any) {
			encoded, _ := json.Marshal(message)
			_, _ = adapterWriter.Write(append(encoded, '\n'))
		}
		for scanner.Scan() {
			var frame map[string]any
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			method, _ := frame["method"].(string)
			switch method {
			case "initialize":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"protocolVersion": 1},
				})
			case "session/new":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"sessionId": "session-local"},
				})
			case "session/prompt":
				promptID := frame["id"]
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      201,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-local",
						"toolCall": map[string]any{
							"toolCallId": "tc-read",
							"title":      "Read config.go",
							"kind":       "read",
							"rawInput":   map[string]any{"path": "config.go"},
						},
						"options": []map[string]any{
							{"optionId": "allow-read", "name": "Allow once", "kind": "allow_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				var readResponse map[string]any
				_ = json.Unmarshal(scanner.Bytes(), &readResponse)
				responsePayloads = append(responsePayloads, readResponse)

				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-local",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-write",
							"title":         "orchestra_hub:post_room_message",
							"kind":          "other",
							"status":        "pending",
							"rawInput":      map[string]any{"networkApprovalContext": map[string]any{"host": "example.com"}},
							"_meta":         map[string]any{"toolSource": "codex-mcp"},
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      202,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-local",
						"_meta":     map[string]any{"mcp": map[string]any{"elicitation": true}},
						"toolCall": map[string]any{
							"toolCallId": "tc-write",
							"title":      "Grant write access",
							"kind":       "other",
						},
						"options": []map[string]any{
							{"optionId": "allow-write", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject-write", "name": "Reject", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				var writeResponse map[string]any
				_ = json.Unmarshal(scanner.Bytes(), &writeResponse)
				responsePayloads = append(responsePayloads, writeResponse)

				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      promptID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "inspect",
	})
	require.NoError(t, err)
	client.Close()
	client.Wait()

	require.Len(t, localRequests, 2)
	assert.True(t, localRequests[0].ExplicitTitle)
	assert.Contains(t, string(localRequests[0].RawInput), `"path":"config.go"`)
	assert.Contains(t, string(localRequests[1].RawInput), `"networkApprovalContext"`)
	assert.Contains(t, string(localRequests[1].CorrelatedToolRawInput), `"networkApprovalContext"`)
	assert.Contains(t, string(localRequests[1].CorrelatedToolMeta), `"toolSource":"codex-mcp"`)
	assert.Contains(t, string(localRequests[1].Meta), `"elicitation":true`)
	assert.Equal(t, "orchestra_hub:post_room_message", localRequests[1].CorrelatedToolTitle)
	assert.Equal(t, "other", localRequests[1].CorrelatedToolKind)

	require.Len(t, escalatedRequests, 1)
	assert.Equal(t, "Grant write access", escalatedRequests[0].Title)

	var permissionEventTypes []string
	var permissionRequestedTitles []string
	for _, event := range events {
		if event.Type == "permission.requested" || event.Type == "permission.resolved" {
			permissionEventTypes = append(permissionEventTypes, event.Type)
		}
		if event.Type == "permission.requested" {
			permissionRequestedTitles = append(permissionRequestedTitles, event.Title)
		}
	}
	assert.Equal(t, []string{"permission.requested", "permission.resolved"}, permissionEventTypes)
	assert.Equal(t, []string{"Grant write access"}, permissionRequestedTitles)
	require.Len(t, responsePayloads, 2)
	assert.Equal(t, "allow-read", responsePayloads[0]["result"].(map[string]any)["outcome"].(map[string]any)["optionId"])
	assert.Equal(t, "reject-write", responsePayloads[1]["result"].(map[string]any)["outcome"].(map[string]any)["optionId"])
}

func TestClientLocalPermissionHonorsCancelRequest(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	enteredLocalPermission := make(chan struct{})
	releaseLocalPermission := make(chan struct{})

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID: "run-local-cancel",
		LocalPermission: func(_ acp.PermissionRequest) (acp.PermissionDecision, bool) {
			close(enteredLocalPermission)
			<-releaseLocalPermission
			return acp.PermissionDecision{OptionID: "allow-read"}, true
		},
	})

	var permissionResponse map[string]any
	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		send := func(message any) {
			encoded, _ := json.Marshal(message)
			_, _ = adapterWriter.Write(append(encoded, '\n'))
		}
		for scanner.Scan() {
			var frame map[string]any
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			method, _ := frame["method"].(string)
			switch method {
			case "initialize":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"protocolVersion": 1},
				})
			case "session/new":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"sessionId": "session-cancel-local"},
				})
			case "session/prompt":
				promptID := frame["id"]
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      301,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-cancel-local",
						"toolCall": map[string]any{
							"toolCallId": "tc-cancel-read",
							"title":      "Read config.go",
							"kind":       "read",
						},
						"options": []map[string]any{
							{"optionId": "allow-read", "name": "Allow once", "kind": "allow_once"},
						},
					},
				})
				<-enteredLocalPermission
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "$/cancel_request",
					"params":  map[string]any{"requestId": 301},
				})
				time.Sleep(25 * time.Millisecond)
				close(releaseLocalPermission)

				if !scanner.Scan() {
					return
				}
				_ = json.Unmarshal(scanner.Bytes(), &permissionResponse)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      promptID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "inspect",
	})
	require.NoError(t, err)
	client.Close()
	client.Wait()

	require.NotNil(t, permissionResponse)
	outcome := permissionResponse["result"].(map[string]any)["outcome"].(map[string]any)
	assert.Equal(t, "cancelled", outcome["outcome"])
	_, hasOptionID := outcome["optionId"]
	assert.False(t, hasOptionID)
}

func TestClientLocalPermissionMarksOversizedCorrelatedToolInputTruncated(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	var localRequests []acp.PermissionRequest
	var escalatedRequests []acp.PermissionRequest

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID: "run-oversized-correlation",
		LocalPermission: func(request acp.PermissionRequest) (acp.PermissionDecision, bool) {
			localRequests = append(localRequests, request)
			if request.CorrelatedToolInputTruncated {
				return acp.PermissionDecision{}, false
			}
			return acp.PermissionDecision{OptionID: "allow-once"}, true
		},
		Permission: func(_ context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
			escalatedRequests = append(escalatedRequests, request)
			return acp.PermissionDecision{OptionID: "reject-once"}, nil
		},
	})

	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		send := func(message any) {
			encoded, _ := json.Marshal(message)
			_, _ = adapterWriter.Write(append(encoded, '\n'))
		}
		for scanner.Scan() {
			var frame map[string]any
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			method, _ := frame["method"].(string)
			switch method {
			case "initialize":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"protocolVersion": 1},
				})
			case "session/new":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"sessionId": "session-oversized"},
				})
			case "session/prompt":
				promptID := frame["id"]
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-oversized",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "tc-huge",
							"title":         "Run command",
							"kind":          "execute",
							"status":        "pending",
							"rawInput":      map[string]any{"blob": strings.Repeat("z", 20*1024)},
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      401,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-oversized",
						"toolCall": map[string]any{
							"toolCallId": "tc-huge",
							"title":      "Run command",
							"kind":       "execute",
						},
						"options": []map[string]any{
							{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject-once", "name": "Reject", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      promptID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "inspect",
	})
	require.NoError(t, err)
	client.Close()
	client.Wait()

	require.Len(t, localRequests, 1)
	assert.True(t, localRequests[0].CorrelatedToolInputTruncated)
	assert.Empty(t, localRequests[0].CorrelatedToolRawInput)
	require.Len(t, escalatedRequests, 1)
	assert.True(t, escalatedRequests[0].CorrelatedToolInputTruncated)
}
