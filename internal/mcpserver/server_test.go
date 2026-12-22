package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMCPServerGrantDelegationAndPostArtifact(t *testing.T) {
	operationContext := t.Context()

	workspaceDirectory := t.TempDir()
	reportPath := filepath.Join(workspaceDirectory, "report.txt")
	require.NoError(t, os.WriteFile(reportPath, []byte("hello artifact"), 0o644))

	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	require.NoError(t, os.WriteFile(outsideFile, []byte("secret"), 0o644))
	_ = os.Symlink(outsideFile, filepath.Join(workspaceDirectory, "escape.txt"))

	var uploadedBytes []byte
	server := New(
		func(_ context.Context, runID string, method string, arguments json.RawMessage) (json.RawMessage, error) {
			if method == "post_artifact" {
				var parsed map[string]any
				require.NoError(t, json.Unmarshal(arguments, &parsed))
				return json.Marshal(map[string]any{
					"artifact": map[string]any{
						"id":           "art-1",
						"runId":        runID,
						"title":        parsed["title"],
						"kind":         parsed["kind"],
						"downloadPath": "/api/artifacts/art-1/content",
						"uploaded":     false,
					},
					"uploadPath": "/api/artifacts/art-1/content",
				})
			}
			if method == "post_room_message" {
				return json.Marshal(map[string]any{
					"threadId":         "thr-1",
					"room":             map[string]any{"headSequence": 1},
					"message":          map[string]any{"sequence": 1, "id": "rmsg-1"},
					"nudgedTaskIds":    []string{"task-1"},
					"wokenInstanceIds": []string{"inst-verifier"},
					"wakeTaskIds":      []string{"task-wake-1"},
					"replayed":         false,
				})
			}
			return json.Marshal(map[string]any{"runId": runID, "method": method})
		},
		func(_ context.Context, uploadPath string, content io.Reader, _ int64) error {
			require.Equal(t, "/api/artifacts/art-1/content", uploadPath)
			data, err := io.ReadAll(content)
			if err != nil {
				return err
			}
			uploadedBytes = data
			return nil
		},
	)
	require.NoError(t, server.Start(operationContext))

	workerConfiguration, err := server.Grant("run-worker", workspaceDirectory, false)
	require.NoError(t, err)
	defer server.Revoke(workerConfiguration.Token)

	callMCP := func(configuration Configuration, method string, parameters any) (int, map[string]any) {
		t.Helper()
		body, marshalErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  parameters,
		})
		require.NoError(t, marshalErr)
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, configuration.URL, bytes.NewReader(body))
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer "+configuration.Token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", "application/json, text/event-stream")
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
		response, doErr := http.DefaultClient.Do(request)
		require.NoError(t, doErr)
		defer response.Body.Close()
		var decoded map[string]any
		if response.StatusCode == http.StatusOK {
			require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))
		}
		return response.StatusCode, decoded
	}

	statusCode, listResult := callMCP(workerConfiguration, "tools/list", map[string]any{})
	assert.Equal(t, http.StatusOK, statusCode)
	<-workerConfiguration.Connected
	listedTools := listResult["result"].(map[string]any)["tools"].([]any)
	assert.Len(t, listedTools, len(ToolNames(false)))
	var leafPostRoomSchema map[string]any
	for _, rawTool := range listedTools {
		toolMap := rawTool.(map[string]any)
		if toolMap["name"] == "post_room_message" {
			leafPostRoomSchema = toolMap["inputSchema"].(map[string]any)
		}
	}
	require.NotNil(t, leafPostRoomSchema)
	leafProperties := leafPostRoomSchema["properties"].(map[string]any)
	assert.Contains(t, leafProperties, "threadId")
	assert.Contains(t, leafProperties, "nudgeTaskIds")
	assert.Contains(t, leafProperties, "channel")
	assert.Contains(t, leafProperties, "mentions")
	assert.Contains(t, leafProperties, "wake")
	assert.NotContains(t, leafProperties, "nudge")

	_, leafBroadcastNudgeDenied := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name": "post_room_message",
		"arguments": map[string]any{
			"idempotencyKey": "k-broadcast-nudge",
			"kind":           "guidance",
			"body":           "attempt broadcast nudge",
			"nudge":          true,
		},
	})
	assert.Equal(t, true, leafBroadcastNudgeDenied["result"].(map[string]any)["isError"])

	_, leafSiblingNudgeAllowed := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name": "post_room_message",
		"arguments": map[string]any{
			"idempotencyKey": "k-sibling-nudge",
			"kind":           "finding",
			"channel":        "verification",
			"body":           "ready for @verifier",
			"mentions":       []string{"@verifier"},
			"wake":           true,
			"nudgeTaskIds":   []string{"task-1"},
		},
	})
	assert.NotEqual(t, true, leafSiblingNudgeAllowed["result"].(map[string]any)["isError"])

	_, leafLandDenied := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name":      "land_workspace_lease",
		"arguments": map[string]any{"leaseId": "lease-1"},
	})
	assert.Equal(t, true, leafLandDenied["result"].(map[string]any)["isError"])

	delegatingConfiguration, err := server.Grant("run-delegator", workspaceDirectory, true)
	require.NoError(t, err)
	defer server.Revoke(delegatingConfiguration.Token)
	_, delegatingList := callMCP(delegatingConfiguration, "tools/list", map[string]any{})
	var delegatingPostRoomSchema map[string]any
	var delegatingToolNames []string
	for _, rawTool := range delegatingList["result"].(map[string]any)["tools"].([]any) {
		toolMap := rawTool.(map[string]any)
		delegatingToolNames = append(delegatingToolNames, toolMap["name"].(string))
		if toolMap["name"] == "post_room_message" {
			delegatingPostRoomSchema = toolMap["inputSchema"].(map[string]any)
		}
	}
	require.NotNil(t, delegatingPostRoomSchema)
	assert.Contains(t, delegatingPostRoomSchema["properties"].(map[string]any), "nudgeTaskIds")
	assert.Contains(t, delegatingPostRoomSchema["properties"].(map[string]any), "nudge")
	assert.Contains(t, delegatingToolNames, "list_workspace_leases")
	assert.Contains(t, delegatingToolNames, "land_workspace_lease")
	assert.Contains(t, delegatingToolNames, "reconfigure_instance")

	_, delegateDenied := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name":      "submit_tasks",
		"arguments": map[string]any{"idempotencyKey": "k1", "tasks": []any{}},
	})
	assert.Equal(t, true, delegateDenied["result"].(map[string]any)["isError"])

	_, symlinkRejected := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name": "post_artifact",
		"arguments": map[string]any{
			"relativePath":   "escape.txt",
			"title":          "Escape",
			"kind":           "report",
			"mediaType":      "text/plain",
			"idempotencyKey": "art-escape",
		},
	})
	assert.Equal(t, true, symlinkRejected["result"].(map[string]any)["isError"])

	_, artifactUploaded := callMCP(workerConfiguration, "tools/call", map[string]any{
		"name": "post_artifact",
		"arguments": map[string]any{
			"relativePath":   "report.txt",
			"title":          "Report",
			"kind":           "report",
			"mediaType":      "text/plain",
			"idempotencyKey": "art-ok",
		},
	})
	assert.NotEqual(t, true, artifactUploaded["result"].(map[string]any)["isError"])
	assert.Equal(t, []byte("hello artifact"), uploadedBytes)

	server.Revoke(workerConfiguration.Token)
	revokedStatus, _ := callMCP(workerConfiguration, "tools/list", map[string]any{})
	assert.Equal(t, http.StatusUnauthorized, revokedStatus)
}

func TestMCPServerPathTraversalRevocationAndUnknownTools(t *testing.T) {
	operationContext := t.Context()
	workspaceDirectory := t.TempDir()

	server := New(
		func(_ context.Context, runID string, method string, arguments json.RawMessage) (json.RawMessage, error) {
			return json.Marshal(map[string]any{"runId": runID, "status": "ok"})
		},
		func(_ context.Context, _ string, _ io.Reader, _ int64) error {
			return nil
		},
	)
	require.NoError(t, server.Start(operationContext))

	configuration, err := server.Grant("run-security", workspaceDirectory, false)
	require.NoError(t, err)

	callMCP := func(token string, method string, parameters any) (int, map[string]any) {
		t.Helper()
		body, marshalErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  parameters,
		})
		require.NoError(t, marshalErr)
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, configuration.URL, bytes.NewReader(body))
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", "application/json, text/event-stream")
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
		response, doErr := http.DefaultClient.Do(request)
		require.NoError(t, doErr)
		defer response.Body.Close()
		var decoded map[string]any
		if response.StatusCode == http.StatusOK {
			require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))
		}
		return response.StatusCode, decoded
	}

	statusCode, pathTraversalResponse := callMCP(configuration.Token, "tools/call", map[string]any{
		"name": "post_artifact",
		"arguments": map[string]any{
			"relativePath": "../../secret.txt",
			"title":        "Traverse",
			"kind":         "report",
		},
	})
	assert.Equal(t, http.StatusOK, statusCode)
	resultMap, _ := pathTraversalResponse["result"].(map[string]any)
	assert.Equal(t, true, resultMap["isError"])

	statusCode, unknownToolResponse := callMCP(configuration.Token, "tools/call", map[string]any{
		"name":      "non_existent_tool",
		"arguments": map[string]any{},
	})
	assert.Equal(t, http.StatusOK, statusCode)
	if errMap, hasError := unknownToolResponse["error"]; hasError {
		assert.NotNil(t, errMap)
	} else if toolResult, hasResult := unknownToolResponse["result"].(map[string]any); hasResult {
		assert.Equal(t, true, toolResult["isError"])
	}

	statusCode, invalidArgsResponse := callMCP(configuration.Token, "tools/call", map[string]any{
		"name": "post_artifact",
		"arguments": map[string]any{
			"relativePath": "",
			"title":        "Empty Path",
		},
	})
	assert.Equal(t, http.StatusOK, statusCode)
	invalidResult, _ := invalidArgsResponse["result"].(map[string]any)
	assert.Equal(t, true, invalidResult["isError"])

	server.Revoke(configuration.Token)
	revokedStatus, _ := callMCP(configuration.Token, "tools/list", map[string]any{})
	assert.Equal(t, http.StatusUnauthorized, revokedStatus)

	revokedToolStatus, _ := callMCP(configuration.Token, "tools/call", map[string]any{
		"name":      "get_thread",
		"arguments": map[string]any{"threadId": "thread-1"},
	})
	assert.Equal(t, http.StatusUnauthorized, revokedToolStatus)
}

func TestMCPServerApprovalPolicySchemasForDelegationTools(t *testing.T) {
	operationContext := t.Context()
	workspaceDirectory := t.TempDir()

	var capturedMethod string
	var capturedArguments map[string]any
	server := New(
		func(_ context.Context, _ string, method string, arguments json.RawMessage) (json.RawMessage, error) {
			capturedMethod = method
			require.NoError(t, json.Unmarshal(arguments, &capturedArguments))
			return json.Marshal(map[string]any{
				"instance": map[string]any{
					"id":           "inst-1",
					"threadId":     "thread-1",
					"delegation":   map[string]any{"canDelegate": false},
					"requirements": map[string]any{"approvalPolicy": "auto-read-only"},
					"lease":        map[string]any{"idleTimeoutSeconds": 1800, "expiresAt": "2026-12-03T18:00:00Z"},
					"status":       "provisioning",
					"createdAt":    "2026-12-03T17:00:00Z",
					"updatedAt":    "2026-12-03T17:00:00Z",
				},
				"replayed": false,
			})
		},
		nil,
	)
	require.NoError(t, server.Start(operationContext))

	configuration, err := server.Grant("run-delegator", workspaceDirectory, true)
	require.NoError(t, err)
	defer server.Revoke(configuration.Token)

	callMCP := func(method string, parameters any) (int, map[string]any) {
		t.Helper()
		body, marshalErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  parameters,
		})
		require.NoError(t, marshalErr)
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, configuration.URL, bytes.NewReader(body))
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer "+configuration.Token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", "application/json, text/event-stream")
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
		response, doErr := http.DefaultClient.Do(request)
		require.NoError(t, doErr)
		defer response.Body.Close()
		var decoded map[string]any
		require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))
		return response.StatusCode, decoded
	}

	statusCode, listResult := callMCP("tools/list", map[string]any{})
	require.Equal(t, http.StatusOK, statusCode)
	listedTools := listResult["result"].(map[string]any)["tools"].([]any)
	schemasByName := map[string]map[string]any{}
	for _, rawTool := range listedTools {
		toolMap := rawTool.(map[string]any)
		schemasByName[toolMap["name"].(string)] = toolMap["inputSchema"].(map[string]any)
	}

	expectedPolicies := []any{"manual", "auto-read-only", "auto", "bypass"}

	spawnProperties := schemasByName["spawn_instance"]["properties"].(map[string]any)
	assert.Equal(t, expectedPolicies, spawnProperties["approvalPolicy"].(map[string]any)["enum"])
	spawnRequirementProperties := spawnProperties["requirements"].(map[string]any)["properties"].(map[string]any)
	assert.Equal(t, expectedPolicies, spawnRequirementProperties["approvalPolicy"].(map[string]any)["enum"])

	submitProperties := schemasByName["submit_tasks"]["properties"].(map[string]any)
	taskItemProperties := submitProperties["tasks"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
	assert.Equal(t, expectedPolicies, taskItemProperties["approvalPolicy"].(map[string]any)["enum"])
	taskRequirementProperties := taskItemProperties["requirements"].(map[string]any)["properties"].(map[string]any)
	assert.Equal(t, expectedPolicies, taskRequirementProperties["approvalPolicy"].(map[string]any)["enum"])

	delegateProperties := schemasByName["delegate_task"]["properties"].(map[string]any)
	assert.Equal(t, expectedPolicies, delegateProperties["approvalPolicy"].(map[string]any)["enum"])

	statusCode, callResult := callMCP("tools/call", map[string]any{
		"name": "spawn_instance",
		"arguments": map[string]any{
			"idempotencyKey": "spawn-ro-1",
			"approvalPolicy": "auto-read-only",
			"requirements": map[string]any{
				"harnessIds":     []string{"codex-cli"},
				"approvalPolicy": "auto-read-only",
				"workspace":      map[string]any{"writable": false},
			},
		},
	})
	require.Equal(t, http.StatusOK, statusCode)
	resultMap := callResult["result"].(map[string]any)
	assert.NotEqual(t, true, resultMap["isError"])
	assert.Equal(t, "spawn_instance", capturedMethod)
	assert.Equal(t, "auto-read-only", capturedArguments["approvalPolicy"])
}

func TestMCPServerExposesSetStatusToolForWorkers(t *testing.T) {
	operationContext := t.Context()
	workspaceDirectory := t.TempDir()

	var capturedMethod string
	var capturedArguments map[string]any
	server := New(
		func(_ context.Context, _ string, method string, arguments json.RawMessage) (json.RawMessage, error) {
			capturedMethod = method
			capturedArguments = map[string]any{}
			if len(arguments) > 0 {
				require.NoError(t, json.Unmarshal(arguments, &capturedArguments))
			}
			return json.Marshal(map[string]any{
				"mailbox": map[string]any{
					"id":         "mbox-1",
					"address":    "builder@node-1",
					"handle":     "builder",
					"host":       "node-1",
					"kind":       "instance",
					"status":     "busy",
					"summary":    capturedArguments["summary"],
					"channels":   []string{"main", "backend"},
					"createdAt":  "2026-12-21T15:00:00Z",
					"updatedAt":  "2026-12-21T15:00:00Z",
					"lastSeenAt": "2026-12-21T15:00:00Z",
				},
			})
		},
		nil,
	)
	require.NoError(t, server.Start(operationContext))

	configuration, err := server.Grant("run-resident", workspaceDirectory, false)
	require.NoError(t, err)
	defer server.Revoke(configuration.Token)

	callMCP := func(method string, parameters any) (int, map[string]any) {
		t.Helper()
		body, marshalErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  parameters,
		})
		require.NoError(t, marshalErr)
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, configuration.URL, bytes.NewReader(body))
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer "+configuration.Token)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", "application/json, text/event-stream")
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
		response, doErr := http.DefaultClient.Do(request)
		require.NoError(t, doErr)
		defer response.Body.Close()
		var decoded map[string]any
		require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))
		return response.StatusCode, decoded
	}

	statusCode, listResult := callMCP("tools/list", map[string]any{})
	require.Equal(t, http.StatusOK, statusCode)
	listedTools := listResult["result"].(map[string]any)["tools"].([]any)
	var setStatusSchema map[string]any
	for _, rawTool := range listedTools {
		toolMap := rawTool.(map[string]any)
		if toolMap["name"] == "set_status" {
			setStatusSchema = toolMap["inputSchema"].(map[string]any)
		}
	}
	require.NotNil(t, setStatusSchema)
	properties := setStatusSchema["properties"].(map[string]any)
	assert.Contains(t, properties, "summary")
	assert.Contains(t, properties, "channels")
	assert.Equal(t, []any{"summary"}, setStatusSchema["required"])

	statusCode, callResult := callMCP("tools/call", map[string]any{
		"name": "set_status",
		"arguments": map[string]any{
			"summary":  "Investigating lobby subscriptions",
			"channels": []string{"backend"},
		},
	})
	require.Equal(t, http.StatusOK, statusCode)
	resultMap := callResult["result"].(map[string]any)
	assert.NotEqual(t, true, resultMap["isError"])
	assert.Equal(t, "set_status", capturedMethod)
	assert.Equal(t, "Investigating lobby subscriptions", capturedArguments["summary"])
}

func TestMCPServerInitialize_ReturnsLobbyInstructions(t *testing.T) {
	operationContext := t.Context()
	workspaceDirectory := t.TempDir()

	server := New(
		func(_ context.Context, runID string, method string, _ json.RawMessage) (json.RawMessage, error) {
			return json.Marshal(map[string]any{"runId": runID, "method": method})
		},
		nil,
	)
	require.NoError(t, server.Start(operationContext))

	testCases := []struct {
		name        string
		canDelegate bool
	}{
		{name: "standard worker", canDelegate: false},
		{name: "delegating worker", canDelegate: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			configuration, err := server.Grant("run-init-"+testCase.name, workspaceDirectory, testCase.canDelegate)
			require.NoError(t, err)
			defer server.Revoke(configuration.Token)

			body, marshalErr := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "initialize",
				"params": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{},
					"clientInfo":      map[string]string{"name": "worker-init-test", "version": "1.0.0"},
				},
			})
			require.NoError(t, marshalErr)

			request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, configuration.URL, bytes.NewReader(body))
			require.NoError(t, requestErr)
			request.Header.Set("Authorization", "Bearer "+configuration.Token)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Accept", "application/json, text/event-stream")
			request.Header.Set("MCP-Protocol-Version", "2025-06-18")

			response, doErr := http.DefaultClient.Do(request)
			require.NoError(t, doErr)
			defer response.Body.Close()
			require.Equal(t, http.StatusOK, response.StatusCode)

			var decoded map[string]any
			require.NoError(t, json.NewDecoder(response.Body).Decode(&decoded))

			resultMap, ok := decoded["result"].(map[string]any)
			require.True(t, ok, "initialize response must contain result object")
			instructionsText, ok := resultMap["instructions"].(string)
			require.True(t, ok, "initialize result must include instructions string")

			for _, requiredFragment := range []string{
				"lobby",
				"resident",
				"set_status",
				"roster",
				"list_mailboxes",
				"latest", "beforesequence",
				"read_room",
				"main",
				"secrets",
				"thread-scoped",
			} {
				assert.Contains(t, strings.ToLower(instructionsText), requiredFragment)
			}
		})
	}
}
