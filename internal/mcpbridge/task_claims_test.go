package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const testHub = "https://hub.example"

const claimedTaskResult = `{"claimed":true,"task":{"id":"task-1","threadId":"thread-1","status":"running","claim":{"epoch":3,"token":"claim-secret","claimerId":"agent"}},"claim":{"epoch":3,"token":"claim-secret","claimerId":"agent"}}`

func TestTaskClaimVault_ClaimResultHidesTokenAndKeepsEpoch(t *testing.T) {
	var vault taskClaimVault

	result := vault.observeResult(claimTaskToolName, json.RawMessage(`{"threadId":"thread-1"}`), json.RawMessage(claimedTaskResult), testHub)

	assert.NotContains(t, string(result), "claim-secret")
	var parsed orchestrator.ClaimTaskResult
	require.NoError(t, json.Unmarshal(result, &parsed))
	require.NotNil(t, parsed.Claim)
	assert.True(t, parsed.Claimed)
	assert.Equal(t, int64(3), parsed.Claim.Epoch)
	assert.Equal(t, "agent", parsed.Claim.ClaimerID)
	assert.Equal(t, "task-1", parsed.Task.ID)
}

func TestTaskClaimVault_WithHeldClaim(t *testing.T) {
	testCases := []struct {
		name          string
		toolName      string
		arguments     string
		expectedEpoch any
		expectedToken any
		expectSupply  bool
		hub           string
	}{
		{name: "update without fencing", toolName: updateTaskToolName, arguments: `{"taskId":"task-1","status":"completed"}`, expectedEpoch: float64(3), expectedToken: "claim-secret", expectSupply: true},
		{name: "renew with matching epoch", toolName: renewTaskClaimToolName, arguments: `{"taskId":"task-1","claimEpoch":3}`, expectedEpoch: float64(3), expectedToken: "claim-secret", expectSupply: true},
		{name: "release with blank token", toolName: releaseTaskClaimToolName, arguments: `{"taskId":" task-1 ","claimToken":""}`, expectedEpoch: float64(3), expectedToken: "claim-secret", expectSupply: true},
		{name: "explicit token is kept", toolName: updateTaskToolName, arguments: `{"taskId":"task-1","claimEpoch":3,"claimToken":"explicit"}`, expectedEpoch: float64(3), expectedToken: "explicit"},
		{name: "different epoch is not completed", toolName: renewTaskClaimToolName, arguments: `{"taskId":"task-1","claimEpoch":2}`, expectedEpoch: float64(2)},
		{name: "unknown task", toolName: updateTaskToolName, arguments: `{"taskId":"task-2","status":"completed"}`},
		{name: "unrelated tool", toolName: "unblock_task", arguments: `{"taskId":"task-1"}`},
		{name: "claim issued by another hub", toolName: updateTaskToolName, arguments: `{"taskId":"task-1","status":"completed"}`, hub: "https://other-hub.example"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var vault taskClaimVault
			vault.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)
			if testCase.hub == "" {
				testCase.hub = testHub
			}

			completed, supplied := vault.withHeldClaim(testCase.toolName, json.RawMessage(testCase.arguments), testCase.hub)

			assert.Equal(t, testCase.expectSupply, supplied)
			var parsed map[string]any
			require.NoError(t, json.Unmarshal(completed, &parsed))
			assert.Equal(t, testCase.expectedEpoch, parsed["claimEpoch"])
			assert.Equal(t, testCase.expectedToken, parsed["claimToken"])
		})
	}
}

func TestTaskClaimVault_ForgetsFinishedClaims(t *testing.T) {
	updateArguments := json.RawMessage(`{"taskId":"task-1","status":"completed"}`)
	sentWithHeldClaim := json.RawMessage(`{"taskId":"task-1","status":"completed","claimEpoch":3,"claimToken":"claim-secret"}`)
	sentWithStaleClaim := json.RawMessage(`{"taskId":"task-1","claimEpoch":2,"claimToken":"superseded"}`)
	testCases := []struct {
		name    string
		finish  func(vault *taskClaimVault)
		forgets bool
	}{
		{name: "release", forgets: true, finish: func(vault *taskClaimVault) {
			vault.observeResult(releaseTaskClaimToolName, sentWithHeldClaim, json.RawMessage(`{"task":{"id":"task-1"}}`), testHub)
		}},
		{name: "update that ends the claim", forgets: true, finish: func(vault *taskClaimVault) {
			vault.observeResult(updateTaskToolName, sentWithHeldClaim, json.RawMessage(`{"task":{"id":"task-1","status":"completed"}}`), testHub)
		}},
		{name: "update that keeps the claim", finish: func(vault *taskClaimVault) {
			vault.observeResult(updateTaskToolName, sentWithHeldClaim, json.RawMessage(`{"task":{"id":"task-1","claim":{"epoch":3,"token":"claim-secret"}}}`), testHub)
		}},
		{name: "claim lost", forgets: true, finish: func(vault *taskClaimVault) {
			vault.observeError(sentWithHeldClaim, &protocol.HubRPCError{Code: "claim_lost"})
		}},
		{name: "unrelated error", finish: func(vault *taskClaimVault) {
			vault.observeError(sentWithHeldClaim, &protocol.HubRPCError{Code: "invalid_request"})
		}},
		{name: "rejection of a superseded claim keeps the current one", finish: func(vault *taskClaimVault) {
			vault.observeError(sentWithStaleClaim, &protocol.HubRPCError{Code: "claim_lost"})
		}},
		{name: "release of a superseded claim keeps the current one", finish: func(vault *taskClaimVault) {
			vault.observeResult(releaseTaskClaimToolName, sentWithStaleClaim, json.RawMessage(`{"task":{"id":"task-1"}}`), testHub)
		}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			vault := newPersistentTaskClaimVault(t.TempDir(), "/work/editor")
			vault.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)

			testCase.finish(vault)

			_, supplied := vault.withHeldClaim(updateTaskToolName, updateArguments, testHub)
			assert.Equal(t, !testCase.forgets, supplied)
			restarted := newPersistentTaskClaimVault(filepath.Dir(vault.recordsPath), "/work/editor")
			_, supplied = restarted.withHeldClaim(updateTaskToolName, updateArguments, testHub)
			assert.Equal(t, !testCase.forgets, supplied, "the persisted record follows the held claim")
		})
	}
}

func TestTaskClaimVault_RenewReplacesHeldClaim(t *testing.T) {
	var vault taskClaimVault
	vault.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)

	renewed := vault.observeResult(renewTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`),
		json.RawMessage(`{"task":{"id":"task-1"},"claim":{"epoch":4,"token":"rotated"}}`), testHub)

	assert.NotContains(t, string(renewed), "rotated")
	completed, supplied := vault.withHeldClaim(updateTaskToolName, json.RawMessage(`{"taskId":"task-1"}`), testHub)
	require.True(t, supplied)
	assert.JSONEq(t, `{"taskId":"task-1","claimEpoch":4,"claimToken":"rotated"}`, string(completed))
}

func TestWithoutClaimTokens(t *testing.T) {
	testCases := []struct {
		name     string
		result   string
		expected string
	}{
		{
			name:     "claims embedded in listed tasks",
			result:   `{"tasks":[{"id":"task-1","claim":{"epoch":9007199254740993,"token":"one"}},{"id":"task-2","claim":{"epoch":2,"token":"two"}}]}`,
			expected: `{"tasks":[{"id":"task-1","claim":{"epoch":9007199254740993}},{"id":"task-2","claim":{"epoch":2}}]}`,
		},
		{
			name:     "token outside a task claim is kept",
			result:   `{"grant":{"token":"upload"},"claim":{"token":"not-a-task-claim"}}`,
			expected: `{"grant":{"token":"upload"},"claim":{"token":"not-a-task-claim"}}`,
		},
		{
			name:     "result without tokens is returned unchanged",
			result:   `{"task": {"id": "task-1"}}`,
			expected: `{"task": {"id": "task-1"}}`,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			redacted := withoutClaimTokens(json.RawMessage(testCase.result))
			assert.JSONEq(t, testCase.expected, string(redacted))
			if testCase.result == testCase.expected {
				assert.Equal(t, testCase.result, string(redacted))
			}
		})
	}
}

func TestBridgeTaskClaimToolDefinition_OmitsTokenInput(t *testing.T) {
	definitions := map[string]orchestrator.MCPToolDefinition{}
	for _, definition := range orchestrator.OrchestratorToolDefinitions() {
		definitions[definition.Name] = definition
	}
	for _, toolName := range []string{renewTaskClaimToolName, releaseTaskClaimToolName, updateTaskToolName} {
		t.Run(toolName, func(t *testing.T) {
			original := definitions[toolName]
			adapted := bridgeTaskClaimToolDefinition(original)

			properties, isObject := adapted.InputSchema["properties"].(map[string]any)
			require.True(t, isObject)
			assert.NotContains(t, properties, "claimToken")
			assert.Contains(t, properties, "claimEpoch")
			assert.Equal(t, []string{"taskId"}, adapted.InputSchema["required"])
			assert.NotContains(t, adapted.Description, "claimToken")

			originalProperties, isObject := original.InputSchema["properties"].(map[string]any)
			require.True(t, isObject)
			assert.Contains(t, originalProperties, "claimToken", "the hub's own definition must stay intact")
		})
	}
	assert.NotContains(t, bridgeTaskClaimToolDefinition(definitions[claimTaskToolName]).Description, "epoch/token")
}

func TestInvokeTool_KeepsClaimTokenInsideBridge(t *testing.T) {
	var callMutex sync.Mutex
	receivedArguments := map[string]json.RawMessage{}
	hub := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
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
		if _, _, err := connection.Read(request.Context()); err != nil {
			return
		}
		welcome, _ := json.Marshal(protocol.OrchestratorServerMessage{Type: "welcome", SessionID: "session-claims"})
		if connection.Write(request.Context(), websocket.MessageText, welcome) != nil {
			return
		}
		for {
			_, payload, err := connection.Read(request.Context())
			if err != nil {
				return
			}
			var incoming protocol.OrchestratorClientMessage
			if json.Unmarshal(payload, &incoming) != nil || incoming.Type != "tool.call" {
				continue
			}
			callMutex.Lock()
			receivedArguments[incoming.Tool] = incoming.Arguments
			callMutex.Unlock()
			reply := protocol.OrchestratorServerMessage{Type: "tool.result", RequestID: incoming.RequestID}
			switch incoming.Tool {
			case claimTaskToolName:
				reply.Result = json.RawMessage(claimedTaskResult)
			case "get_thread_context":
				reply.Result = json.RawMessage(`{"tasks":[{"id":"task-9","claim":{"epoch":1,"token":"peer-secret"}}]}`)
			default:
				reply.Result = json.RawMessage(`{"task":{"id":"task-1","status":"completed"}}`)
			}
			encoded, _ := json.Marshal(reply)
			if connection.Write(request.Context(), websocket.MessageText, encoded) != nil {
				return
			}
		}
	}))
	defer hub.Close()

	bridge := NewBridge(Configuration{Endpoint: hub.URL, Token: "test-token", EndpointExplicit: true})
	operationContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bridge.releaseHubConnectGate()
	go bridge.maintainWebSocketLoop(operationContext)

	claimResult, rpcErr := bridge.invokeTool(operationContext, claimTaskToolName, json.RawMessage(`{"threadId":"thread-1"}`), nil)
	require.Nil(t, rpcErr)
	assert.NotContains(t, string(claimResult), "claim-secret")

	contextResult, rpcErr := bridge.invokeTool(operationContext, "get_thread_context", json.RawMessage(`{"threadId":"thread-1"}`), nil)
	require.Nil(t, rpcErr)
	assert.NotContains(t, string(contextResult), "peer-secret")

	_, rpcErr = bridge.invokeTool(operationContext, updateTaskToolName, json.RawMessage(`{"taskId":"task-1","status":"completed"}`), nil)
	require.Nil(t, rpcErr)

	callMutex.Lock()
	sentUpdate := receivedArguments[updateTaskToolName]
	callMutex.Unlock()
	assert.JSONEq(t, `{"taskId":"task-1","status":"completed","claimEpoch":3,"claimToken":"claim-secret"}`, string(sentUpdate))

	_, supplied := bridge.taskClaims.withHeldClaim(updateTaskToolName, json.RawMessage(`{"taskId":"task-1"}`), hub.URL)
	assert.False(t, supplied, "a completed task's claim is no longer held")
}

func newPersistentTaskClaimVault(recordsDirectory string, workspaceDirectory string) *taskClaimVault {
	return &taskClaimVault{
		recordsPath:       localstate.TaskClaimRecordsPath(recordsDirectory, workspaceDirectory),
		worktreeDirectory: workspaceDirectory,
	}
}

func TestTaskClaimVault_RestartedBridgeRecoversHeldClaim(t *testing.T) {
	recordsDirectory := t.TempDir()
	updateArguments := json.RawMessage(`{"taskId":"task-1","status":"completed"}`)

	original := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	original.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)

	restarted := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	completed, supplied := restarted.withHeldClaim(updateTaskToolName, updateArguments, testHub)
	require.True(t, supplied)
	assert.JSONEq(t, `{"taskId":"task-1","status":"completed","claimEpoch":3,"claimToken":"claim-secret"}`, string(completed))

	otherWorkspace := newPersistentTaskClaimVault(recordsDirectory, "/work/engine")
	_, supplied = otherWorkspace.withHeldClaim(updateTaskToolName, updateArguments, testHub)
	assert.False(t, supplied, "claims are not shared across workspaces")

	_, supplied = restarted.withHeldClaim(updateTaskToolName, updateArguments, "https://other-hub.example")
	assert.False(t, supplied, "a recovered claim is not sent to another hub")

	restarted.observeResult(updateTaskToolName, completed, json.RawMessage(`{"task":{"id":"task-1","status":"completed"}}`), testHub)
	afterSettle := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	_, supplied = afterSettle.withHeldClaim(updateTaskToolName, updateArguments, testHub)
	assert.False(t, supplied, "a settled claim is removed from disk")
}

func TestNewTaskClaimVault_KeysByGitWorktreeRoot(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not available")
	}
	recordsDirectory := t.TempDir()
	worktree := t.TempDir()
	require.NoError(t, exec.CommandContext(t.Context(), "git", "-C", worktree, "init", "--quiet").Run())
	nested := filepath.Join(worktree, "web")
	require.NoError(t, os.Mkdir(nested, 0o755))

	fromRoot := newTaskClaimVault(recordsDirectory, worktree)
	fromNested := newTaskClaimVault(recordsDirectory, nested)
	outsideGit := newTaskClaimVault(recordsDirectory, t.TempDir())

	require.NotEmpty(t, fromRoot.recordsPath)
	assert.Equal(t, fromRoot.recordsPath, fromNested.recordsPath)
	assert.NotEqual(t, fromRoot.recordsPath, outsideGit.recordsPath)
	assert.Empty(t, newTaskClaimVault("", worktree).recordsPath)
}

func TestTaskClaimVault_MatchesEquivalentHubEndpoints(t *testing.T) {
	recordsDirectory := t.TempDir()
	original := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	original.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), "https://master.tailnet.ts.net:8443")

	restarted := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	_, supplied := restarted.withHeldClaim(renewTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`), "wss://master.tailnet.ts.net:8443/")
	assert.True(t, supplied)
	_, supplied = original.withHeldClaim(renewTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`), "wss://master.tailnet.ts.net:8443/")
	assert.True(t, supplied)
}

func TestTaskClaimVault_DelayedOlderClaimDoesNotReplaceNewerOne(t *testing.T) {
	recordsDirectory := t.TempDir()
	newerClaim := json.RawMessage(`{"claimed":true,"task":{"id":"task-1"},"claim":{"epoch":4,"token":"newer"}}`)
	currentOwner := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	currentOwner.observeResult(claimTaskToolName, nil, newerClaim, testHub)

	delayedOwner := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	delayedOwner.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)
	currentOwner.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)

	for name, vault := range map[string]*taskClaimVault{
		"restarted":     newPersistentTaskClaimVault(recordsDirectory, "/work/editor"),
		"current owner": currentOwner,
		"delayed owner": delayedOwner,
	} {
		completed, supplied := vault.withHeldClaim(renewTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`), testHub)
		require.True(t, supplied, name)
		assert.JSONEq(t, `{"taskId":"task-1","claimEpoch":4,"claimToken":"newer"}`, string(completed), name)
	}
}

func TestTaskClaimVault_DelayedOlderRenewalKeepsLatestExpiry(t *testing.T) {
	recordsDirectory := t.TempDir()
	renewal := func(renewedAt string, expiresAt string) json.RawMessage {
		return json.RawMessage(`{"task":{"id":"task-1"},"claim":{"epoch":3,"token":"claim-secret","renewedAt":"` + renewedAt + `","expiresAt":"` + expiresAt + `"}}`)
	}
	now := time.Now().UTC()
	latestExpiry := now.Add(5 * time.Minute).Format(time.RFC3339Nano)
	laterRenewal := renewal(now.Add(time.Second).Format(time.RFC3339Nano), latestExpiry)
	earlierRenewal := renewal(now.Format(time.RFC3339Nano), now.Add(time.Minute).Format(time.RFC3339Nano))

	first := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	second := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	second.observeResult(renewTaskClaimToolName, nil, laterRenewal, testHub)
	first.observeResult(renewTaskClaimToolName, nil, earlierRenewal, testHub)
	second.observeResult(renewTaskClaimToolName, nil, earlierRenewal, testHub)

	records, err := localstate.ReadTaskClaimRecords(first.recordsPath)
	require.NoError(t, err)
	assert.Equal(t, latestExpiry, records["task-1"].ExpiresAt)
	assert.Equal(t, latestExpiry, first.claims["task-1"].expiresAt)
	assert.Equal(t, latestExpiry, second.claims["task-1"].expiresAt)
}

func TestTaskClaimVault_NewerUnpersistedClaimWinsOverOlderRecord(t *testing.T) {
	vault := newPersistentTaskClaimVault(t.TempDir(), "/work/editor")
	vault.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)
	vault.keep("task-1", heldTaskClaim{hub: testHub, epoch: 4, token: "unpersisted"})

	completed, supplied := vault.withHeldClaim(renewTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`), testHub)

	require.True(t, supplied)
	assert.JSONEq(t, `{"taskId":"task-1","claimEpoch":4,"claimToken":"unpersisted"}`, string(completed))
}

func TestTaskClaimVault_DropsClaimAnotherBridgeReleased(t *testing.T) {
	recordsDirectory := t.TempDir()
	cancelArguments := json.RawMessage(`{"taskId":"task-1","status":"cancelled"}`)
	claimer := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	claimer.observeResult(claimTaskToolName, nil, json.RawMessage(claimedTaskResult), testHub)

	releaser := newPersistentTaskClaimVault(recordsDirectory, "/work/editor")
	sentRelease, supplied := releaser.withHeldClaim(releaseTaskClaimToolName, json.RawMessage(`{"taskId":"task-1"}`), testHub)
	require.True(t, supplied)
	releaser.observeResult(releaseTaskClaimToolName, sentRelease, json.RawMessage(`{"task":{"id":"task-1"}}`), testHub)

	sent, supplied := claimer.withHeldClaim(updateTaskToolName, cancelArguments, testHub)
	assert.False(t, supplied)
	assert.JSONEq(t, string(cancelArguments), string(sent))
}
