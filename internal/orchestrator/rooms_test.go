package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

func assertOperationErrorCode(t *testing.T, err error, expectedCode string) {
	t.Helper()
	require.Error(t, err)
	var operationErr *OperationError
	require.ErrorAs(t, err, &operationErr)
	require.Equal(t, expectedCode, operationErr.Code)
}

func TestRoomBlackboardIsolationValidationRedactionAndIdempotency(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-main", SessionID: "sess-1"}
	threadAlpha, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Alpha thread"})
	require.NoError(t, err)
	threadBeta, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Beta thread"})
	require.NoError(t, err)

	submittedAlpha, err := service.SubmitTasks(orchestratorCaller, SubmitTasksInput{
		ThreadID:       threadAlpha.ID,
		IdempotencyKey: "sub-alpha",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "parent", Title: "Parent", Instructions: "Coordinate"},
			{ClientTaskID: "sibling", Title: "Sibling", Instructions: "Implement"},
		},
	})
	require.NoError(t, err)
	parentTaskID := submittedAlpha.ClientTaskMap["parent"]
	siblingTaskID := submittedAlpha.ClientTaskMap["sibling"]

	submittedBeta, err := service.SubmitTasks(orchestratorCaller, SubmitTasksInput{
		ThreadID:       threadBeta.ID,
		IdempotencyKey: "sub-beta",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "other", Title: "Other thread task", Instructions: "Isolated"},
		},
	})
	require.NoError(t, err)
	otherTaskID := submittedBeta.ClientTaskMap["other"]

	nowText := service.nowUTC()
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Runs["run-parent"] = protocol.Run{
			ID: "run-parent", ThreadID: threadAlpha.ID, InstanceID: "inst-parent", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &parentTaskID,
		}
		state.Runs["run-sibling"] = protocol.Run{
			ID: "run-sibling", ThreadID: threadAlpha.ID, InstanceID: "inst-sibling", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &siblingTaskID,
		}
		state.Runs["run-other"] = protocol.Run{
			ID: "run-other", ThreadID: threadBeta.ID, InstanceID: "inst-other", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &otherTaskID,
		}
		childTask := protocol.Task{
			ID:           "task-child",
			ThreadID:     threadAlpha.ID,
			ParentTaskID: parentTaskID,
			Title:        "Delegated child",
			Instructions: "Subtask",
			Status:       "running",
			MaxAttempts:  3,
			Origin:       protocol.TaskOrigin{Kind: "run", RunID: "run-parent", TaskID: parentTaskID},
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}
		state.Tasks[childTask.ID] = childTask
		return nil
	})
	require.NoError(t, err)

	parentCaller := CallerIdentity{
		Kind: "run", RunID: "run-parent", TaskID: parentTaskID, ThreadID: threadAlpha.ID, InstanceID: "inst-parent", CanDelegate: true,
	}
	siblingCaller := CallerIdentity{
		Kind: "run", RunID: "run-sibling", TaskID: siblingTaskID, ThreadID: threadAlpha.ID, InstanceID: "inst-sibling", CanDelegate: false,
	}
	otherCaller := CallerIdentity{
		Kind: "run", RunID: "run-other", TaskID: otherTaskID, ThreadID: threadBeta.ID, InstanceID: "inst-other", CanDelegate: false,
	}

	invalidSequence := int64(1)
	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "bad-kind",
		Kind:           "rumor",
		Body:           "invalid kind",
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey:  "bad-reply",
		Kind:            "finding",
		Body:            "replies to future",
		ReplyToSequence: &invalidSequence,
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "bad-artifact",
		Kind:           "finding",
		Body:           "unknown artifact",
		ArtifactIDs:    []string{"art-missing"},
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "leaf-broadcast-nudge",
		Kind:           "guidance",
		Body:           "non-delegating run cannot broadcast thread-wide nudge",
		Nudge:          true,
	})
	assertOperationErrorCode(t, err, "forbidden")

	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "cross-thread-nudge",
		Kind:           "guidance",
		Body:           "cannot nudge task in another thread",
		NudgeTaskIDs:   []string{otherTaskID},
	})
	assertOperationErrorCode(t, err, "invalid_request")

	postedOne, err := service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "post-1",
		Kind:           "contract",
		Topic:          "auth header master-secret-token",
		Body:           "Use X-Request-ID header; never leak master-secret-token",
	})
	require.NoError(t, err)
	require.False(t, postedOne.Replayed)
	require.Equal(t, int64(1), postedOne.Message.Sequence)
	require.True(t, strings.HasPrefix(postedOne.Message.ID, "rmsg_"))
	require.NotContains(t, postedOne.Message.Topic, "master-secret-token")
	require.NotContains(t, postedOne.Message.Body, "master-secret-token")

	siblingContext, err := service.GetTaskContext(siblingCaller)
	require.NoError(t, err)
	require.Equal(t, int64(1), siblingContext.Room.HeadSequence)
	require.Equal(t, int64(1), siblingContext.Room.LastReadSequence)
	require.False(t, siblingContext.Room.UnreadNudge)

	replayedOne, err := service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "post-1",
		Kind:           "contract",
		Topic:          "auth header master-secret-token",
		Body:           "Use X-Request-ID header; never leak master-secret-token",
	})
	require.NoError(t, err)
	require.True(t, replayedOne.Replayed)
	require.Equal(t, postedOne.Message.ID, replayedOne.Message.ID)
	require.Equal(t, int64(1), replayedOne.Message.Sequence)

	_, err = service.PostRoomMessage(siblingCaller, PostRoomMessageInput{
		IdempotencyKey: "post-1",
		Kind:           "contract",
		Topic:          "different",
		Body:           "different payload",
	})
	assertOperationErrorCode(t, err, "idempotency_conflict")

	parentRead, err := service.ReadRoom(parentCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, parentRead.Messages, 1)
	require.Equal(t, int64(1), parentRead.LastReadSequence)

	sequenceOne := int64(1)
	postedTwo, err := service.PostRoomMessage(parentCaller, PostRoomMessageInput{
		IdempotencyKey:  "post-2",
		Kind:            "guidance",
		Body:            "Follow contract #1 in child work",
		ReplyToSequence: &sequenceOne,
		NudgeTaskIDs:    []string{"task-child"},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), postedTwo.Message.Sequence)
	require.Equal(t, []string{"task-child"}, postedTwo.NudgedTaskIDs)

	_, err = service.ReadRoom(otherCaller, ReadRoomInput{ThreadID: threadAlpha.ID})
	assertOperationErrorCode(t, err, "forbidden")
	otherOwnRead, err := service.ReadRoom(otherCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Empty(t, otherOwnRead.Messages)

	jsonlPath, exists, err := openedStore.RoomJSONLPath(threadAlpha.ID)
	require.NoError(t, err)
	require.True(t, exists)
	rawJSONL, err := os.ReadFile(jsonlPath)
	require.NoError(t, err)
	require.NotContains(t, string(rawJSONL), "master-secret-token")
	lines := strings.Split(strings.TrimSuffix(string(rawJSONL), "\n"), "\n")
	require.Len(t, lines, 2)
}

func TestRoomSafePointsWaitEventsUpdateTaskGateAndEndOfTurnFollowUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: "master-secret-token",
		})
		require.NoError(t, err)
		defer service.Close()

		orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-main", SessionID: "sess-1"}
		thread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Nudge safe points"})
		require.NoError(t, err)

		rawWorkspace := t.TempDir()

		nowText := service.nowUTC()
		instanceCapacity := 4
		activeInstances := 2
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			state.Nodes["node-1"] = protocol.ComputeNode{
				ID:               "node-1",
				Name:             "node-1",
				Kind:             "local",
				Platform:         "darwin-arm64",
				Status:           "online",
				LastSeen:         nowText,
				Concurrency:      4,
				InstanceCapacity: &instanceCapacity,
				ActiveInstances:  &activeInstances,
				WorkspaceRoots:   []string{rawWorkspace},
				Version:          "1.0.0",
				Harnesses: []protocol.HarnessProfile{{
					ID:         "claude-cli",
					Label:      "Claude",
					Binary:     "/bin/echo",
					Available:  true,
					AuthMode:   "local-subscription",
					Models:     []string{"sonnet"},
					Transports: []string{"acp-v1", protocol.TransportNativeCLI},
				}},
			}
			state.CapabilityReports["node-1"] = protocol.NodeCapabilityReport{
				NodeID: "node-1",
				At:     nowText,
				Evidence: []protocol.NodeCapabilityEvidence{
					{CapabilityID: "os", Source: "runtime", Success: true, NormalizedValue: "darwin", ObservedAt: nowText},
					{CapabilityID: "architecture", Source: "runtime", Success: true, NormalizedValue: "arm64", ObservedAt: nowText},
					{CapabilityID: "workspace-writable", Source: "runtime", Success: true, NormalizedValue: "true", ObservedAt: nowText},
				},
			}
			return nil
		})
		require.NoError(t, err)

		submitted, err := service.SubmitTasks(orchestratorCaller, SubmitTasksInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "sub-safe-points",
			Tasks: []SubmittedTaskSpec{
				{ClientTaskID: "gate-task", Title: "Completion Gate Task", Instructions: "Call update_task"},
				{ClientTaskID: "hold-session", Title: "Session Hold Task", Instructions: "Finish turn 1"},
				{ClientTaskID: "hold-fallback", Title: "Fallback Hold Task", Instructions: "Finish without session"},
			},
		})
		require.NoError(t, err)
		gateTaskID := submitted.ClientTaskMap["gate-task"]
		sessionTaskID := submitted.ClientTaskMap["hold-session"]
		fallbackTaskID := submitted.ClientTaskMap["hold-fallback"]

		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			attempt := 1
			state.Instances["inst-gate"] = protocol.AgentInstance{
				ID: "inst-gate", ThreadID: thread.ID, Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Allocations["alloc-gate"] = protocol.InstanceAllocation{
				ID: "alloc-gate", InstanceID: "inst-gate", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
				Transport: "acp-v1", Workspace: rawWorkspace, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Runs["run-gate"] = protocol.Run{
				ID: "run-gate", ThreadID: thread.ID, InstanceID: "inst-gate", AllocationID: "alloc-gate", NodeID: "node-1",
				HarnessID: "claude-cli", Model: "sonnet", Transport: "acp-v1", Workspace: rawWorkspace,
				Status: "running", CreatedAt: nowText, TaskID: &gateTaskID, Attempt: &attempt,
			}
			gateTask := state.Tasks[gateTaskID]
			gateTask.Status = "running"
			gateTask.AttemptCount = 1
			gateTask.Assignment = &protocol.TaskAssignment{
				RunID: "run-gate", InstanceID: "inst-gate", AllocationID: "alloc-gate", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			}
			state.Tasks[gateTaskID] = gateTask

			state.Instances["inst-session"] = protocol.AgentInstance{
				ID: "inst-session", ThreadID: thread.ID, Status: "busy", AutoManaged: true, CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Allocations["alloc-session"] = protocol.InstanceAllocation{
				ID: "alloc-session", InstanceID: "inst-session", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
				Transport: "acp-v1", Workspace: rawWorkspace, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.SessionBindings["bind-session"] = protocol.HarnessSessionBinding{
				ID: "bind-session", ThreadID: thread.ID, InstanceID: "inst-session", AllocationID: "alloc-session",
				NodeID: "node-1", HarnessID: "claude-cli", Transport: "acp-v1", Workspace: rawWorkspace,
				ProviderSessionID: "prov-sess-42", Status: "idle", CreatedByRunID: "run-session-1", LastRunID: "run-session-1",
				CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Runs["run-session-1"] = protocol.Run{
				ID: "run-session-1", ThreadID: thread.ID, InstanceID: "inst-session", AllocationID: "alloc-session", NodeID: "node-1",
				HarnessID: "claude-cli", Model: "sonnet", Transport: "acp-v1", Workspace: rawWorkspace,
				Status: "running", CreatedAt: nowText, TaskID: &sessionTaskID, Attempt: &attempt,
			}
			sessionTask := state.Tasks[sessionTaskID]
			sessionTask.Status = "running"
			sessionTask.AttemptCount = 1
			sessionTask.Assignment = &protocol.TaskAssignment{
				RunID: "run-session-1", InstanceID: "inst-session", AllocationID: "alloc-session", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			}
			state.Tasks[sessionTaskID] = sessionTask

			state.Instances["inst-fallback"] = protocol.AgentInstance{
				ID: "inst-fallback", ThreadID: thread.ID, Status: "busy", AutoManaged: true, CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Allocations["alloc-fallback"] = protocol.InstanceAllocation{
				ID: "alloc-fallback", InstanceID: "inst-fallback", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
				Transport: protocol.TransportNativeCLI, Workspace: rawWorkspace, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Runs["run-fallback-1"] = protocol.Run{
				ID: "run-fallback-1", ThreadID: thread.ID, InstanceID: "inst-fallback", AllocationID: "alloc-fallback", NodeID: "node-1",
				HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportNativeCLI, Workspace: rawWorkspace,
				Status: "running", CreatedAt: nowText, TaskID: &fallbackTaskID, Attempt: &attempt,
			}
			fallbackTask := state.Tasks[fallbackTaskID]
			fallbackTask.Status = "running"
			fallbackTask.AttemptCount = 1
			fallbackTask.Assignment = &protocol.TaskAssignment{
				RunID: "run-fallback-1", InstanceID: "inst-fallback", AllocationID: "alloc-fallback", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			}
			state.Tasks[fallbackTaskID] = fallbackTask
			return nil
		})
		require.NoError(t, err)

		gateCaller := CallerIdentity{Kind: "run", RunID: "run-gate", TaskID: gateTaskID, ThreadID: thread.ID, InstanceID: "inst-gate"}

		initialWait, err := service.WaitForTaskEvents(context.Background(), gateCaller, WaitForTaskEventsInput{TimeoutMilliseconds: 0})
		require.NoError(t, err)
		waitDone := make(chan ThreadEventsResponse, 1)
		go func() {
			waited, waitErr := service.WaitForTaskEvents(context.Background(), gateCaller, WaitForTaskEventsInput{
				Cursor:              initialWait.Cursor,
				TimeoutMilliseconds: 3000,
			})
			if waitErr == nil {
				waitDone <- waited
			}
		}()

		synctest.Wait()
		_, err = service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "orch-guidance-1",
			Kind:           "guidance",
			Topic:          "stop-and-align",
			Body:           "Switch output format to YAML before completing",
			Nudge:          true,
		})
		require.NoError(t, err)

		select {
		case waited := <-waitDone:
			foundNudge := false
			for _, event := range waited.Events {
				if event.Type == "room.nudged" && event.TaskID == gateTaskID {
					foundNudge = true
				}
			}
			require.True(t, foundNudge, "expected wait_for_task_events to surface room.nudged")
		case <-time.After(3 * time.Second):
			require.FailNow(t, "timed out waiting for room.nudged event")
		}

		_, err = service.UpdateTask(gateCaller, UpdateTaskInput{
			IdempotencyKey: "complete-attempt-1",
			Completion: &TaskCompletionInput{
				Summary: "Completed without reading room",
			},
		})
		assertOperationErrorCode(t, err, "unread_room_nudge")

		readResult, err := service.ReadRoom(gateCaller, ReadRoomInput{})
		require.NoError(t, err)
		require.Equal(t, int64(1), readResult.LastReadSequence)
		require.False(t, readResult.UnreadNudge)

		completedGateTask, err := service.UpdateTask(gateCaller, UpdateTaskInput{
			IdempotencyKey: "complete-attempt-2",
			Completion: &TaskCompletionInput{
				Summary: "Completed in YAML after reading room guidance",
			},
		})
		require.NoError(t, err)
		require.Equal(t, "Completed in YAML after reading room guidance", completedGateTask.Summary)

		turnOneOutput := "initial draft output before reading room"
		service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
			Type:   "run.completed",
			RunID:  "run-session-1",
			Output: &turnOneOutput,
		})

		var sessionTaskSnapshot protocol.Task
		var sessionFollowUpTask protocol.Task
		var dispatchedSessionMessage protocol.MasterControlMessage
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			sessionTaskSnapshot = state.Tasks[sessionTaskID]
			for _, candidate := range state.Tasks {
				if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == sessionTaskID {
					sessionFollowUpTask = candidate
					break
				}
			}
			if sessionFollowUpTask.ID != "" {
				effectiveRequirements := mergeProjectProfileRequirements(state, sessionFollowUpTask.Requirements)
				instance := state.Instances["inst-session"]
				allocation := state.Allocations["alloc-session"]
				dispatchedSessionMessage = service.assignTaskToResident(state, &sessionFollowUpTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, "completed", sessionTaskSnapshot.Status)
		require.Equal(t, int64(1), sessionTaskSnapshot.NudgedAtRoomSequence)
		require.NotEmpty(t, sessionFollowUpTask.ID, "expected lightweight room-wake follow-up task")
		require.Equal(t, "inst-session", sessionFollowUpTask.PlacementInstanceID)
		require.Equal(t, "inst-session", sessionFollowUpTask.PreferredInstanceID)
		require.Equal(t, 1, sessionFollowUpTask.MaxAttempts)
		require.NotNil(t, dispatchedSessionMessage.SessionBinding)
		require.Equal(t, "prov-sess-42", dispatchedSessionMessage.SessionBinding.ProviderSessionID)
		require.Contains(t, dispatchedSessionMessage.SessionBinding.ResumePrompt, "read_room")
		require.Contains(t, dispatchedSessionMessage.SessionBinding.ResumePrompt, "Do NOT re-run")
		require.Contains(t, dispatchedSessionMessage.SessionBinding.ResumePrompt, "Switch output format to YAML")

		followUpSessionCaller := CallerIdentity{
			Kind: "run", RunID: dispatchedSessionMessage.RunID, TaskID: sessionFollowUpTask.ID, ThreadID: thread.ID, InstanceID: "inst-session",
		}
		_, err = service.ReadRoom(followUpSessionCaller, ReadRoomInput{})
		require.NoError(t, err)
		followUpOutput := "reconciled output after reading room"
		service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
			Type:   "run.completed",
			RunID:  dispatchedSessionMessage.RunID,
			Output: &followUpOutput,
		})
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Equal(t, "completed", state.Tasks[sessionTaskID].Status)
			assert.Equal(t, "completed", state.Tasks[sessionFollowUpTask.ID].Status)
			return nil
		}))

		fallbackTurnOneOutput := "fallback draft output"
		service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
			Type:   "run.completed",
			RunID:  "run-fallback-1",
			Output: &fallbackTurnOneOutput,
		})

		var fallbackTaskSnapshot protocol.Task
		var fallbackFollowUpTask protocol.Task
		var dispatchedFallbackMessage protocol.MasterControlMessage
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			fallbackTaskSnapshot = state.Tasks[fallbackTaskID]
			for _, candidate := range state.Tasks {
				if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == fallbackTaskID {
					fallbackFollowUpTask = candidate
					break
				}
			}
			if fallbackFollowUpTask.ID != "" {
				effectiveRequirements := mergeProjectProfileRequirements(state, fallbackFollowUpTask.Requirements)
				instance := state.Instances["inst-fallback"]
				allocation := state.Allocations["alloc-fallback"]
				dispatchedFallbackMessage = service.assignTaskToResident(state, &fallbackFollowUpTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, "completed", fallbackTaskSnapshot.Status)
		require.Equal(t, int64(1), fallbackTaskSnapshot.NudgedAtRoomSequence)
		require.NotEmpty(t, fallbackFollowUpTask.ID, "expected lightweight room-wake follow-up task for native CLI fallback")
		require.Nil(t, dispatchedFallbackMessage.SessionBinding)
		require.Contains(t, dispatchedFallbackMessage.Run.Prompt, "fallback draft output")
		require.Contains(t, dispatchedFallbackMessage.Run.Prompt, "read_room")
		require.Contains(t, dispatchedFallbackMessage.Run.Prompt, "Do NOT re-run")

		ignoredOutput := "finished follow-up without calling read_room"
		service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
			Type:   "run.completed",
			RunID:  dispatchedFallbackMessage.RunID,
			Output: &ignoredOutput,
		})
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Equal(t, "completed", state.Tasks[fallbackTaskID].Status)
			assert.Equal(t, "completed", state.Tasks[fallbackFollowUpTask.ID].Status)
			wakeCount := 0
			for _, candidate := range state.Tasks {
				if candidate.Origin.Kind == "room-wake" && candidate.PlacementInstanceID == "inst-fallback" {
					wakeCount++
				}
			}
			assert.Equal(t, 1, wakeCount, "single-shot follow-up must not spawn another wake task")
			return nil
		}))

		httpServer := newInMemoryServer(t, service.Handler())
		defer httpServer.Close()

		unauthorizedRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, httpServer.URL+"/api/threads/"+thread.ID+"/room", nil)
		require.NoError(t, err)
		unauthorizedResponse, err := httpServer.Client().Do(unauthorizedRequest)
		require.NoError(t, err)
		_ = unauthorizedResponse.Body.Close()
		require.Equal(t, http.StatusUnauthorized, unauthorizedResponse.StatusCode)

		postBody, _ := json.Marshal(map[string]any{
			"idempotencyKey": "http-op-post-1",
			"kind":           "decision",
			"topic":          "operator-note",
			"body":           "Ship YAML v2 schema",
		})
		postRequest, err := http.NewRequestWithContext(t.Context(), http.MethodPost, httpServer.URL+"/api/threads/"+thread.ID+"/room/messages", bytes.NewReader(postBody))
		require.NoError(t, err)
		postRequest.Header.Set("Authorization", "Bearer master-secret-token")
		postRequest.Header.Set("Content-Type", "application/json")
		postResponse, err := httpServer.Client().Do(postRequest)
		require.NoError(t, err)
		defer postResponse.Body.Close()
		require.Equal(t, http.StatusCreated, postResponse.StatusCode)

		getRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, httpServer.URL+"/api/threads/"+thread.ID+"/room?after=1&kind=decision", nil)
		require.NoError(t, err)
		getRequest.Header.Set("Authorization", "Bearer master-secret-token")
		getResponse, err := httpServer.Client().Do(getRequest)
		require.NoError(t, err)
		defer getResponse.Body.Close()
		require.Equal(t, http.StatusOK, getResponse.StatusCode)
		var roomHTTPPayload struct {
			Path     string                 `json:"path"`
			Messages []protocol.RoomMessage `json:"messages"`
		}
		require.NoError(t, json.NewDecoder(getResponse.Body).Decode(&roomHTTPPayload))
		require.NotEmpty(t, roomHTTPPayload.Path)
		require.Len(t, roomHTTPPayload.Messages, 1)
		require.Equal(t, int64(2), roomHTTPPayload.Messages[0].Sequence)
	})
}

func TestRoomMirrorRecoverySingleShotNudgeRetryBoundAndAuthorRedaction(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	orchestratorCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "orch-master-secret-token",
		SessionID: "sess-redact",
	}

	roomsDirectory := filepath.Join(openedStore.DataDirectory(), "rooms")
	if os.Geteuid() != 0 {
		require.NoError(t, os.Chmod(roomsDirectory, 0o500))
		defer func() {
			_ = os.Chmod(roomsDirectory, 0o700)
		}()
	}

	thread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Resilient room thread"})
	require.NoError(t, err)

	if os.Geteuid() == 0 {
		roomDirectoryName := protocol.RoomDirectoryName(thread.ID, thread.CreatedAt)
		roomDirectoryPath := filepath.Join(roomsDirectory, roomDirectoryName)
		_ = os.RemoveAll(roomDirectoryPath)
		require.NoError(t, os.WriteFile(roomDirectoryPath, []byte("blocker"), 0o600))
	}

	postedInitial, err := service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "orch-post-heal-1",
		Kind:           "guidance",
		Topic:          "resilience",
		Body:           "Committed in SQLite while mirror cannot write",
		Nudge:          true,
	})
	require.NoError(t, err)
	require.False(t, postedInitial.Replayed)
	require.Equal(t, int64(1), postedInitial.Message.Sequence)
	require.NotContains(t, postedInitial.Message.Author.ClientID, "master-secret-token")

	if os.Geteuid() != 0 {
		require.NoError(t, os.Chmod(roomsDirectory, 0o700))
	} else {
		roomDirectoryName := protocol.RoomDirectoryName(thread.ID, thread.CreatedAt)
		require.NoError(t, os.Remove(filepath.Join(roomsDirectory, roomDirectoryName)))
	}

	replayedPost, err := service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "orch-post-heal-1",
		Kind:           "guidance",
		Topic:          "resilience",
		Body:           "Committed in SQLite while mirror cannot write",
		Nudge:          true,
	})
	require.NoError(t, err)
	require.True(t, replayedPost.Replayed)
	require.Equal(t, postedInitial.Message.ID, replayedPost.Message.ID)

	jsonlPath, exists, err := openedStore.RoomJSONLPath(thread.ID)
	require.NoError(t, err)
	require.True(t, exists)
	mirroredAfterReplay, err := os.ReadFile(jsonlPath)
	require.NoError(t, err)
	require.Contains(t, string(mirroredAfterReplay), "Committed in SQLite while mirror cannot write")
	require.NotContains(t, string(mirroredAfterReplay), "master-secret-token")

	rawWorkspace := t.TempDir()
	nowText := service.nowUTC()
	submitted, err := service.SubmitTasks(orchestratorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-redaction-and-retry",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "secret-title-task",
			Title:        "Deploy using master-secret-token",
			Instructions: "Run initial pass",
			MaxAttempts:  3,
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["secret-title-task"]

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		attempt := 1
		state.Nodes["node-bound"] = protocol.ComputeNode{
			ID: "node-bound", Name: "node-bound", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 2, WorkspaceRoots: []string{rawWorkspace}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{"acp-v1"},
			}},
		}
		state.CapabilityReports["node-bound"] = protocol.NodeCapabilityReport{
			NodeID: "node-bound", At: nowText,
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "os", Source: "runtime", Success: true, NormalizedValue: "darwin", ObservedAt: nowText},
				{CapabilityID: "architecture", Source: "runtime", Success: true, NormalizedValue: "arm64", ObservedAt: nowText},
				{CapabilityID: "workspace-writable", Source: "runtime", Success: true, NormalizedValue: "true", ObservedAt: nowText},
			},
		}
		state.Instances["inst-bound"] = protocol.AgentInstance{
			ID: "inst-bound", ThreadID: thread.ID, Status: "busy", AutoManaged: true, CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Allocations["alloc-bound"] = protocol.InstanceAllocation{
			ID: "alloc-bound", InstanceID: "inst-bound", NodeID: "node-bound", HarnessID: "claude-cli", Model: "sonnet",
			Transport: "acp-v1", Workspace: rawWorkspace, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Runs["run-bound-1"] = protocol.Run{
			ID: "run-bound-1", ThreadID: thread.ID, InstanceID: "inst-bound", AllocationID: "alloc-bound", NodeID: "node-bound",
			HarnessID: "claude-cli", Model: "sonnet", Transport: "acp-v1", Workspace: rawWorkspace,
			Status: "running", CreatedAt: nowText, TaskID: &taskID, Attempt: &attempt,
		}
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-bound-1", InstanceID: "inst-bound", AllocationID: "alloc-bound", NodeID: "node-bound", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		return nil
	})
	require.NoError(t, err)

	workerCaller := CallerIdentity{
		Kind:       "run",
		RunID:      "run-bound-1",
		TaskID:     taskID,
		ThreadID:   thread.ID,
		InstanceID: "inst-bound",
	}
	workerPost, err := service.PostRoomMessage(workerCaller, PostRoomMessageInput{
		IdempotencyKey: "worker-author-redact-1",
		Kind:           "finding",
		Body:           "Initial finding from task with sensitive title",
	})
	require.NoError(t, err)
	require.NotContains(t, workerPost.Message.Author.Title, "master-secret-token")

	_, err = service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "orch-nudge-seq-3",
		Kind:           "guidance",
		Body:           "Read this nudge before final completion",
		Nudge:          true,
	})
	require.NoError(t, err)

	turnOneOutput := "completed attempt 1 before reading seq 3"
	service.handleRunCompleted("node-bound", protocol.SlaveControlMessage{
		Type:   "run.completed",
		RunID:  "run-bound-1",
		Output: &turnOneOutput,
	})

	var originalTaskSnapshot protocol.Task
	var followUpWakeTask protocol.Task
	var dispatchedFollowUp protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		originalTaskSnapshot = state.Tasks[taskID]
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == taskID {
				followUpWakeTask = candidate
				break
			}
		}
		if followUpWakeTask.ID != "" {
			effectiveRequirements := mergeProjectProfileRequirements(state, followUpWakeTask.Requirements)
			instance := state.Instances["inst-bound"]
			allocation := state.Allocations["alloc-bound"]
			dispatchedFollowUp = service.assignTaskToResident(state, &followUpWakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "completed", originalTaskSnapshot.Status)
	require.Equal(t, 1, originalTaskSnapshot.AttemptCount)
	require.Equal(t, int64(3), originalTaskSnapshot.NudgedAtRoomSequence)
	require.NotEmpty(t, followUpWakeTask.ID)
	require.Equal(t, 1, followUpWakeTask.MaxAttempts)

	failureDiagnostic := "transient transport failure on follow-up turn"
	service.handleRunFailed("node-bound", protocol.SlaveControlMessage{
		Type:  "run.failed",
		RunID: dispatchedFollowUp.RunID,
		Error: &failureDiagnostic,
	}, true)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		originalTask := state.Tasks[taskID]
		assert.Equal(t, "completed", originalTask.Status)
		assert.Equal(t, 1, originalTask.AttemptCount)

		wakeTask := state.Tasks[followUpWakeTask.ID]
		assert.Equal(t, "failed", wakeTask.Status)
		assert.Equal(t, 1, wakeTask.AttemptCount)
		assert.Equal(t, 1, wakeTask.MaxAttempts)
		return nil
	}))

	finalMirroredJSONL, err := os.ReadFile(jsonlPath)
	require.NoError(t, err)
	require.NotContains(t, string(finalMirroredJSONL), "master-secret-token")
}

func TestRoomMentionsSiblingHandoffsPrefixWakeupsAndDoorbells(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store:            openedStore,
		Token:            "master-secret-token",
		DoorbellDebounce: 2 * time.Second,
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/orchestrator-client"
	coordinatorSocket, dialResponse, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPHeader: map[string][]string{"Authorization": {"Bearer master-secret-token"}},
	})
	if dialResponse != nil && dialResponse.Body != nil {
		_ = dialResponse.Body.Close()
	}
	require.NoError(t, err)
	defer coordinatorSocket.CloseNow()

	registerCoordinator, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        "coord-client",
		SessionID:       "coord-session",
		Mail: &protocol.ClientMailRegistration{
			RequestedName: "shepherd",
			Harness:       "claude",
			PushCapable:   true,
		},
	})
	require.NoError(t, err)
	require.NoError(t, coordinatorSocket.Write(t.Context(), websocket.MessageText, registerCoordinator))

	readContext, cancelRead := context.WithTimeout(t.Context(), 2*time.Second)
	_, rawWelcome, err := coordinatorSocket.Read(readContext)
	cancelRead()
	require.NoError(t, err)
	var welcomeResponse protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(rawWelcome, &welcomeResponse))
	require.Equal(t, "welcome", welcomeResponse.Type)
	require.NotNil(t, welcomeResponse.Mailbox)

	coordinatorSessionID := welcomeResponse.SessionID
	if coordinatorSessionID == "" {
		coordinatorSessionID = "coord-session"
	}
	coordinatorCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "coord-client",
		SessionID: coordinatorSessionID,
	}

	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Sibling handoff thread"})
	require.NoError(t, err)
	_, _, err = service.AttachThread(coordinatorCaller, AttachThreadInput{ThreadID: thread.ID})
	require.NoError(t, err)

	otherThread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Other isolated thread"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-siblings",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "author-task", Title: "Author", Instructions: "Write parser"},
			{ClientTaskID: "peer-task", Title: "Peer", Instructions: "Write lexer"},
		},
	})
	require.NoError(t, err)
	authorTaskID := submitted.ClientTaskMap["author-task"]
	peerTaskID := submitted.ClientTaskMap["peer-task"]

	workspace := t.TempDir()
	nowText := service.nowUTC()
	authorName := "author"
	verifierName := "verifier"
	reviewerOneName := "reviewer-1"
	reviewerTwoName := "reviewer-2"
	reviewerAlphaName := "reviewer-alpha"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		attempt := 1
		registerInstance := func(instanceID string, targetThreadID string, name string, status string) {
			nameCopy := name
			instance := protocol.AgentInstance{
				ID:        instanceID,
				ThreadID:  targetThreadID,
				Purpose:   &protocol.InstancePurpose{Name: &nameCopy},
				Status:    status,
				CreatedAt: nowText,
				UpdatedAt: nowText,
				Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			allocation := protocol.InstanceAllocation{
				ID: "alloc-" + instanceID, InstanceID: instanceID, NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
				Transport: "acp-v1", Workspace: workspace, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
			}
			state.Instances[instanceID] = instance
			state.Allocations[allocation.ID] = allocation
			service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
		}

		registerInstance("inst-author", thread.ID, authorName, "busy")
		registerInstance("inst-peer", thread.ID, "peer", "busy")
		registerInstance("inst-verifier", thread.ID, verifierName, "idle")
		registerInstance("inst-rev-1", thread.ID, reviewerOneName, "idle")
		registerInstance("inst-rev-2", thread.ID, reviewerTwoName, "ready")
		registerInstance("inst-rev-alpha", thread.ID, reviewerAlphaName, "idle")
		registerInstance("inst-other-verifier", otherThread.ID, verifierName, "idle")

		authorTask := state.Tasks[authorTaskID]
		authorTask.Status = "running"
		authorTask.Assignment = &protocol.TaskAssignment{
			RunID: "run-author", InstanceID: "inst-author", AllocationID: "alloc-inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[authorTaskID] = authorTask
		state.Runs["run-author"] = protocol.Run{
			ID: "run-author", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-inst-author",
			NodeID: "node-1", Status: "running", CreatedAt: nowText, TaskID: &authorTaskID, Attempt: &attempt,
		}

		peerTask := state.Tasks[peerTaskID]
		peerTask.Status = "running"
		peerTask.Assignment = &protocol.TaskAssignment{
			RunID: "run-peer", InstanceID: "inst-peer", AllocationID: "alloc-inst-peer", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[peerTaskID] = peerTask
		state.Runs["run-peer"] = protocol.Run{
			ID: "run-peer", ThreadID: thread.ID, InstanceID: "inst-peer", AllocationID: "alloc-inst-peer",
			NodeID: "node-1", Status: "running", CreatedAt: nowText, TaskID: &peerTaskID, Attempt: &attempt,
		}
		return nil
	})
	require.NoError(t, err)

	// Non-delegating sibling run can nudge a peer task in the same thread and wake @verifier.
	authorCaller := CallerIdentity{
		Kind:        "run",
		RunID:       "run-author",
		TaskID:      authorTaskID,
		ThreadID:    thread.ID,
		InstanceID:  "inst-author",
		CanDelegate: false,
	}

	handoffResult, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "sibling-handoff-1",
		Kind:           "finding",
		Topic:          "parser-ready",
		Body:           "Parser AST landed; @verifier please audit and sync with peer.",
		NudgeTaskIDs:   []string{peerTaskID},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), handoffResult.Message.Sequence)
	assert.Equal(t, "main", handoffResult.Message.Channel)
	assert.Equal(t, []string{"@verifier"}, handoffResult.Message.Mentions)
	assert.Equal(t, []string{peerTaskID}, handoffResult.NudgedTaskIDs)
	assert.Equal(t, []string{"inst-verifier"}, handoffResult.WokenInstanceIDs)
	require.Len(t, handoffResult.WakeTaskIDs, 1)

	wakeTaskID := handoffResult.WakeTaskIDs[0]
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask, exists := state.Tasks[wakeTaskID]
		require.True(t, exists)
		assert.Equal(t, "ready", wakeTask.Status)
		assert.Equal(t, "inst-verifier", wakeTask.PlacementInstanceID)
		assert.Equal(t, "room-wake", wakeTask.Origin.Kind)
		assert.Contains(t, wakeTask.Instructions, "Room #1")
		assert.Contains(t, wakeTask.Instructions, "Channel: main")
		assert.Contains(t, wakeTask.Instructions, "Kind: finding")
		assert.Contains(t, wakeTask.Instructions, "@author")
		assert.Contains(t, wakeTask.Instructions, "read_room")
		assert.Contains(t, wakeTask.Instructions, "update_task")
		assert.Equal(t, int64(1), state.Instances["inst-author"].LastPostRoomSequence)
		return nil
	}))

	// Idempotent replay returns identical wake metadata without creating another wake task.
	replayedHandoff, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "sibling-handoff-1",
		Kind:           "finding",
		Topic:          "parser-ready",
		Body:           "Parser AST landed; @verifier please audit and sync with peer.",
		NudgeTaskIDs:   []string{peerTaskID},
	})
	require.NoError(t, err)
	assert.True(t, replayedHandoff.Replayed)
	assert.Equal(t, handoffResult.WokenInstanceIDs, replayedHandoff.WokenInstanceIDs)
	assert.Equal(t, handoffResult.WakeTaskIDs, replayedHandoff.WakeTaskIDs)

	// Prefix @reviewer wakes reviewer-1 and reviewer-2, excluding reviewer-alpha.
	prefixResult, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "prefix-wake-2",
		Kind:           "question",
		Body:           "Need two eyes from @reviewer on lexer edge cases.",
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"@reviewer"}, prefixResult.Message.Mentions)
	assert.Equal(t, []string{"inst-rev-1", "inst-rev-2"}, prefixResult.WokenInstanceIDs)
	assert.Len(t, prefixResult.WakeTaskIDs, 2)

	// Wake: false suppresses wake tasks even when handles are mentioned.
	wakeDisabled := false
	quietPost, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "quiet-mention-3",
		Kind:           "finding",
		Body:           "FYI @reviewer-alpha minor formatting cleanup.",
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"@reviewer-alpha"}, quietPost.Message.Mentions)
	assert.Empty(t, quietPost.WokenInstanceIDs)
	assert.Empty(t, quietPost.WakeTaskIDs)

	// Mentioning @shepherd (attached MCP session handle) or @coordinator rings urgent doorbell immediately.
	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "doorbell-mention-4",
		Kind:           "question",
		Body:           "@shepherd @coordinator should we merge the parser branch now?",
	})
	require.NoError(t, err)

	doorbellDeadline, cancelDoorbell := context.WithTimeout(t.Context(), 2*time.Second)
	_, rawDoorbell, err := coordinatorSocket.Read(doorbellDeadline)
	cancelDoorbell()
	require.NoError(t, err)
	var doorbellEnvelope protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(rawDoorbell, &doorbellEnvelope))
	require.Equal(t, "doorbell", doorbellEnvelope.Type)
	require.NotNil(t, doorbellEnvelope.Doorbell)
	assert.Equal(t, thread.ID, doorbellEnvelope.Doorbell.ThreadID)
	assert.True(t, doorbellEnvelope.Doorbell.Urgent)
	assert.Contains(t, doorbellEnvelope.Doorbell.Summary, "Room #4")
}

func TestRoomSubChannelsSubscriptionFilteringAndMainMentionRefusal(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{
		Title:  "Subchannel room thread",
		Attach: true,
	})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-channels",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "main-worker", Title: "Main Worker", Instructions: "Build"},
			{ClientTaskID: "qa-worker", Title: "QA Worker", Instructions: "Verify"},
		},
	})
	require.NoError(t, err)
	mainTaskID := submitted.ClientTaskMap["main-worker"]
	qaTaskID := submitted.ClientTaskMap["qa-worker"]

	nowText := service.nowUTC()
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		qaSubName := "qa-subscriber"
		plainIdleName := "plain-idle"
		state.Instances["inst-main"] = protocol.AgentInstance{
			ID: "inst-main", ThreadID: thread.ID, Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Instances["inst-qa"] = protocol.AgentInstance{
			ID:           "inst-qa",
			ThreadID:     thread.ID,
			RoomChannels: []string{"verification"},
			Status:       "busy",
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
			Lease:        protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Instances["inst-qa-idle"] = protocol.AgentInstance{
			ID:           "inst-qa-idle",
			ThreadID:     thread.ID,
			Purpose:      &protocol.InstancePurpose{Name: &qaSubName},
			RoomChannels: []string{"verification"},
			Status:       "idle",
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
			Lease:        protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Instances["inst-plain-idle"] = protocol.AgentInstance{
			ID:        "inst-plain-idle",
			ThreadID:  thread.ID,
			Purpose:   &protocol.InstancePurpose{Name: &plainIdleName},
			Status:    "idle",
			CreatedAt: nowText,
			UpdatedAt: nowText,
			Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}

		state.Runs["run-main"] = protocol.Run{
			ID: "run-main", ThreadID: thread.ID, InstanceID: "inst-main", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &mainTaskID,
		}
		state.Runs["run-qa"] = protocol.Run{
			ID: "run-qa", ThreadID: thread.ID, InstanceID: "inst-qa", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &qaTaskID,
		}
		mainTask := state.Tasks[mainTaskID]
		mainTask.Status = "running"
		state.Tasks[mainTaskID] = mainTask

		qaTask := state.Tasks[qaTaskID]
		qaTask.Status = "running"
		state.Tasks[qaTaskID] = qaTask
		return nil
	})
	require.NoError(t, err)

	mainCaller := CallerIdentity{Kind: "run", RunID: "run-main", TaskID: mainTaskID, ThreadID: thread.ID, InstanceID: "inst-main"}
	qaCaller := CallerIdentity{Kind: "run", RunID: "run-qa", TaskID: qaTaskID, ThreadID: thread.ID, InstanceID: "inst-qa"}

	// Refuse @#main in Body and Mentions, and refuse invalid channel names.
	_, err = service.PostRoomMessage(mainCaller, PostRoomMessageInput{
		IdempotencyKey: "reject-main-channel-mention",
		Kind:           "guidance",
		Body:           "Do not allow @#main",
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.PostRoomMessage(mainCaller, PostRoomMessageInput{
		IdempotencyKey: "reject-explicit-main-mention",
		Kind:           "guidance",
		Body:           "Normal body",
		Mentions:       []string{"@#main"},
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.PostRoomMessage(mainCaller, PostRoomMessageInput{
		IdempotencyKey: "reject-invalid-channel",
		Channel:        "invalid.channel",
		Kind:           "finding",
		Body:           "Invalid channel characters",
	})
	assertOperationErrorCode(t, err, "invalid_request")

	_, err = service.ReadRoom(mainCaller, ReadRoomInput{Channel: "invalid.channel"})
	assertOperationErrorCode(t, err, "invalid_request")

	// Post #1 on main (nudging mainTaskID), #2 on verification waking @#verification, and #3 on telemetry.
	postMain, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "ch-main-1",
		Kind:           "contract",
		Body:           "Main contract v1",
		NudgeTaskIDs:   []string{mainTaskID},
	})
	require.NoError(t, err)
	assert.Equal(t, "main", postMain.Message.Channel)

	postVerification, err := service.PostRoomMessage(mainCaller, PostRoomMessageInput{
		IdempotencyKey: "ch-verify-2",
		Channel:        "Verification",
		Kind:           "question",
		Body:           "@#verification please run integration suite",
	})
	require.NoError(t, err)
	assert.Equal(t, "verification", postVerification.Message.Channel)
	assert.Equal(t, []string{"@#verification"}, postVerification.Message.Mentions)
	assert.Equal(t, []string{"inst-qa-idle"}, postVerification.WokenInstanceIDs)

	postTelemetry, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "ch-telemetry-3",
		Channel:        "telemetry",
		Kind:           "finding",
		Body:           "p99 latency is 4ms",
	})
	require.NoError(t, err)
	assert.Equal(t, "telemetry", postTelemetry.Message.Channel)

	// Narrow sub-channel read on mainCaller must NOT clear unread main nudge (#1).
	telemetryRead, err := service.ReadRoom(mainCaller, ReadRoomInput{Channel: "telemetry"})
	require.NoError(t, err)
	require.Len(t, telemetryRead.Messages, 1)
	assert.Equal(t, int64(3), telemetryRead.Messages[0].Sequence)
	assert.True(t, telemetryRead.UnreadNudge)
	assert.Equal(t, int64(0), telemetryRead.LastReadSequence)

	// Default ReadRoom ("") on mainCaller reads "main" only (unsubscribed to verification/telemetry) and clears nudge.
	mainDefaultRead, err := service.ReadRoom(mainCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, mainDefaultRead.Messages, 1)
	assert.Equal(t, int64(1), mainDefaultRead.Messages[0].Sequence)
	assert.False(t, mainDefaultRead.UnreadNudge)
	assert.Equal(t, int64(3), mainDefaultRead.LastReadSequence)

	// Default ReadRoom ("") on qaCaller (subscribed to "verification") reads "main" + "verification".
	qaDefaultRead, err := service.ReadRoom(qaCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, qaDefaultRead.Messages, 2)
	assert.Equal(t, int64(1), qaDefaultRead.Messages[0].Sequence)
	assert.Equal(t, int64(2), qaDefaultRead.Messages[1].Sequence)

	// Wildcard ReadRoom ("*") reads all channels.
	wildcardRead, err := service.ReadRoom(mainCaller, ReadRoomInput{Channel: "*"})
	require.NoError(t, err)
	require.Len(t, wildcardRead.Messages, 3)
}

func TestRoomSubChannelNonRunReadsAndCursorPreservation(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{
		Title:  "Subchannel non-run and cursor preservation",
		Attach: true,
	})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "cursor-subchannels",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "qa-worker", Title: "QA Worker", Instructions: "Verify"},
			{ClientTaskID: "author-worker", Title: "Author Worker", Instructions: "Author"},
		},
	})
	require.NoError(t, err)
	qaTaskID := submitted.ClientTaskMap["qa-worker"]
	authorTaskID := submitted.ClientTaskMap["author-worker"]

	nowText := service.nowUTC()
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-qa"] = protocol.AgentInstance{
			ID:           "inst-qa",
			ThreadID:     thread.ID,
			RoomChannels: []string{"verification"},
			Status:       "busy",
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
			Lease:        protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID:        "inst-author",
			ThreadID:  thread.ID,
			Status:    "busy",
			CreatedAt: nowText,
			UpdatedAt: nowText,
			Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Runs["run-qa"] = protocol.Run{
			ID: "run-qa", ThreadID: thread.ID, InstanceID: "inst-qa", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &qaTaskID,
		}
		state.Runs["run-author"] = protocol.Run{
			ID: "run-author", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", CreatedAt: nowText, TaskID: &authorTaskID,
		}
		qaTask := state.Tasks[qaTaskID]
		qaTask.Status = "running"
		state.Tasks[qaTaskID] = qaTask

		authorTask := state.Tasks[authorTaskID]
		authorTask.Status = "running"
		state.Tasks[authorTaskID] = authorTask
		return nil
	})
	require.NoError(t, err)

	qaCaller := CallerIdentity{Kind: "run", RunID: "run-qa", TaskID: qaTaskID, ThreadID: thread.ID, InstanceID: "inst-qa"}
	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author", TaskID: authorTaskID, ThreadID: thread.ID, InstanceID: "inst-author"}

	// Post #1 on "verification", #2 on "main" (nudging qaTaskID), and #3 on "telemetry" (from worker, unread by coordinator).
	wakeDisabled := false
	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "post-verif-1",
		Channel:        "verification",
		Kind:           "finding",
		Body:           "Regression suite output ready",
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "post-main-2",
		Channel:        "main",
		Kind:           "contract",
		Body:           "Updated API contract on main",
		NudgeTaskIDs:   []string{qaTaskID},
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "post-telemetry-3",
		Channel:        "telemetry",
		Kind:           "finding",
		Body:           "Benchmark p95 = 2.1ms",
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)

	// 1. Operator GET /api/threads/{id}/room (default Channel: "") returns all messages across all sub-channels.
	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	getRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, httpServer.URL+"/api/threads/"+thread.ID+"/room", nil)
	require.NoError(t, err)
	getRequest.Header.Set("Authorization", "Bearer master-secret-token")
	getResponse, err := http.DefaultClient.Do(getRequest)
	require.NoError(t, err)
	defer getResponse.Body.Close()
	require.Equal(t, http.StatusOK, getResponse.StatusCode)

	var roomHTTPPayload ReadRoomResult
	require.NoError(t, json.NewDecoder(getResponse.Body).Decode(&roomHTTPPayload))
	require.Len(t, roomHTTPPayload.Messages, 3)
	assert.Equal(t, "verification", roomHTTPPayload.Messages[0].Channel)
	assert.Equal(t, "main", roomHTTPPayload.Messages[1].Channel)
	assert.Equal(t, "telemetry", roomHTTPPayload.Messages[2].Channel)

	// 2. Subscribed instance ("inst-qa" with RoomChannels: ["verification"]) reading explicit Channel: "main" or Kinds-filtered
	// preserves instance.LastReadRoomSequence == 0 so unread #1 on "verification" is not skipped, while clearing task nudge.
	qaMainOnlyRead, err := service.ReadRoom(qaCaller, ReadRoomInput{Channel: "main"})
	require.NoError(t, err)
	require.Len(t, qaMainOnlyRead.Messages, 1)
	assert.Equal(t, int64(2), qaMainOnlyRead.Messages[0].Sequence)
	assert.False(t, qaMainOnlyRead.UnreadNudge)
	assert.Equal(t, int64(3), qaMainOnlyRead.LastReadSequence)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(0), state.Instances["inst-qa"].LastReadRoomSequence)
		assert.Equal(t, int64(3), state.Tasks[qaTaskID].LastReadRoomSequence)
		return nil
	}))

	qaKindsFilteredRead, err := service.ReadRoom(qaCaller, ReadRoomInput{Kinds: []string{"contract"}})
	require.NoError(t, err)
	require.Len(t, qaKindsFilteredRead.Messages, 1)
	assert.Equal(t, int64(2), qaKindsFilteredRead.Messages[0].Sequence)
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(0), state.Instances["inst-qa"].LastReadRoomSequence)
		return nil
	}))

	// Default ReadRoom (Channel: "", no Kinds filter) on qaCaller reads "verification" (#1) + "main" (#2) and advances instance cursor.
	qaSubscribedRead, err := service.ReadRoom(qaCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, qaSubscribedRead.Messages, 2)
	assert.Equal(t, int64(1), qaSubscribedRead.Messages[0].Sequence)
	assert.Equal(t, int64(2), qaSubscribedRead.Messages[1].Sequence)
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(3), state.Instances["inst-qa"].LastReadRoomSequence)
		return nil
	}))

	// 3. Coordinator explicit single-channel read (Channel: "main") does not advance attachment cursor past unread sub-channels,
	// whereas default ReadRoom (Channel: "") returns all sub-channels and advances attachment cursor cleanly.
	coordMainOnlyRead, err := service.ReadRoom(coordinatorCaller, ReadRoomInput{
		ThreadID: thread.ID,
		Channel:  "main",
	})
	require.NoError(t, err)
	require.Len(t, coordMainOnlyRead.Messages, 1)
	assert.Equal(t, int64(2), coordMainOnlyRead.Messages[0].Sequence)
	assert.Equal(t, int64(0), coordMainOnlyRead.LastReadSequence)

	// Settle runs/tasks to verify unread_by_coordinator is still detected before coordinator reads all channels, and cleared after.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		for _, instanceID := range []string{"inst-qa", "inst-author"} {
			instance := state.Instances[instanceID]
			instance.Status = "idle"
			state.Instances[instanceID] = instance
		}
		for _, runID := range []string{"run-qa", "run-author"} {
			run := state.Runs[runID]
			run.Status = "completed"
			state.Runs[runID] = run
		}
		for _, taskID := range []string{qaTaskID, authorTaskID} {
			task := state.Tasks[taskID]
			task.Status = "completed"
			state.Tasks[taskID] = task
		}
		return nil
	})
	require.NoError(t, err)

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		attachment, attached := state.ActiveAttachmentForThread(thread.ID)
		require.True(t, attached)
		if events := state.ThreadEvents[thread.ID]; len(events) > 0 {
			attachment.AcknowledgedSeq = events[len(events)-1].Sequence
		}
		state.Attachments[attachment.ID] = attachment
		return nil
	})
	require.NoError(t, err)

	detailBeforeDefaultRead, err := service.GetThreadDetail(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, detailBeforeDefaultRead.Stall)
	assert.True(t, detailBeforeDefaultRead.Stall.Stalled)
	assert.Contains(t, detailBeforeDefaultRead.Stall.Reasons, "unread_by_coordinator")

	coordDefaultRead, err := service.ReadRoom(coordinatorCaller, ReadRoomInput{ThreadID: thread.ID})
	require.NoError(t, err)
	require.Len(t, coordDefaultRead.Messages, 3)
	assert.Equal(t, "verification", coordDefaultRead.Messages[0].Channel)
	assert.Equal(t, "main", coordDefaultRead.Messages[1].Channel)
	assert.Equal(t, "telemetry", coordDefaultRead.Messages[2].Channel)
	assert.Equal(t, int64(3), coordDefaultRead.LastReadSequence)

	detailAfterDefaultRead, err := service.GetThreadDetail(thread.ID)
	require.NoError(t, err)
	assert.Nil(t, detailAfterDefaultRead.Stall)
}
