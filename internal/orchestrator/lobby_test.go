package orchestrator

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestLobbyStartupCreationAndIdempotentRestart(t *testing.T) {
	modes := []struct {
		name string
		mode ServiceMode
	}{
		{name: "orchestrator mode", mode: ServiceModeOrchestrator},
		{name: "relay mode", mode: ServiceModeRelay},
	}

	for _, testCase := range modes {
		t.Run(testCase.name, func(t *testing.T) {
			dataDirectory := filepath.Join(t.TempDir(), "hub")
			openedStore, err := store.Open(dataDirectory)
			require.NoError(t, err)

			fixedNow := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
			service, err := NewService(ServiceOptions{
				Mode:  testCase.mode,
				Store: openedStore,
				Token: "lobby-secret",
				Now:   func() time.Time { return fixedNow },
			})
			require.NoError(t, err)

			server := httptest.NewServer(service.Handler())

			roomRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/threads/lobby/room", nil)
			require.NoError(t, err)
			roomRequest.Header.Set("Authorization", "Bearer lobby-secret")
			roomResponse, err := http.DefaultClient.Do(roomRequest)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, roomResponse.StatusCode)
			var initialRoom ReadRoomResult
			require.NoError(t, json.NewDecoder(roomResponse.Body).Decode(&initialRoom))
			require.NoError(t, roomResponse.Body.Close())

			assert.Equal(t, protocol.LobbyThreadID, initialRoom.ThreadID)
			assert.Equal(t, int64(0), initialRoom.HeadSequence)
			assert.Equal(t, int64(0), initialRoom.Room.HeadSequence)
			assert.Empty(t, initialRoom.Messages)

			var initialLobbyThread protocol.Thread
			require.NoError(t, openedStore.Read(func(state *store.State) error {
				thread, exists := state.Threads[protocol.LobbyThreadID]
				require.True(t, exists)
				initialLobbyThread = thread
				head, hasHead := state.RoomHeads[protocol.LobbyThreadID]
				require.True(t, hasHead)
				assert.Equal(t, protocol.LobbyThreadID, head.ThreadID)
				assert.Equal(t, int64(0), head.HeadSequence)
				return nil
			}))
			assert.Equal(t, protocol.LobbyThreadID, initialLobbyThread.ID)
			assert.Equal(t, "Lobby", initialLobbyThread.Title)
			assert.Equal(t, "open", initialLobbyThread.Status)
			assert.Empty(t, initialLobbyThread.Labels)

			threadsRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/threads", nil)
			require.NoError(t, err)
			threadsRequest.Header.Set("Authorization", "Bearer lobby-secret")
			threadsResponse, err := http.DefaultClient.Do(threadsRequest)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, threadsResponse.StatusCode)
			var listedPayload struct {
				Threads []protocol.Thread `json:"threads"`
			}
			require.NoError(t, json.NewDecoder(threadsResponse.Body).Decode(&listedPayload))
			require.NoError(t, threadsResponse.Body.Close())
			assert.Empty(t, listedPayload.Threads)

			if testCase.mode == ServiceModeOrchestrator {
				status, statusErr := service.GetStatus()
				require.NoError(t, statusErr)
				assert.Equal(t, 0, status.OpenThreads)
			}

			postBody := []byte(`{"idempotencyKey":"http-lobby-1","kind":"finding","body":"Hello lobby over HTTP"}`)
			postRequest, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/api/threads/lobby/room/messages", bytes.NewReader(postBody))
			require.NoError(t, err)
			postRequest.Header.Set("Authorization", "Bearer lobby-secret")
			postRequest.Header.Set("Content-Type", "application/json")
			postResponse, err := http.DefaultClient.Do(postRequest)
			require.NoError(t, err)
			require.Equal(t, http.StatusCreated, postResponse.StatusCode)
			var postedResult PostRoomMessageResult
			require.NoError(t, json.NewDecoder(postResponse.Body).Decode(&postedResult))
			require.NoError(t, postResponse.Body.Close())
			assert.Equal(t, protocol.LobbyThreadID, postedResult.ThreadID)
			assert.Equal(t, int64(1), postedResult.Message.Sequence)

			waitRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/threads/lobby/room/wait?after=0&timeoutMs=500", nil)
			require.NoError(t, err)
			waitRequest.Header.Set("Authorization", "Bearer lobby-secret")
			waitResponse, err := http.DefaultClient.Do(waitRequest)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, waitResponse.StatusCode)
			var waitResult WaitRoomResult
			require.NoError(t, json.NewDecoder(waitResponse.Body).Decode(&waitResult))
			require.NoError(t, waitResponse.Body.Close())
			require.Len(t, waitResult.Messages, 1)
			assert.Equal(t, "Hello lobby over HTTP", waitResult.Messages[0].Body)

			server.Close()
			service.Close()
			require.NoError(t, openedStore.Close())

			reopenedStore, err := store.Open(dataDirectory)
			require.NoError(t, err)
			defer reopenedStore.Close()

			laterNow := fixedNow.Add(10 * time.Minute)
			restartedService, err := NewService(ServiceOptions{
				Mode:  testCase.mode,
				Store: reopenedStore,
				Token: "lobby-secret",
				Now:   func() time.Time { return laterNow },
			})
			require.NoError(t, err)
			defer restartedService.Close()

			require.NoError(t, reopenedStore.Read(func(state *store.State) error {
				assert.Len(t, state.Threads, 1)
				restartedLobby, exists := state.Threads[protocol.LobbyThreadID]
				require.True(t, exists)
				assert.Equal(t, initialLobbyThread.CreatedAt, restartedLobby.CreatedAt)
				assert.Equal(t, int64(1), state.RoomHeads[protocol.LobbyThreadID].HeadSequence)
				return nil
			}))

			afterRestartRoom, err := restartedService.ReadRoom(CallerIdentity{Kind: "operator", OperatorID: "cli"}, ReadRoomInput{
				ThreadID: protocol.LobbyThreadID,
			})
			require.NoError(t, err)
			assert.Equal(t, int64(1), afterRestartRoom.HeadSequence)
			require.Len(t, afterRestartRoom.Messages, 1)
			assert.Equal(t, "Hello lobby over HTTP", afterRestartRoom.Messages[0].Body)
		})
	}
}

func TestLobbyMigrationOnExistingPersistedStore(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "existing")
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)

	nowText := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
		state.Threads["thread-legacy"] = protocol.Thread{
			ID:        "thread-legacy",
			Title:     "Legacy work",
			Status:    "open",
			CreatedAt: nowText,
			UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, openedStore.Close())

	reopenedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	defer reopenedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: reopenedStore,
		Token: "secret",
	})
	require.NoError(t, err)
	defer service.Close()

	threads, err := service.ListThreads(ListThreadsInput{})
	require.NoError(t, err)
	require.Len(t, threads, 1)
	assert.Equal(t, "thread-legacy", threads[0].ID)

	lobbyRoom, err := service.ReadRoom(CallerIdentity{Kind: "operator", OperatorID: "cli"}, ReadRoomInput{
		ThreadID: protocol.LobbyThreadID,
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.LobbyThreadID, lobbyRoom.ThreadID)
	assert.Equal(t, int64(0), lobbyRoom.HeadSequence)
}

func TestLobbyTwoUnattachedSessionsPostAndRead(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeRelay,
		Store: openedStore,
		Token: "relay-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	alphaCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-alpha",
		SessionID: "session-alpha",
	}
	betaCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-beta",
		SessionID: "session-beta",
	}

	_, err = service.ExecuteOrchestratorTool(t.Context(), alphaCaller, "post_room_message", json.RawMessage(`{
		"threadId": "lobby",
		"idempotencyKey": "alpha-lobby-1",
		"kind": "question",
		"body": "Anyone working on auth?"
	}`))
	require.NoError(t, err)

	betaReadRaw, err := service.ExecuteOrchestratorTool(t.Context(), betaCaller, "read_room", json.RawMessage(`{"threadId":"lobby"}`))
	require.NoError(t, err)
	var betaRead ReadRoomResult
	require.NoError(t, json.Unmarshal(betaReadRaw, &betaRead))
	require.Len(t, betaRead.Messages, 1)
	assert.Equal(t, "Anyone working on auth?", betaRead.Messages[0].Body)
	assert.Equal(t, int64(0), betaRead.LastReadSequence)

	_, err = service.ExecuteOrchestratorTool(t.Context(), betaCaller, "post_room_message", json.RawMessage(`{
		"threadId": "lobby",
		"idempotencyKey": "beta-lobby-1",
		"kind": "answer",
		"body": "Yes, on branch feat-auth."
	}`))
	require.NoError(t, err)

	alphaReadRaw, err := service.ExecuteOrchestratorTool(t.Context(), alphaCaller, "read_room", json.RawMessage(`{"threadId":"lobby"}`))
	require.NoError(t, err)
	var alphaRead ReadRoomResult
	require.NoError(t, json.Unmarshal(alphaReadRaw, &alphaRead))
	require.Len(t, alphaRead.Messages, 2)
	assert.Equal(t, "Yes, on branch feat-auth.", alphaRead.Messages[1].Body)
	assert.Equal(t, int64(0), alphaRead.LastReadSequence)

	listedRaw, err := service.ExecuteOrchestratorTool(t.Context(), alphaCaller, "list_threads", json.RawMessage(`{}`))
	require.NoError(t, err)
	var listed struct {
		Threads []protocol.Thread `json:"threads"`
	}
	require.NoError(t, json.Unmarshal(listedRaw, &listed))
	assert.Empty(t, listed.Threads)
}

func TestLobbyResidentInstanceVsPlainTaskRun(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: openedStore,
		Token: "master-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-main", SessionID: "sess-main"}
	workThread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Work thread"})
	require.NoError(t, err)
	otherThread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Other thread"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	residentTaskID := "task-resident"
	autoTaskID := "task-auto"
	plainTaskID := "task-plain"
	danglingTaskID := "task-dangling"
	releasedTaskID := "task-released"

	_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
		for _, taskID := range []string{residentTaskID, autoTaskID, plainTaskID, danglingTaskID, releasedTaskID} {
			state.Tasks[taskID] = protocol.Task{
				ID:           taskID,
				ThreadID:     workThread.ID,
				Title:        "Task " + taskID,
				Instructions: "Work",
				Status:       "running",
				MaxAttempts:  3,
				CreatedAt:    nowText,
				UpdatedAt:    nowText,
			}
		}
		state.Instances["inst-resident"] = protocol.AgentInstance{
			ID:          "inst-resident",
			ThreadID:    workThread.ID,
			Handle:      "builder",
			Status:      "busy",
			AutoManaged: false,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		state.Instances["inst-auto"] = protocol.AgentInstance{
			ID:          "inst-auto",
			ThreadID:    workThread.ID,
			Handle:      "ephemeral",
			Status:      "busy",
			AutoManaged: true,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		state.Instances["inst-released"] = protocol.AgentInstance{
			ID:          "inst-released",
			ThreadID:    workThread.ID,
			Handle:      "retired",
			Status:      "released",
			AutoManaged: false,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		state.Runs["run-resident"] = protocol.Run{
			ID: "run-resident", ThreadID: workThread.ID, InstanceID: "inst-resident",
			TaskID: &residentTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		state.Runs["run-auto"] = protocol.Run{
			ID: "run-auto", ThreadID: workThread.ID, InstanceID: "inst-auto",
			TaskID: &autoTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		state.Runs["run-plain"] = protocol.Run{
			ID: "run-plain", ThreadID: workThread.ID,
			TaskID: &plainTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		state.Runs["run-dangling"] = protocol.Run{
			ID: "run-dangling", ThreadID: workThread.ID, InstanceID: "inst-missing",
			TaskID: &danglingTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		state.Runs["run-released"] = protocol.Run{
			ID: "run-released", ThreadID: workThread.ID, InstanceID: "inst-released",
			TaskID: &releasedTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "seed-lobby",
		Kind:           "finding",
		Body:           "Lobby welcome message",
	})
	require.NoError(t, err)
	_, err = service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
		ThreadID:       workThread.ID,
		IdempotencyKey: "seed-work",
		Kind:           "finding",
		Body:           "Own thread message",
	})
	require.NoError(t, err)

	testCases := []struct {
		name         string
		caller       CallerIdentity
		targetThread string
		expectAllow  bool
	}{
		{
			name: "resident instance with explicit InstanceID accesses lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-resident", TaskID: residentTaskID,
				ThreadID: workThread.ID, InstanceID: "inst-resident",
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  true,
		},
		{
			name: "resident instance resolved via run record accesses lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-resident", TaskID: residentTaskID,
				ThreadID: workThread.ID,
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  true,
		},
		{
			name: "resident instance cannot access unrelated work thread",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-resident", TaskID: residentTaskID,
				ThreadID: workThread.ID, InstanceID: "inst-resident",
			},
			targetThread: otherThread.ID,
			expectAllow:  false,
		},
		{
			name: "plain dispatched run on auto-managed instance forbidden from lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-auto", TaskID: autoTaskID,
				ThreadID: workThread.ID, InstanceID: "inst-auto",
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  false,
		},
		{
			name: "plain run without instance forbidden from lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-plain", TaskID: plainTaskID,
				ThreadID: workThread.ID,
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  false,
		},
		{
			name: "run with missing instance record forbidden from lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-dangling", TaskID: danglingTaskID,
				ThreadID: workThread.ID, InstanceID: "inst-missing",
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  false,
		},
		{
			name: "released resident instance forbidden from lobby",
			caller: CallerIdentity{
				Kind: "run", RunID: "run-released", TaskID: releasedTaskID,
				ThreadID: workThread.ID, InstanceID: "inst-released",
			},
			targetThread: protocol.LobbyThreadID,
			expectAllow:  false,
		},
	}

	for index, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			readResult, readErr := service.ReadRoom(testCase.caller, ReadRoomInput{ThreadID: testCase.targetThread})
			postResult, postErr := service.PostRoomMessage(testCase.caller, PostRoomMessageInput{
				ThreadID:       testCase.targetThread,
				IdempotencyKey: "run-lobby-post-" + string(rune('a'+index)),
				Kind:           "finding",
				Body:           "Message from " + testCase.name,
			})

			if !testCase.expectAllow {
				assertOperationErrorCode(t, readErr, "forbidden")
				assert.Contains(t, readErr.Error(), "worker run cannot read another thread's room")
				assertOperationErrorCode(t, postErr, "forbidden")
				assert.Contains(t, postErr.Error(), "worker run cannot post to another thread's room")
				return
			}

			require.NoError(t, readErr)
			assert.Equal(t, protocol.LobbyThreadID, readResult.ThreadID)
			assert.NotEmpty(t, readResult.Messages)

			require.NoError(t, postErr)
			assert.Equal(t, protocol.LobbyThreadID, postResult.ThreadID)
			assert.Equal(t, "inst-resident", postResult.Message.Author.InstanceID)
		})
	}

	// Verify lobby reads/posts did not advance the resident's own-thread cursors or delivered sequences,
	// and omitting threadId still resolves to the resident's own thread.
	residentCaller := CallerIdentity{
		Kind: "run", RunID: "run-resident", TaskID: residentTaskID,
		ThreadID: workThread.ID, InstanceID: "inst-resident",
	}
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(0), state.Instances["inst-resident"].LastReadRoomSequence)
		assert.Equal(t, int64(0), state.Instances["inst-resident"].LastPostRoomSequence)
		assert.Equal(t, int64(0), state.Tasks[residentTaskID].LastReadRoomSequence)
		assert.Empty(t, state.Runs["run-resident"].DeliveredRoomSequences)
		return nil
	}))

	ownRead, err := service.ReadRoom(residentCaller, ReadRoomInput{})
	require.NoError(t, err)
	assert.Equal(t, workThread.ID, ownRead.ThreadID)
	require.Len(t, ownRead.Messages, 1)
	assert.Equal(t, "Own thread message", ownRead.Messages[0].Body)

	ownPost, err := service.PostRoomMessage(residentCaller, PostRoomMessageInput{
		IdempotencyKey: "own-thread-post",
		Kind:           "finding",
		Body:           "Resident post to own thread",
	})
	require.NoError(t, err)
	assert.Equal(t, workThread.ID, ownPost.ThreadID)
}

func TestLobbyRejectedOperationsLeaveStateUnchanged(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: openedStore,
		Token: "master-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-1", SessionID: "sess-1"}

	// Seed a lobby message so nudge_room cannot merely fail due to an empty room.
	_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "seed-before-rejects",
		Kind:           "finding",
		Body:           "Existing lobby entry",
	})
	require.NoError(t, err)

	var lobbyBefore protocol.Thread
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		lobbyBefore = state.Threads[protocol.LobbyThreadID]
		return nil
	}))

	newTitle := "Renamed Lobby"
	resolvedStatus := "resolved"

	testCases := []struct {
		name   string
		invoke func() error
	}{
		{
			name: "submit_tasks rejected via service",
			invoke: func() error {
				_, callErr := service.SubmitTasks(orchestratorCaller, SubmitTasksInput{
					ThreadID:       protocol.LobbyThreadID,
					IdempotencyKey: "sub-lobby-1",
					Tasks: []SubmittedTaskSpec{
						{Title: "Disallowed", Instructions: "Never run in lobby"},
					},
				})
				return callErr
			},
		},
		{
			name: "attach_thread rejected via service",
			invoke: func() error {
				_, _, callErr := service.AttachThread(orchestratorCaller, AttachThreadInput{
					ThreadID: protocol.LobbyThreadID,
				})
				return callErr
			},
		},
		{
			name: "update_thread rejected via service",
			invoke: func() error {
				_, callErr := service.UpdateThread(operatorCaller, UpdateThreadInput{
					ThreadID:       protocol.LobbyThreadID,
					IdempotencyKey: "upd-lobby-1",
					Title:          &newTitle,
					Status:         &resolvedStatus,
					SetLabels:      map[string]string{"env": "prod"},
				})
				return callErr
			},
		},
		{
			name: "nudge_room rejected via service",
			invoke: func() error {
				_, callErr := service.NudgeRoom(orchestratorCaller, NudgeRoomInput{
					ThreadID:       protocol.LobbyThreadID,
					IdempotencyKey: "nudge-lobby-1",
				})
				return callErr
			},
		},
		{
			name: "claim_task rejected via service",
			invoke: func() error {
				_, callErr := service.ClaimTask(t.Context(), orchestratorCaller, ClaimTaskInput{
					ThreadID: protocol.LobbyThreadID,
				})
				return callErr
			},
		},
		{
			name: "spawn_instance rejected via service",
			invoke: func() error {
				_, callErr := service.SpawnInstance(orchestratorCaller, SpawnInstanceInput{
					ThreadID:       protocol.LobbyThreadID,
					IdempotencyKey: "spawn-lobby-1",
					InitialTask: &protocol.InstanceInitialTask{
						Title:        "Disallowed lobby task",
						Instructions: "Never create tasks in lobby",
					},
				})
				return callErr
			},
		},
		{
			name: "submit_tasks rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "submit_tasks", json.RawMessage(`{
					"threadId": "lobby",
					"idempotencyKey": "mcp-sub-lobby",
					"tasks": [{"title": "Disallowed", "instructions": "No"}]
				}`))
				return callErr
			},
		},
		{
			name: "attach_thread rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "attach_thread", json.RawMessage(`{"threadId":"lobby"}`))
				return callErr
			},
		},
		{
			name: "update_thread rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "update_thread", json.RawMessage(`{"threadId":"lobby","status":"resolved"}`))
				return callErr
			},
		},
		{
			name: "nudge_room rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "nudge_room", json.RawMessage(`{"threadId":"lobby","idempotencyKey":"mcp-nudge"}`))
				return callErr
			},
		},
		{
			name: "claim_task rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "claim_task", json.RawMessage(`{"threadId":"lobby"}`))
				return callErr
			},
		},
		{
			name: "spawn_instance rejected via MCP tool",
			invoke: func() error {
				_, callErr := service.ExecuteOrchestratorTool(t.Context(), orchestratorCaller, "spawn_instance", json.RawMessage(`{
					"threadId": "lobby",
					"idempotencyKey": "mcp-spawn-lobby",
					"initialTask": {"title": "Disallowed", "instructions": "No"}
				}`))
				return callErr
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assertOperationErrorCode(t, testCase.invoke(), "invalid_request")
		})
	}

	// Verify HTTP endpoints also reject lobby mutations with HTTP 400.
	server := httptest.NewServer(service.Handler())
	defer server.Close()

	httpCases := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "PATCH /api/threads/lobby", method: http.MethodPatch, path: "/api/threads/lobby", body: `{"status":"resolved"}`},
		{name: "POST /api/threads/lobby/tasks", method: http.MethodPost, path: "/api/threads/lobby/tasks", body: `{"idempotencyKey":"http-sub","tasks":[{"title":"Bad","instructions":"No"}]}`},
		{name: "POST /api/threads/lobby/room/nudge", method: http.MethodPost, path: "/api/threads/lobby/room/nudge", body: `{"idempotencyKey":"http-nudge"}`},
		{name: "POST /api/threads/lobby/tasks/claim", method: http.MethodPost, path: "/api/threads/lobby/tasks/claim", body: `{}`},
		{name: "POST /api/tasks/claim with lobby threadId", method: http.MethodPost, path: "/api/tasks/claim", body: `{"threadId":"lobby"}`},
	}
	for _, httpCase := range httpCases {
		t.Run(httpCase.name, func(t *testing.T) {
			request, reqErr := http.NewRequestWithContext(t.Context(), httpCase.method, server.URL+httpCase.path, bytes.NewBufferString(httpCase.body))
			require.NoError(t, reqErr)
			request.Header.Set("Authorization", "Bearer master-secret")
			request.Header.Set("Content-Type", "application/json")
			response, doErr := http.DefaultClient.Do(request)
			require.NoError(t, doErr)
			assert.Equal(t, http.StatusBadRequest, response.StatusCode)
			require.NoError(t, response.Body.Close())
		})
	}

	// Verify state is completely unchanged by all rejected operations.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, lobbyBefore, state.Threads[protocol.LobbyThreadID])
		assert.Empty(t, state.Tasks)
		assert.Empty(t, state.Instances)
		assert.Empty(t, state.Allocations)
		assert.Empty(t, state.InstanceReceipts)
		assert.Empty(t, state.Attachments)
		assert.Empty(t, state.RoomNudgeReceipts)
		assert.Empty(t, state.TaskSubmissions)
		assert.Empty(t, state.TaskUpdates)
		return nil
	}))
}

func TestLobbyScopedAccessGrants(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:  ServiceModeOrchestrator,
		Store: openedStore,
		Token: "master-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	adminCaller := CallerIdentity{Kind: "operator", OperatorID: "admin"}
	workThread, _, err := service.CreateThread(adminCaller, CreateThreadInput{Title: "Scoped work"})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(adminCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "seed-backend",
		Channel:        "backend",
		Kind:           "finding",
		Body:           "Backend note",
	})
	require.NoError(t, err)

	testCases := []struct {
		name               string
		scope              protocol.AccessGrantScope
		channel            string
		expectReadAllowed  bool
		expectPostAllowed  bool
		expectedReadStatus int
	}{
		{
			name: "thread-scoped grant omitting lobby is denied",
			scope: protocol.AccessGrantScope{
				ThreadIDs:  []string{workThread.ID},
				Operations: []string{protocol.AccessOpRead, protocol.AccessOpPost},
			},
			channel:            "backend",
			expectReadAllowed:  false,
			expectPostAllowed:  false,
			expectedReadStatus: http.StatusForbidden,
		},
		{
			name: "grant allowing lobby and backend channel succeeds on backend",
			scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{protocol.LobbyThreadID},
				RoomChannels: []string{"backend"},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost},
			},
			channel:            "backend",
			expectReadAllowed:  true,
			expectPostAllowed:  true,
			expectedReadStatus: http.StatusOK,
		},
		{
			name: "grant allowing lobby and backend channel denied on frontend",
			scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{protocol.LobbyThreadID},
				RoomChannels: []string{"backend"},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost},
			},
			channel:            "frontend",
			expectReadAllowed:  false,
			expectPostAllowed:  false,
			expectedReadStatus: http.StatusForbidden,
		},
		{
			name: "read-only lobby grant can read but cannot post",
			scope: protocol.AccessGrantScope{
				ThreadIDs:  []string{protocol.LobbyThreadID},
				Operations: []string{protocol.AccessOpRead},
			},
			channel:            "backend",
			expectReadAllowed:  true,
			expectPostAllowed:  false,
			expectedReadStatus: http.StatusOK,
		},
	}

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	for index, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			createdGrant, grantErr := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
				Label: testCase.name,
				Scope: testCase.scope,
			})
			require.NoError(t, grantErr)

			scopeCopy := createdGrant.Grant.Scope
			scopedCaller := CallerIdentity{
				Kind:      "orchestrator-client",
				ClientID:  "scoped-client",
				SessionID: "scoped-session",
				GrantID:   createdGrant.Grant.ID,
				Scope:     &scopeCopy,
			}

			readResult, readErr := service.ReadRoom(scopedCaller, ReadRoomInput{
				ThreadID: protocol.LobbyThreadID,
				Channel:  testCase.channel,
			})
			if testCase.expectReadAllowed {
				require.NoError(t, readErr)
				assert.Equal(t, protocol.LobbyThreadID, readResult.ThreadID)
			} else {
				assertOperationErrorCode(t, readErr, "forbidden")
			}

			_, postErr := service.PostRoomMessage(scopedCaller, PostRoomMessageInput{
				ThreadID:       protocol.LobbyThreadID,
				IdempotencyKey: "scoped-post-" + string(rune('a'+index)),
				Channel:        testCase.channel,
				Kind:           "finding",
				Body:           "Scoped post attempt",
			})
			if testCase.expectPostAllowed {
				require.NoError(t, postErr)
			} else {
				assertOperationErrorCode(t, postErr, "forbidden")
			}

			httpRequest, reqErr := http.NewRequestWithContext(
				t.Context(),
				http.MethodGet,
				server.URL+"/api/threads/lobby/room?channel="+testCase.channel,
				nil,
			)
			require.NoError(t, reqErr)
			httpRequest.Header.Set("Authorization", "Bearer "+createdGrant.Token)
			httpResponse, doErr := http.DefaultClient.Do(httpRequest)
			require.NoError(t, doErr)
			assert.Equal(t, testCase.expectedReadStatus, httpResponse.StatusCode)
			require.NoError(t, httpResponse.Body.Close())
		})
	}
}

func TestLobbyFailClosedContracts(t *testing.T) {
	t.Run("create_thread never produces lobby id and list_threads excludes lobby", func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "secret",
		})
		require.NoError(t, err)
		defer service.Close()

		caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-1", SessionID: "sess-1"}
		for _, title := range []string{"Lobby", "lobby", "LOBBY"} {
			created, _, createErr := service.CreateThread(caller, CreateThreadInput{Title: title})
			require.NoError(t, createErr)
			assert.False(t, protocol.IsLobbyThreadID(created.ID))
			assert.NotEqual(t, protocol.LobbyThreadID, created.ID)
		}

		listed, err := service.ListThreads(ListThreadsInput{})
		require.NoError(t, err)
		assert.Len(t, listed, 3)
		for _, thread := range listed {
			assert.False(t, protocol.IsLobbyThreadID(thread.ID))
		}
	})

	t.Run("missing lobby thread at read time returns not_found without implicit creation", func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "secret",
		})
		require.NoError(t, err)
		defer service.Close()

		// Simulate state corruption removing the lobby thread after startup.
		_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
			delete(state.Threads, protocol.LobbyThreadID)
			return nil
		})
		require.NoError(t, err)

		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
		_, readErr := service.ReadRoom(operatorCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
		assertOperationErrorCode(t, readErr, "not_found")

		server := httptest.NewServer(service.Handler())
		defer server.Close()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/threads/lobby/room", nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer secret")
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		assert.Equal(t, http.StatusNotFound, response.StatusCode)
		require.NoError(t, response.Body.Close())

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			_, exists := state.Threads[protocol.LobbyThreadID]
			assert.False(t, exists, "reading a missing lobby thread must not implicitly recreate it")
			return nil
		}))
	})

	t.Run("stall evaluation excludes lobby even with stall-like state", func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Mode:  ServiceModeOrchestrator,
			Store: openedStore,
			Token: "secret",
		})
		require.NoError(t, err)
		defer service.Close()

		now := time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)
		nowText := now.Format(time.RFC3339Nano)

		// Inject a blocked task and unread room message directly into state on lobby to verify
		// stall detection explicitly excludes the lobby thread regardless of state contents.
		_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
			state.Tasks["task-corrupt-lobby"] = protocol.Task{
				ID:            "task-corrupt-lobby",
				ThreadID:      protocol.LobbyThreadID,
				Title:         "Corrupt blocked task",
				Instructions:  "Should never trigger stall",
				Status:        "blocked",
				BlockerKind:   protocol.TaskBlockerKindNeedsInput,
				BlockerReason: "needs input",
				MaxAttempts:   3,
				CreatedAt:     nowText,
				UpdatedAt:     nowText,
			}
			state.Attachments["attach-corrupt-lobby"] = protocol.ThreadAttachment{
				ID:        "attach-corrupt-lobby",
				ThreadID:  protocol.LobbyThreadID,
				ClientID:  "orch-1",
				SessionID: "sess-1",
				Status:    "attached",
				CreatedAt: nowText,
				UpdatedAt: nowText,
			}
			state.RoomMessages[protocol.LobbyThreadID] = []protocol.RoomMessage{
				{
					Sequence:  1,
					ID:        "rmsg_lobby_1",
					ThreadID:  protocol.LobbyThreadID,
					CreatedAt: nowText,
					Author:    protocol.RoomAuthor{Kind: "operator", OperatorID: "cli"},
					Kind:      "question",
					Channel:   protocol.DefaultRoomChannel,
					Body:      "Anyone there?",
				},
			}
			head := state.RoomHeads[protocol.LobbyThreadID]
			head.HeadSequence = 1
			state.RoomHeads[protocol.LobbyThreadID] = head
			return nil
		})
		require.NoError(t, err)

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Nil(t, EvaluateThreadStall(state, protocol.LobbyThreadID, now))
			return nil
		}))

		report, emitted, err := service.CheckThreadStall(protocol.LobbyThreadID)
		require.NoError(t, err)
		assert.Nil(t, report)
		assert.False(t, emitted)

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			for _, event := range state.ThreadEvents[protocol.LobbyThreadID] {
				assert.NotEqual(t, "thread.stalled", event.Type)
			}
			return nil
		}))

		// Also verify claiming that corrupted lobby task by taskId fails closed with invalid_request.
		_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
			task := state.Tasks["task-corrupt-lobby"]
			task.Status = "ready"
			task.ExecutionMode = protocol.TaskExecutionModeClaimable
			state.Tasks[task.ID] = task
			return nil
		})
		require.NoError(t, err)

		_, claimErr := service.ClaimTask(t.Context(), CallerIdentity{Kind: "operator", OperatorID: "cli"}, ClaimTaskInput{
			TaskID: "task-corrupt-lobby",
		})
		assertOperationErrorCode(t, claimErr, "invalid_request")

		unfilteredClaim, claimErr := service.ClaimTask(t.Context(), CallerIdentity{Kind: "operator", OperatorID: "cli"}, ClaimTaskInput{})
		require.NoError(t, claimErr)
		assert.False(t, unfilteredClaim.Claimed)
	})
}
