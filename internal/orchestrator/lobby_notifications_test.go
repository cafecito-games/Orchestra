package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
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

type testLobbySession struct {
	clientID   string
	sessionID  string
	connection *websocket.Conn
	mailbox    protocol.AgentMailbox
	incoming   chan protocol.OrchestratorServerMessage
	done       chan struct{}
}

func (session *testLobbySession) close() {
	_ = session.connection.Close(websocket.StatusNormalClosure, "test done")
	<-session.done
}

func (session *testLobbySession) drainDoorbells(wait time.Duration) []protocol.DoorbellNotification {
	var collected []protocol.DoorbellNotification
	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		select {
		case message, open := <-session.incoming:
			if !open {
				return collected
			}
			if message.Type == "doorbell" && message.Doorbell != nil {
				collected = append(collected, *message.Doorbell)
			}
		case <-timer.C:
			return collected
		}
	}
}

func (session *testLobbySession) waitForDoorbell(t *testing.T, timeout time.Duration) protocol.DoorbellNotification {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case message, open := <-session.incoming:
			require.True(t, open, "session %s closed before receiving expected doorbell", session.sessionID)
			if message.Type == "doorbell" && message.Doorbell != nil {
				return *message.Doorbell
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for doorbell on session %s", session.sessionID)
			return protocol.DoorbellNotification{}
		}
	}
}

func (session *testLobbySession) sendMailIdentify(t *testing.T, requestID string, mail *protocol.ClientMailRegistration) protocol.OrchestratorServerMessage {
	t.Helper()
	payload, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:      "mail.identify",
		RequestID: requestID,
		ClientID:  session.clientID,
		SessionID: session.sessionID,
		Mail:      mail,
	})
	require.NoError(t, err)
	require.NoError(t, session.connection.Write(t.Context(), websocket.MessageText, payload))

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	var buffered []protocol.OrchestratorServerMessage
	defer func() {
		for _, item := range buffered {
			session.incoming <- item
		}
	}()
	for {
		select {
		case message, open := <-session.incoming:
			require.True(t, open, "session %s closed before mail.identified", session.sessionID)
			if message.Type == "mail.identified" && message.RequestID == requestID {
				return message
			}
			buffered = append(buffered, message)
		case <-deadline.C:
			t.Fatalf("timed out waiting for mail.identified on session %s", session.sessionID)
			return protocol.OrchestratorServerMessage{}
		}
	}
}

func openTestLobbyNotifyHarness(t *testing.T, mode ServiceMode) (*Service, *store.Store, *httptest.Server) {
	t.Helper()
	dataDirectory := filepath.Join(t.TempDir(), "hub")
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = openedStore.Close()
	})

	fixedNow := time.Date(2026, 12, 21, 16, 30, 0, 0, time.UTC)
	service, err := NewService(ServiceOptions{
		Mode:             mode,
		Store:            openedStore,
		Token:            "lobby-notify-secret",
		DoorbellDebounce: 2 * time.Second,
		Now:              func() time.Time { return fixedNow },
	})
	require.NoError(t, err)
	server := newInMemoryServer(t, service.Handler())
	t.Cleanup(func() {
		server.Close()
		service.Close()
	})
	return service, openedStore, server
}

func connectTestLobbySession(
	t *testing.T,
	server *httptest.Server,
	bearerToken string,
	clientID string,
	sessionID string,
	mail *protocol.ClientMailRegistration,
) *testLobbySession {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/orchestrator-client"
	connection, response, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPClient: server.Client(),
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + bearerToken}},
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	require.NoError(t, err)

	registerBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        clientID,
		SessionID:       sessionID,
		Mail:            mail,
	})
	require.NoError(t, err)
	require.NoError(t, connection.Write(t.Context(), websocket.MessageText, registerBytes))

	welcomeContext, cancelWelcome := context.WithTimeout(t.Context(), 2*time.Second)
	_, welcomeBytes, err := connection.Read(welcomeContext)
	cancelWelcome()
	require.NoError(t, err)

	var welcome protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(welcomeBytes, &welcome))
	require.Equal(t, "welcome", welcome.Type)
	require.NotNil(t, welcome.Mailbox)

	session := &testLobbySession{
		clientID:   clientID,
		sessionID:  sessionID,
		connection: connection,
		mailbox:    *welcome.Mailbox,
		incoming:   make(chan protocol.OrchestratorServerMessage, 32),
		done:       make(chan struct{}),
	}
	go func() {
		defer close(session.done)
		defer close(session.incoming)
		for {
			_, raw, readErr := connection.Read(context.Background())
			if readErr != nil {
				return
			}
			var envelope protocol.OrchestratorServerMessage
			if jsonErr := json.Unmarshal(raw, &envelope); jsonErr == nil {
				session.incoming <- envelope
			}
		}
	}()
	t.Cleanup(func() {
		_ = connection.Close(websocket.StatusNormalClosure, "cleanup")
		<-session.done
	})
	return session
}

func seedTestResidentInThread(
	t *testing.T,
	openedStore *store.Store,
	threadID string,
	instanceID string,
	handle string,
	status string,
	autoManaged bool,
	channels []string,
) protocol.AgentMailbox {
	t.Helper()
	nowText := "2026-12-21T16:30:00Z"
	var createdMailbox protocol.AgentMailbox
	_, err := openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		if _, exists := state.Threads[threadID]; !exists {
			state.Threads[threadID] = protocol.Thread{
				ID:        threadID,
				Title:     "Thread " + threadID,
				Status:    "open",
				CreatedAt: nowText,
				UpdatedAt: nowText,
			}
			state.RoomHeads[threadID] = protocol.ThreadRoomHead{
				ThreadID:      threadID,
				DirectoryName: protocol.RoomDirectoryName(threadID, nowText),
				HeadSequence:  0,
				CreatedAt:     nowText,
				UpdatedAt:     nowText,
			}
		}
		state.Instances[instanceID] = protocol.AgentInstance{
			ID:           instanceID,
			ThreadID:     threadID,
			Handle:       handle,
			Status:       status,
			AutoManaged:  autoManaged,
			RoomChannels: slices.Clone(channels),
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}
		mailboxChannels := buildLobbyChannels("", channels)
		createdMailbox = protocol.AgentMailbox{
			ID:          "mbox-" + instanceID,
			Address:     handle + "@worker-1",
			Handle:      handle,
			Host:        "worker-1",
			Kind:        "instance",
			Status:      mailboxStatusForInstance(status),
			InstanceID:  instanceID,
			ThreadID:    threadID,
			Channels:    mailboxChannels,
			PushCapable: true,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
			LastSeenAt:  nowText,
		}
		state.Mailboxes[createdMailbox.ID] = createdMailbox
		return nil
	})
	require.NoError(t, err)
	return createdMailbox
}

func TestLobbyNotifications_TableDrivenDeliveryMatrix(t *testing.T) {
	alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}
	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "ops"}

	testCases := []struct {
		name               string
		caller             CallerIdentity
		channel            string
		kind               string
		body               string
		mentions           []string
		expectedDoorbells  []string
		expectedResidents  []string
		summaryMustContain []string
	}{
		{
			name:               "mention online session delivers only to mentioned member",
			caller:             alphaCaller,
			channel:            "main",
			kind:               "finding",
			body:               "Hey @beta please check the lobby protocol.",
			expectedDoorbells:  []string{"beta"},
			expectedResidents:  nil,
			summaryMustContain: []string{"Lobby #", "(main/finding)", "@alpha", "Hey @beta please check"},
		},
		{
			name:               "mention by alias delivers to renamed online session even in unsubscribed channel",
			caller:             alphaCaller,
			channel:            "orchestra",
			kind:               "finding",
			body:               "Looping in @gamma on backend detail.",
			expectedDoorbells:  []string{"gamma"},
			expectedResidents:  nil,
			summaryMustContain: []string{"Lobby #", "(orchestra/finding)", "@alpha"},
		},
		{
			name:               "question in repository channel notifies all subscribed online members and active residents except author",
			caller:             alphaCaller,
			channel:            "orchestra",
			kind:               "question",
			body:               "Who owns the websocket reconnect path?",
			expectedDoorbells:  []string{"beta"},
			expectedResidents:  []string{"inst-res-orch"},
			summaryMustContain: []string{"Lobby #", "(orchestra/question)", "@alpha", "Who owns the websocket"},
		},
		{
			name:               "finding in repository channel without mention notifies nobody",
			caller:             alphaCaller,
			channel:            "orchestra",
			kind:               "finding",
			body:               "Just noting that lint passes on main.",
			expectedDoorbells:  nil,
			expectedResidents:  nil,
			summaryMustContain: nil,
		},
		{
			name:               "member both mentioned and subscribed to question channel receives exactly one notification",
			caller:             alphaCaller,
			channel:            "orchestra",
			kind:               "question",
			body:               "@beta @res-orch can you verify this migration?",
			expectedDoorbells:  []string{"beta"},
			expectedResidents:  []string{"inst-res-orch"},
			summaryMustContain: []string{"Lobby #", "(orchestra/question)", "@alpha"},
		},
		{
			name:               "author self-mention and self-subscribed question excludes author",
			caller:             alphaCaller,
			channel:            "frontend",
			kind:               "finding",
			body:               "Note to self @alpha about frontend.",
			expectedDoorbells:  nil,
			expectedResidents:  nil,
			summaryMustContain: nil,
		},
		{
			name:               "mentions of unknown, offline, draining, released, and auto-managed handles notify nobody",
			caller:             alphaCaller,
			channel:            "main",
			kind:               "finding",
			body:               "Checking @unknown-ghost @offline-peer @res-drain @res-rel @res-auto.",
			expectedDoorbells:  nil,
			expectedResidents:  nil,
			summaryMustContain: nil,
		},
		{
			name:               "long message body is truncated in lobby doorbell summary",
			caller:             alphaCaller,
			channel:            "main",
			kind:               "finding",
			body:               "@beta " + strings.Repeat("abcdefghij", 25),
			expectedDoorbells:  []string{"beta"},
			expectedResidents:  nil,
			summaryMustContain: []string{"Lobby #", "(main/finding)", "@alpha", "@beta abcdefghij"},
		},
		{
			name:               "operator @all notifies every online session and active resident",
			caller:             operatorCaller,
			channel:            "main",
			kind:               "decision",
			body:               "@all maintenance window in 5 minutes.",
			expectedDoorbells:  []string{"alpha", "beta", "gamma"},
			expectedResidents:  []string{"inst-res-front", "inst-res-orch"},
			summaryMustContain: []string{"Lobby #", "(main/decision)", "operator (ops)"},
		},
	}

	for index, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

				alpha := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
					RequestedName: "alpha",
					Host:          "fabrica",
					Harness:       "claude-code",
					Repository:    "orchestra",
					PushCapable:   true,
				})
				beta := connectTestLobbySession(t, server, "lobby-notify-secret", "client-beta", "sess-beta", &protocol.ClientMailRegistration{
					RequestedName: "beta",
					Host:          "fabrica",
					Harness:       "codex",
					Repository:    "orchestra",
					PushCapable:   true,
				})
				gamma := connectTestLobbySession(t, server, "lobby-notify-secret", "client-gamma", "sess-gamma", &protocol.ClientMailRegistration{
					RequestedName: "gamma",
					Host:          "fabrica",
					Harness:       "opencode",
					Repository:    "frontend",
					PushCapable:   true,
				})
				offlinePeer := connectTestLobbySession(t, server, "lobby-notify-secret", "client-offline", "sess-offline", &protocol.ClientMailRegistration{
					RequestedName: "offline-peer",
					Host:          "fabrica",
					Harness:       "codex",
					Repository:    "orchestra",
					PushCapable:   true,
				})
				offlinePeer.close()
				require.Eventually(t, func() bool {
					offline := false
					_ = openedStore.Read(func(state *store.State) error {
						if mbox, ok := state.Mailboxes[offlinePeer.mailbox.ID]; ok {
							offline = mbox.Status == "offline"
						}
						return nil
					})
					return offline
				}, 2*time.Second, 10*time.Millisecond)

				// Rename gamma -> gamma-renamed so "gamma" becomes an alias.
				gammaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-gamma", SessionID: "sess-gamma"}
				renamedGamma, err := service.SetMailIdentity(gammaCaller, SetMailIdentityInput{Name: "gamma-renamed"})
				require.NoError(t, err)
				assert.Contains(t, renamedGamma.Aliases, "gamma@fabrica")

				// Seed resident instances: one idle in orchestra, one idle in frontend, one draining, one released, one auto-managed.
				seedTestResidentInThread(t, openedStore, "thread-res-orch", "inst-res-orch", "res-orch", "idle", false, []string{"orchestra"})
				seedTestResidentInThread(t, openedStore, "thread-res-front", "inst-res-front", "res-front", "ready", false, []string{"frontend"})
				seedTestResidentInThread(t, openedStore, "thread-res-drain", "inst-res-drain", "res-drain", "draining", false, []string{"orchestra"})
				seedTestResidentInThread(t, openedStore, "thread-res-rel", "inst-res-rel", "res-rel", "released", false, []string{"orchestra"})
				seedTestResidentInThread(t, openedStore, "thread-res-auto", "inst-res-auto", "res-auto", "idle", true, []string{"orchestra"})

				sessions := map[string]*testLobbySession{
					"alpha": alpha,
					"beta":  beta,
					"gamma": gamma,
				}

				postResult, postErr := service.PostRoomMessage(testCase.caller, PostRoomMessageInput{
					ThreadID:       protocol.LobbyThreadID,
					IdempotencyKey: "matrix-" + string(rune('a'+index)),
					Channel:        testCase.channel,
					Kind:           testCase.kind,
					Body:           testCase.body,
					Mentions:       testCase.mentions,
				})
				require.NoError(t, postErr)
				assert.Empty(t, postResult.Message.ReleasedMentionHandles)
				assert.Equal(t, testCase.expectedResidents, postResult.WokenInstanceIDs)

				expectedSet := map[string]bool{}
				for _, name := range testCase.expectedDoorbells {
					expectedSet[name] = true
				}

				for name, session := range sessions {
					if expectedSet[name] {
						doorbell := session.waitForDoorbell(t, 2*time.Second)
						assert.Equal(t, protocol.LobbyThreadID, doorbell.ThreadID)
						assert.Equal(t, "Lobby", doorbell.ThreadTitle)
						assert.True(t, doorbell.Urgent)
						for _, fragment := range testCase.summaryMustContain {
							assert.Contains(t, doorbell.Summary, fragment)
						}
						if len(testCase.body) > 160 {
							assert.Less(t, len(doorbell.Summary), len(testCase.body), "doorbell summary should truncate oversized body")
						}
						extra := session.drainDoorbells(60 * time.Millisecond)
						assert.Empty(t, extra, "member %s should receive exactly one doorbell", name)
					} else {
						unexpected := session.drainDoorbells(60 * time.Millisecond)
						assert.Empty(t, unexpected, "member %s should not receive a doorbell", name)
					}
				}

				// Verify thread stall detection never applies to lobby and no mention_target_released events were emitted.
				require.NoError(t, openedStore.Read(func(state *store.State) error {
					assert.Nil(t, EvaluateThreadStall(state, protocol.LobbyThreadID, service.now()))
					for _, event := range state.ThreadEvents[protocol.LobbyThreadID] {
						assert.NotEqual(t, "room.mention_target_released", event.Type)
					}
					return nil
				}))
			})
		})
	}
}

func TestLobbyNotifications_ResidentWakeCoalescingOptOutAndSourceRoomSeparation(t *testing.T) {
	service, openedStore, _ := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

	residentThreadID := "thread-resident-own"
	residentInstanceID := "inst-resident-1"
	residentMailbox := seedTestResidentInThread(
		t,
		openedStore,
		residentThreadID,
		residentInstanceID,
		"builder",
		"idle",
		false,
		[]string{"orchestra"},
	)

	// Set resident's lobby read cursor to 1 and thread read cursor to 4 so we can verify cursor separation.
	_, err := openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		mbox := state.Mailboxes[residentMailbox.ID]
		mbox.LobbyReadSequence = 1
		state.Mailboxes[mbox.ID] = mbox

		inst := state.Instances[residentInstanceID]
		inst.LastReadRoomSequence = 4
		state.Instances[inst.ID] = inst
		return nil
	})
	require.NoError(t, err)

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "ops"}

	// 1. wake: false suppresses lobby wake task for resident.
	wakeDisabled := false
	suppressed, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-quiet-1",
		Channel:        "orchestra",
		Kind:           "finding",
		Body:           "FYI @builder passive cross-reference.",
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)
	assert.Empty(t, suppressed.WokenInstanceIDs)
	assert.Empty(t, suppressed.WakeTaskIDs)

	// 2. First lobby mention creates a wake task in resident's own thread with source room "lobby".
	lobbyMsg1, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-wake-1",
		Channel:        "frontend", // unsubscribed channel for builder -> hint should include channel: "frontend"
		Kind:           "question",
		Body:           "@builder can you check the API contract?",
	})
	require.NoError(t, err)
	require.Equal(t, []string{residentInstanceID}, lobbyMsg1.WokenInstanceIDs)
	require.Len(t, lobbyMsg1.WakeTaskIDs, 1)
	lobbyWakeTaskID := lobbyMsg1.WakeTaskIDs[0]

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		task, exists := state.Tasks[lobbyWakeTaskID]
		require.True(t, exists)
		assert.Equal(t, residentThreadID, task.ThreadID)
		assert.Equal(t, "room-wake", task.Origin.Kind)
		assert.Equal(t, protocol.LobbyThreadID, task.Origin.RoomThreadID)
		assert.Equal(t, []int64{lobbyMsg1.Message.Sequence}, task.Origin.RoomSequences)
		assert.Equal(t, int64(4), task.LastReadRoomSequence, "thread read cursor must not be overwritten with lobby sequence")
		assert.Contains(t, task.Title, "Lobby #")
		assert.Contains(t, task.Instructions, `threadId: "lobby"`)
		assert.Contains(t, task.Instructions, `afterSequence: 1`)
		assert.Contains(t, task.Instructions, `channel: "frontend"`)
		assert.Contains(t, task.Instructions, "--- Lobby #2 ---")
		assert.Contains(t, task.Instructions, "@builder can you check the API contract?")
		return nil
	}))

	// 3. Thread mention in resident's own thread creates a SEPARATE wake task (never merges with lobby wake!).
	threadMsg1, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       residentThreadID,
		IdempotencyKey: "thread-wake-1",
		Channel:        "main",
		Kind:           "question",
		Body:           "@builder please finish the local task.",
	})
	require.NoError(t, err)
	require.Equal(t, []string{residentInstanceID}, threadMsg1.WokenInstanceIDs)
	require.Len(t, threadMsg1.WakeTaskIDs, 1)
	threadWakeTaskID := threadMsg1.WakeTaskIDs[0]
	require.NotEqual(t, lobbyWakeTaskID, threadWakeTaskID, "thread wake must never merge into lobby wake task")

	// 4. Second lobby mention coalesces into the existing lobby wake task ONLY, never touching thread wake task.
	lobbyMsg2, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-wake-2",
		Channel:        "orchestra",
		Kind:           "question",
		Body:           "Follow-up for @builder in orchestra.",
	})
	require.NoError(t, err)
	require.Equal(t, []string{residentInstanceID}, lobbyMsg2.WokenInstanceIDs)
	require.Equal(t, []string{lobbyWakeTaskID}, lobbyMsg2.WakeTaskIDs)

	// 5. Second thread mention coalesces into the existing thread wake task ONLY, never touching lobby wake task.
	threadMsg2, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       residentThreadID,
		IdempotencyKey: "thread-wake-2",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@builder extra thread detail.",
	})
	require.NoError(t, err)
	require.Equal(t, []string{residentInstanceID}, threadMsg2.WokenInstanceIDs)
	require.Equal(t, []string{threadWakeTaskID}, threadMsg2.WakeTaskIDs)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		lobbyTask := state.Tasks[lobbyWakeTaskID]
		threadTask := state.Tasks[threadWakeTaskID]

		assert.Equal(t, protocol.LobbyThreadID, roomWakeSourceThreadID(lobbyTask))
		assert.Equal(t, []int64{lobbyMsg1.Message.Sequence, lobbyMsg2.Message.Sequence}, lobbyTask.Origin.RoomSequences)
		assert.Contains(t, lobbyTask.Instructions, "--- Lobby #2 ---")
		assert.Contains(t, lobbyTask.Instructions, "--- Lobby #3 ---")
		assert.NotContains(t, lobbyTask.Instructions, "please finish the local task")

		assert.Equal(t, residentThreadID, roomWakeSourceThreadID(threadTask))
		assert.Equal(t, []int64{threadMsg1.Message.Sequence, threadMsg2.Message.Sequence}, threadTask.Origin.RoomSequences)
		assert.Contains(t, threadTask.Instructions, "--- Room #1 ---")
		assert.Contains(t, threadTask.Instructions, "--- Room #2 ---")
		assert.NotContains(t, threadTask.Instructions, "API contract")
		return nil
	}))

	// 6. Superseding/cancelling queued thread wakes when a run reads thread #1..#2 does NOT cancel the lobby wake!
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Runs["run-thread-only"] = protocol.Run{
			ID:                     "run-thread-only",
			ThreadID:               residentThreadID,
			InstanceID:             residentInstanceID,
			Status:                 "completed",
			DeliveredRoomSequences: []int64{threadMsg1.Message.Sequence, threadMsg2.Message.Sequence},
		}
		cancelSupersededQueuedRoomWakeTasksInState(state, residentThreadID, residentInstanceID, "run-thread-only", "2026-12-21T16:31:00Z")
		return nil
	})
	require.NoError(t, err)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "cancelled", state.Tasks[threadWakeTaskID].Status)
		assert.Equal(t, "ready", state.Tasks[lobbyWakeTaskID].Status, "thread read/reply must never cancel a lobby wake task")
		return nil
	}))

	// 7. Re-create a thread wake task (#3), then simulate a run replying ONLY to lobby #2 and #3:
	// the lobby wake task cancels, while the thread wake task stays ready.
	threadMsg3, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       residentThreadID,
		IdempotencyKey: "thread-wake-3",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@builder third thread note.",
	})
	require.NoError(t, err)
	require.Len(t, threadMsg3.WakeTaskIDs, 1)
	secondThreadWakeTaskID := threadMsg3.WakeTaskIDs[0]

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Runs["run-lobby-replier"] = protocol.Run{
			ID:         "run-lobby-replier",
			ThreadID:   residentThreadID,
			InstanceID: residentInstanceID,
			Status:     "running",
		}
		return nil
	})
	require.NoError(t, err)

	residentCaller := CallerIdentity{
		Kind:       "run",
		ThreadID:   residentThreadID,
		RunID:      "run-lobby-replier",
		InstanceID: residentInstanceID,
	}
	replySeq1 := lobbyMsg1.Message.Sequence
	replySeq2 := lobbyMsg2.Message.Sequence
	_, err = service.PostRoomMessage(residentCaller, PostRoomMessageInput{
		ThreadID:        protocol.LobbyThreadID,
		IdempotencyKey:  "lobby-reply-1",
		Channel:         "frontend",
		Kind:            "finding",
		Body:            "Checked the API contract.",
		ReplyToSequence: &replySeq1,
	})
	require.NoError(t, err)
	_, err = service.PostRoomMessage(residentCaller, PostRoomMessageInput{
		ThreadID:        protocol.LobbyThreadID,
		IdempotencyKey:  "lobby-reply-2",
		Channel:         "orchestra",
		Kind:            "finding",
		Body:            "Handled follow-up in orchestra.",
		ReplyToSequence: &replySeq2,
	})
	require.NoError(t, err)

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		cancelSupersededQueuedRoomWakeTasksInState(state, residentThreadID, residentInstanceID, "run-lobby-replier", "2026-12-21T16:32:00Z")
		return nil
	})
	require.NoError(t, err)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "cancelled", state.Tasks[lobbyWakeTaskID].Status)
		assert.Equal(t, "ready", state.Tasks[secondThreadWakeTaskID].Status, "lobby replies must never cancel a thread wake task")
		return nil
	}))

	// 8. Resident posting a question in its own subscribed channel must NOT wake itself,
	// and a completed lobby wake task must NOT be treated by EvaluateThreadStall as a wake attempt
	// for an unanswered thread mention.
	_, err = service.PostRoomMessage(residentCaller, PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-resident-own-question",
		Channel:        "orchestra",
		Kind:           "question",
		Body:           "Does anyone else touch orchestra config?",
	})
	require.NoError(t, err)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		readyLobbyWakes := 0
		for _, task := range state.Tasks {
			if task.Origin.Kind == "room-wake" &&
				roomWakeSourceThreadID(task) == protocol.LobbyThreadID &&
				task.Status == "ready" {
				readyLobbyWakes++
			}
		}
		assert.Equal(t, 0, readyLobbyWakes, "resident author must not wake itself on its own lobby question")
		return nil
	}))

	// Verify findTerminalWakeAttemptForMention ignores a completed lobby wake task when checking a thread mention.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		completedLobbyTask := state.Tasks[lobbyWakeTaskID]
		completedLobbyTask.Status = "completed"
		completedLobbyTask.UpdatedAt = "2026-12-21T16:33:00Z"
		stateCopy := *state
		stateCopy.Tasks = map[string]protocol.Task{
			lobbyWakeTaskID: completedLobbyTask,
		}
		stateCopy.Runs = map[string]protocol.Run{}
		_, _, _, found := findTerminalWakeAttemptForMention(
			&stateCopy,
			residentThreadID,
			residentInstanceID,
			threadMsg3.Message,
			true,
		)
		assert.False(t, found, "completed lobby wake task must not count as a thread wake attempt")
		return nil
	}))
}

func TestLobbyNotifications_OfflineCatchUpOnReconnectAndIdentify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

		// 1. Alpha connects, then goes offline.
		alphaFirst := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha-1", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		alphaFirst.close()
		require.Eventually(t, func() bool {
			offline := false
			_ = openedStore.Read(func(state *store.State) error {
				if mbox, ok := state.Mailboxes[alphaFirst.mailbox.ID]; ok {
					offline = mbox.Status == "offline"
				}
				return nil
			})
			return offline
		}, 2*time.Second, 10*time.Millisecond)

		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "ops"}

		// While alpha is offline: post a non-mention, then two mentions.
		_, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "offline-bg-1",
			Channel:        "main",
			Kind:           "finding",
			Body:           "General announcement without mention.",
		})
		require.NoError(t, err)
		mention1, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "offline-mention-1",
			Channel:        "main",
			Kind:           "question",
			Body:           "Hey @alpha first question while away.",
		})
		require.NoError(t, err)
		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "offline-mention-2",
			Channel:        "orchestra",
			Kind:           "finding",
			Body:           "Second mention for @alpha in orchestra.",
		})
		require.NoError(t, err)

		// 2. Alpha reconnects -> receives exactly ONE catch-up doorbell stating count=2 and first unread mention seq.
		alphaReconnect := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha-2", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		catchUp := alphaReconnect.waitForDoorbell(t, 2*time.Second)
		assert.Equal(t, protocol.LobbyThreadID, catchUp.ThreadID)
		assert.Equal(t, "Lobby", catchUp.ThreadTitle)
		assert.True(t, catchUp.Urgent)
		assert.Contains(t, catchUp.Summary, "2 unread mentions")
		assert.Contains(t, catchUp.Summary, "#"+strconv.FormatInt(mention1.Message.Sequence, 10))
		assert.Empty(t, alphaReconnect.drainDoorbells(80*time.Millisecond))

		// Sending mail.identify again on the same connection must NOT emit a second catch-up doorbell.
		identified := alphaReconnect.sendMailIdentify(t, "req-id-1", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		require.Nil(t, identified.Error)
		assert.Empty(t, alphaReconnect.drainDoorbells(80*time.Millisecond))

		// 3. Alpha reads the lobby -> unread mention count drops to 0. Reconnect delivers NO doorbell.
		alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha-2"}
		_, err = service.ReadRoom(alphaCaller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
		require.NoError(t, err)
		alphaReconnect.close()
		require.Eventually(t, func() bool {
			offline := false
			_ = openedStore.Read(func(state *store.State) error {
				if mailbox, ok := state.Mailboxes[alphaReconnect.mailbox.ID]; ok {
					offline = mailbox.Status == "offline"
				}
				return nil
			})
			return offline
		}, 2*time.Second, 10*time.Millisecond)

		alphaCleanReconnect := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha-3", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		assert.Equal(t, alphaFirst.mailbox.ID, alphaCleanReconnect.mailbox.ID)
		assert.Empty(t, alphaCleanReconnect.drainDoorbells(100*time.Millisecond))

		// 4. Fresh session connects unnamed (no unread mentions on register), then identifies via mail.identify
		// as a handle ("delta") that was already mentioned in the lobby -> receives ONE catch-up doorbell after mail.identify.
		deltaMention, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "offline-delta-1",
			Channel:        "main",
			Kind:           "finding",
			Body:           "Welcome @delta when you connect.",
		})
		require.NoError(t, err)

		deltaSession := connectTestLobbySession(t, server, "lobby-notify-secret", "client-delta", "sess-delta-1", nil)
		assert.Empty(t, deltaSession.drainDoorbells(80*time.Millisecond))

		deltaIdentified := deltaSession.sendMailIdentify(t, "req-delta-1", &protocol.ClientMailRegistration{
			RequestedName: "delta",
			Host:          "fabrica",
			PushCapable:   true,
		})
		require.Nil(t, deltaIdentified.Error)
		deltaCatchUp := deltaSession.waitForDoorbell(t, 2*time.Second)
		assert.Equal(t, protocol.LobbyThreadID, deltaCatchUp.ThreadID)
		assert.Contains(t, deltaCatchUp.Summary, "1 unread mention")
		assert.Contains(t, deltaCatchUp.Summary, "#"+strconv.FormatInt(deltaMention.Message.Sequence, 10))

		// Calling mail.identify a second time on delta's session does NOT emit a second catch-up doorbell.
		deltaIdentifiedAgain := deltaSession.sendMailIdentify(t, "req-delta-2", &protocol.ClientMailRegistration{
			RequestedName: "delta",
			Host:          "fabrica",
			PushCapable:   true,
		})
		require.Nil(t, deltaIdentifiedAgain.Error)
		assert.Empty(t, deltaSession.drainDoorbells(80*time.Millisecond))
	})
}

func TestLobbyNotifications_AtAllPolicyAndIdempotentReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

		alpha := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		beta := connectTestLobbySession(t, server, "lobby-notify-secret", "client-beta", "sess-beta", &protocol.ClientMailRegistration{
			RequestedName: "beta",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		seedTestResidentInThread(t, openedStore, "thread-res-1", "inst-res-1", "worker", "idle", false, []string{"orchestra"})

		// 1. Agent (orchestrator-client) @all rejected via body or explicit mentions.
		alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}
		_, err := service.PostRoomMessage(alphaCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "agent-all-body",
			Kind:           "finding",
			Body:           "@all please look here",
		})
		require.Error(t, err)
		var opErr *OperationError
		require.ErrorAs(t, err, &opErr)
		assert.Equal(t, "invalid_request", opErr.Code)

		_, err = service.PostRoomMessage(alphaCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "agent-all-explicit",
			Kind:           "finding",
			Body:           "Look here",
			Mentions:       []string{"@all"},
		})
		require.Error(t, err)
		require.ErrorAs(t, err, &opErr)
		assert.Equal(t, "invalid_request", opErr.Code)

		// 2. Resident run @all rejected.
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			state.Runs["run-res-1"] = protocol.Run{
				ID:         "run-res-1",
				ThreadID:   "thread-res-1",
				InstanceID: "inst-res-1",
				Status:     "running",
			}
			return nil
		})
		require.NoError(t, err)
		residentCaller := CallerIdentity{
			Kind:       "run",
			ThreadID:   "thread-res-1",
			RunID:      "run-res-1",
			InstanceID: "inst-res-1",
		}
		_, err = service.PostRoomMessage(residentCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "resident-all-body",
			Kind:           "question",
			Body:           "@all can anyone help?",
		})
		require.Error(t, err)
		require.ErrorAs(t, err, &opErr)
		assert.Equal(t, "invalid_request", opErr.Code)

		assert.Empty(t, alpha.drainDoorbells(60*time.Millisecond))
		assert.Empty(t, beta.drainDoorbells(60*time.Millisecond))

		// 3. Operator @all succeeds and notifies online members and active resident.
		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "admin"}
		firstPost, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "op-all-1",
			Channel:        "main",
			Kind:           "decision",
			Body:           "@all release freeze begins now.",
		})
		require.NoError(t, err)
		assert.False(t, firstPost.Replayed)
		assert.Equal(t, []string{"inst-res-1"}, firstPost.WokenInstanceIDs)
		require.Len(t, firstPost.WakeTaskIDs, 1)

		_ = alpha.waitForDoorbell(t, 2*time.Second)
		_ = beta.waitForDoorbell(t, 2*time.Second)

		// 4. Idempotent replay produces NO second doorbell and NO second wake task.
		replayed, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "op-all-1",
			Channel:        "main",
			Kind:           "decision",
			Body:           "@all release freeze begins now.",
		})
		require.NoError(t, err)
		assert.True(t, replayed.Replayed)
		assert.Equal(t, firstPost.Message.Sequence, replayed.Message.Sequence)
		assert.Equal(t, firstPost.WakeTaskIDs, replayed.WakeTaskIDs)

		assert.Empty(t, alpha.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, beta.drainDoorbells(80*time.Millisecond))

		require.NoError(t, openedStore.Read(func(state *store.State) error {
			wakeCount := 0
			for _, task := range state.Tasks {
				if task.Origin.Kind == "room-wake" && task.PlacementInstanceID == "inst-res-1" {
					wakeCount++
				}
			}
			assert.Equal(t, 1, wakeCount)
			return nil
		}))
	})
}

func TestLobbyNotifications_ScopedGrantRestrictions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)
		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "ops"}

		// Create three scoped grants:
		// 1. mainOnlyGrant: lobby + main channel only
		// 2. otherThreadGrant: restricted to another thread (no lobby access)
		// 3. postOnlyGrant: lobby allowed, but only "post" op (no "read")
		// 4. revocableGrant: lobby + all channels, revoked later
		mainOnlyGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
			Label: "main-only",
			Scope: protocol.AccessGrantScope{
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost},
				ThreadIDs:    []string{protocol.LobbyThreadID},
				RoomChannels: []string{"main"},
			},
		})
		require.NoError(t, err)

		otherThreadGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
			Label: "other-thread",
			Scope: protocol.AccessGrantScope{
				Operations: []string{protocol.AccessOpRead},
				ThreadIDs:  []string{"thread-other"},
			},
		})
		require.NoError(t, err)

		postOnlyGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
			Label: "post-only",
			Scope: protocol.AccessGrantScope{
				Operations: []string{protocol.AccessOpPost},
				ThreadIDs:  []string{protocol.LobbyThreadID},
			},
		})
		require.NoError(t, err)

		revocableGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
			Label: "revocable",
			Scope: protocol.AccessGrantScope{
				Operations: []string{protocol.AccessOpRead},
				ThreadIDs:  []string{protocol.LobbyThreadID},
			},
		})
		require.NoError(t, err)

		mainOnlySession := connectTestLobbySession(t, server, mainOnlyGrant.Token, "client-main-only", "sess-main-only", &protocol.ClientMailRegistration{
			RequestedName: "main-only",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		otherThreadSession := connectTestLobbySession(t, server, otherThreadGrant.Token, "client-other-thread", "sess-other-thread", &protocol.ClientMailRegistration{
			RequestedName: "other-thread",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		postOnlySession := connectTestLobbySession(t, server, postOnlyGrant.Token, "client-post-only", "sess-post-only", &protocol.ClientMailRegistration{
			RequestedName: "post-only",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		revocableSession := connectTestLobbySession(t, server, revocableGrant.Token, "client-revocable", "sess-revocable", &protocol.ClientMailRegistration{
			RequestedName: "revocable",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})

		// Revoke revocableGrant while the session is still open.
		_, err = service.RevokeAccessGrant(operatorCaller, revocableGrant.Grant.ID)
		require.NoError(t, err)

		// 1. Question mentioning everyone in #orchestra -> NONE of the restricted/revoked sessions should be notified.
		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "scoped-orch-1",
			Channel:        "orchestra",
			Kind:           "question",
			Body:           "@main-only @other-thread @post-only @revocable can you see orchestra?",
		})
		require.NoError(t, err)

		assert.Empty(t, mainOnlySession.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, otherThreadSession.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, postOnlySession.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, revocableSession.drainDoorbells(80*time.Millisecond))

		// 2. Question in #main -> ONLY mainOnlySession receives a doorbell.
		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "scoped-main-1",
			Channel:        "main",
			Kind:           "question",
			Body:           "@main-only @other-thread @post-only @revocable can you see main?",
		})
		require.NoError(t, err)

		mainDoorbell := mainOnlySession.waitForDoorbell(t, 2*time.Second)
		assert.Contains(t, mainDoorbell.Summary, "(main/question)")
		assert.Empty(t, otherThreadSession.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, postOnlySession.drainDoorbells(80*time.Millisecond))
		assert.Empty(t, revocableSession.drainDoorbells(80*time.Millisecond))

		// 3. Offline catch-up respects scoped grants: disconnect mainOnlySession, mention it in #orchestra only,
		// reconnect -> zero catch-up doorbells!
		mainOnlySession.close()
		require.Eventually(t, func() bool {
			offline := false
			_ = openedStore.Read(func(state *store.State) error {
				if mbox, ok := state.Mailboxes[mainOnlySession.mailbox.ID]; ok {
					offline = mbox.Status == "offline"
				}
				return nil
			})
			return offline
		}, 2*time.Second, 10*time.Millisecond)

		// Advance mainOnlySession's read cursor past the #main mention first.
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			mbox := state.Mailboxes[mainOnlySession.mailbox.ID]
			mbox.LobbyReadSequence = state.RoomHeads[protocol.LobbyThreadID].HeadSequence
			state.Mailboxes[mbox.ID] = mbox
			return nil
		})
		require.NoError(t, err)

		_, err = service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "scoped-offline-orch-1",
			Channel:        "orchestra",
			Kind:           "finding",
			Body:           "Private orchestra ping for @main-only",
		})
		require.NoError(t, err)

		mainOnlyReconnect := connectTestLobbySession(t, server, mainOnlyGrant.Token, "client-main-only", "sess-main-only-2", &protocol.ClientMailRegistration{
			RequestedName: "main-only",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		assert.Empty(t, mainOnlyReconnect.drainDoorbells(100*time.Millisecond))
	})
}

func TestLobbyNotifications_RelayModeNotifiesSessionsWithoutResidentWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeRelay)

		alpha := connectTestLobbySession(t, server, "lobby-notify-secret", "client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		beta := connectTestLobbySession(t, server, "lobby-notify-secret", "client-beta", "sess-beta", &protocol.ClientMailRegistration{
			RequestedName: "beta",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		})
		// Even if a synthetic instance record exists in state, relay mode never creates resident wake tasks.
		seedTestResidentInThread(t, openedStore, "thread-stale", "inst-stale", "stale-resident", "idle", false, []string{"orchestra"})

		alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}
		postResult, err := service.PostRoomMessage(alphaCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "relay-q-1",
			Channel:        "orchestra",
			Kind:           "question",
			Body:           "@stale-resident anyone seen this relay question?",
		})
		require.NoError(t, err)
		assert.Empty(t, postResult.WokenInstanceIDs)
		assert.Empty(t, postResult.WakeTaskIDs)

		doorbell := beta.waitForDoorbell(t, 2*time.Second)
		assert.Equal(t, protocol.LobbyThreadID, doorbell.ThreadID)
		assert.Contains(t, doorbell.Summary, "(orchestra/question)")
		assert.Empty(t, alpha.drainDoorbells(80*time.Millisecond))
	})
}

func TestLobbyNotifications_SessionReplacementAndPostCommitRevocationDoNotLeak(t *testing.T) {
	service, _, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)
	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "ops"}

	mainOnlyGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
		Label: "replacement-main-only",
		Scope: protocol.AccessGrantScope{
			Operations:   []string{protocol.AccessOpRead},
			ThreadIDs:    []string{protocol.LobbyThreadID},
			RoomChannels: []string{"main"},
		},
	})
	require.NoError(t, err)

	// 1. Authorized full-access session connects under "sess-shared".
	firstShared := connectTestLobbySession(t, server, "lobby-notify-secret", "client-shared", "sess-shared", &protocol.ClientMailRegistration{
		RequestedName: "shared-agent",
		Host:          "fabrica",
		Repository:    "orchestra",
		PushCapable:   true,
	})

	// Capture the authorized session pointer as target resolution does before commit.
	service.clientsMutex.RLock()
	capturedAuthorizedSession := service.clients["sess-shared"]
	service.clientsMutex.RUnlock()
	require.NotNil(t, capturedAuthorizedSession)

	// 2a. A narrower-scoped grant attempting to replace "sess-shared" is rejected at registration.
	rejectedConnection, rejectedResponse, dialErr := websocket.Dial(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http")+"/orchestrator-client", &websocket.DialOptions{
		HTTPClient: server.Client(),
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + mainOnlyGrant.Token}},
	})
	if rejectedResponse != nil && rejectedResponse.Body != nil {
		_ = rejectedResponse.Body.Close()
	}
	require.NoError(t, dialErr)
	registerPayload, marshalErr := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        "client-shared",
		SessionID:       "sess-shared",
		Mail: &protocol.ClientMailRegistration{
			RequestedName: "shared-agent",
			Host:          "fabrica",
			Repository:    "orchestra",
			PushCapable:   true,
		},
	})
	require.NoError(t, marshalErr)
	require.NoError(t, rejectedConnection.Write(t.Context(), websocket.MessageText, registerPayload))
	_, _, rejectReadErr := rejectedConnection.Read(t.Context())
	require.Error(t, rejectReadErr)
	assert.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(rejectReadErr))
	_ = rejectedConnection.CloseNow()

	// 2b. When a legitimate same-principal reconnect replaces "sess-shared" before commit delivery runs,
	// delivery bound to the replaced connection pointer is suppressed.
	samePrincipalReplacement := connectTestLobbySession(t, server, "lobby-notify-secret", "client-shared", "sess-shared", &protocol.ClientMailRegistration{
		RequestedName: "shared-agent",
		Host:          "fabrica",
		Repository:    "orchestra",
		PushCapable:   true,
	})
	<-firstShared.done

	orchestraMessage := protocol.RoomMessage{
		Sequence: 7,
		ThreadID: protocol.LobbyThreadID,
		Channel:  "orchestra",
		Kind:     "question",
		Author:   protocol.RoomAuthor{Kind: "operator", OperatorID: "ops"},
		Body:     "Sensitive orchestra message for @shared-agent",
	}
	service.pushLobbyDoorbells("Lobby", orchestraMessage, []*orchestratorClientSession{capturedAuthorizedSession})
	assert.Empty(t, samePrincipalReplacement.drainDoorbells(100*time.Millisecond), "replacement session must never receive doorbell authorized for replaced connection")

	// 3. Even without session replacement, revoking the grant between target resolution and delivery suppresses delivery.
	revocableGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
		Label: "post-commit-revoke",
		Scope: protocol.AccessGrantScope{
			Operations:   []string{protocol.AccessOpRead},
			ThreadIDs:    []string{protocol.LobbyThreadID},
			RoomChannels: []string{"orchestra"},
		},
	})
	require.NoError(t, err)

	revocableSession := connectTestLobbySession(t, server, revocableGrant.Token, "client-rev-race", "sess-rev-race", &protocol.ClientMailRegistration{
		RequestedName: "rev-agent",
		Host:          "fabrica",
		Repository:    "orchestra",
		PushCapable:   true,
	})
	service.clientsMutex.RLock()
	capturedRevocableSession := service.clients["sess-rev-race"]
	service.clientsMutex.RUnlock()
	require.NotNil(t, capturedRevocableSession)

	_, err = service.RevokeAccessGrant(operatorCaller, revocableGrant.Grant.ID)
	require.NoError(t, err)

	service.pushLobbyDoorbells("Lobby", orchestraMessage, []*orchestratorClientSession{capturedRevocableSession})
	assert.Empty(t, revocableSession.drainDoorbells(100*time.Millisecond), "session whose grant was revoked before delivery must not receive doorbell")

	// 4. Revoking the second recipient's grant while the first recipient's write is blocked suppresses the second delivery.
	secondGrant, err := service.CreateAccessGrant(operatorCaller, CreateAccessGrantInput{
		Label: "mid-delivery-revoke",
		Scope: protocol.AccessGrantScope{
			Operations:   []string{protocol.AccessOpRead},
			ThreadIDs:    []string{protocol.LobbyThreadID},
			RoomChannels: []string{"orchestra"},
		},
	})
	require.NoError(t, err)

	firstSession := connectTestLobbySession(t, server, "lobby-notify-secret", "client-seq-1", "sess-seq-1", &protocol.ClientMailRegistration{
		RequestedName: "seq-first",
		Host:          "fabrica",
		Repository:    "orchestra",
		PushCapable:   true,
	})
	secondSession := connectTestLobbySession(t, server, secondGrant.Token, "client-seq-2", "sess-seq-2", &protocol.ClientMailRegistration{
		RequestedName: "seq-second",
		Host:          "fabrica",
		Repository:    "orchestra",
		PushCapable:   true,
	})

	service.clientsMutex.RLock()
	capturedFirst := service.clients["sess-seq-1"]
	capturedSecond := service.clients["sess-seq-2"]
	service.clientsMutex.RUnlock()
	require.NotNil(t, capturedFirst)
	require.NotNil(t, capturedSecond)

	// Block the first recipient's send on its write mutex, start sequential delivery,
	// revoke the second recipient's grant while the first send is stalled, then unblock.
	capturedFirst.writeMutex.Lock()
	deliveryDone := make(chan struct{})
	go func() {
		defer close(deliveryDone)
		service.pushLobbyDoorbells("Lobby", orchestraMessage, []*orchestratorClientSession{capturedFirst, capturedSecond})
	}()

	// Wait briefly for pushLobbyDoorbells to reach capturedFirst.send, then revoke secondGrant before unblocking.
	time.Sleep(30 * time.Millisecond)
	_, err = service.RevokeAccessGrant(operatorCaller, secondGrant.Grant.ID)
	require.NoError(t, err)
	capturedFirst.writeMutex.Unlock()

	<-deliveryDone
	firstDoorbell := firstSession.waitForDoorbell(t, 2*time.Second)
	assert.Contains(t, firstDoorbell.Summary, "Sensitive orchestra message")
	assert.Empty(t, secondSession.drainDoorbells(100*time.Millisecond), "second recipient revoked during earlier stalled send must not receive doorbell")
}
