package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func readOperatorLobbyPresenceMessages(t *testing.T, service *Service) []protocol.RoomMessage {
	t.Helper()
	result, err := service.ReadRoom(CallerIdentity{Kind: "operator", OperatorID: "test"}, ReadRoomInput{
		ThreadID: protocol.LobbyThreadID,
		Kinds:    []string{protocol.RoomMessageKindPresence},
	})
	require.NoError(t, err)
	return result.Messages
}

func TestLobbyPresence_MCPJoinFlapLeaveAndRejoin(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	clock := newControllableClock(time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC))
	gracePeriod := 5 * time.Second

	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "presence-secret",
		Now:                        clock.Now,
		LobbyPresenceGracePeriod:   gracePeriod,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	// 1. First connection posts exactly one join entry authored by system.
	mailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha-1", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Harness:       "claude-code",
		Repository:    "Orchestra",
		Branch:        "feat-lobby",
	})
	require.NoError(t, err)
	assert.NotEmpty(t, mailbox.LobbyJoinedAt)
	assert.Empty(t, mailbox.LobbyOfflineAt)

	entries := readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 1)
	assert.Equal(t, protocol.LobbyThreadID, entries[0].ThreadID)
	assert.Equal(t, protocol.DefaultRoomChannel, entries[0].Channel)
	assert.Equal(t, protocol.RoomMessageKindPresence, entries[0].Kind)
	assert.Equal(t, protocol.RoomAuthorKindSystem, entries[0].Author.Kind)
	assert.Equal(t, "join", entries[0].Labels["event"])
	assert.Equal(t, mailbox.ID, entries[0].Labels["mailbox"])
	assert.Contains(t, entries[0].Body, "alpha@macbook")
	assert.Contains(t, entries[0].Body, "Orchestra")
	assert.Contains(t, entries[0].Body, "feat-lobby")
	assert.Empty(t, entries[0].Mentions)

	// 2. Re-identifying while online posts no duplicate join.
	clock.Advance(1 * time.Second)
	_, err = service.RegisterClientMailbox("client-alpha", "sess-alpha-1", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Harness:       "claude-code",
		Repository:    "Orchestra",
		Branch:        "feat-lobby",
	})
	require.NoError(t, err)
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

	// 3. Disconnect and reconnect within grace period posts nothing.
	clock.Advance(2 * time.Second)
	service.DisconnectClientMailbox("sess-alpha-1")
	assert.Equal(t, 0, service.processExpiredLobbyPresence())

	clock.Advance(4 * time.Second)
	assert.Equal(t, 0, service.processExpiredLobbyPresence())
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

	reconnected, err := service.RegisterClientMailbox("client-alpha", "sess-alpha-2", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Harness:       "claude-code",
		Repository:    "Orchestra",
		Branch:        "feat-lobby",
	})
	require.NoError(t, err)
	assert.Equal(t, mailbox.ID, reconnected.ID)
	assert.Equal(t, mailbox.LobbyJoinedAt, reconnected.LobbyJoinedAt)
	assert.Empty(t, reconnected.LobbyOfflineAt)
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

	// 4. Disconnect again: grace period starts fresh from the new disconnect time.
	clock.Advance(1 * time.Second)
	service.DisconnectClientMailbox("sess-alpha-2")

	clock.Advance(gracePeriod - time.Millisecond)
	assert.Equal(t, 0, service.processExpiredLobbyPresence())
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

	// 5. Passing the grace period posts exactly one leave entry.
	clock.Advance(time.Millisecond)
	assert.Equal(t, 1, service.processExpiredLobbyPresence())
	assert.Equal(t, 0, service.processExpiredLobbyPresence())

	entries = readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 2)
	assert.Equal(t, protocol.RoomMessageKindPresence, entries[1].Kind)
	assert.Equal(t, protocol.RoomAuthorKindSystem, entries[1].Author.Kind)
	assert.Equal(t, protocol.DefaultRoomChannel, entries[1].Channel)
	assert.Equal(t, "leave", entries[1].Labels["event"])
	assert.Equal(t, mailbox.ID, entries[1].Labels["mailbox"])
	assert.Contains(t, entries[1].Body, "alpha@macbook")
	assert.Contains(t, entries[1].Body, "left")

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		stored := state.Mailboxes[mailbox.ID]
		assert.Empty(t, stored.LobbyJoinedAt)
		assert.Empty(t, stored.LobbyOfflineAt)
		return nil
	}))

	// 6. Reconnecting after the leave posts a new join entry.
	clock.Advance(10 * time.Second)
	rejoined, err := service.RegisterClientMailbox("client-alpha", "sess-alpha-3", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Harness:       "claude-code",
		Repository:    "Billing",
		Branch:        "main",
	})
	require.NoError(t, err)
	assert.Equal(t, mailbox.ID, rejoined.ID)
	assert.NotEmpty(t, rejoined.LobbyJoinedAt)

	entries = readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 3)
	assert.Equal(t, "join", entries[2].Labels["event"])
	assert.Equal(t, mailbox.ID, entries[2].Labels["mailbox"])
	assert.Contains(t, entries[2].Body, "alpha@macbook")
	assert.Contains(t, entries[2].Body, "Billing")
	assert.Contains(t, entries[2].Body, "main")
}

func TestLobbyPresence_ReconnectAfterGraceExpirationBeforeSweep(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	clock := newControllableClock(time.Date(2026, 12, 21, 12, 30, 0, 0, time.UTC))
	gracePeriod := 60 * time.Second

	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "reconnect-after-expiry-secret",
		Now:                        clock.Now,
		LobbyPresenceGracePeriod:   gracePeriod,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	initial, err := service.RegisterClientMailbox("client-delayed", "sess-delayed-1", &protocol.ClientMailRegistration{
		RequestedName: "delayed",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)
	require.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

	clock.Advance(5 * time.Second)
	service.DisconnectClientMailbox("sess-delayed-1")

	// Advance past the 60s grace period without running the periodic sweep, then reconnect.
	clock.Advance(61 * time.Second)
	reconnected, err := service.RegisterClientMailbox("client-delayed", "sess-delayed-2", &protocol.ClientMailRegistration{
		RequestedName: "delayed",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "feat-after-expiry",
	})
	require.NoError(t, err)
	assert.Equal(t, initial.ID, reconnected.ID)
	assert.Equal(t, "online", reconnected.Status)
	assert.Equal(t, clock.Now().Format(time.RFC3339Nano), reconnected.LobbyJoinedAt)
	assert.Empty(t, reconnected.LobbyOfflineAt)

	// Reconnection must flush the overdue leave and emit a fresh join in order.
	entries := readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 3)
	assert.Equal(t, "join", entries[0].Labels["event"])
	assert.Equal(t, "leave", entries[1].Labels["event"])
	assert.Equal(t, initial.ID, entries[1].Labels["mailbox"])
	assert.Contains(t, entries[1].Body, "delayed@macbook left")
	assert.Equal(t, "join", entries[2].Labels["event"])
	assert.Equal(t, initial.ID, entries[2].Labels["mailbox"])
	assert.Contains(t, entries[2].Body, "delayed@macbook")
	assert.Contains(t, entries[2].Body, "feat-after-expiry")

	// A subsequent sweep must not emit another leave for the now-online mailbox.
	clock.Advance(5 * time.Second)
	assert.Equal(t, 0, service.processExpiredLobbyPresence())
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 3)
}

func TestLobbyPresence_TimerLoopDrivesLeavesInBothModes(t *testing.T) {
	modes := []struct {
		name string
		mode ServiceMode
	}{
		{name: "orchestrator mode", mode: ServiceModeOrchestrator},
		{name: "relay mode", mode: ServiceModeRelay},
	}

	for _, testCase := range modes {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				openedStore, err := store.Open(t.TempDir())
				require.NoError(t, err)
				defer openedStore.Close()

				service, err := NewService(ServiceOptions{
					Mode:                       testCase.mode,
					Store:                      openedStore,
					Token:                      "timer-secret",
					LobbyPresenceGracePeriod:   3 * time.Second,
					LobbyPresenceCheckInterval: 10 * time.Millisecond,
				})
				require.NoError(t, err)
				defer service.Close()

				mailbox, err := service.RegisterClientMailbox("client-timer", "sess-timer-1", &protocol.ClientMailRegistration{
					RequestedName: "timer-agent",
					Host:          "linux",
				})
				require.NoError(t, err)
				require.Len(t, readOperatorLobbyPresenceMessages(t, service), 1)

				service.DisconnectClientMailbox("sess-timer-1")
				synctest.Sleep(3*time.Second - 10*time.Millisecond)
				assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 1, "the grace period has not ended")

				synctest.Sleep(20 * time.Millisecond)
				entries := readOperatorLobbyPresenceMessages(t, service)
				require.Len(t, entries, 2)
				assert.Equal(t, "leave", entries[1].Labels["event"])
				assert.Equal(t, mailbox.ID, entries[1].Labels["mailbox"])
			})
		})
	}
}

func TestLobbyPresence_BodyFormattingVariants(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store:                      openedStore,
		Token:                      "body-secret",
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	testCases := []struct {
		name     string
		mailbox  protocol.AgentMailbox
		event    string
		expected string
	}{
		{
			name: "join with repository and branch",
			mailbox: protocol.AgentMailbox{
				Address:    "builder@fabrica",
				Repository: "Orchestra",
				Branch:     "issue-56",
			},
			event:    lobbyPresenceEventJoin,
			expected: "builder@fabrica joined (Orchestra, branch issue-56)",
		},
		{
			name: "join with repository only",
			mailbox: protocol.AgentMailbox{
				Address:    "builder@fabrica",
				Repository: "Orchestra",
			},
			event:    lobbyPresenceEventJoin,
			expected: "builder@fabrica joined (Orchestra)",
		},
		{
			name: "join with branch only",
			mailbox: protocol.AgentMailbox{
				Address: "builder@fabrica",
				Branch:  "main",
			},
			event:    lobbyPresenceEventJoin,
			expected: "builder@fabrica joined (branch main)",
		},
		{
			name: "join with address only",
			mailbox: protocol.AgentMailbox{
				Address: "builder@fabrica",
			},
			event:    lobbyPresenceEventJoin,
			expected: "builder@fabrica joined",
		},
		{
			name: "leave with address",
			mailbox: protocol.AgentMailbox{
				Address: "builder@fabrica",
			},
			event:    lobbyPresenceEventLeave,
			expected: "builder@fabrica left",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, service.formatLobbyPresenceBody(testCase.mailbox, testCase.event))
		})
	}
}

func TestLobbyPresence_ResidentInstanceJoinAndImmediateRelease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	clock := newControllableClock(time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC))
	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "master-secret-token",
		Now:                        clock.Now,
		LobbyPresenceGracePeriod:   60 * time.Second,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	_ = registerTestLiveNode(t, httpServer, service, "node-worker", workspaceRoot, []protocol.HarnessProfile{{
		ID:         protocol.HarnessCodexCLI,
		Label:      "Codex",
		Available:  true,
		AuthMode:   "local-account",
		Models:     []string{"gpt-5.4"},
		Transports: []string{protocol.TransportACP},
	}})

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1"}
	workThread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Resident Thread"})
	require.NoError(t, err)

	// Spawning a resident instance posts one join entry immediately.
	spawned, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       workThread.ID,
		IdempotencyKey: "spawn-resident-1",
		Handle:         "reviewer",
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, spawned.Allocation)

	var residentMailbox protocol.AgentMailbox
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		for _, mailbox := range state.Mailboxes {
			if mailbox.Kind == "instance" && mailbox.InstanceID == spawned.Instance.ID {
				residentMailbox = mailbox
				break
			}
		}
		return nil
	}))
	require.NotEmpty(t, residentMailbox.ID)
	assert.NotEmpty(t, residentMailbox.LobbyJoinedAt)

	entries := readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 1)
	assert.Equal(t, protocol.RoomAuthorKindSystem, entries[0].Author.Kind)
	assert.Equal(t, protocol.RoomMessageKindPresence, entries[0].Kind)
	assert.Equal(t, protocol.DefaultRoomChannel, entries[0].Channel)
	assert.Equal(t, "join", entries[0].Labels["event"])
	assert.Equal(t, residentMailbox.ID, entries[0].Labels["mailbox"])
	assert.Contains(t, entries[0].Body, "reviewer@node-worker")

	// Releasing the resident instance posts a leave immediately (without waiting for grace period).
	clock.Advance(1 * time.Second)
	_, err = service.ReleaseInstance(caller, ReleaseInstanceInput{
		InstanceID:     spawned.Instance.ID,
		IdempotencyKey: "release-resident-1",
		Mode:           "cancel",
	})
	require.NoError(t, err)

	entries = readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 2)
	assert.Equal(t, "leave", entries[1].Labels["event"])
	assert.Equal(t, residentMailbox.ID, entries[1].Labels["mailbox"])
	assert.Contains(t, entries[1].Body, "reviewer@node-worker")
	assert.Contains(t, entries[1].Body, "left")

	// Subsequent slave release confirmation must not post a duplicate leave.
	service.handleInstanceReleased("node-worker", protocol.SlaveControlMessage{
		InstanceID:   spawned.Instance.ID,
		AllocationID: spawned.Allocation.ID,
	})
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 2)

	// Spawn a second resident and fail it on the slave: posts one join and one leave on failure.
	spawnedSecond, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       workThread.ID,
		IdempotencyKey: "spawn-resident-2",
		Handle:         "tester",
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, spawnedSecond.Allocation)
	require.Len(t, readOperatorLobbyPresenceMessages(t, service), 3)

	failureMessage := "process exited unexpectedly"
	service.handleInstanceFailed("node-worker", protocol.SlaveControlMessage{
		InstanceID:   spawnedSecond.Instance.ID,
		AllocationID: spawnedSecond.Allocation.ID,
		Error:        &failureMessage,
	})
	entries = readOperatorLobbyPresenceMessages(t, service)
	require.Len(t, entries, 4)
	assert.Equal(t, "join", entries[2].Labels["event"])
	assert.Equal(t, "leave", entries[3].Labels["event"])
	assert.Equal(t, entries[2].Labels["mailbox"], entries[3].Labels["mailbox"])

	// Auto-managed instance (used for plain dispatched task runs) posts neither join nor leave.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := clock.Now().Format(time.RFC3339Nano)
		autoInstance := protocol.AgentInstance{
			ID:          "inst-auto-test",
			ThreadID:    workThread.ID,
			Status:      "provisioning",
			AutoManaged: true,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		autoAllocation := protocol.InstanceAllocation{
			ID:         "alloc-auto-test",
			InstanceID: autoInstance.ID,
			NodeID:     "node-worker",
			HarnessID:  protocol.HarnessCodexCLI,
			Status:     "provisioning",
			CreatedAt:  nowText,
			UpdatedAt:  nowText,
		}
		state.Instances[autoInstance.ID] = autoInstance
		state.Allocations[autoAllocation.ID] = autoAllocation
		service.ensureInstanceMailboxInState(state, autoInstance, autoAllocation, nowText)

		autoInstance.Status = "released"
		state.Instances[autoInstance.ID] = autoInstance
		service.syncInstanceMailboxWithMutationInState(state, mutation, autoInstance.ID, nowText)
		return nil
	})
	require.NoError(t, err)
	assert.Len(t, readOperatorLobbyPresenceMessages(t, service), 4)
}

func TestLobbyPresence_HubRestartWithPersistedStore(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "hub")
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)

	clock := newControllableClock(time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC))
	gracePeriod := 10 * time.Second

	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "restart-secret",
		Now:                        clock.Now,
		LobbyPresenceGracePeriod:   gracePeriod,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)

	alphaBox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha-1", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)

	betaBox, err := service.RegisterClientMailbox("client-beta", "sess-beta-1", &protocol.ClientMailRegistration{
		RequestedName: "beta",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "feat-a",
	})
	require.NoError(t, err)

	gammaBox, err := service.RegisterClientMailbox("client-gamma", "sess-gamma-1", &protocol.ClientMailRegistration{
		RequestedName: "gamma",
		Host:          "macbook",
	})
	require.NoError(t, err)

	// Gamma disconnects cleanly at T+2s before the hub stops; alpha and beta remain online at shutdown.
	clock.Advance(2 * time.Second)
	service.DisconnectClientMailbox("sess-gamma-1")
	require.Len(t, readOperatorLobbyPresenceMessages(t, service), 3)

	service.Close()
	require.NoError(t, openedStore.Close())

	// Restart hub 5 minutes later (well past the 10s grace period relative to T+0).
	clock.Advance(5 * time.Minute)
	reopenedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	defer reopenedStore.Close()

	restarted, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      reopenedStore,
		Token:                      "restart-secret",
		Now:                        clock.Now,
		LobbyPresenceGracePeriod:   gracePeriod,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer restarted.Close()

	// At restart time: gamma was already offline for 5m (>10s), so its leave posts immediately;
	// alpha and beta were online at shutdown and are treated as going offline at startup time.
	assert.Equal(t, 1, restarted.processExpiredLobbyPresence())
	entries := readOperatorLobbyPresenceMessages(t, restarted)
	require.Len(t, entries, 4)
	assert.Equal(t, "leave", entries[3].Labels["event"])
	assert.Equal(t, gammaBox.ID, entries[3].Labels["mailbox"])

	// Inside one grace period after restart: alpha reconnects and posts no duplicate join.
	clock.Advance(gracePeriod - 1*time.Second)
	assert.Equal(t, 0, restarted.processExpiredLobbyPresence())
	reconnectedAlpha, err := restarted.RegisterClientMailbox("client-alpha", "sess-alpha-2", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)
	assert.Equal(t, alphaBox.ID, reconnectedAlpha.ID)
	assert.Equal(t, alphaBox.LobbyJoinedAt, reconnectedAlpha.LobbyJoinedAt)
	assert.Len(t, readOperatorLobbyPresenceMessages(t, restarted), 4)

	// After one full grace period from startup: beta (which did not reconnect) leaves; alpha stays.
	clock.Advance(1 * time.Second)
	assert.Equal(t, 1, restarted.processExpiredLobbyPresence())
	entries = readOperatorLobbyPresenceMessages(t, restarted)
	require.Len(t, entries, 5)
	assert.Equal(t, "leave", entries[4].Labels["event"])
	assert.Equal(t, betaBox.ID, entries[4].Labels["mailbox"])

	// When beta eventually reconnects after leaving, it posts a fresh join.
	clock.Advance(2 * time.Second)
	_, err = restarted.RegisterClientMailbox("client-beta", "sess-beta-2", &protocol.ClientMailRegistration{
		RequestedName: "beta",
		Host:          "macbook",
		Repository:    "Orchestra",
		Branch:        "feat-b",
	})
	require.NoError(t, err)
	entries = readOperatorLobbyPresenceMessages(t, restarted)
	require.Len(t, entries, 6)
	assert.Equal(t, "join", entries[5].Labels["event"])
	assert.Equal(t, betaBox.ID, entries[5].Labels["mailbox"])
	assert.Contains(t, entries[5].Body, "feat-b")
}

func TestLobbyPresence_PostRejectedForExternalCallers(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "reject-secret",
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "orch-1", SessionID: "sess-1"}
	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
	workThread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Work"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	residentTaskID := "task-res-presence"
	_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
		state.Tasks[residentTaskID] = protocol.Task{
			ID:           residentTaskID,
			ThreadID:     workThread.ID,
			Title:        "Resident Task",
			Instructions: "Work",
			Status:       "running",
			MaxAttempts:  3,
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}
		state.Instances["inst-res-presence"] = protocol.AgentInstance{
			ID:          "inst-res-presence",
			ThreadID:    workThread.ID,
			Handle:      "builder",
			Status:      "busy",
			AutoManaged: false,
			CreatedAt:   nowText,
			UpdatedAt:   nowText,
		}
		state.Runs["run-res-presence"] = protocol.Run{
			ID: "run-res-presence", ThreadID: workThread.ID, InstanceID: "inst-res-presence",
			TaskID: &residentTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	residentCaller := CallerIdentity{
		Kind:       "run",
		RunID:      "run-res-presence",
		TaskID:     residentTaskID,
		ThreadID:   workThread.ID,
		InstanceID: "inst-res-presence",
	}

	testCases := []struct {
		name     string
		caller   CallerIdentity
		threadID string
	}{
		{name: "orchestrator client posting presence to lobby", caller: orchestratorCaller, threadID: protocol.LobbyThreadID},
		{name: "orchestrator client posting presence to work thread", caller: orchestratorCaller, threadID: workThread.ID},
		{name: "resident instance posting presence to lobby", caller: residentCaller, threadID: protocol.LobbyThreadID},
		{name: "resident instance posting presence to own thread", caller: residentCaller, threadID: workThread.ID},
		{name: "operator posting presence to lobby", caller: operatorCaller, threadID: protocol.LobbyThreadID},
	}

	for index, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, postErr := service.PostRoomMessage(testCase.caller, PostRoomMessageInput{
				ThreadID:       testCase.threadID,
				IdempotencyKey: "reject-presence-" + string(rune('a'+index)),
				Kind:           protocol.RoomMessageKindPresence,
				Body:           "forged presence",
			})
			assertOperationErrorCode(t, postErr, "invalid_request")
		})
	}

	_, scheduleErr := service.ScheduleMessage(orchestratorCaller, ScheduleMessageInput{
		IdempotencyKey: "schedule-presence-1",
		TargetKind:     protocol.ScheduleTargetKindRoom,
		ThreadID:       protocol.LobbyThreadID,
		Kind:           protocol.RoomMessageKindPresence,
		Body:           "scheduled presence",
		InSeconds:      60,
	})
	assertOperationErrorCode(t, scheduleErr, "invalid_request")

	server := httptest.NewServer(service.Handler())
	defer server.Close()
	httpRequest, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		server.URL+"/api/threads/lobby/room/messages",
		strings.NewReader(`{"idempotencyKey":"http-presence-1","kind":"presence","body":"forged"}`),
	)
	require.NoError(t, err)
	httpRequest.Header.Set("Authorization", "Bearer reject-secret")
	httpRequest.Header.Set("Content-Type", "application/json")
	httpResponse, err := http.DefaultClient.Do(httpRequest)
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, httpResponse.StatusCode)
	require.NoError(t, httpResponse.Body.Close())
}

func TestLobbyPresence_ReadRoomFilteringAndOperatorWaitRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		clock := newControllableClock(time.Date(2026, 12, 21, 16, 0, 0, 0, time.UTC))
		service, err := NewService(ServiceOptions{
			Mode:                       ServiceModeOrchestrator,
			Store:                      openedStore,
			Token:                      "read-secret",
			Now:                        clock.Now,
			LobbyPresenceGracePeriod:   5 * time.Second,
			LobbyPresenceCheckInterval: time.Hour,
		})
		require.NoError(t, err)
		defer service.Close()

		orchestratorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-reader", SessionID: "sess-reader"}
		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
		workThread, _, err := service.CreateThread(orchestratorCaller, CreateThreadInput{Title: "Reader Thread"})
		require.NoError(t, err)

		nowText := service.nowUTC()
		residentTaskID := "task-res-read"
		_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
			state.Tasks[residentTaskID] = protocol.Task{
				ID:           residentTaskID,
				ThreadID:     workThread.ID,
				Title:        "Resident Reader",
				Instructions: "Work",
				Status:       "running",
				MaxAttempts:  3,
				CreatedAt:    nowText,
				UpdatedAt:    nowText,
			}
			state.Instances["inst-res-read"] = protocol.AgentInstance{
				ID:          "inst-res-read",
				ThreadID:    workThread.ID,
				Handle:      "reader",
				Status:      "busy",
				AutoManaged: false,
				CreatedAt:   nowText,
				UpdatedAt:   nowText,
			}
			state.Runs["run-res-read"] = protocol.Run{
				ID: "run-res-read", ThreadID: workThread.ID, InstanceID: "inst-res-read",
				TaskID: &residentTaskID, NodeID: "node-1", Status: "running", CreatedAt: nowText,
			}
			return nil
		})
		require.NoError(t, err)
		residentCaller := CallerIdentity{
			Kind:       "run",
			RunID:      "run-res-read",
			TaskID:     residentTaskID,
			ThreadID:   workThread.ID,
			InstanceID: "inst-res-read",
		}

		// Sequence 1: presence join.
		_, err = service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
			RequestedName: "alpha",
			Host:          "macbook",
			Repository:    "Orchestra",
			Branch:        "main",
		})
		require.NoError(t, err)

		// Sequence 2: normal finding.
		_, err = service.PostRoomMessage(orchestratorCaller, PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			IdempotencyKey: "finding-1",
			Kind:           "finding",
			Body:           "API contract finalized",
		})
		require.NoError(t, err)

		// Sequence 3: presence leave.
		service.DisconnectClientMailbox("sess-alpha")
		clock.Advance(5 * time.Second)
		require.Equal(t, 1, service.processExpiredLobbyPresence())

		testCases := []struct {
			name          string
			caller        CallerIdentity
			kinds         []string
			expectedKinds []string
		}{
			{
				name:          "agent default read omits presence",
				caller:        orchestratorCaller,
				kinds:         nil,
				expectedKinds: []string{"finding"},
			},
			{
				name:          "agent explicit presence kind returns presence entries",
				caller:        orchestratorCaller,
				kinds:         []string{protocol.RoomMessageKindPresence},
				expectedKinds: []string{protocol.RoomMessageKindPresence, protocol.RoomMessageKindPresence},
			},
			{
				name:          "agent mixed kinds returns finding and presence",
				caller:        orchestratorCaller,
				kinds:         []string{"finding", protocol.RoomMessageKindPresence},
				expectedKinds: []string{protocol.RoomMessageKindPresence, "finding", protocol.RoomMessageKindPresence},
			},
			{
				name:          "resident default read omits presence",
				caller:        residentCaller,
				kinds:         nil,
				expectedKinds: []string{"finding"},
			},
			{
				name:          "resident explicit presence kind returns presence entries",
				caller:        residentCaller,
				kinds:         []string{protocol.RoomMessageKindPresence},
				expectedKinds: []string{protocol.RoomMessageKindPresence, protocol.RoomMessageKindPresence},
			},
			{
				name:          "operator default read includes presence and finding",
				caller:        operatorCaller,
				kinds:         nil,
				expectedKinds: []string{protocol.RoomMessageKindPresence, "finding", protocol.RoomMessageKindPresence},
			},
		}

		for _, testCase := range testCases {
			readResult, readErr := service.ReadRoom(testCase.caller, ReadRoomInput{
				ThreadID:               protocol.LobbyThreadID,
				AfterSequence:          0,
				AfterSequenceSpecified: true,
				Kinds:                  testCase.kinds,
			})
			require.NoError(t, readErr, testCase.name)
			actualKinds := make([]string, 0, len(readResult.Messages))
			for _, message := range readResult.Messages {
				actualKinds = append(actualKinds, message.Kind)
			}
			assert.Equal(t, testCase.expectedKinds, actualKinds, testCase.name)
		}

		// Operator WaitRoom receives a live presence entry immediately when a member joins.
		afterSeq := int64(3)
		waitDone := make(chan WaitRoomResult, 1)
		waitErrors := make(chan error, 1)
		go func() {
			waited, waitErr := service.WaitRoom(t.Context(), operatorCaller, WaitRoomInput{
				ThreadID:            protocol.LobbyThreadID,
				AfterSequence:       &afterSeq,
				TimeoutMilliseconds: 2000,
			})
			if waitErr != nil {
				waitErrors <- waitErr
				return
			}
			waitDone <- waited
		}()

		synctest.Wait()
		_, err = service.RegisterClientMailbox("client-live", "sess-live", &protocol.ClientMailRegistration{
			RequestedName: "live-agent",
			Host:          "macbook",
		})
		require.NoError(t, err)

		select {
		case waitErr := <-waitErrors:
			require.NoError(t, waitErr)
		case waited := <-waitDone:
			require.Len(t, waited.Messages, 1)
			assert.Equal(t, protocol.RoomMessageKindPresence, waited.Messages[0].Kind)
			assert.Equal(t, "join", waited.Messages[0].Labels["event"])
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for operator WaitRoom to observe live presence join")
		}
	})
}

func TestLobbyPresence_NoDoorbellWakeOrUnreadIncrement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		clock := newControllableClock(time.Date(2026, 12, 21, 17, 0, 0, 0, time.UTC))
		service, err := NewService(ServiceOptions{
			Mode:                       ServiceModeOrchestrator,
			Store:                      openedStore,
			Token:                      "quiet-secret",
			Now:                        clock.Now,
			DoorbellDebounce:           20 * time.Millisecond,
			LobbyPresenceGracePeriod:   5 * time.Second,
			LobbyPresenceCheckInterval: time.Hour,
		})
		require.NoError(t, err)
		defer service.Close()

		httpServer := newInMemoryServer(t, service.Handler())
		defer httpServer.Close()

		// Connect a live WebSocket orchestrator client whose handle matches the host component ("macbook")
		// of another joining client's address ("builder@macbook") to verify presence never parses mentions
		// or pushes doorbells.
		wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/orchestrator-client"
		wsConnection, dialResponse, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": []string{"Bearer quiet-secret"}},
			HTTPClient: httpServer.Client(),
		})
		if dialResponse != nil && dialResponse.Body != nil {
			_ = dialResponse.Body.Close()
		}
		require.NoError(t, err)
		defer wsConnection.Close(websocket.StatusNormalClosure, "done")

		registerBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
			Type:            "register",
			ProtocolVersion: protocol.ProtocolVersion,
			ClientID:        "client-observer",
			SessionID:       "sess-observer",
			Mail: &protocol.ClientMailRegistration{
				RequestedName: "macbook",
				Host:          "local",
				PushCapable:   true,
			},
			At: clock.Now().Format(time.RFC3339Nano),
		})
		require.NoError(t, err)
		require.NoError(t, wsConnection.Write(t.Context(), websocket.MessageText, registerBytes))

		_, welcomeBytes, err := wsConnection.Read(t.Context())
		require.NoError(t, err)
		var welcome protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(welcomeBytes, &welcome))
		require.Equal(t, "welcome", welcome.Type)
		require.NotNil(t, welcome.Mailbox)

		// Seed an idle resident instance whose handle matches "builder" so any accidental wake would create a task.
		observerCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-observer", SessionID: "sess-observer"}
		workThread, _, err := service.CreateThread(observerCaller, CreateThreadInput{Title: "Quiet Thread"})
		require.NoError(t, err)

		nowText := service.nowUTC()
		_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
			instance := protocol.AgentInstance{
				ID:          "inst-idle-builder",
				ThreadID:    workThread.ID,
				Handle:      "builder",
				Status:      "idle",
				AutoManaged: false,
				CreatedAt:   nowText,
				UpdatedAt:   nowText,
			}
			allocation := protocol.InstanceAllocation{
				ID:         "alloc-idle-builder",
				InstanceID: instance.ID,
				NodeID:     "node-1",
				HarnessID:  protocol.HarnessCodexCLI,
				Status:     "active",
				CreatedAt:  nowText,
				UpdatedAt:  nowText,
			}
			state.Instances[instance.ID] = instance
			state.Allocations[allocation.ID] = allocation
			service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
			return nil
		})
		require.NoError(t, err)

		// Start listening for any unexpected server messages on the WebSocket.
		unexpectedMessages := make(chan protocol.OrchestratorServerMessage, 8)
		readContext, cancelRead := context.WithCancel(t.Context())
		defer cancelRead()
		go func() {
			for {
				_, payload, readErr := wsConnection.Read(readContext)
				if readErr != nil {
					return
				}
				var incoming protocol.OrchestratorServerMessage
				if json.Unmarshal(payload, &incoming) == nil {
					unexpectedMessages <- incoming
				}
			}
		}()

		// Register and later expire a client whose address mentions both "builder" and "@macbook".
		_, err = service.RegisterClientMailbox("client-joiner", "sess-joiner", &protocol.ClientMailRegistration{
			RequestedName: "builder",
			Host:          "macbook",
			Repository:    "Orchestra",
			Branch:        "main",
		})
		require.NoError(t, err)

		service.DisconnectClientMailbox("sess-joiner")
		clock.Advance(5 * time.Second)
		require.Equal(t, 1, service.processExpiredLobbyPresence())

		// Give any async doorbell debounce timers time to fire if they were erroneously scheduled.
		synctest.Sleep(time.Second)
		select {
		case unexpected := <-unexpectedMessages:
			t.Fatalf("received unexpected WebSocket message %q for presence entry: %+v", unexpected.Type, unexpected)
		default:
		}

		// Verify no wake tasks, no mail messages, and no unread counts were produced.
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			assert.Empty(t, state.Tasks)
			assert.Empty(t, state.MailMessages)
			assert.Equal(t, int64(0), state.Instances["inst-idle-builder"].LastReadRoomSequence)
			return nil
		}))
		observerMailbox, err := service.GetMailIdentity(observerCaller)
		require.NoError(t, err)
		assert.Equal(t, 0, observerMailbox.UnreadCount)

		// Verify WaitForActivity on the lobby by an agent does not wake on presence entries.
		afterZero := int64(0)
		waitResult, err := service.WaitForActivity(t.Context(), observerCaller, WaitForActivityInput{
			ThreadID:            protocol.LobbyThreadID,
			AfterRoomSequence:   &afterZero,
			TimeoutMilliseconds: 50,
		})
		require.NoError(t, err)
		assert.True(t, waitResult.TimedOut)
		assert.Empty(t, waitResult.RoomMessages)
		assert.Empty(t, waitResult.Events)
		assert.Empty(t, waitResult.WakeSources)
	})
}

func TestLobbyPresence_WriteFailureLoggedWithoutFailingRegistrationOrDisconnect(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	var logBuffer bytes.Buffer
	logger := activitylog.New(activitylog.Options{
		Writer: &logBuffer,
		Level:  activitylog.LevelWarn,
		Format: activitylog.FormatText,
	})

	service, err := NewService(ServiceOptions{
		Mode:                       ServiceModeOrchestrator,
		Store:                      openedStore,
		Token:                      "failure-secret",
		Logger:                     logger,
		LobbyPresenceCheckInterval: time.Hour,
	})
	require.NoError(t, err)
	defer service.Close()

	// Remove the lobby thread from state to force presence append failure.
	_, err = openedStore.Mutate(func(state *store.State, _ *store.Mutation) error {
		delete(state.Threads, protocol.LobbyThreadID)
		return nil
	})
	require.NoError(t, err)

	registered, err := service.RegisterClientMailbox("client-resilient", "sess-resilient", &protocol.ClientMailRegistration{
		RequestedName: "resilient",
		Host:          "macbook",
	})
	require.NoError(t, err)
	assert.Equal(t, "online", registered.Status)
	assert.Empty(t, registered.LobbyJoinedAt)
	assert.Contains(t, logBuffer.String(), "failed to write lobby presence entry")

	service.DisconnectClientMailbox("sess-resilient")
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		stored, exists := state.Mailboxes[registered.ID]
		require.True(t, exists)
		assert.Equal(t, "offline", stored.Status)
		return nil
	}))
}
