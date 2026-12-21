package orchestrator

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestLobbyRetentionConfiguration(t *testing.T) {
	for _, mode := range []ServiceMode{ServiceModeOrchestrator, ServiceModeRelay} {
		t.Run(string(mode), func(t *testing.T) {
			parse := ParseConfiguration
			if mode == ServiceModeRelay {
				parse = ParseRelayConfiguration
			}
			env := map[string]string{}
			lookup := func(key string) (string, bool) {
				value, exists := env[key]
				return value, exists
			}
			cfg, err := parse([]string{"--config", "none"}, lookup)
			require.NoError(t, err)
			assert.Equal(t, defaultLobbyRetention(), *cfg.LobbyRetention)

			config := filepath.Join(t.TempDir(), "config.toml")
			require.NoError(t, os.WriteFile(config, []byte(`
[default]
lobby-retention = "3h"
lobby-presence-retention = "1h"
lobby-decision-retention = "60h"
lobby-offline-retention = "0"
[default.master]
lobby-cleanup-interval = "30m"
[default.relay]
lobby-cleanup-interval = "30m"
`), 0o600))
			env["ORCHESTRA_LOBBY_RETENTION"] = "4h"
			env["ORCHESTRA_LOBBY_PRESENCE_RETENTION"] = "2h"
			cfg, err = parse([]string{"--config", config, "--lobby-retention", "5h"}, lookup)
			require.NoError(t, err)
			assert.Equal(t, LobbyRetention{Messages: 5 * time.Hour, Presence: 2 * time.Hour, Decisions: 60 * time.Hour, Interval: 30 * time.Minute}, *cfg.LobbyRetention)
			for _, args := range [][]string{
				{"--lobby-cleanup-interval", "-1s"},
				{"--lobby-decision-retention", "-1h"},
				{"--lobby-retention", "invalid"},
			} {
				_, err = parse(args, lookup)
				require.Error(t, err)
			}
			env["ORCHESTRA_LOBBY_CLEANUP_INTERVAL"] = "oops"
			_, err = parse(nil, lookup)
			require.ErrorContains(t, err, "ORCHESTRA_LOBBY_CLEANUP_INTERVAL")
		})
	}
}

func TestLobbyRetention_HistorySurvivesRestartAndGaps(t *testing.T) {
	directory := t.TempDir()
	clock := newControllableClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	withHub := func(run func(*Service)) {
		t.Helper()
		db, err := store.Open(directory)
		require.NoError(t, err)
		defer db.Close()
		hub, err := NewService(ServiceOptions{Store: db, Now: clock.Now})
		require.NoError(t, err)
		defer hub.Close()
		run(hub)
	}
	admin := CallerIdentity{Kind: "operator", OperatorID: "test"}
	var project string

	// Prune between retained entries and after the final retained entry.
	withHub(func(hub *Service) {
		thread, _, err := hub.CreateThread(admin, CreateThreadInput{Title: "project"})
		require.NoError(t, err)
		project = thread.ID
		_, err = hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: project, Kind: "finding", IdempotencyKey: "project", Body: "keep project history"})
		require.NoError(t, err)
		for _, kind := range []string{"question", "decision", "answer", "contract", "guidance"} {
			_, err = hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", Kind: kind, IdempotencyKey: kind, Body: "body-" + kind})
			require.NoError(t, err)
		}
		require.NoError(t, hub.setLobbyPin(1, true))
		path, ok, err := hub.store.RoomJSONLPath("lobby")
		require.NoError(t, err)
		require.True(t, ok)
		mirror, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Contains(t, string(mirror), `"pinned":true`)
		clock.Advance(7 * 24 * time.Hour)
		preview, err := hub.cleanupLobby(false)
		require.NoError(t, err)
		assert.Equal(t, LobbyCleanupResult{DryRun: true, Messages: 2}, preview)
		unchanged, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, mirror, unchanged)
		before, err := hub.WaitRoom(t.Context(), admin, WaitRoomInput{ThreadID: "lobby"})
		require.NoError(t, err)
		applied, err := hub.cleanupLobby(true)
		require.NoError(t, err)
		assert.Equal(t, LobbyCleanupResult{Messages: 2}, applied)
		after, err := hub.WaitRoom(t.Context(), admin, WaitRoomInput{ThreadID: "lobby", AfterSequence: new(int64(2)), EventCursor: before.EventCursor})
		require.NoError(t, err)
		require.Len(t, after.Messages, 1)
		assert.Equal(t, int64(4), after.Messages[0].Sequence)
		assert.Equal(t, int64(5), after.ThroughSequence)
		require.Len(t, after.Events, 1)
		assert.Equal(t, "lobby.history_changed", after.Events[0].Type)
		mirror, err = os.ReadFile(path)
		require.NoError(t, err)
		assert.NotContains(t, string(mirror), "body-answer")
		assert.NotContains(t, string(mirror), "body-guidance")
		assert.Contains(t, string(mirror), "body-decision")
		_, err = hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", Kind: "answer", Body: "reply", IdempotencyKey: "reply", ReplyToSequence: new(int64(3))})
		require.ErrorContains(t, err, "expired")
	})

	// Reopen to verify the persisted pin, then unpin and expire the last entry.
	withHub(func(hub *Service) {
		history, err := hub.ReadRoom(admin, ReadRoomInput{ThreadID: "lobby"})
		require.NoError(t, err)
		require.Len(t, history.Messages, 3)
		assert.True(t, history.Messages[0].Pinned)
		assert.Equal(t, int64(5), history.HeadSequence)
		clock.Advance(23 * 24 * time.Hour)
		result, err := hub.cleanupLobby(true)
		require.NoError(t, err)
		assert.Equal(t, LobbyCleanupResult{Decisions: 2}, result)
		require.NoError(t, hub.setLobbyPin(1, false))
		result, err = hub.cleanupLobby(true)
		require.NoError(t, err)
		assert.Equal(t, LobbyCleanupResult{Messages: 1}, result)
		result, err = hub.cleanupLobby(true)
		require.NoError(t, err)
		assert.Equal(t, LobbyCleanupResult{}, result)
		path, ok, err := hub.store.RoomJSONLPath("lobby")
		require.NoError(t, err)
		require.True(t, ok)
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Empty(t, data)
	})

	// Both presence events and regular posts must continue after the old head.
	withHub(func(hub *Service) {
		require.NoError(t, hub.store.Read(func(state *store.State) error {
			assert.Empty(t, state.RoomMessages["lobby"])
			assert.Len(t, state.RoomMessages[project], 1)
			assert.Len(t, state.RoomMessageReceipts, 1)
			return nil
		}))
		_, err := hub.RegisterClientMailbox("reader", "session", nil)
		require.NoError(t, err)
		posted, err := hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", Kind: "guidance", Body: "new", IdempotencyKey: "fresh"})
		require.NoError(t, err)
		assert.Equal(t, int64(7), posted.Message.Sequence)
		entries := readOperatorLobbyPresenceMessages(t, hub)
		require.Len(t, entries, 1)
		assert.Equal(t, int64(6), entries[0].Sequence)
	})
}

func TestLobbyRetention_OfflineRosterPreservesDirectMailAndCursor(t *testing.T) {
	clock := newControllableClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	db, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	hub, err := NewService(ServiceOptions{Store: db, Now: clock.Now, LobbyPresenceCheckInterval: time.Hour})
	require.NoError(t, err)
	defer hub.Close()
	agent := CallerIdentity{Kind: "orchestrator-client", ClientID: "alice", SessionID: "first"}
	mailbox, err := hub.RegisterClientMailbox(agent.ClientID, agent.SessionID, &protocol.ClientMailRegistration{Host: "test", RequestedName: "alice"})
	require.NoError(t, err)
	_, err = hub.PostRoomMessage(agent, PostRoomMessageInput{ThreadID: "lobby", Kind: "question", Body: "old", IdempotencyKey: "old"})
	require.NoError(t, err)
	seen, err := hub.ReadRoom(agent, ReadRoomInput{ThreadID: "lobby"})
	require.NoError(t, err)
	require.Positive(t, seen.LastReadSequence)
	hub.DisconnectClientMailbox(agent.SessionID)
	clock.Advance(time.Minute)
	require.Equal(t, 1, hub.processExpiredLobbyPresence())
	admin := CallerIdentity{Kind: "operator", OperatorID: "admin"}
	_, err = hub.SendMail(admin, SendMailInput{To: mailbox.Address, Body: "keep me", IdempotencyKey: "letter"})
	require.NoError(t, err)
	clock.Advance(24 * time.Hour)
	result, err := hub.cleanupLobby(true)
	require.NoError(t, err)
	assert.Equal(t, LobbyCleanupResult{Presence: 2}, result)
	clock.Advance(7 * 24 * time.Hour)
	_, err = hub.RegisterClientMailbox("online", "active", nil)
	require.NoError(t, err)
	_, err = hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", Kind: "guidance", Body: "fresh", IdempotencyKey: "fresh"})
	require.NoError(t, err)
	preview, err := hub.cleanupLobby(false)
	require.NoError(t, err)
	assert.Equal(t, LobbyCleanupResult{DryRun: true, Messages: 1, Offline: 1}, preview)
	result, err = hub.cleanupLobby(true)
	require.NoError(t, err)
	assert.Equal(t, LobbyCleanupResult{Messages: 1, Offline: 1}, result)
	require.NoError(t, db.Read(func(state *store.State) error {
		assert.True(t, state.Mailboxes[mailbox.ID].LobbyHidden)
		assert.Equal(t, seen.LastReadSequence, state.Mailboxes[mailbox.ID].LobbyReadSequence)
		assert.Empty(t, state.LobbyMessageAuthorMailboxes)
		return nil
	}))
	roster, err := hub.ListMailboxes(ListMailboxesInput{Host: "test"})
	require.NoError(t, err)
	assert.Empty(t, roster.Mailboxes)
	directory, err := hub.ListMailboxes(ListMailboxesInput{Host: "test", IncludeHidden: true})
	require.NoError(t, err)
	require.Len(t, directory.Mailboxes, 1)
	assert.Equal(t, mailbox.ID, directory.Mailboxes[0].ID)
	agent.SessionID = "second"
	back, err := hub.RegisterClientMailbox(agent.ClientID, agent.SessionID, nil)
	require.NoError(t, err)
	assert.Equal(t, mailbox.ID, back.ID)
	assert.False(t, back.LobbyHidden)
	unread, err := hub.ReadMail(agent, ReadMailInput{UnreadOnly: true})
	require.NoError(t, err)
	require.Len(t, unread.Messages, 1)
	assert.Equal(t, "keep me", unread.Messages[0].Body)
	catchup, err := hub.ReadRoom(agent, ReadRoomInput{ThreadID: "lobby"})
	require.NoError(t, err)
	require.Len(t, catchup.Messages, 1)
	assert.Equal(t, "fresh", catchup.Messages[0].Body)
}

func TestLobbyRetention_TimerAndAdminAccess(t *testing.T) {
	for _, mode := range []ServiceMode{ServiceModeOrchestrator, ServiceModeRelay} {
		t.Run(string(mode), func(t *testing.T) {
			db, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer db.Close()
			clock := newControllableClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			policy := LobbyRetention{Messages: time.Hour, Interval: 20 * time.Millisecond}
			service, err := NewService(ServiceOptions{Mode: mode, Token: "test-master", Store: db, Now: clock.Now, LobbyRetention: &policy})
			require.NoError(t, err)
			defer service.Close()
			admin := CallerIdentity{Kind: "operator", OperatorID: "test"}
			grant, err := service.CreateAccessGrant(admin, CreateAccessGrantInput{Scope: protocol.AccessGrantScope{Operations: []string{"read", "post"}, ThreadIDs: []string{"lobby"}}})
			require.NoError(t, err)
			for _, kind := range []string{"finding", "guidance", "decision"} {
				_, err = service.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", IdempotencyKey: kind, Kind: kind, Body: kind})
				require.NoError(t, err)
			}
			handler := service.Handler()
			for _, tc := range []struct {
				path, body, token string
				status            int
			}{
				{"cleanup", `{"apply":true}`, "", 401},
				{"cleanup", `{"apply":true}`, grant.Token, 403},
				{"pin", `{"sequence":2,"pinned":true}`, grant.Token, 403},
				{"cleanup", `{"apply":true}{}`, "test-master", 400},
				{"pin", `{"sequence":2}`, "test-master", 400},
				{"pin", `{"sequence":10,"pinned":false}`, "test-master", 404},
				{"pin", `{"sequence":1,"pinned":true}`, "test-master", 200},
			} {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/lobby/"+tc.path, strings.NewReader(tc.body))
				if tc.token != "" {
					req.Header.Set("Authorization", "Bearer "+tc.token)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, tc.status, rec.Code, tc.path)
			}
			clock.Advance(31 * 24 * time.Hour)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				history, err := service.ReadRoom(admin, ReadRoomInput{ThreadID: "lobby"})
				require.NoError(c, err)
				require.Len(c, history.Messages, 2)
				assert.True(c, history.Messages[0].Pinned)
				assert.Equal(c, "decision", history.Messages[1].Kind)
			}, 3*time.Second, 10*time.Millisecond)
		})
	}
}
