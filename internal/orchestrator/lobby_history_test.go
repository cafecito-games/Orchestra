package orchestrator

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestLobbyHistoryPreview(t *testing.T) {
	hub, _, _ := openTestLobbyCursorService(t, ServiceModeOrchestrator)
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "consumer", SessionID: "catch-up"}
	_, err := hub.RegisterClientMailbox(caller.ClientID, caller.SessionID, &protocol.ClientMailRegistration{Repository: "engine"})
	require.NoError(t, err)
	operator := CallerIdentity{Kind: "operator"}
	post := func(channel, kind, body string) int64 {
		t.Helper()
		result, postErr := hub.PostRoomMessage(operator, PostRoomMessageInput{
			ThreadID: "lobby", Channel: channel, Kind: kind, IdempotencyKey: body, Body: body, Labels: map[string]string{"area": "api"},
		})
		require.NoError(t, postErr)
		return result.Message.Sequence
	}
	first := post("main", "decision", "handoff v1")
	require.NoError(t, hub.setLobbyPin(first, true))
	second := post("engine", "decision", "handoff v2")
	post("engine", "finding", "handoff status")
	third := post("main", "decision", "handoff v3")
	post("main", "decision", "unrelated")
	hidden := post("private", "decision", "handoff private")
	read := func(input ReadRoomInput) ReadRoomResult {
		t.Helper()
		input.ThreadID = "lobby"
		input.Latest = true
		result, readErr := hub.ReadRoom(caller, input)
		require.NoError(t, readErr)
		assert.Empty(t, result.Path)
		return result
	}
	query := ReadRoomInput{Search: "HANDOFF", Kinds: []string{"decision"}, Labels: []string{"area=api"}, Limit: 2}
	latest := read(query)
	require.Len(t, latest.Messages, 2)
	assert.Equal(t, second, latest.Messages[0].Sequence)
	assert.Equal(t, third, latest.Messages[1].Sequence)
	assert.True(t, latest.HasMore)
	assert.Equal(t, second, latest.NextBeforeSequence)
	assert.Zero(t, latest.LastReadSequence)
	assert.Zero(t, latest.ThroughSequence)
	post("engine", "decision", "handoff v4")
	query.BeforeSequence = &latest.NextBeforeSequence
	older := read(query)
	require.Len(t, older.Messages, 1)
	assert.Equal(t, first, older.Messages[0].Sequence)
	assert.True(t, older.Messages[0].Pinned)
	assert.False(t, older.HasMore)
	assert.Zero(t, older.NextBeforeSequence)
	query.BeforeSequence = &first
	empty := read(query)
	assert.NotNil(t, empty.Messages)
	assert.Empty(t, empty.Messages)
	assert.False(t, empty.HasMore)
	assert.Empty(t, read(ReadRoomInput{Labels: []string{"area=other"}}).Messages)
	assert.Len(t, read(ReadRoomInput{Pinned: true}).Messages, 1)
	assert.Len(t, read(ReadRoomInput{Kinds: []string{"presence"}}).Messages, 1)
	assert.Len(t, read(ReadRoomInput{}).Messages, 6)
	explicit := read(ReadRoomInput{Channel: "private"})
	require.Len(t, explicit.Messages, 1)
	assert.Equal(t, hidden, explicit.Messages[0].Sequence)
	caller.Scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead}, RoomChannels: []string{"main"}}
	assert.Empty(t, read(ReadRoomInput{Channel: "*", Search: "private"}).Messages)
	_, err = hub.ReadRoom(caller, ReadRoomInput{ThreadID: "lobby", Channel: "private", Latest: true})
	assertOperationErrorCode(t, err, "forbidden")
	caller.Scope = nil
	unread, err := hub.ReadRoom(caller, ReadRoomInput{ThreadID: "lobby", Limit: 1})
	require.NoError(t, err)
	require.Len(t, unread.Messages, 1)
	assert.Equal(t, first, unread.Messages[0].Sequence)
	historical := read(ReadRoomInput{Pinned: true})
	require.Len(t, historical.Messages, 1)
	assert.Equal(t, first, historical.Messages[0].Sequence)
	assert.Equal(t, unread.LastReadSequence, historical.LastReadSequence)
	assert.Equal(t, unread.LastReadSequence, historical.ThroughSequence)
}

func TestLobbyHistoryDefaultWindowAndGaps(t *testing.T) {
	clock := newControllableClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	db, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	hub, err := NewService(ServiceOptions{Mode: ServiceModeRelay, Store: db, Now: clock.Now})
	require.NoError(t, err)
	defer hub.Close()
	admin := CallerIdentity{Kind: "operator"}
	for i := range protocol.DefaultLobbyHistoryLimit + 2 {
		_, err := hub.PostRoomMessage(admin, PostRoomMessageInput{ThreadID: "lobby", Kind: "decision", IdempotencyKey: fmt.Sprintf("decision-%d", i), Body: "keep"})
		require.NoError(t, err)
	}
	latest, err := hub.ReadRoom(admin, ReadRoomInput{ThreadID: "lobby", Latest: true})
	require.NoError(t, err)
	require.Len(t, latest.Messages, protocol.DefaultLobbyHistoryLimit)
	assert.Equal(t, int64(3), latest.NextBeforeSequence)
	require.NoError(t, hub.setLobbyPin(1, true))
	require.NoError(t, hub.setLobbyPin(4, true))
	require.NoError(t, hub.setLobbyPin(7, true))
	clock.Advance(31 * 24 * time.Hour)
	cleanup, err := hub.cleanupLobby(true)
	require.NoError(t, err)
	require.Equal(t, protocol.DefaultLobbyHistoryLimit-1, cleanup.Decisions)
	page, err := hub.ReadRoom(admin, ReadRoomInput{ThreadID: "lobby", Latest: true, Limit: 2})
	require.NoError(t, err)
	require.Len(t, page.Messages, 2)
	assert.Equal(t, int64(4), page.NextBeforeSequence)
	assert.Equal(t, int64(7), page.Messages[1].Sequence)
	older, err := hub.ReadRoom(admin, ReadRoomInput{ThreadID: "lobby", Latest: true, BeforeSequence: &page.NextBeforeSequence})
	require.NoError(t, err)
	require.Len(t, older.Messages, 1)
	assert.Equal(t, int64(1), older.Messages[0].Sequence)
	assert.False(t, older.HasMore)
}

func TestLobbyHistoryInvalidArguments(t *testing.T) {
	hub, _, _ := openTestLobbyCursorService(t, ServiceModeRelay)
	for name, raw := range map[string]string{
		"mixed cursors":   `{"threadId":"lobby","latest":true,"afterSequence":0}`,
		"before zero":     `{"threadId":"lobby","latest":true,"beforeSequence":0}`,
		"before negative": `{"threadId":"lobby","latest":true,"beforeSequence":-1}`,
		"before only":     `{"threadId":"lobby","beforeSequence":4}`,
		"other room":      `{"threadId":"work","latest":true}`,
		"search only":     `{"threadId":"lobby","search":"x"}`,
		"pins only":       `{"threadId":"lobby","pinned":true}`,
		"blank":           `{"threadId":"lobby","latest":true,"search":"  "}`,
		"long":            `{"threadId":"lobby","latest":true,"search":"` + strings.Repeat("a", 257) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			var input ReadRoomInput
			require.NoError(t, json.Unmarshal([]byte(raw), &input))
			_, err := hub.ReadRoom(CallerIdentity{Kind: "operator"}, input)
			assertOperationErrorCode(t, err, "invalid_request")
		})
	}
}
