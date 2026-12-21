package store

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestLobbyCleanup_RollbackKeepsHistoryAndMirror(t *testing.T) {
	directory := t.TempDir()
	db, err := Open(directory)
	require.NoError(t, err)
	const lobby = protocol.LobbyThreadID
	_, err = db.Mutate(func(state *State, _ *Mutation) error {
		const now = "2026-01-01T00:00:00Z"
		state.Threads[lobby] = protocol.Thread{ID: lobby, CreatedAt: now, UpdatedAt: now}
		state.RoomMessages[lobby] = []protocol.RoomMessage{
			{ID: "message1", ThreadID: lobby, Sequence: 1, Kind: "question", Body: "keep", CreatedAt: now},
		}
		state.LobbyMessageAuthorMailboxes["message1"] = "author"
		state.RoomMessageReceipts["first"] = protocol.RoomMessageReceipt{ThreadID: lobby, Sequence: 1}
		return nil
	})
	require.NoError(t, err)
	path, ok, err := db.RoomJSONLPath(lobby)
	require.NoError(t, err)
	require.True(t, ok)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	// Fail after the receipt and author metadata have been removed in the transaction.
	_, err = db.database.ExecContext(t.Context(), `CREATE TRIGGER abort_delete BEFORE DELETE ON thread_room_messages
		BEGIN SELECT RAISE(ABORT, 'simulated failure'); END`)
	require.NoError(t, err)
	_, err = db.Mutate(func(state *State, mutation *Mutation) error {
		mutation.PruneLobby(state, map[int64]bool{1: true})
		return nil
	})
	require.ErrorContains(t, err, "simulated failure")
	check := func(state *State) error {
		assert.Len(t, state.RoomMessages[lobby], 1)
		assert.Contains(t, state.RoomMessageReceipts, "first")
		assert.Equal(t, "author", state.LobbyMessageAuthorMailboxes["message1"])
		return nil
	}
	require.NoError(t, db.Read(check))
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, before, after)
	require.NoError(t, db.Close())
	reopened, err := Open(directory)
	require.NoError(t, err)
	defer reopened.Close()
	require.NoError(t, reopened.Read(check))
}
