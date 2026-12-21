package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// The high-water mark in thread_room_heads survives even an empty Lobby.
// Only the selected rows and their per-message metadata are removed.
type lobbyChanges struct {
	removed map[int64]bool
	pinned  *protocol.RoomMessage
}

func (mutation *Mutation) PruneLobby(state *State, expired map[int64]bool) {
	if len(expired) == 0 {
		return
	}
	mutation.lobby.removed = expired
	state.RoomMessages[protocol.LobbyThreadID] = slices.DeleteFunc(state.RoomMessages[protocol.LobbyThreadID], func(message protocol.RoomMessage) bool {
		if !expired[message.Sequence] {
			return false
		}
		delete(state.LobbyMessageAuthorMailboxes, message.ID)
		return true
	})
	for key, receipt := range state.RoomMessageReceipts {
		if protocol.IsLobbyThreadID(receipt.ThreadID) && expired[receipt.Sequence] {
			delete(state.RoomMessageReceipts, key)
		}
	}
}

// SetLobbyPin returns whether the sequence still exists in the Lobby.
func (mutation *Mutation) SetLobbyPin(state *State, sequence int64, pinned bool) bool {
	messages := state.RoomMessages[protocol.LobbyThreadID]
	for i := range messages {
		if messages[i].Sequence == sequence {
			messages[i].Pinned = pinned
			mutation.lobby.pinned = &messages[i]
			return true
		}
	}
	return false
}

func (changes lobbyChanges) commit(ctx context.Context, tx *sql.Tx) error {
	if len(changes.removed) > 0 {
		stmt, err := tx.PrepareContext(ctx, "DELETE FROM thread_room_messages WHERE thread_id = ? AND sequence = ?")
		if err != nil {
			return err
		}
		defer stmt.Close()
		for sequence := range changes.removed {
			if _, err = stmt.ExecContext(ctx, protocol.LobbyThreadID, sequence); err != nil {
				return err
			}
		}
	}
	if message := changes.pinned; message != nil {
		payload, err := json.Marshal(message)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE thread_room_messages SET payload_json = ? WHERE thread_id = ? AND sequence = ?", string(payload), protocol.LobbyThreadID, message.Sequence)
		return err
	}
	return nil
}
