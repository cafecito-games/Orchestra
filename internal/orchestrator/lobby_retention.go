package orchestrator

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// LobbyRetention uses zero to keep a category indefinitely, or to disable
// scheduled cleanup while retaining the operator's manual cleanup command.
type LobbyRetention struct {
	Messages  time.Duration
	Presence  time.Duration
	Decisions time.Duration
	Offline   time.Duration
	Interval  time.Duration
}

func defaultLobbyRetention() LobbyRetention {
	return LobbyRetention{
		Messages:  7 * 24 * time.Hour,
		Presence:  24 * time.Hour,
		Decisions: 30 * 24 * time.Hour,
		Offline:   7 * 24 * time.Hour,
		Interval:  time.Hour,
	}
}

func (policy LobbyRetention) validate() error {
	if min(policy.Messages, policy.Presence, policy.Decisions, policy.Offline, policy.Interval) < 0 {
		return errors.New("lobby retention durations and cleanup interval must be non-negative")
	}
	return nil
}

type LobbyCleanupResult struct {
	DryRun    bool `json:"dryRun"`
	Messages  int  `json:"messages"`
	Presence  int  `json:"presence"`
	Decisions int  `json:"decisions"`
	Offline   int  `json:"offline"`
}

func (result LobbyCleanupResult) TotalMessages() int {
	return result.Messages + result.Presence + result.Decisions
}

func lobbyExpired(timestamp string, now time.Time, age time.Duration) bool {
	if age <= 0 {
		return false
	}
	created, ok := protocol.ParseTimestamp(timestamp)
	return ok && !created.After(now.Add(-age))
}

// A nil mutation is a read-only preview. Applied sweeps select and remove
// entries under the same store lock so a concurrent pin or reconnect wins
// if it committed before the sweep.
func (policy LobbyRetention) sweep(state *store.State, mutation *store.Mutation, now time.Time) LobbyCleanupResult {
	result := LobbyCleanupResult{DryRun: mutation == nil}
	expired := make(map[int64]bool)
	for _, message := range state.RoomMessages[protocol.LobbyThreadID] {
		if message.Pinned {
			continue
		}
		age, count := policy.Messages, &result.Messages
		switch message.Kind {
		case protocol.RoomMessageKindPresence:
			age, count = policy.Presence, &result.Presence
		case "decision", "contract":
			age, count = policy.Decisions, &result.Decisions
		}
		if lobbyExpired(message.CreatedAt, now, age) {
			(*count)++
			if mutation != nil {
				expired[message.Sequence] = true
			}
		}
	}
	for id, mailbox := range state.Mailboxes {
		if mailbox.Kind != "mcp-session" || mailbox.Status != "offline" || mailbox.LobbyHidden || mailbox.LobbyJoinedAt != "" {
			continue
		}
		// Incoming mail changes UpdatedAt even while the recipient is away.
		if lobbyExpired(cmp.Or(mailbox.LastSeenAt, mailbox.UpdatedAt), now, policy.Offline) {
			result.Offline++
			if mutation != nil {
				// Keep the address, aliases, direct mail and read cursor for reconnect.
				mailbox.LobbyHidden = true
				state.Mailboxes[id] = mailbox
			}
		}
	}
	if len(expired) > 0 {
		mutation.PruneLobby(state, expired)
		emitLobbyHistoryChange(mutation)
	}
	return result
}

func emitLobbyHistoryChange(mutation *store.Mutation) {
	mutation.EmitEvent(protocol.TaskEventEntry{
		ThreadID: protocol.LobbyThreadID,
		Type:     "lobby.history_changed",
		Summary:  "Lobby history updated",
	})
}

func (service *Service) cleanupLobby(apply bool) (LobbyCleanupResult, error) {
	now := service.now()
	var result LobbyCleanupResult
	// Skip the full state clone and transaction when no entries are due.
	err := service.store.Read(func(state *store.State) error {
		result = service.lobbyRetention.sweep(state, nil, now)
		return nil
	})
	if err != nil || !apply || (result.TotalMessages() == 0 && result.Offline == 0) {
		result.DryRun = !apply
		return result, err
	}
	_, err = service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		result = service.lobbyRetention.sweep(state, mutation, now)
		return nil
	})
	if err == nil {
		service.logger.Info("lobby", "retention cleanup completed",
			activitylog.Int("removed", result.TotalMessages()), activitylog.Int("hidden", result.Offline))
	}
	return result, err
}

func (service *Service) runLobbyCleanupLoop(ctx context.Context) {
	ticker := time.NewTicker(service.lobbyRetention.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := service.cleanupLobby(true); err != nil {
				service.logger.Warn("lobby", "retention cleanup failed", activitylog.String("error", err.Error()))
			}
		}
	}
}

func (service *Service) setLobbyPin(sequence int64, pinned bool) error {
	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		if !mutation.SetLobbyPin(state, sequence, pinned) {
			return notFound(fmt.Sprintf("no retained lobby message #%d", sequence))
		}
		emitLobbyHistoryChange(mutation)
		return nil
	})
	return err
}

func decodeLobbyRequest(writer http.ResponseWriter, request *http.Request, input any) bool {
	if request.Method != http.MethodPost {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return false
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1024))
	decoder.DisallowUnknownFields()
	if decoder.Decode(input) != nil || decoder.Decode(new(any)) != io.EOF {
		writeOperationError(writer, invalidRequest("expected a single JSON request body"))
		return false
	}
	return true
}

func (service *Service) handleLobbyCleanup(writer http.ResponseWriter, request *http.Request) {
	var input struct {
		Apply bool `json:"apply"`
	}
	if !decodeLobbyRequest(writer, request, &input) {
		return
	}
	result, err := service.cleanupLobby(input.Apply)
	if err != nil {
		writeOperationError(writer, err)
		return
	}
	writeJSONResponse(writer, http.StatusOK, result)
}

func (service *Service) handleLobbyPin(writer http.ResponseWriter, request *http.Request) {
	var input struct {
		Sequence int64 `json:"sequence"`
		Pinned   *bool `json:"pinned"`
	}
	if !decodeLobbyRequest(writer, request, &input) {
		return
	}
	if input.Sequence < 1 || input.Pinned == nil {
		writeOperationError(writer, invalidRequest("positive sequence and pinned boolean are required"))
		return
	}
	if err := service.setLobbyPin(input.Sequence, *input.Pinned); err != nil {
		writeOperationError(writer, err)
		return
	}
	writeJSONResponse(writer, http.StatusOK, input)
}
