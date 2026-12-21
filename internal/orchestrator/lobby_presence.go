package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

const (
	defaultLobbyPresenceGracePeriod   = 60 * time.Second
	minimumLobbyPresenceCheckInterval = 10 * time.Millisecond
	maximumLobbyPresenceCheckInterval = 5 * time.Second

	lobbyPresenceEventJoin  = "join"
	lobbyPresenceEventLeave = "leave"
)

func (service *Service) runLobbyPresenceLoop(operationContext context.Context) {
	ticker := time.NewTicker(service.lobbyPresenceCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-operationContext.Done():
			return
		case <-ticker.C:
			service.processExpiredLobbyPresence()
		}
	}
}

func (service *Service) processExpiredLobbyPresence() int {
	hasDue := false
	readErr := service.store.Read(func(state *store.State) error {
		now, ok := protocol.ParseTimestamp(service.nowUTC())
		if !ok {
			return nil
		}
		for _, mailbox := range state.Mailboxes {
			if isMailboxPastLobbyGracePeriod(mailbox, now, service.lobbyPresenceGracePeriod) {
				hasDue = true
				return nil
			}
		}
		return nil
	})
	if readErr != nil || !hasDue {
		return 0
	}

	postedCount := 0
	_, mutateErr := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := service.nowUTC()
		now, ok := protocol.ParseTimestamp(nowText)
		if !ok {
			return nil
		}

		var dueMailboxIDs []string
		for mailboxID, mailbox := range state.Mailboxes {
			if isMailboxPastLobbyGracePeriod(mailbox, now, service.lobbyPresenceGracePeriod) {
				dueMailboxIDs = append(dueMailboxIDs, mailboxID)
			}
		}
		if len(dueMailboxIDs) == 0 {
			return nil
		}
		slices.Sort(dueMailboxIDs)

		for _, mailboxID := range dueMailboxIDs {
			mailbox := state.Mailboxes[mailboxID]
			if !isMailboxPastLobbyGracePeriod(mailbox, now, service.lobbyPresenceGracePeriod) {
				continue
			}
			if service.postLobbyLeaveInState(state, mutation, &mailbox, nowText) {
				postedCount++
			}
		}
		return nil
	})
	if mutateErr != nil && !errors.Is(mutateErr, store.ErrStoreClosed) {
		service.logger.Warn(
			"lobby",
			"failed to sweep expired lobby presence",
			activitylog.String("error", mutateErr.Error()),
		)
	}
	return postedCount
}

func isMailboxPastLobbyGracePeriod(mailbox protocol.AgentMailbox, now time.Time, gracePeriod time.Duration) bool {
	if !protocol.IsLobbyMemberMailbox(mailbox) || mailbox.Kind != "mcp-session" {
		return false
	}
	if mailbox.Status != "offline" || mailbox.LobbyJoinedAt == "" {
		return false
	}
	offlineText := strings.TrimSpace(mailbox.LobbyOfflineAt)
	if offlineText == "" {
		offlineText = strings.TrimSpace(mailbox.UpdatedAt)
	}
	offlineAt, ok := protocol.ParseTimestamp(offlineText)
	if !ok {
		return false
	}
	return !now.Before(offlineAt.Add(gracePeriod))
}

func (service *Service) postLobbyJoinInState(
	state *store.State,
	mutation *store.Mutation,
	mailbox *protocol.AgentMailbox,
	nowText string,
) bool {
	if state == nil || mailbox == nil || !protocol.IsLobbyMemberMailbox(*mailbox) {
		return false
	}
	if mailbox.LobbyJoinedAt != "" {
		return false
	}
	if err := service.appendLobbyPresenceInState(state, mutation, *mailbox, lobbyPresenceEventJoin, nowText); err != nil {
		service.logLobbyPresenceWriteFailure(mutation, mailbox.ID, lobbyPresenceEventJoin, err)
		return false
	}
	mailbox.LobbyJoinedAt = nowText
	mailbox.LobbyOfflineAt = ""
	state.Mailboxes[mailbox.ID] = *mailbox
	return true
}

func (service *Service) postLobbyLeaveInState(
	state *store.State,
	mutation *store.Mutation,
	mailbox *protocol.AgentMailbox,
	nowText string,
) bool {
	if state == nil || mailbox == nil || !protocol.IsLobbyMemberMailbox(*mailbox) {
		return false
	}
	if mailbox.LobbyJoinedAt == "" {
		return false
	}
	if err := service.appendLobbyPresenceInState(state, mutation, *mailbox, lobbyPresenceEventLeave, nowText); err != nil {
		service.logLobbyPresenceWriteFailure(mutation, mailbox.ID, lobbyPresenceEventLeave, err)
		return false
	}
	mailbox.LobbyJoinedAt = ""
	mailbox.LobbyOfflineAt = ""
	state.Mailboxes[mailbox.ID] = *mailbox
	return true
}

func (service *Service) appendLobbyPresenceInState(
	state *store.State,
	mutation *store.Mutation,
	mailbox protocol.AgentMailbox,
	event string,
	nowText string,
) error {
	if state == nil {
		return errors.New("state is nil")
	}
	thread, exists := state.Threads[protocol.LobbyThreadID]
	if !exists {
		return fmt.Errorf("lobby thread %q does not exist", protocol.LobbyThreadID)
	}
	head, hasHead := state.RoomHeads[protocol.LobbyThreadID]
	if !hasHead {
		head = protocol.ThreadRoomHead{
			ThreadID:      protocol.LobbyThreadID,
			DirectoryName: protocol.RoomDirectoryName(protocol.LobbyThreadID, thread.CreatedAt),
			HeadSequence:  0,
			CreatedAt:     thread.CreatedAt,
			UpdatedAt:     thread.UpdatedAt,
		}
	}
	if !strings.HasPrefix(head.DirectoryName, "room_") || !protocol.IsIdentifier(head.DirectoryName) {
		return fmt.Errorf("invalid lobby room directory name %q", head.DirectoryName)
	}
	existingMessages := state.RoomMessages[protocol.LobbyThreadID]
	// Retention can leave gaps, including at the end of the room.
	if len(existingMessages) > 0 && existingMessages[len(existingMessages)-1].Sequence > head.HeadSequence {
		return fmt.Errorf("lobby room head sequence %d is behind the last retained message", head.HeadSequence)
	}

	labels, labelErr := protocol.NormalizeLabels(map[string]string{
		"event":   event,
		"mailbox": mailbox.ID,
	}, service.redactor, false)
	if labelErr != nil {
		return fmt.Errorf("normalize presence labels: %w", labelErr)
	}

	nextSequence := head.HeadSequence + 1
	message := protocol.RoomMessage{
		Sequence:  nextSequence,
		ID:        protocol.NewRoomMessageIdentifier(),
		ThreadID:  protocol.LobbyThreadID,
		CreatedAt: nowText,
		Author: protocol.RoomAuthor{
			Kind: protocol.RoomAuthorKindSystem,
		},
		Kind:    protocol.RoomMessageKindPresence,
		Channel: protocol.DefaultRoomChannel,
		Body:    service.formatLobbyPresenceBody(mailbox, event),
		Labels:  labels,
	}

	head.HeadSequence = nextSequence
	head.UpdatedAt = nowText
	state.RoomHeads[protocol.LobbyThreadID] = head
	state.RoomMessages[protocol.LobbyThreadID] = append(existingMessages, message)

	if mutation != nil {
		mutation.EmitEvent(protocol.TaskEventEntry{
			ThreadID:  protocol.LobbyThreadID,
			Type:      "room.message_posted",
			MessageID: message.ID,
			Summary:   fmt.Sprintf("room %s #%d posted", message.Kind, nextSequence),
			Detail: map[string]any{
				"roomSequence": nextSequence,
				"channel":      message.Channel,
				"kind":         message.Kind,
				"event":        event,
				"mailboxId":    mailbox.ID,
			},
			OccurredAt: nowText,
		})
	}
	return nil
}

func (service *Service) formatLobbyPresenceBody(mailbox protocol.AgentMailbox, event string) string {
	address := strings.TrimSpace(mailbox.Address)
	if address == "" {
		address = strings.TrimSpace(mailbox.Handle)
	}
	if address == "" {
		address = mailbox.ID
	}

	var body string
	switch event {
	case lobbyPresenceEventJoin:
		repository := strings.TrimSpace(mailbox.Repository)
		branch := strings.TrimSpace(mailbox.Branch)
		switch {
		case repository != "" && branch != "":
			body = fmt.Sprintf("%s joined (%s, branch %s)", address, repository, branch)
		case repository != "":
			body = fmt.Sprintf("%s joined (%s)", address, repository)
		case branch != "":
			body = fmt.Sprintf("%s joined (branch %s)", address, branch)
		default:
			body = address + " joined"
		}
	case lobbyPresenceEventLeave:
		body = address + " left"
	default:
		body = fmt.Sprintf("%s %s", address, event)
	}

	if service != nil && service.redactor != nil {
		return service.redactor.Redact(body)
	}
	return protocol.RedactText(body)
}

func (service *Service) logLobbyPresenceWriteFailure(
	mutation *store.Mutation,
	mailboxID string,
	event string,
	err error,
) {
	if service == nil || service.logger == nil || err == nil {
		return
	}
	logFailure := func() {
		service.logger.Warn(
			"lobby",
			"failed to write lobby presence entry",
			activitylog.String("mailbox", mailboxID),
			activitylog.String("event", event),
			activitylog.String("error", err.Error()),
		)
	}
	if mutation != nil {
		mutation.OnCommit(logFailure)
		return
	}
	logFailure()
}
