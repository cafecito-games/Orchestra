package orchestrator

import (
	"slices"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// inboxCheckpoint observes committed state after a tool runs. It does not call
// the read tools, which can advance cursors, or depend on a live push succeeding.
func (service *Service) inboxCheckpoint(session *orchestratorClientSession) *protocol.InboxCheckpoint {
	checkpoint, err := service.inboxCheckpointWithError(session)
	if err != nil {
		return nil
	}
	return checkpoint
}

func (service *Service) inboxCheckpointWithError(session *orchestratorClientSession) (*protocol.InboxCheckpoint, error) {
	if session == nil || session.observer {
		return nil, nil
	}
	var checkpoint protocol.InboxCheckpoint
	err := service.store.Read(func(state *store.State) error {
		if !sessionCanReadInState(state, session, service.now()) {
			return nil
		}
		sessionClientID := session.currentClientID()
		for _, mailbox := range state.Mailboxes {
			if mailbox.Kind != "mcp-session" || mailbox.SessionID != session.sessionID ||
				mailbox.ClientID != sessionClientID || mailbox.Status != "online" {
				continue
			}
			checkpoint.MailboxID = mailbox.ID
			if mailbox.UnreadCount > 0 {
				for _, message := range state.MailMessages {
					if message.ToMailboxID == mailbox.ID && !message.Read {
						checkpoint.MailCount++
						checkpoint.MailSequence = max(checkpoint.MailSequence, message.Sequence)
						if message.WakeRequested {
							checkpoint.WakeMailSequence = max(checkpoint.WakeMailSequence, message.Sequence)
						}
					}
				}
			}
			if !protocol.ScopeAllowsThread(session.scope, protocol.LobbyThreadID) {
				break
			}
			handles := lobbyCandidateHandlesForMailbox(state, mailbox)
			for _, entry := range slices.Backward(state.RoomMessages[protocol.LobbyThreadID]) {
				if entry.Sequence <= mailbox.LobbyReadSequence {
					break
				}
				// Stored mentions include tokens extracted from the body.
				if entry.Kind == protocol.RoomMessageKindPresence || (entry.Kind != "question" && len(entry.Mentions) == 0) ||
					!protocol.ScopeAllowsRoomChannel(session.scope, entry.Channel) ||
					isLobbyMessageAuthoredByMailbox(state, entry, mailbox, handles) {
					continue
				}
				mentions, _ := protocol.ParseRoomMentions("", entry.Mentions)
				if !lobbyTargetsMailbox(mailbox, handles, entry, mentions, entry.Author.Kind == "operator") {
					continue
				}
				checkpoint.FirstLobbySequence = entry.Sequence
				checkpoint.LobbyCount++
				checkpoint.LobbySequence = max(checkpoint.LobbySequence, entry.Sequence)
				if entry.Wake == nil || *entry.Wake {
					checkpoint.WakeLobbySequence = max(checkpoint.WakeLobbySequence, entry.Sequence)
				}
			}
			break
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if checkpoint.MailCount == 0 && checkpoint.LobbyCount == 0 {
		return nil, nil
	}
	return &checkpoint, nil
}

func (service *Service) recordInboxHint(session *orchestratorClientSession, report *protocol.InboxHintReport) error {
	if session == nil {
		return forbiddenError("live session is required")
	}
	if session.observer {
		return observerForbiddenError("record inbox hints")
	}
	if report == nil || report.MailboxID == "" {
		return invalidRequest("mailboxId is required")
	}
	if report.Via != protocol.HintViaToolHook && report.Via != protocol.HintViaToolResult {
		return invalidRequest("via must be tool_hook or tool_result")
	}
	if report.MailSequence < 0 || report.LobbySequence < 0 || (report.MailSequence == 0 && report.LobbySequence == 0) {
		return invalidRequest("mailSequence or lobbySequence must be positive")
	}

	_, err := service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		if !sessionCanReadInState(state, session, service.now()) {
			return forbiddenError("session lacks read permission")
		}
		mailbox, exists := state.Mailboxes[report.MailboxID]
		if !exists || mailbox.Kind != "mcp-session" ||
			mailbox.SessionID != session.sessionID ||
			mailbox.ClientID != session.currentClientID() ||
			mailbox.Status != "online" {
			return forbiddenError("session does not own mailbox")
		}

		nowText := service.nowUTC()
		if report.MailSequence > 0 {
			for messageID, message := range state.MailMessages {
				if message.ToMailboxID == mailbox.ID &&
					!message.Read &&
					message.Sequence <= report.MailSequence &&
					message.HintedAt == "" {
					message.HintedAt = nowText
					message.HintedVia = report.Via
					state.MailMessages[messageID] = message
				}
			}
		}

		mailboxID := mailbox.ID
		mailSequence := report.MailSequence
		lobbySequence := report.LobbySequence
		via := report.Via
		mutation.OnCommit(func() {
			service.logger.Info(
				"mail",
				"hinted",
				activitylog.String("mailbox", mailboxID),
				activitylog.Int64("mailSeq", mailSequence),
				activitylog.Int64("lobbySeq", lobbySequence),
				activitylog.String("via", via),
			)
		})
		return nil
	})
	return err
}
