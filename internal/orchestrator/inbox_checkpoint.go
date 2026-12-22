package orchestrator

import (
	"slices"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// inboxCheckpoint observes committed state after a tool runs. It does not call
// the read tools, which can advance cursors, or depend on a live push succeeding.
func (service *Service) inboxCheckpoint(session *orchestratorClientSession) *protocol.InboxCheckpoint {
	var checkpoint protocol.InboxCheckpoint
	err := service.store.Read(func(state *store.State) error {
		if !sessionCanReadInState(state, session, service.now()) {
			return nil
		}
		for _, mailbox := range state.Mailboxes {
			if mailbox.Kind != "mcp-session" || mailbox.SessionID != session.sessionID ||
				mailbox.ClientID != session.clientID || mailbox.Status != "online" {
				continue
			}
			checkpoint.MailboxID = mailbox.ID
			if mailbox.UnreadCount > 0 {
				for _, message := range state.MailMessages {
					if message.ToMailboxID == mailbox.ID && !message.Read {
						checkpoint.MailCount++
						checkpoint.MailSequence = max(checkpoint.MailSequence, message.Sequence)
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
			}
			break
		}
		return nil
	})
	if err != nil || (checkpoint.MailCount == 0 && checkpoint.LobbyCount == 0) {
		return nil
	}
	return &checkpoint
}
