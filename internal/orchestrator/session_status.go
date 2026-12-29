package orchestrator

import (
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// sessionStatus reports the identity and unread counts of the mailbox owned by
// session. It only reads the store, unlike GetMailIdentity, so a status line can
// ask repeatedly without causing writes. It returns nil without an online mailbox.
func (service *Service) sessionStatus(session *orchestratorClientSession) (*protocol.SessionStatus, error) {
	if session == nil || session.observer {
		return nil, nil
	}
	var status *protocol.SessionStatus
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
			status = &protocol.SessionStatus{
				MailboxID:       mailbox.ID,
				Handle:          mailbox.Handle,
				Address:         mailbox.Address,
				UnreadMailCount: mailbox.UnreadCount,
			}
			if protocol.IsLobbyMemberMailbox(mailbox) && protocol.ScopeAllowsThread(session.scope, protocol.LobbyThreadID) {
				unreadCount, unreadMentionCount := countLobbyUnreadForMailbox(state, mailbox, session.scope)
				status.LobbyUnreadCount = &unreadCount
				status.LobbyUnreadMentionCount = &unreadMentionCount
			}
			return nil
		}
		return nil
	})
	return status, err
}
