package orchestrator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestSessionStatus_MatchesMailIdentityWithoutWriting(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	mailbox, err := service.RegisterClientMailbox("client", "session", &protocol.ClientMailRegistration{Host: "work", RequestedName: "alice"})
	require.NoError(t, err)
	_, err = service.SendMail(operator, SendMailInput{To: mailbox.Address, IdempotencyKey: "mail", Body: "Hello"})
	require.NoError(t, err)
	for _, post := range []struct{ channel, kind, body string }{
		{channel: "main", kind: "question", body: "Any takers?"},
		{channel: "main", kind: "decision", body: "@alice check this"},
		{channel: "unsubscribed", kind: "decision", body: "Elsewhere"},
	} {
		_, err = service.PostRoomMessage(operator, PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, Channel: post.channel, Kind: post.kind, IdempotencyKey: post.body, Body: post.body,
		})
		require.NoError(t, err)
	}
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client", SessionID: "session"}
	_, err = service.SetMailIdentity(caller, SetMailIdentityInput{Name: "clara"})
	require.NoError(t, err)
	identity, err := service.GetMailIdentity(caller)
	require.NoError(t, err)

	mailboxBefore := storedMailbox(t, service, mailbox.ID)
	status, err := service.sessionStatus(&orchestratorClientSession{clientID: "client", sessionID: "session"})
	require.NoError(t, err)
	assert.Equal(t, &protocol.SessionStatus{
		MailboxID:               mailbox.ID,
		Handle:                  "clara",
		Address:                 identity.Address,
		UnreadMailCount:         1,
		LobbyUnreadCount:        new(2),
		LobbyUnreadMentionCount: new(1),
	}, status)
	assert.Equal(t, identity.LobbyUnreadCount, status.LobbyUnreadCount)
	assert.Equal(t, identity.LobbyUnreadMentionCount, status.LobbyUnreadMentionCount)
	assert.Equal(t, mailboxBefore, storedMailbox(t, service, mailbox.ID))

	other, err := service.sessionStatus(&orchestratorClientSession{clientID: "client", sessionID: "other"})
	require.NoError(t, err)
	assert.Nil(t, other)

	scoped, err := service.sessionStatus(&orchestratorClientSession{
		clientID: "client", sessionID: "session", scope: &protocol.AccessGrantScope{ThreadIDs: []string{"thread-1"}, Operations: []string{protocol.AccessOpRead}},
	})
	require.NoError(t, err)
	require.NotNil(t, scoped)
	assert.Equal(t, 1, scoped.UnreadMailCount)
	assert.Nil(t, scoped.LobbyUnreadCount)
	assert.Nil(t, scoped.LobbyUnreadMentionCount)
}

func storedMailbox(t *testing.T, service *Service, mailboxID string) protocol.AgentMailbox {
	t.Helper()
	var mailbox protocol.AgentMailbox
	require.NoError(t, service.store.Read(func(state *store.State) error {
		mailbox = state.Mailboxes[mailboxID]
		return nil
	}))
	return mailbox
}
