package orchestrator

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestInboxCheckpoint_OfflineReclaimAndScope(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	identity := &protocol.ClientMailRegistration{Host: "work", RequestedName: "alice", PushCapable: true}
	mailbox, err := service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	require.True(t, mailbox.PushCapable)
	identity.PushCapable = false
	updated, err := service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	assert.False(t, updated.PushCapable)
	identity.PushCapable = true
	updated, err = service.RegisterClientMailbox("client", "old", identity)
	require.NoError(t, err)
	assert.True(t, updated.PushCapable)
	service.DisconnectClientMailbox("old")
	offline, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, offline.Mailboxes, 1)
	assert.False(t, offline.Mailboxes[0].PushCapable)

	for index := range protocol.DefaultMailReadLimit + 1 {
		message, err := service.SendMail(operator, SendMailInput{
			To: mailbox.Address, IdempotencyKey: strconv.Itoa(index), Body: "Offline question",
		})
		require.NoError(t, err)
		assert.Empty(t, message.Message.DeliveredPushAt)
	}
	identity.PushCapable = false
	reclaimed, err := service.RegisterClientMailbox("client", "new", identity)
	require.NoError(t, err)
	require.Equal(t, mailbox.ID, reclaimed.ID)
	assert.False(t, reclaimed.PushCapable)
	session := &orchestratorClientSession{clientID: "client", sessionID: "new"}
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client", SessionID: "new"}
	assert.Nil(t, service.inboxCheckpoint(&orchestratorClientSession{clientID: "client", sessionID: "old"}))
	_, err = service.ReadMail(caller, ReadMailInput{Limit: 1})
	require.NoError(t, err)
	fresh, err := service.SendMail(operator, SendMailInput{
		To: mailbox.Address, IdempotencyKey: "fresh", Body: "Latest", Wake: new(false),
	})
	require.NoError(t, err)

	post := func(author CallerIdentity, channel, kind, body string) int64 {
		t.Helper()
		result, err := service.PostRoomMessage(author, PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, Channel: channel, Kind: kind, IdempotencyKey: body, Body: body,
		})
		require.NoError(t, err)
		return result.Message.Sequence
	}
	lastMain := post(operator, "main", "question", "Any takers?")
	mention := post(operator, "other", "decision", "@alice check this")
	post(operator, "other", "question", "Unsubscribed")
	post(operator, "main", "decision", "Routine activity")
	post(caller, "main", "question", "My own question")
	assert.Equal(t, &protocol.InboxCheckpoint{
		MailboxID: mailbox.ID, MailCount: protocol.DefaultMailReadLimit + 1, MailSequence: fresh.Message.Sequence,
		FirstLobbySequence: lastMain, LobbyCount: 2, LobbySequence: mention,
	}, service.inboxCheckpoint(session))

	session.scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead}, RoomChannels: []string{"main"}}
	scoped := service.inboxCheckpoint(session)
	require.NotNil(t, scoped)
	assert.Equal(t, 1, scoped.LobbyCount)
	assert.Equal(t, lastMain, scoped.LobbySequence)
	session.scope.ThreadIDs = []string{"other-thread"}
	scoped = service.inboxCheckpoint(session)
	require.NotNil(t, scoped)
	assert.Zero(t, scoped.LobbyCount)
	session.scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpPost}}
	assert.Nil(t, service.inboxCheckpoint(session))
	session.scope = nil
	session.grantID = "missing"
	assert.Nil(t, service.inboxCheckpoint(session))
	session.grantID = ""

	read, err := service.ReadMail(caller, ReadMailInput{Limit: protocol.MaximumMailReadLimit, UnreadOnly: true})
	require.NoError(t, err)
	assert.Len(t, read.Messages, protocol.DefaultMailReadLimit+1)
	_, err = service.ReadRoom(caller, ReadRoomInput{ThreadID: protocol.LobbyThreadID})
	require.NoError(t, err)
	assert.Nil(t, service.inboxCheckpoint(session))
}
