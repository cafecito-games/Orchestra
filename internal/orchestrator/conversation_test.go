package orchestrator

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func conversationAgent(t *testing.T, service *Service, name string) CallerIdentity {
	t.Helper()
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-" + name, SessionID: "session-" + name}
	_, err := service.RegisterClientMailbox(caller.ClientID, caller.SessionID, &protocol.ClientMailRegistration{RequestedName: name, Host: "lab"})
	require.NoError(t, err)
	return caller
}

func TestConversation_MCPRoundTrip(t *testing.T) {
	for _, mode := range []ServiceMode{ServiceModeOrchestrator, ServiceModeRelay} {
		t.Run(string(mode), func(t *testing.T) {
			service, _, _ := openTestLobbyNotifyHarness(t, mode)
			alice := conversationAgent(t, service, "alice")
			bob := conversationAgent(t, service, "bob")
			observer := conversationAgent(t, service, "observer")
			call := func(agent CallerIdentity, name string, input, result any) {
				t.Helper()
				payload, err := json.Marshal(input)
				require.NoError(t, err)
				response, err := service.ExecuteOrchestratorTool(t.Context(), agent, name, payload)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(response, result))
			}
			var question, answer PostRoomMessageResult
			call(alice, "post_room_message", PostRoomMessageInput{
				ThreadID: "lobby", Kind: "question", Body: "Which format?", IdempotencyKey: "question",
			}, &question)
			id := question.Message.ConversationID
			assert.Regexp(t, protocol.ConversationIDPattern, id)
			var direct, response SendMailResult
			call(bob, "send_mail", SendMailInput{
				To: "alice@lab", Subject: "Private detail", Body: "Try the release candidate", IdempotencyKey: "direct", ConversationID: id,
			}, &direct)
			call(alice, "send_mail", SendMailInput{
				ReplyToID: direct.Message.ID, Body: "Thanks", IdempotencyKey: "reply",
			}, &response)
			assert.Equal(t, id, response.Message.ConversationID)
			assert.Equal(t, direct.Message.ID, response.Message.ReplyToID)
			assert.Equal(t, "bob@lab", response.Message.ToAddress)
			call(alice, "post_room_message", PostRoomMessageInput{
				ThreadID: "lobby", Kind: "answer", Body: "Format 105", IdempotencyKey: "answer", ReplyToSequence: &question.Message.Sequence,
			}, &answer)
			assert.Equal(t, id, answer.Message.ConversationID)
			call(alice, "post_room_message", PostRoomMessageInput{
				ThreadID: "lobby", Kind: "question", Body: "Which format?", IdempotencyKey: "independent",
			}, &question)
			assert.NotEqual(t, id, question.Message.ConversationID)

			var public ReadRoomResult
			call(observer, "read_room", ReadRoomInput{ThreadID: "lobby", ConversationID: id}, &public)
			require.Len(t, public.Messages, 2)
			assert.Zero(t, public.LastReadSequence)
			assert.Empty(t, public.Path)
			encoded, err := json.Marshal(public)
			require.NoError(t, err)
			for _, private := range []string{"Private detail", "Try the release candidate", direct.Message.ID, response.Message.ID, "bob@lab"} {
				assert.NotContains(t, string(encoded), private)
			}
			var inbox ReadMailResult
			call(observer, "read_mail", ReadMailInput{ConversationID: id}, &inbox)
			assert.Empty(t, inbox.Messages)
			call(alice, "read_mail", ReadMailInput{ConversationID: id}, &inbox)
			require.Len(t, inbox.Messages, 1)
			assert.Equal(t, direct.Message.ID, inbox.Messages[0].ID)
			assert.False(t, inbox.Messages[0].Read)
			assert.Equal(t, 1, inbox.Mailbox.UnreadCount)
			call(alice, "read_mail", ReadMailInput{ConversationID: id, Box: "sent"}, &inbox)
			require.Len(t, inbox.Messages, 1)
			assert.Equal(t, response.Message.ID, inbox.Messages[0].ID)

			// The reverse direction works without exposing the origin.
			call(bob, "send_mail", SendMailInput{
				To: "alice@lab", Body: "Another topic", IdempotencyKey: "new",
			}, &direct)
			require.NotEmpty(t, direct.Message.ConversationID)
			assert.NotEqual(t, id, direct.Message.ConversationID)
			call(alice, "post_room_message", PostRoomMessageInput{
				ThreadID: "lobby", Kind: "decision", Body: "Next release", IdempotencyKey: "new-public", ConversationID: direct.Message.ConversationID,
			}, &answer)
			assert.Equal(t, direct.Message.ConversationID, answer.Message.ConversationID)
			call(observer, "read_room", ReadRoomInput{ThreadID: "lobby"}, &public)
			cursor := public.LastReadSequence
			require.Positive(t, cursor)
			call(observer, "read_room", ReadRoomInput{ThreadID: "lobby", ConversationID: id, Limit: 1}, &public)
			assert.Equal(t, cursor, public.LastReadSequence)
			require.Len(t, public.Messages, 1)
			assert.True(t, public.HasMore)
		})
	}
}

func TestConversation_AccessAndReplay(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	alice := conversationAgent(t, service, "alice")
	bob := conversationAgent(t, service, "bob")
	observer := conversationAgent(t, service, "observer")
	public := PostRoomMessageInput{ThreadID: "lobby", Channel: "restricted", Kind: "question", Body: "Details?", IdempotencyKey: "public"}
	post, err := service.PostRoomMessage(alice, public)
	require.NoError(t, err)
	id := post.Message.ConversationID
	replay, err := service.PostRoomMessage(alice, public)
	require.NoError(t, err)
	assert.True(t, replay.Replayed)
	assert.Equal(t, id, replay.Message.ConversationID)
	public.ConversationID = protocol.NewIdentifier("conv")
	_, err = service.PostRoomMessage(alice, public)
	assertOperationErrorCode(t, err, "idempotency_conflict")

	mail := SendMailInput{To: "bob@lab", Body: "Private", IdempotencyKey: "direct", ConversationID: id}
	sent, err := service.SendMail(alice, mail)
	require.NoError(t, err)
	again, err := service.SendMail(alice, mail)
	require.NoError(t, err)
	assert.True(t, again.Replayed)
	assert.Equal(t, sent.Message.ID, again.Message.ID)
	mail.ConversationID = public.ConversationID
	_, err = service.SendMail(alice, mail)
	assertOperationErrorCode(t, err, "idempotency_conflict")
	for _, filter := range []string{"", id} {
		_, err = service.ReadMail(observer, ReadMailInput{Address: "bob@lab", ConversationID: filter})
		assertOperationErrorCode(t, err, "forbidden")
	}
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	inspected, err := service.ReadMail(operator, ReadMailInput{Address: "bob@lab", ConversationID: id})
	require.NoError(t, err)
	assert.Len(t, inspected.Messages, 1)
	for _, parent := range []string{sent.Message.ID, "missing"} {
		_, err = service.SendMail(observer, SendMailInput{ReplyToID: parent, Body: "?", IdempotencyKey: "invalid"})
		require.EqualError(t, err, "not_found: replyToId does not exist")
	}
	_, err = service.SendMail(bob, SendMailInput{ReplyToID: sent.Message.ID, To: "observer@lab", Body: "?", IdempotencyKey: "redirect"})
	assertOperationErrorCode(t, err, "forbidden")
	_, err = service.SendMail(bob, SendMailInput{ReplyToID: sent.Message.ID, ConversationID: public.ConversationID, Body: "?", IdempotencyKey: "mismatch"})
	assertOperationErrorCode(t, err, "invalid_request")

	reply := PostRoomMessageInput{ThreadID: "lobby", Kind: "answer", Body: "General answer", IdempotencyKey: "reply", ReplyToSequence: &post.Message.Sequence, ConversationID: public.ConversationID}
	_, err = service.PostRoomMessage(bob, reply)
	assertOperationErrorCode(t, err, "invalid_request")
	reply.ConversationID = ""
	visible, err := service.PostRoomMessage(bob, reply)
	require.NoError(t, err)
	observer.Scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead, protocol.AccessOpPost}, RoomChannels: []string{"main"}}
	view, err := service.ReadRoom(observer, ReadRoomInput{ThreadID: "lobby", Channel: "*", ConversationID: id})
	require.NoError(t, err)
	require.Len(t, view.Messages, 1)
	assert.Equal(t, visible.Message.ID, view.Messages[0].ID)
	_, err = service.PostRoomMessage(observer, reply)
	assertOperationErrorCode(t, err, "forbidden")
	observer.Scope.ThreadIDs = []string{"not-lobby"}
	_, err = service.ReadRoom(observer, ReadRoomInput{ThreadID: "lobby", ConversationID: id})
	assertOperationErrorCode(t, err, "forbidden")
	_, err = service.ReadMail(alice, ReadMailInput{ConversationID: sent.Message.ID})
	assertOperationErrorCode(t, err, "invalid_request")
}

func TestConversation_RetentionAndRestart(t *testing.T) {
	directory := t.TempDir()
	clock := newControllableClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	run := func(check func(service *Service)) {
		t.Helper()
		db, err := store.Open(directory)
		require.NoError(t, err)
		defer db.Close()
		service, err := NewService(ServiceOptions{Store: db, Now: clock.Now})
		require.NoError(t, err)
		defer service.Close()
		check(service)
	}
	var id string
	run(func(service *Service) {
		alice := conversationAgent(t, service, "alice")
		conversationAgent(t, service, "bob")
		post, err := service.PostRoomMessage(alice, PostRoomMessageInput{ThreadID: "lobby", IdempotencyKey: "question", Kind: "question", Body: "Pin?"})
		require.NoError(t, err)
		id = post.Message.ConversationID
		sent, err := service.SendMail(alice, SendMailInput{To: "bob@lab", IdempotencyKey: "direct", Body: "Private context", ConversationID: id})
		require.NoError(t, err)
		_, err = service.PostRoomMessage(alice, PostRoomMessageInput{ThreadID: "lobby", IdempotencyKey: "decision", Kind: "decision", Body: "Pin 105", ReplyToSequence: &post.Message.Sequence})
		require.NoError(t, err)
		path, exists, err := service.store.RoomJSONLPath("lobby")
		require.NoError(t, err)
		require.True(t, exists)
		mirror, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Contains(t, string(mirror), id)
		assert.NotContains(t, string(mirror), sent.Message.ID)
		assert.NotContains(t, string(mirror), sent.Message.Body)
		clock.Advance(8 * 24 * time.Hour)
		_, err = service.cleanupLobby(true)
		require.NoError(t, err)
	})
	run(func(service *Service) {
		bob := conversationAgent(t, service, "bob")
		view, err := service.ReadRoom(bob, ReadRoomInput{ThreadID: "lobby", ConversationID: id})
		require.NoError(t, err)
		require.Len(t, view.Messages, 1)
		assert.Equal(t, "Pin 105", view.Messages[0].Body)
		inbox, err := service.ReadMail(bob, ReadMailInput{ConversationID: id})
		require.NoError(t, err)
		require.Len(t, inbox.Messages, 1)
		assert.Equal(t, "Private context", inbox.Messages[0].Body)
	})
}

func TestConversation_ReceiptsIsolatedByMailbox(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	first := conversationAgent(t, service, "first")
	conversationAgent(t, service, "target")
	second := CallerIdentity{Kind: first.Kind, ClientID: first.ClientID, SessionID: "second-session"}
	_, err := service.RegisterClientMailbox(second.ClientID, second.SessionID, &protocol.ClientMailRegistration{Host: "lab", RequestedName: "second"})
	require.NoError(t, err)
	request := SendMailInput{To: "target@lab", IdempotencyKey: "same-key", Body: "Independent question"}
	one, err := service.SendMail(first, request)
	require.NoError(t, err)
	two, err := service.SendMail(second, request)
	require.NoError(t, err)
	assert.False(t, two.Replayed)
	assert.NotEqual(t, one.Message.ConversationID, two.Message.ConversationID)
	assert.Equal(t, "second@lab", two.Message.FromAddress)
}
