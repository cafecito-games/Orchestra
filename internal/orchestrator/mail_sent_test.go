package orchestrator

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func sendNumberedMail(t *testing.T, service *Service, caller CallerIdentity, to string, key string) protocol.MailMessage {
	t.Helper()
	sent, err := service.SendMail(caller, SendMailInput{IdempotencyKey: key, To: to, Body: key})
	require.NoError(t, err)
	return sent.Message
}

func TestReadMail_SentFolderPagesInSendingOrder(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = openedStore.Close() })
	current := time.Date(2026, 12, 21, 16, 30, 0, 0, time.UTC)
	service, err := NewService(ServiceOptions{
		Store: openedStore, Token: "sent-secret", Now: func() time.Time { return current },
	})
	require.NoError(t, err)
	t.Cleanup(service.Close)
	alice := conversationAgent(t, service, "alice")
	bob := conversationAgent(t, service, "bob")
	conversationAgent(t, service, "carol")

	// The clock stands still, then moves backwards.
	expected := []string{}
	for index := range 7 {
		if index >= 3 {
			current = current.Add(-time.Minute)
		}
		recipient := []string{"bob@lab", "carol@lab"}[index%2]
		message := sendNumberedMail(t, service, alice, recipient, "mail-"+strconv.Itoa(index))
		assert.Equal(t, int64(index+1), message.SentSequence)
		expected = append(expected, message.ID)
	}
	assert.Equal(t, int64(1), sendNumberedMail(t, service, bob, "alice@lab", "from-bob").SentSequence)

	replayed, err := service.SendMail(alice, SendMailInput{IdempotencyKey: "mail-2", To: "bob@lab", Body: "mail-2"})
	require.NoError(t, err)
	require.True(t, replayed.Replayed)
	assert.Equal(t, int64(3), replayed.Message.SentSequence)

	received := []string{}
	var cursor int64
	for pageNumber := range 5 {
		page, readErr := service.ReadMail(alice, ReadMailInput{Box: "sent", AfterSentSequence: cursor, Limit: 4})
		require.NoError(t, readErr)
		if pageNumber == 0 {
			expected = append(expected, sendNumberedMail(t, service, alice, "bob@lab", "between-pages").ID)
		}
		for _, message := range page.Messages {
			received = append(received, message.ID)
			cursor = message.SentSequence
			assert.False(t, message.Read)
		}
		if !page.HasMore {
			break
		}
	}
	assert.Equal(t, expected, received, "eight messages end exactly on the second page")

	past, err := service.ReadMail(alice, ReadMailInput{Box: "sent", AfterSentSequence: cursor})
	require.NoError(t, err)
	assert.Empty(t, past.Messages)
	assert.False(t, past.HasMore)

	ignored, err := service.ReadMail(alice, ReadMailInput{Box: "sent", AfterSequence: 100})
	require.NoError(t, err)
	assert.Len(t, ignored.Messages, 8, "afterSequence still does not apply to sent mail")

	_, err = service.ReadMail(bob, ReadMailInput{Address: "alice@lab", Box: "sent", AfterSentSequence: 1})
	assertOperationErrorCode(t, err, "forbidden")
}

func TestReadMail_SentCursorCombinesWithConversation(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	alice := conversationAgent(t, service, "alice")
	conversationAgent(t, service, "bob")
	const conversationID = "conv-0123456789abcdef"
	for index := range 6 {
		input := SendMailInput{IdempotencyKey: strconv.Itoa(index), To: "bob@lab", Body: "Hello"}
		if index%2 == 1 {
			input.ConversationID = conversationID
		}
		_, err := service.SendMail(alice, input)
		require.NoError(t, err)
	}
	page, err := service.ReadMail(alice, ReadMailInput{Box: "sent", ConversationID: conversationID, AfterSentSequence: 2, Limit: 2})
	require.NoError(t, err)
	require.Len(t, page.Messages, 2)
	assert.Equal(t, []int64{4, 6}, []int64{page.Messages[0].SentSequence, page.Messages[1].SentSequence})
	assert.False(t, page.HasMore)
}

func TestSendMail_ConcurrentSendsGetDistinctSentSequences(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	alice := conversationAgent(t, service, "alice")
	conversationAgent(t, service, "bob")
	conversationAgent(t, service, "carol")
	const sendCount = 12
	var senders sync.WaitGroup
	for index := range sendCount {
		senders.Go(func() {
			_, err := service.SendMail(alice, SendMailInput{
				IdempotencyKey: strconv.Itoa(index), To: []string{"bob@lab", "carol@lab"}[index%2], Body: "Hello",
			})
			assert.NoError(t, err)
		})
	}
	senders.Wait()
	page, err := service.ReadMail(alice, ReadMailInput{Box: "sent"})
	require.NoError(t, err)
	require.Len(t, page.Messages, sendCount)
	for index, message := range page.Messages {
		assert.Equal(t, int64(index+1), message.SentSequence)
	}
}

func TestReadMail_RejectsInvalidSentCursorsWithoutMarkingRead(t *testing.T) {
	service, _, server := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	alice := conversationAgent(t, service, "alice")
	bob := conversationAgent(t, service, "bob")
	sendNumberedMail(t, service, alice, "bob@lab", "first")
	sendNumberedMail(t, service, alice, "bob@lab", "second")

	for name, arguments := range map[string]string{
		"negative": `{"box":"sent","afterSentSequence":-1}`,
		"inbox":    `{"afterSentSequence":1,"markRead":true}`,
	} {
		t.Run("mcp "+name, func(t *testing.T) {
			_, err := service.ExecuteOrchestratorTool(t.Context(), bob, "read_mail", json.RawMessage(arguments))
			assertOperationErrorCode(t, err, "invalid_request")
		})
	}
	unread, err := service.ReadMail(bob, ReadMailInput{UnreadOnly: true})
	require.NoError(t, err)
	assert.Len(t, unread.Messages, 2, "the rejected read marked nothing")

	get := func(query url.Values) (int, ReadMailResult) {
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/mail/messages?"+query.Encode(), nil)
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer lobby-notify-secret")
		response, requestErr := http.DefaultClient.Do(request)
		require.NoError(t, requestErr)
		defer response.Body.Close()
		body, requestErr := io.ReadAll(response.Body)
		require.NoError(t, requestErr)
		var result ReadMailResult
		require.NoError(t, json.Unmarshal(body, &result))
		return response.StatusCode, result
	}
	for name, query := range map[string]url.Values{
		"negative":    {"address": {"alice@lab"}, "box": {"sent"}, "afterSentSequence": {"-1"}},
		"not integer": {"address": {"alice@lab"}, "box": {"sent"}, "afterSentSequence": {"soon"}},
		"inbox":       {"address": {"alice@lab"}, "afterSentSequence": {"1"}},
	} {
		t.Run("http "+name, func(t *testing.T) {
			statusCode, _ := get(query)
			assert.Equal(t, http.StatusBadRequest, statusCode)
		})
	}
	statusCode, result := get(url.Values{"address": {"alice@lab"}, "box": {"sent"}, "afterSentSequence": {"1"}})
	require.Equal(t, http.StatusOK, statusCode)
	require.Len(t, result.Messages, 1)
	assert.Equal(t, int64(2), result.Messages[0].SentSequence)
}

func TestReadMailToolAcceptsTheSentCursor(t *testing.T) {
	for _, definition := range OrchestratorToolDefinitions() {
		if definition.Name == "read_mail" {
			encoded, err := json.Marshal(definition.InputSchema)
			require.NoError(t, err)
			assert.Contains(t, string(encoded), `"afterSentSequence"`)
			return
		}
	}
	require.Fail(t, "read_mail is not defined")
}
