package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestReadMailWaiting_BlocksUntilMailArrivesForTheMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
		operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
		listener, err := service.RegisterClientMailbox("client-listener", "sess-listener", &protocol.ClientMailRegistration{
			Host: "work", RequestedName: "listener",
		})
		require.NoError(t, err)
		bystander, err := service.RegisterClientMailbox("client-bystander", "sess-bystander", &protocol.ClientMailRegistration{
			Host: "work", RequestedName: "bystander",
		})
		require.NoError(t, err)

		keepUnread := false
		input := ReadMailInput{Address: listener.Address, UnreadOnly: true, MarkRead: &keepUnread}

		startedAt := time.Now()
		timedOut, err := service.ReadMailWaiting(t.Context(), operator, input, 60)
		require.NoError(t, err)
		assert.Empty(t, timedOut.Messages)
		assert.Equal(t, 60*time.Millisecond, time.Since(startedAt))

		type outcome struct {
			result ReadMailResult
			err    error
		}
		waited := make(chan outcome, 1)
		go func() {
			result, waitErr := service.ReadMailWaiting(context.Background(), operator, input, 10_000)
			waited <- outcome{result: result, err: waitErr}
		}()

		_, err = service.SendMail(operator, SendMailInput{
			IdempotencyKey: "to-bystander", To: bystander.Address, Body: "Not for the listener",
		})
		require.NoError(t, err)
		synctest.Sleep(5 * time.Second)
		select {
		case early := <-waited:
			require.Failf(t, "wait returned for another mailbox", "messages=%d err=%v", len(early.result.Messages), early.err)
		default:
		}

		sent, err := service.SendMail(operator, SendMailInput{
			IdempotencyKey: "to-listener", To: listener.Address, Body: "Please review",
		})
		require.NoError(t, err)

		select {
		case finished := <-waited:
			require.NoError(t, finished.err)
			require.Len(t, finished.result.Messages, 1)
			assert.Equal(t, sent.Message.ID, finished.result.Messages[0].ID)
			assert.False(t, finished.result.Messages[0].Read)
			assert.Equal(t, listener.ID, finished.result.Mailbox.ID)
		case <-time.After(5 * time.Second):
			require.Fail(t, "timed out waiting for mail to wake the long poll")
		}
	})
}

func TestReadMailWaiting_ReturnsWhenContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
		operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
		listener, err := service.RegisterClientMailbox("client-listener", "sess-listener", &protocol.ClientMailRegistration{
			Host: "work", RequestedName: "listener",
		})
		require.NoError(t, err)

		waitContext, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		startedAt := time.Now()
		result, err := service.ReadMailWaiting(waitContext, operator, ReadMailInput{Address: listener.Address}, 10_000)
		require.NoError(t, err)
		assert.Empty(t, result.Messages)
		assert.Equal(t, 50*time.Millisecond, time.Since(startedAt))
	})
}

func TestAPIMailMessages_WaitMsLongPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _, server := openTestLobbyNotifyHarness(t, ServiceModeRelay)
		operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
		listener, err := service.RegisterClientMailbox("client-listener", "sess-listener", &protocol.ClientMailRegistration{
			Host: "work", RequestedName: "listener",
		})
		require.NoError(t, err)

		get := func(query url.Values) (*http.Response, error) {
			request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/mail/messages?"+query.Encode(), nil)
			if requestErr != nil {
				return nil, requestErr
			}
			request.Header.Set("Authorization", "Bearer lobby-notify-secret")
			return server.Client().Do(request)
		}

		invalid, err := get(url.Values{"address": {listener.Address}, "waitMs": {"soon"}})
		require.NoError(t, err)
		require.NoError(t, invalid.Body.Close())
		assert.Equal(t, http.StatusBadRequest, invalid.StatusCode)

		type polled struct {
			statusCode int
			result     ReadMailResult
			err        error
		}
		responses := make(chan polled, 1)
		go func() {
			response, getErr := get(url.Values{"address": {listener.Address}, "waitMs": {"10000"}})
			if getErr != nil {
				responses <- polled{err: getErr}
				return
			}
			defer response.Body.Close()
			outcome := polled{statusCode: response.StatusCode}
			outcome.err = json.NewDecoder(response.Body).Decode(&outcome.result)
			responses <- outcome
		}()
		synctest.Wait()
		sent, err := service.SendMail(operator, SendMailInput{
			IdempotencyKey: "http-wait", To: listener.Address, Body: "Wake the poll",
		})
		require.NoError(t, err)

		select {
		case outcome := <-responses:
			require.NoError(t, outcome.err)
			require.Equal(t, http.StatusOK, outcome.statusCode)
			require.Len(t, outcome.result.Messages, 1)
			assert.Equal(t, sent.Message.ID, outcome.result.Messages[0].ID)
			assert.False(t, outcome.result.Messages[0].Read, "an operator read leaves mail unread by default")
		case <-time.After(5 * time.Second):
			require.Fail(t, "timed out waiting for the long poll response")
		}
	})
}

func TestSendMail_ReportsWhenAnIdleRecipientWillNotBeWoken(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	hooked, err := service.RegisterClientMailbox("client-hooked", "sess-hooked", &protocol.ClientMailRegistration{
		Host: "work", RequestedName: "hooked", PushCapable: true, CheckpointHook: true,
	})
	require.NoError(t, err)
	plain, err := service.RegisterClientMailbox("client-plain", "sess-plain", &protocol.ClientMailRegistration{
		Host: "work", RequestedName: "plain",
	})
	require.NoError(t, err)

	sentHooked, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "hooked", To: hooked.Address, Body: "Hello"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeToolHook, sentHooked.DeliveryMode)
	assert.Equal(t, protocol.SenderDeliveryHint(protocol.DeliveryModeToolHook), sentHooked.DeliveryHint)
	assert.Contains(t, sentHooked.DeliveryHint, "idle session is not woken")

	replayed, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "hooked", To: hooked.Address, Body: "Hello"})
	require.NoError(t, err)
	require.True(t, replayed.Replayed)
	assert.Equal(t, sentHooked.DeliveryHint, replayed.DeliveryHint)

	sentPlain, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "plain", To: plain.Address, Body: "Hello"})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, sentPlain.DeliveryMode)
	assert.Empty(t, sentPlain.Message.PushAttemptedAt)
	assert.Equal(t, protocol.SenderDeliveryHint(protocol.DeliveryModeOrchestraCall), sentPlain.DeliveryHint)

	passive := false
	sentPassive, err := service.SendMail(operator, SendMailInput{IdempotencyKey: "passive", To: plain.Address, Body: "FYI", Wake: &passive})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeNotRequested, sentPassive.DeliveryMode)
	assert.Empty(t, sentPassive.DeliveryHint)
}

func TestReadMail_ReportsInboxHeadSequenceRegardlessOfFilters(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	listener, err := service.RegisterClientMailbox("client-listener", "sess-listener", &protocol.ClientMailRegistration{
		Host: "work", RequestedName: "listener",
	})
	require.NoError(t, err)

	empty, err := service.ReadMail(operator, ReadMailInput{Address: listener.Address})
	require.NoError(t, err)
	assert.Zero(t, empty.HeadSequence)

	for _, key := range []string{"head-1", "head-2"} {
		_, err = service.SendMail(operator, SendMailInput{IdempotencyKey: key, To: listener.Address, Body: "Hello"})
		require.NoError(t, err)
	}
	markRead := true
	_, err = service.ReadMail(operator, ReadMailInput{Address: listener.Address, MarkRead: &markRead})
	require.NoError(t, err)

	unread, err := service.ReadMail(operator, ReadMailInput{Address: listener.Address, UnreadOnly: true})
	require.NoError(t, err)
	assert.Empty(t, unread.Messages)
	assert.Equal(t, int64(2), unread.HeadSequence)
}

func TestReadMail_ExpectedMailboxRejectsAReassignedAddressBeforeMarkingRead(t *testing.T) {
	service, _, _ := openTestLobbyNotifyHarness(t, ServiceModeRelay)
	operator := CallerIdentity{Kind: "operator", OperatorID: "ops"}
	original, err := service.RegisterClientMailbox("client-original", "sess-original", &protocol.ClientMailRegistration{
		Host: "work", RequestedName: "old",
	})
	require.NoError(t, err)
	replacement, err := service.RegisterClientMailbox("client-replacement", "sess-replacement", &protocol.ClientMailRegistration{
		Host: "work", RequestedName: "replacement",
	})
	require.NoError(t, err)

	markRead := true
	pinned := ReadMailInput{Address: "old@work", ExpectedMailboxID: original.ID, MarkRead: &markRead}
	matching, err := service.ReadMail(operator, pinned)
	require.NoError(t, err)
	assert.Equal(t, original.ID, matching.Mailbox.ID)

	_, err = service.SetMailIdentity(operator, SetMailIdentityInput{Address: original.Address, Name: "renamed"})
	require.NoError(t, err)
	_, err = service.SetMailIdentity(operator, SetMailIdentityInput{Address: replacement.Address, Name: "old"})
	require.NoError(t, err)
	_, err = service.SendMail(operator, SendMailInput{IdempotencyKey: "for-replacement", To: "old@work", Body: "Not for the follower"})
	require.NoError(t, err)

	_, err = service.ReadMail(operator, pinned)
	assertOperationErrorCode(t, err, "mailbox_changed")
	_, err = service.ReadMailWaiting(t.Context(), operator, pinned, 30)
	assertOperationErrorCode(t, err, "mailbox_changed")

	keepUnread := false
	untouched, err := service.ReadMail(operator, ReadMailInput{Address: "old@work", UnreadOnly: true, MarkRead: &keepUnread})
	require.NoError(t, err)
	assert.Equal(t, replacement.ID, untouched.Mailbox.ID)
	require.Len(t, untouched.Messages, 1, "the rejected reads left the new owner's mail unread")
}
