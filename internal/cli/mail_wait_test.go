package cli_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

type mailWaitOutput struct {
	Address string `json:"address"`
	Items   []struct {
		Type    string                `json:"type"`
		Address string                `json:"address"`
		Mail    *protocol.MailMessage `json:"mail"`
		Message *protocol.RoomMessage `json:"message"`
	} `json:"items"`
	NextAfter      *int64 `json:"nextAfter"`
	NextLobbyAfter *int64 `json:"nextLobbyAfter"`
	TimedOut       bool   `json:"timedOut"`
}

func decodeMailWait(t *testing.T, output string) mailWaitOutput {
	t.Helper()
	var decoded mailWaitOutput
	require.NoError(t, json.Unmarshal([]byte(output), &decoded), "output=%s", output)
	return decoded
}

func (command *followedCommand) requireExit(t *testing.T, expected int) string {
	t.Helper()
	select {
	case exitCode := <-command.done:
		require.Equal(t, expected, exitCode, "stdout=%s stderr=%s", command.stdout.String(), command.stderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for the command to exit by itself")
	}
	return command.stdout.String()
}

func (command *followedCommand) requireStillWaiting(t *testing.T) {
	t.Helper()
	select {
	case exitCode := <-command.done:
		require.Failf(t, "command exited early", "code=%d stdout=%s stderr=%s", exitCode, command.stdout.String(), command.stderr.String())
	case <-time.After(300 * time.Millisecond):
	}
}

func postLobbyQuestion(t *testing.T, service *orchestrator.Service, key string, body string) protocol.RoomMessage {
	t.Helper()
	posted, err := service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "poster"}, orchestrator.PostRoomMessageInput{
		ThreadID: protocol.LobbyThreadID, IdempotencyKey: key, Channel: "main", Kind: "question", Body: body,
	})
	require.NoError(t, err)
	return posted.Message
}

func mailWaitTestEnvironment(t *testing.T, handler http.HandlerFunc) func(string) (string, bool) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	environment := map[string]string{"ORCHESTRA_ENDPOINT": server.URL, "ORCHESTRA_TOKEN": "mail-wait-token"}
	return func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}
}

func TestCLIMailWaitEmitsTheReadyBatchWithResumeCursors(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	before := postLobbyQuestion(t, service, "wait-before", "Nothing addressed to anyone")
	// More mail than one inbox page holds.
	const mailCount = 23
	for index := range mailCount {
		sendTestMail(t, service, listener.Address, fmt.Sprintf("wait-batch-%d", index), fmt.Sprintf("Request %d", index))
	}
	postLobbyQuestion(t, service, "wait-mention", "@listener please review")
	postLobbyQuestion(t, service, "wait-other", "@someone-else please review")
	last := postLobbyQuestion(t, service, "wait-all", "@all the hub restarts soon")

	code, stdout, stderr := runCLI(
		t.Context(), "mail", "wait", listener.Address, "--json", "--lobby-after", strconv.FormatInt(before.Sequence, 10),
	)
	require.Equal(t, 0, code, stderr)
	result := decodeMailWait(t, stdout)
	assert.Equal(t, listener.Address, result.Address)
	assert.False(t, result.TimedOut)
	require.Len(t, result.Items, mailCount+2)
	for index := range mailCount {
		require.Equal(t, "mail", result.Items[index].Type)
		assert.Equal(t, int64(index+1), result.Items[index].Mail.Sequence)
		assert.False(t, result.Items[index].Mail.Read)
	}
	require.Equal(t, "lobby_mention", result.Items[mailCount].Type)
	assert.Contains(t, result.Items[mailCount].Message.Body, "@listener")
	assert.Contains(t, result.Items[mailCount+1].Message.Body, "@all")
	require.NotNil(t, result.NextAfter)
	require.NotNil(t, result.NextLobbyAfter)
	assert.Equal(t, int64(mailCount), *result.NextAfter)
	assert.Equal(t, last.Sequence, *result.NextLobbyAfter)

	code, stdout, stderr = runCLI(t.Context(), "mail", "inbox", listener.Address, "--unread", "--limit", "50", "--json")
	require.Equal(t, 0, code, stderr)
	var inbox orchestrator.ReadMailResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &inbox))
	assert.Len(t, inbox.Messages, mailCount, "waiting marks nothing read")
}

func TestCLIMailWaitPagesTheLobbyWithinTheResponseLimit(t *testing.T) {
	// A hundred escaped maximum-size posts would exceed the operator client's
	// response limit, so the collector must ask for small pages and follow them.
	const postCount = 25
	lookupEnvironment := mailWaitTestEnvironment(t, func(writer http.ResponseWriter, request *http.Request) {
		if !strings.HasSuffix(request.URL.Path, "/room/wait") {
			_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-1","address":"worker@node","handle":"worker"},"messages":[],"headSequence":0}`))
			return
		}
		query := request.URL.Query()
		after, afterErr := strconv.Atoi(query.Get("after"))
		limit, limitErr := strconv.Atoi(query.Get("limit"))
		if afterErr != nil || limitErr != nil || limit > 10 {
			http.Error(writer, "page is too large", http.StatusInternalServerError)
			return
		}
		through := min(after+limit, postCount)
		posts := []protocol.RoomMessage{}
		for sequence := after + 1; sequence <= through; sequence++ {
			posts = append(posts, protocol.RoomMessage{Sequence: int64(sequence), Kind: "question", Body: "@worker please look"})
		}
		_ = json.NewEncoder(writer).Encode(orchestrator.WaitRoomResult{
			Messages: posts, HeadSequence: postCount, ThroughSequence: int64(through),
		})
	})
	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", "worker@node", "--json", "--lobby-after", "0")
	result := decodeMailWait(t, command.requireExit(t, 0))
	require.Len(t, result.Items, postCount)
	for index, item := range result.Items {
		assert.Equal(t, int64(index+1), item.Message.Sequence)
	}
	assert.Equal(t, int64(postCount), *result.NextLobbyAfter)
}

func TestCLIMailWaitBlocksUntilAnArrivalAndRearmsWithoutLoss(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	postLobbyQuestion(t, service, "rearm-old", "@listener asked before the wait started")

	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", listener.Address, "--json")
	command.requireStillWaiting(t)
	unrelated := postLobbyQuestion(t, service, "rearm-unrelated", "Nothing addressed to anyone")
	command.requireStillWaiting(t)
	sendTestMail(t, service, listener.Address, "rearm-mail", "Wake up")
	result := decodeMailWait(t, command.requireExit(t, 0))
	require.Len(t, result.Items, 1)
	assert.Equal(t, "Wake up", result.Items[0].Mail.Body)
	require.NotNil(t, result.NextLobbyAfter, "the lobby cursor is reported even when mail woke the wait")
	assert.Equal(t, unrelated.Sequence, *result.NextLobbyAfter)

	postLobbyQuestion(t, service, "rearm-gap", "@listener asked between waits")
	code, stdout, stderr := runCLI(
		t.Context(), "mail", "wait", listener.Address, "--json",
		"--after", strconv.FormatInt(*result.NextAfter, 10), "--lobby-after", strconv.FormatInt(*result.NextLobbyAfter, 10),
	)
	require.Equal(t, 0, code, stderr)
	resumed := decodeMailWait(t, stdout)
	require.Len(t, resumed.Items, 1, "mail before the cursor is not repeated")
	assert.Contains(t, resumed.Items[0].Message.Body, "between waits")
	assert.Equal(t, *result.NextAfter, *resumed.NextAfter)
}

func TestCLIMailWaitWakesOnALobbyMentionOfARetainedAlias(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)

	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", listener.Address, "--json")
	command.requireStillWaiting(t)
	code, _, stderr := runCLI(t.Context(), "mail", "rename", listener.Address, "listener-renamed")
	require.Equal(t, 0, code, stderr)
	postLobbyQuestion(t, service, "alias-wait", "@listener-renamed are you there?")
	result := decodeMailWait(t, command.requireExit(t, 0))
	require.Len(t, result.Items, 1)
	assert.Equal(t, "listener-renamed@workstation", result.Address)

	postLobbyQuestion(t, service, "alias-wait-old", "@listener on the old name")
	code, stdout, stderr := runCLI(
		t.Context(), "mail", "wait", result.Address, "--json", "--lobby-after", strconv.FormatInt(*result.NextLobbyAfter, 10),
	)
	require.Equal(t, 0, code, stderr)
	require.Len(t, decodeMailWait(t, stdout).Items, 1)
}

func TestCLIMailWaitTextPrintsTheNextCommand(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	head := postLobbyQuestion(t, service, "text-head", "Nothing addressed to anyone")
	sendTestMail(t, service, listener.Address, "text-mail", "Readable request")

	code, stdout, stderr := runCLI(t.Context(), "mail", "wait", listener.Address)
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Readable request")
	assert.Contains(t, stdout, fmt.Sprintf(
		"Next: orchestra mail wait %s --after 1 --lobby-after %d\n", listener.Address, head.Sequence,
	))
}

func TestCLIMailWaitTimeoutReportsCursors(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "timeout-read", "Already handled")
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--mark-read")
	require.Equal(t, 0, code, stderr)
	head := postLobbyQuestion(t, service, "timeout-head", "Nothing addressed to anyone")

	code, stdout, stderr := runCLI(t.Context(), "mail", "wait", listener.Address, "--timeout", "100ms", "--json")
	require.Equal(t, 124, code, stderr)
	result := decodeMailWait(t, stdout)
	assert.True(t, result.TimedOut)
	assert.NotNil(t, result.Items)
	assert.Empty(t, result.Items)
	require.NotNil(t, result.NextAfter)
	require.NotNil(t, result.NextLobbyAfter)
	assert.Equal(t, int64(1), *result.NextAfter, "read history is behind the cursor")
	assert.Equal(t, head.Sequence, *result.NextLobbyAfter)

	code, stdout, stderr = runCLI(t.Context(), "mail", "wait", listener.Address, "--timeout", "100ms")
	require.Equal(t, 124, code, stderr)
	assert.Contains(t, stderr, "Timed out")
	assert.Contains(t, stdout, "Next: orchestra mail wait "+listener.Address+" --after 1")
}

func TestCLIMailWaitFollowStreamsNDJSON(t *testing.T) {
	service, _, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "follow-1", "First request")

	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", listener.Address, "--follow", "--json")
	command.requireOutput(t, "First request")
	postLobbyQuestion(t, service, "follow-mention", "@listener second request")
	command.requireOutput(t, "second request")
	lines := command.stop(t)
	require.Len(t, lines, 2)
	for _, line := range lines {
		assert.True(t, json.Valid([]byte(line)), "line=%s", line)
	}
}

func TestCLIMailWaitInterruptIsNotReportedAsAnArrival(t *testing.T) {
	service, _, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", listener.Address, "--json")
	command.requireStillWaiting(t)
	command.cancel()
	assert.Empty(t, command.requireExit(t, 130))
}

func TestCLIMailWaitRejectsInvalidArguments(t *testing.T) {
	_, runCLI, _ := startLobbyCLITestHub(t)
	for _, testCase := range []struct {
		name      string
		arguments []string
		expected  string
	}{
		{"missing address", nil, "expected exactly one <address> argument"},
		{"negative after", []string{"a@b", "--after", "-1"}, "must be greater than or equal to 0"},
		{"negative lobby after", []string{"a@b", "--lobby-after", "-1"}, "must be greater than or equal to 0"},
		{"negative timeout", []string{"a@b", "--timeout", "-1s"}, "--timeout must be greater than or equal to 0"},
		{"timeout while following", []string{"a@b", "--follow", "--timeout", "1s"}, "--timeout cannot be combined with --follow"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			code, _, stderr := runCLI(t.Context(), append([]string{"mail", "wait"}, testCase.arguments...)...)
			assert.Equal(t, 2, code)
			assert.Contains(t, stderr, "orchestra mail wait: ")
			assert.Contains(t, stderr, testCase.expected)
		})
	}
}

func TestCLIMailWaitPropagatesHubErrors(t *testing.T) {
	_, runCLI, _ := startLobbyCLITestHub(t)
	code, stdout, stderr := runCLI(t.Context(), "mail", "wait", "nobody@nowhere", "--json")
	assert.Equal(t, 1, code)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "does not exist")

	code, stdout, stderr = runCLI(t.Context(), "mail", "wait", "nobody@nowhere", "--json", "--token", "wrong-token")
	assert.Equal(t, 1, code)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "orchestra mail wait: ")
}

func TestCLIMailWaitFailsWhenTheAddressMovesToAnotherMailbox(t *testing.T) {
	var mailRequests atomic.Int64
	lookupEnvironment := mailWaitTestEnvironment(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(request.URL.Path, "/room/wait") && request.URL.Query().Get("timeoutMs") != "0" {
			<-request.Context().Done()
			return
		}
		if strings.Contains(request.URL.Path, "/room") {
			_, _ = writer.Write([]byte(`{"threadId":"lobby","messages":[],"headSequence":0}`))
			return
		}
		if mailRequests.Add(1) == 1 {
			_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-1","address":"old@node","handle":"old"},"messages":[],"headSequence":0}`))
			return
		}
		_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-2","address":"old@node","handle":"old"},"messages":[{"id":"mail-9","sequence":9,"body":"For someone else"}],"headSequence":9}`))
	})
	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", "old@node", "--json")
	assert.Empty(t, command.requireExit(t, 1))
	assert.Contains(t, command.stderr.String(), "now resolves to a different mailbox")
}

func TestCLIMailWaitPacesPollsAndOmitsAnUnknownCursorOnAnOlderHub(t *testing.T) {
	var mailRequests atomic.Int64
	lookupEnvironment := mailWaitTestEnvironment(t, func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(request.URL.Path, "/room/wait") && request.URL.Query().Get("timeoutMs") != "0" {
			<-request.Context().Done()
			return
		}
		if strings.Contains(request.URL.Path, "/room") {
			_, _ = writer.Write([]byte(`{"threadId":"lobby","messages":[],"headSequence":7,"throughSequence":7}`))
			return
		}
		mailRequests.Add(1)
		_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-1","address":"worker@node","handle":"worker"},"messages":[]}`))
	})
	command := startFollowedCommand(t, lookupEnvironment, "mail", "wait", "worker@node", "--json", "--timeout", "500ms")
	result := decodeMailWait(t, command.requireExit(t, 124))
	assert.Nil(t, result.NextAfter, "resuming from a guessed cursor would replay read history")
	require.NotNil(t, result.NextLobbyAfter)
	assert.Equal(t, int64(7), *result.NextLobbyAfter)
	assert.LessOrEqual(t, mailRequests.Load(), int64(3))
}
