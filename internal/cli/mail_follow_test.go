package cli_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/cli"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

type followedCommand struct {
	stdout synchronizedBuffer
	stderr synchronizedBuffer
	cancel context.CancelFunc
	done   chan int
}

func startFollowedCommand(t *testing.T, lookupEnvironment func(string) (string, bool), arguments ...string) *followedCommand {
	t.Helper()
	followContext, cancel := context.WithCancel(t.Context())
	command := &followedCommand{cancel: cancel, done: make(chan int, 1)}
	t.Cleanup(cancel)
	go func() {
		command.done <- cli.Run(followContext, arguments, nil, &command.stdout, &command.stderr, lookupEnvironment)
	}()
	return command
}

func (command *followedCommand) requireOutput(t *testing.T, fragment string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return strings.Contains(command.stdout.String(), fragment)
	}, 5*time.Second, 20*time.Millisecond, "stdout=%s stderr=%s", command.stdout.String(), command.stderr.String())
}

func (command *followedCommand) stop(t *testing.T) []string {
	t.Helper()
	command.cancel()
	select {
	case exitCode := <-command.done:
		assert.Equal(t, 0, exitCode, command.stderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for the follow command to exit on interrupt")
	}
	trimmed := strings.TrimSpace(command.stdout.String())
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func registerMailFollowListener(t *testing.T, service *orchestrator.Service) protocol.AgentMailbox {
	t.Helper()
	mailbox, err := service.RegisterClientMailbox("client-listener", "sess-listener", &protocol.ClientMailRegistration{
		RequestedName: "listener",
		Host:          "workstation",
		Harness:       "claude",
	})
	require.NoError(t, err)
	return mailbox
}

func sendTestMail(t *testing.T, service *orchestrator.Service, to string, key string, body string) protocol.MailMessage {
	t.Helper()
	sent, err := service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "sender"}, orchestrator.SendMailInput{
		IdempotencyKey: key, To: to, Body: body,
	})
	require.NoError(t, err)
	return sent.Message
}

func TestCLIMailInboxFollowStreamsNewMailAsNDJSON(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)

	readBeforeFollow := sendTestMail(t, service, listener.Address, "follow-read", "Already handled")
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--mark-read")
	require.Equal(t, 0, code, stderr)
	backlog := sendTestMail(t, service, listener.Address, "follow-backlog", "Waiting before follow")

	command := startFollowedCommand(t, lookupEnvironment, "mail", "inbox", listener.Address, "--follow", "--unread", "--json")
	command.requireOutput(t, "Waiting before follow")

	live := sendTestMail(t, service, listener.Address, "follow-live", "Arrived while idle")
	command.requireOutput(t, "Arrived while idle")

	lines := command.stop(t)
	require.Len(t, lines, 2, "read mail is skipped and each message appears once")
	var first, second protocol.MailMessage
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &second))
	assert.Equal(t, backlog.ID, first.ID)
	assert.Equal(t, live.ID, second.ID)
	assert.Greater(t, first.Sequence, readBeforeFollow.Sequence)
	assert.False(t, second.Read, "following leaves mail unread for the agent to read")
}

func TestCLIMailInboxFollowHonorsAfter(t *testing.T) {
	service, _, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	first := sendTestMail(t, service, listener.Address, "after-1", "First message")
	second := sendTestMail(t, service, listener.Address, "after-2", "Second message")

	command := startFollowedCommand(
		t, lookupEnvironment,
		"mail", "inbox", listener.Address, "--follow", "--json", "--limit", "1", "--after", "0",
	)
	command.requireOutput(t, "Second message")
	lines := command.stop(t)
	require.Len(t, lines, 2, "the backlog pages past --limit")

	resumed := startFollowedCommand(
		t, lookupEnvironment,
		"mail", "inbox", listener.Address, "--follow", "--json", "--after", "1",
	)
	resumed.requireOutput(t, "Second message")
	lines = resumed.stop(t)
	require.Len(t, lines, 1)
	var message protocol.MailMessage
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &message))
	assert.Equal(t, second.ID, message.ID)
	assert.NotEqual(t, first.ID, message.ID)
}

func TestCLIMailTailFollowsUnreadMailByDefault(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "tail-read", "Already handled")
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--mark-read")
	require.Equal(t, 0, code, stderr)

	command := startFollowedCommand(t, lookupEnvironment, "mail", "tail", listener.Address)
	sendTestMail(t, service, listener.Address, "tail-live", "Fresh request")
	command.requireOutput(t, "Fresh request")
	lines := command.stop(t)
	output := strings.Join(lines, "\n")
	assert.NotContains(t, output, "Already handled")
	assert.Contains(t, output, "unread")
}

func TestCLIMailInboxFollowRejectsSentFolder(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--follow", "--box", "sent")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "--follow only supports the inbox folder")
}

func TestCLIMailWatchStreamsMailAndLobbyMentions(t *testing.T) {
	service, _, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	poster := orchestrator.CallerIdentity{Kind: "operator", OperatorID: "poster"}
	post := func(key string, body string) {
		t.Helper()
		_, err := service.PostRoomMessage(poster, orchestrator.PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, IdempotencyKey: key, Channel: "main", Kind: "question", Body: body,
		})
		require.NoError(t, err)
	}

	post("watch-old-mention", "@listener asked before the watch started")
	backlog := sendTestMail(t, service, listener.Address, "watch-backlog", "Unread before the watch")

	command := startFollowedCommand(t, lookupEnvironment, "mail", "watch", listener.Address, "--json")
	command.requireOutput(t, "Unread before the watch")

	post("watch-unrelated", "Nothing addressed to anyone")
	post("watch-mention", "@listener can you review the migration?")
	command.requireOutput(t, "review the migration")
	live := sendTestMail(t, service, listener.Address, "watch-live", "Direct follow-up")
	command.requireOutput(t, "Direct follow-up")

	lines := command.stop(t)
	require.Len(t, lines, 3, "lines=%v", lines)
	type watchLine struct {
		Type    string                `json:"type"`
		Address string                `json:"address"`
		Mail    *protocol.MailMessage `json:"mail"`
		Message *protocol.RoomMessage `json:"message"`
	}
	decoded := make([]watchLine, len(lines))
	for index, line := range lines {
		require.NoError(t, json.Unmarshal([]byte(line), &decoded[index]), "line=%s", line)
		assert.Equal(t, listener.Address, decoded[index].Address)
	}
	require.Equal(t, "mail", decoded[0].Type)
	require.NotNil(t, decoded[0].Mail)
	assert.Equal(t, backlog.ID, decoded[0].Mail.ID)
	require.Equal(t, "lobby_mention", decoded[1].Type)
	require.NotNil(t, decoded[1].Message)
	assert.Contains(t, decoded[1].Message.Body, "review the migration")
	require.Equal(t, "mail", decoded[2].Type)
	require.NotNil(t, decoded[2].Mail)
	assert.Equal(t, live.ID, decoded[2].Mail.ID)
}

func TestCLIMailWatchRequiresAddress(t *testing.T) {
	_, runCLI, _ := startLobbyCLITestHub(t)
	code, _, stderr := runCLI(t.Context(), "mail", "watch")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "expected exactly one <address> argument")
}

func TestCLIMailSendPrintsIdleDeliveryNote(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	code, stdout, stderr := runCLI(t.Context(), "mail", "send", listener.Address, "Ping", "--idempotency-key", "note-1")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "pushAttempted=false")
	assert.Contains(t, stdout, "Note: "+protocol.SenderDeliveryHint(protocol.DeliveryModeOrchestraCall))
}

func TestCLIMailInboxFollowPacesPollsAgainstHubWithoutLongPoll(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"mailbox":{"address":"listener@workstation"},"messages":[],"hasMore":false}`))
	}))
	t.Cleanup(server.Close)
	environment := map[string]string{"ORCHESTRA_ENDPOINT": server.URL, "ORCHESTRA_TOKEN": "pacing-test-token"}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}

	command := startFollowedCommand(t, lookupEnvironment, "mail", "inbox", "listener@workstation", "--follow", "--json")
	require.Eventually(t, func() bool { return requests.Load() >= 2 }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, int64(2), requests.Load(), "one backlog read and one follow read before the retry delay")
	assert.Empty(t, command.stop(t))
}

func TestCLIMailTailWithAfterResumesAcrossReadMail(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "resume-1", "First handled")
	handled := sendTestMail(t, service, listener.Address, "resume-2", "Second handled")
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--mark-read")
	require.Equal(t, 0, code, stderr)
	pending := sendTestMail(t, service, listener.Address, "resume-3", "Third pending")

	command := startFollowedCommand(t, lookupEnvironment, "mail", "tail", listener.Address, "--after", "1", "--json")
	command.requireOutput(t, "Third pending")
	lines := command.stop(t)
	require.Len(t, lines, 2, "an explicit cursor resumes the whole stream, read or not")
	var first, second protocol.MailMessage
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &second))
	assert.Equal(t, handled.ID, first.ID)
	assert.Equal(t, pending.ID, second.ID)
}

func TestCLIMailTailSkipsReadHistoryAfterTheLastUnreadMessage(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "history-1", "Old handled one")
	sendTestMail(t, service, listener.Address, "history-2", "Old handled two")
	code, _, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--mark-read")
	require.Equal(t, 0, code, stderr)

	command := startFollowedCommand(t, lookupEnvironment, "mail", "tail", listener.Address, "--json")
	live := sendTestMail(t, service, listener.Address, "history-3", "Live arrival")
	command.requireOutput(t, "Live arrival")
	lines := command.stop(t)
	require.Len(t, lines, 1, "read history is not replayed once the unread filter is lifted")
	var message protocol.MailMessage
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &message))
	assert.Equal(t, live.ID, message.ID)
}

func TestCLIMailWatchEmitsArrivalsTheHubAlreadyMarkedRead(t *testing.T) {
	var mailRequests atomic.Int64
	followQueries := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(request.URL.Path, "/room") || strings.HasSuffix(request.URL.Path, "/room/wait") {
			if strings.HasSuffix(request.URL.Path, "/room/wait") {
				<-request.Context().Done()
				return
			}
			_, _ = writer.Write([]byte(`{"threadId":"lobby","messages":[],"headSequence":0}`))
			return
		}
		const mailbox = `"mailbox":{"id":"mbox-1","address":"worker@node","handle":"worker"}`
		switch mailRequests.Add(1) {
		case 1:
			_, _ = writer.Write([]byte(`{` + mailbox + `,"messages":[],"hasMore":false,"headSequence":2}`))
		case 2:
			followQueries <- request.URL.RawQuery
			_, _ = writer.Write([]byte(`{` + mailbox + `,"messages":[{"id":"mail-3","sequence":3,"from":"ops@node","to":"worker@node","body":"Woken by task","read":true,"wakeDispatched":true}],"hasMore":false,"headSequence":3}`))
		default:
			<-request.Context().Done()
		}
	}))
	t.Cleanup(server.Close)
	environment := map[string]string{"ORCHESTRA_ENDPOINT": server.URL, "ORCHESTRA_TOKEN": "watch-read-token"}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}

	command := startFollowedCommand(t, lookupEnvironment, "mail", "watch", "worker@node", "--json")
	command.requireOutput(t, "Woken by task")
	followQuery := <-followQueries
	assert.Contains(t, followQuery, "afterSequence=2", "the follow resumes from the frozen inbox head")
	assert.NotContains(t, followQuery, "unreadOnly", "live arrivals are not filtered by read state")
	assert.Contains(t, followQuery, "limit=10", "follow pages stay inside the response limit")
	assert.Contains(t, followQuery, "mailboxId=mbox-1", "later reads are pinned to the resolved mailbox")
	lines := command.stop(t)
	require.Len(t, lines, 1)
}

func TestCLIMailWatchMatchesAliasesAndSameHandlePeers(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	code, _, stderr := runCLI(t.Context(), "mail", "rename", listener.Address, "listener-renamed")
	require.Equal(t, 0, code, stderr)
	_, err := service.RegisterClientMailbox("client-twin", "sess-twin", &protocol.ClientMailRegistration{
		RequestedName: "listener-renamed",
		Host:          "bunker",
		Harness:       "claude",
	})
	require.NoError(t, err)

	command := startFollowedCommand(t, lookupEnvironment, "mail", "watch", "listener-renamed@workstation", "--json")
	// The watch is following once it reports mail that arrived after it started.
	sendTestMail(t, service, "listener-renamed@workstation", "alias-ready", "Watch is ready")
	command.requireOutput(t, "Watch is ready")

	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "poster"}, orchestrator.PostRoomMessageInput{
		ThreadID: protocol.LobbyThreadID, IdempotencyKey: "alias-mention", Channel: "main", Kind: "question",
		Body: "Looping in @listener on the old name",
	})
	require.NoError(t, err)
	command.requireOutput(t, "on the old name")

	twinCaller := orchestrator.CallerIdentity{Kind: "orchestrator-client", ClientID: "client-twin", SessionID: "sess-twin"}
	_, err = service.PostRoomMessage(twinCaller, orchestrator.PostRoomMessageInput{
		ThreadID: protocol.LobbyThreadID, IdempotencyKey: "twin-mention", Channel: "main", Kind: "question",
		Body: "@listener-renamed please confirm from workstation",
	})
	require.NoError(t, err)
	command.requireOutput(t, "please confirm from workstation")
	require.Len(t, command.stop(t), 3)
}

func TestCLIMailFollowStopsWhenTheAddressMovesToAnotherMailbox(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if requests.Add(1) == 1 {
			_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-1","address":"renamed@node"},"messages":[],"hasMore":false,"headSequence":0}`))
			return
		}
		_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-2","address":"old@node"},"messages":[{"id":"mail-9","sequence":9,"body":"For someone else"}],"hasMore":false,"headSequence":9}`))
	}))
	t.Cleanup(server.Close)
	environment := map[string]string{"ORCHESTRA_ENDPOINT": server.URL, "ORCHESTRA_TOKEN": "moved-token"}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}

	var stdout, stderr synchronizedBuffer
	code := cli.Run(t.Context(), []string{"mail", "inbox", "old@node", "--follow", "--json"}, nil, &stdout, &stderr, lookupEnvironment)
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr.String(), "now resolves to a different mailbox")
	assert.NotContains(t, stdout.String(), "For someone else")
}

func TestCLIMailTailEmitsEachArrivalOnceWhenTheDrainCrossesTheFrozenHead(t *testing.T) {
	var requests atomic.Int64
	queries := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		const mailbox = `"mailbox":{"id":"mbox-1","address":"worker@node","handle":"worker"}`
		message := func(sequence int, read bool) string {
			return fmt.Sprintf(`{"id":"mail-%d","sequence":%d,"body":"Message %d","read":%t}`, sequence, sequence, sequence, read)
		}
		switch requests.Add(1) {
		case 1:
			_, _ = writer.Write([]byte(`{` + mailbox + `,"messages":[` + message(1, false) + `,` + message(2, false) + `],"hasMore":true,"headSequence":3}`))
		case 2:
			// Message 4 arrived read during the drain, so the unread page jumps from 3 to 5.
			_, _ = writer.Write([]byte(`{` + mailbox + `,"messages":[` + message(3, false) + `,` + message(5, false) + `],"hasMore":false,"headSequence":5}`))
		case 3:
			queries <- request.URL.RawQuery
			_, _ = writer.Write([]byte(`{` + mailbox + `,"messages":[` + message(4, true) + `,` + message(5, false) + `],"hasMore":false,"headSequence":5}`))
		default:
			<-request.Context().Done()
		}
	}))
	t.Cleanup(server.Close)
	environment := map[string]string{"ORCHESTRA_ENDPOINT": server.URL, "ORCHESTRA_TOKEN": "frozen-head-token"}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}

	command := startFollowedCommand(t, lookupEnvironment, "mail", "tail", "worker@node", "--limit", "2", "--json")
	command.requireOutput(t, "Message 5")
	followQuery := <-queries
	assert.Contains(t, followQuery, "afterSequence=3")
	assert.NotContains(t, followQuery, "unreadOnly")
	command.requireOutput(t, "Message 4")
	lines := command.stop(t)
	// Message 5 came back from a drain read that may have marked it read, so
	// it is emitted then rather than held for a follow that might never run.
	expectedSequences := []int64{1, 2, 3, 5, 4}
	require.Len(t, lines, len(expectedSequences), "every sequence appears exactly once")
	for index, line := range lines {
		var message protocol.MailMessage
		require.NoError(t, json.Unmarshal([]byte(line), &message))
		assert.Equal(t, expectedSequences[index], message.Sequence)
	}
}

func TestCLIMailInboxJSONReportsHeadSequence(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	sendTestMail(t, service, listener.Address, "head-json-1", "One")
	sendTestMail(t, service, listener.Address, "head-json-2", "Two")

	code, stdout, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--limit", "1", "--json")
	require.Equal(t, 0, code, stderr)
	var result orchestrator.ReadMailResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &result))
	require.Len(t, result.Messages, 1)
	assert.Equal(t, int64(2), result.HeadSequence)
}

func TestCLIMailWatchStopsMatchingAnAliasOnceItIsReassigned(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	code, _, stderr := runCLI(t.Context(), "mail", "rename", listener.Address, "listener-renamed")
	require.Equal(t, 0, code, stderr)
	other, err := service.RegisterClientMailbox("client-other", "sess-other", &protocol.ClientMailRegistration{
		RequestedName: "other",
		Host:          "workstation",
		Harness:       "claude",
	})
	require.NoError(t, err)

	command := startFollowedCommand(t, lookupEnvironment, "mail", "watch", "listener-renamed@workstation", "--json")
	sendTestMail(t, service, "listener-renamed@workstation", "reassign-ready", "Watch is ready")
	command.requireOutput(t, "Watch is ready")

	code, _, stderr = runCLI(t.Context(), "mail", "rename", other.Address, "listener")
	require.Equal(t, 0, code, stderr)
	// The next inbox response carries the mailbox without its lost alias.
	sendTestMail(t, service, "listener-renamed@workstation", "reassign-refresh", "Aliases refreshed")
	command.requireOutput(t, "Aliases refreshed")

	post := func(key string, body string) {
		t.Helper()
		_, postErr := service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "poster"}, orchestrator.PostRoomMessageInput{
			ThreadID: protocol.LobbyThreadID, IdempotencyKey: key, Channel: "main", Kind: "question", Body: body,
		})
		require.NoError(t, postErr)
	}
	post("reassign-old", "@listener this is for the new owner")
	post("reassign-current", "@listener-renamed this one is yours")
	command.requireOutput(t, "this one is yours")
	assert.NotContains(t, strings.Join(command.stop(t), "\n"), "for the new owner")
}
