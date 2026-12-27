package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/cli"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const operatorResponseLimit = 8 * 1024 * 1024

// largeEntryHub serves posts, thread events and mail as if every entry had a
// maximum-size body: a page of more than ten entries exceeds the operator
// client's response limit, and a smaller one carries short bodies.
type largeEntryHub struct {
	posts     int
	events    int
	mail      int
	failAfter int // fail every request that resumes after an entry, when set

	mutex    sync.Mutex
	limits   []int
	timeouts []int
	marked   int
}

func (hub *largeEntryHub) requestCount() int {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	return len(hub.limits)
}

func (hub *largeEntryHub) requestedLimits() []int {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	return append([]int(nil), hub.limits...)
}

func queryInteger(request *http.Request, name string) int {
	value, _ := strconv.Atoi(request.URL.Query().Get(name))
	return value
}

func (hub *largeEntryHub) handle(writer http.ResponseWriter, request *http.Request) {
	limit := queryInteger(request, "limit")
	hub.mutex.Lock()
	hub.limits = append(hub.limits, limit)
	hub.timeouts = append(hub.timeouts, queryInteger(request, "timeoutMs"))
	hub.mutex.Unlock()

	if hub.failAfter > 0 && (queryInteger(request, "after") >= hub.failAfter || queryInteger(request, "afterSequence") >= hub.failAfter) {
		http.Error(writer, `{"error":{"code":"internal_error","message":"hub failed on a later page"}}`, http.StatusInternalServerError)
		return
	}
	switch {
	case strings.HasSuffix(request.URL.Path, "/room/wait"):
		hub.waitRoom(writer, request, limit)
	case strings.HasSuffix(request.URL.Path, "/room"):
		hub.readRoom(writer, request, limit)
	default:
		hub.readMail(writer, request, limit)
	}
}

func writeStubPage(writer http.ResponseWriter, entryCount int, page any) {
	if entryCount > 10 {
		_, _ = writer.Write(bytes.Repeat([]byte(" "), operatorResponseLimit))
	}
	_ = json.NewEncoder(writer).Encode(page)
}

func (hub *largeEntryHub) roomPage(after int, limit int) ([]protocol.RoomMessage, int) {
	through := min(max(after, 0)+limit, hub.posts)
	posts := []protocol.RoomMessage{}
	for sequence := after + 1; sequence <= through; sequence++ {
		body := "@worker post " + strconv.Itoa(sequence)
		posts = append(posts, protocol.RoomMessage{Sequence: int64(sequence), Kind: "question", Channel: "main", Body: body})
	}
	return posts, through
}

func (hub *largeEntryHub) readRoom(writer http.ResponseWriter, request *http.Request, limit int) {
	if limit == 0 {
		limit = protocol.DefaultRoomReadLimit
	}
	posts, through := hub.roomPage(queryInteger(request, "after"), min(limit, protocol.MaximumRoomReadLimit))
	writeStubPage(writer, len(posts), orchestrator.ReadRoomResult{
		ThreadID: protocol.LobbyThreadID, Messages: posts, HeadSequence: int64(hub.posts),
		ThroughSequence: int64(through), HasMore: through < hub.posts,
	})
}

func (hub *largeEntryHub) waitRoom(writer http.ResponseWriter, request *http.Request, limit int) {
	if limit == 0 {
		limit = protocol.DefaultRoomReadLimit
	}
	after, eventsAfter := queryInteger(request, "after"), queryInteger(request, "cursor")
	posts, through := hub.roomPage(after, limit)
	events := []protocol.TaskEventEntry{}
	eventsThrough := min(eventsAfter+limit, hub.events)
	for sequence := eventsAfter + 1; sequence <= eventsThrough; sequence++ {
		events = append(events, protocol.TaskEventEntry{Sequence: int64(sequence), Type: "task.updated"})
	}
	if len(posts) == 0 && len(events) == 0 && queryInteger(request, "timeoutMs") > 0 {
		<-request.Context().Done()
		return
	}
	writeStubPage(writer, max(len(posts), len(events)), orchestrator.WaitRoomResult{
		ThreadID: protocol.LobbyThreadID, Messages: posts, Events: events, HeadSequence: int64(hub.posts),
		ThroughSequence: int64(through), EventCursor: strconv.Itoa(eventsThrough),
		TimedOut: len(posts) == 0 && len(events) == 0,
	})
}

func (hub *largeEntryHub) readMail(writer http.ResponseWriter, request *http.Request, limit int) {
	if limit == 0 {
		limit = protocol.DefaultMailReadLimit
	}
	after := queryInteger(request, "afterSequence")
	through := min(after+limit, hub.mail)
	messages := []protocol.MailMessage{}
	for sequence := after + 1; sequence <= through; sequence++ {
		messages = append(messages, protocol.MailMessage{Sequence: int64(sequence), Body: "mail " + strconv.Itoa(sequence)})
	}
	if request.URL.Query().Get("markRead") == "true" {
		hub.mutex.Lock()
		hub.marked = max(hub.marked, through)
		hub.mutex.Unlock()
	}
	if len(messages) == 0 && queryInteger(request, "waitMs") > 0 {
		<-request.Context().Done()
		return
	}
	writeStubPage(writer, len(messages), orchestrator.ReadMailResult{
		Mailbox:  protocol.AgentMailbox{ID: "mbox-1", Address: "worker@node", Handle: "worker", UnreadCount: hub.mail - through},
		Messages: messages, HasMore: through < hub.mail, HeadSequence: int64(hub.mail),
	})
}

func runAgainstStub(t *testing.T, handler http.HandlerFunc, arguments ...string) (int, string, string) {
	t.Helper()
	lookupEnvironment := mailWaitTestEnvironment(t, handler)
	var stdout, stderr bytes.Buffer
	exitCode := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, lookupEnvironment)
	return exitCode, stdout.String(), stderr.String()
}

// sequencedEntry decodes mail and thread events, which name their sequence in
// full, and room posts, which abbreviate it.
type sequencedEntry struct {
	Sequence     int64 `json:"sequence"`
	RoomSequence int64 `json:"seq"`
}

type sequencedEntries struct {
	Messages        []sequencedEntry      `json:"messages"`
	Events          []sequencedEntry      `json:"events"`
	Mailbox         protocol.AgentMailbox `json:"mailbox"`
	ThroughSequence int64                 `json:"throughSequence"`
	EventCursor     string                `json:"eventCursor"`
	HeadSequence    int64                 `json:"headSequence"`
	HasMore         bool                  `json:"hasMore"`
	TimedOut        bool                  `json:"timedOut"`
}

func decodeSequencedEntries(t *testing.T, output string) sequencedEntries {
	t.Helper()
	var decoded sequencedEntries
	require.NoError(t, json.Unmarshal([]byte(output), &decoded), "output=%s", output)
	return decoded
}

func requireSequences(t *testing.T, entries []sequencedEntry, first int, count int) {
	t.Helper()
	require.Len(t, entries, count)
	for index, entry := range entries {
		require.Equal(t, int64(first+index), entry.Sequence+entry.RoomSequence)
	}
}

func TestCLIOperatorResponseLimitBoundary(t *testing.T) {
	respond := func(size int) http.HandlerFunc {
		return func(writer http.ResponseWriter, _ *http.Request) {
			payload := `{"nodes":[]}`
			_, _ = writer.Write([]byte(payload + strings.Repeat(" ", size-len(payload))))
		}
	}
	exitCode, _, stderr := runAgainstStub(t, respond(operatorResponseLimit), "nodes")
	require.Equal(t, 0, exitCode, stderr)

	exitCode, stdout, stderr := runAgainstStub(t, respond(operatorResponseLimit+1), "nodes")
	assert.Equal(t, 1, exitCode)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "response from /api/nodes exceeds 8 MiB")
	assert.NotContains(t, stderr, "--limit", "nodes has no --limit flag")
	assert.NotContains(t, stderr, "JSON")
}

func TestCLIMailInboxSentSuggestsASmallerLimitWhenTheResponseIsTooLarge(t *testing.T) {
	exitCode, _, stderr := runAgainstStub(t, (&largeEntryHub{mail: 25}).handle, "mail", "inbox", "worker@node", "--box", "sent")
	assert.Equal(t, 1, exitCode)
	assert.Contains(t, stderr, "response from /api/mail/messages exceeds 8 MiB; try a smaller --limit")
}

func TestCLIRoomReadsPageLargeEntries(t *testing.T) {
	for _, command := range []string{"room read lobby", "lobby"} {
		for _, testCase := range []struct {
			limit, expected int
			hasMore         bool
		}{
			{0, 45, false},
			{12, 12, true},
			{20, 20, true},
			{45, 45, false},
		} {
			t.Run(fmt.Sprintf("%s limit %d", command, testCase.limit), func(t *testing.T) {
				arguments := append(strings.Fields(command), "--json", "--after", "3")
				if testCase.limit > 0 {
					arguments = append(arguments, "--limit", strconv.Itoa(testCase.limit))
				}
				exitCode, stdout, stderr := runAgainstStub(t, (&largeEntryHub{posts: 48}).handle, arguments...)
				require.Equal(t, 0, exitCode, stderr)
				if command == "lobby" {
					stdout = `{"messages":[` + strings.ReplaceAll(strings.TrimSpace(stdout), "\n", ",") + `]}`
				}
				result := decodeSequencedEntries(t, stdout)
				requireSequences(t, result.Messages, 4, testCase.expected)
				if command == "lobby" {
					return
				}
				assert.Equal(t, int64(3+testCase.expected), result.ThroughSequence)
				assert.Equal(t, testCase.hasMore, result.HasMore)
			})
		}
	}
}

func TestCLIRoomReadStillUsesOneRequestWhenTheResponseFits(t *testing.T) {
	hub := &largeEntryHub{posts: 9}
	exitCode, stdout, stderr := runAgainstStub(t, hub.handle, "room", "read", "lobby", "--json")
	require.Equal(t, 0, exitCode, stderr)
	requireSequences(t, decodeSequencedEntries(t, stdout).Messages, 1, 9)
	assert.Equal(t, 1, hub.requestCount())
}

func TestCLIRoomReadReportsAFailureOnALaterPage(t *testing.T) {
	exitCode, stdout, stderr := runAgainstStub(t, (&largeEntryHub{posts: 25, failAfter: 10}).handle, "room", "read", "lobby")
	assert.Equal(t, 1, exitCode)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "hub failed on a later page")
}

func TestCLILobbyLatestReadsPageLargeEntries(t *testing.T) {
	for _, testCase := range []struct {
		name      string
		posts     int
		arguments []string
		first     int
		count     int
	}{
		{"short history", 25, nil, 6, 20},
		{"history beyond one full page", 450, nil, 431, 20},
		{"search", 25, []string{"--search", "post 1"}, 10, 10},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lookupEnvironment := mailWaitTestEnvironment(t, (&largeEntryHub{posts: testCase.posts}).handle)
			arguments := append([]string{"lobby", "tail", "--json", "--limit", strconv.Itoa(testCase.count)}, testCase.arguments...)
			command := startFollowedCommand(t, lookupEnvironment, arguments...)
			command.requireOutput(t, fmt.Sprintf(`"seq":%d,`, testCase.first+testCase.count-1))
			lines := command.stop(t)
			require.Len(t, lines, testCase.count)
			for index, line := range lines {
				assert.Contains(t, line, fmt.Sprintf(`"seq":%d,`, testCase.first+index))
			}
		})
	}
}

func TestCLIRoomWaitPagesMessagesAndEventsWithinTheLimit(t *testing.T) {
	for _, testCase := range []struct {
		name                       string
		posts, events, limit       int
		expectedPosts, expectedEvs int
	}{
		{"default limit", 25, 32, 0, 25, 32},
		{"limit cuts both lists", 25, 32, 15, 15, 15},
		{"limit below a page", 25, 32, 4, 4, 4},
		{"page ends at the head", 20, 0, 0, 20, 0},
		{"messages only", 25, 0, 0, 25, 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			hub := &largeEntryHub{posts: testCase.posts, events: testCase.events}
			arguments := []string{"room", "wait", "lobby", "--json", "--after", "0"}
			if testCase.limit > 0 {
				arguments = append(arguments, "--limit", strconv.Itoa(testCase.limit))
			}
			exitCode, stdout, stderr := runAgainstStub(t, hub.handle, arguments...)
			require.Equal(t, 0, exitCode, stderr)
			result := decodeSequencedEntries(t, stdout)
			requireSequences(t, result.Messages, 1, testCase.expectedPosts)
			requireSequences(t, result.Events, 1, testCase.expectedEvs)
			assert.Equal(t, int64(testCase.expectedPosts), result.ThroughSequence)
			assert.Equal(t, strconv.Itoa(testCase.expectedEvs), result.EventCursor)
			assert.False(t, result.TimedOut)
			for _, limit := range hub.requestedLimits() {
				assert.LessOrEqual(t, limit, 10)
			}
			for _, timeout := range hub.timeouts[1:] {
				assert.Zero(t, timeout, "only the first request may wait")
			}
		})
	}
}

func TestCLIRoomWaitUsesOneRequestForAnOrdinaryWakeup(t *testing.T) {
	hub := &largeEntryHub{posts: 3, events: 2}
	exitCode, _, stderr := runAgainstStub(t, hub.handle, "room", "wait", "lobby", "--json", "--after", "0")
	require.Equal(t, 0, exitCode, stderr)
	assert.Equal(t, 1, hub.requestCount())
}

func TestCLIRoomWaitKeepsTheEntriesThatWokeItWhenALaterPageFails(t *testing.T) {
	exitCode, stdout, stderr := runAgainstStub(t,
		(&largeEntryHub{posts: 25, failAfter: 10}).handle, "room", "wait", "lobby", "--json")
	assert.Equal(t, 1, exitCode)
	result := decodeSequencedEntries(t, stdout)
	requireSequences(t, result.Messages, 1, 10)
	assert.Equal(t, int64(10), result.ThroughSequence)
	assert.Contains(t, stderr, "hub failed on a later page")
}

func TestCLIFollowersPageLargeLobbyBacklogs(t *testing.T) {
	for _, arguments := range [][]string{
		{"mail", "watch", "worker@node", "--json", "--lobby-after", "0"},
		{"mail", "wait", "worker@node", "--follow", "--json", "--lobby-after", "0"},
		{"room", "tail", "lobby", "--json", "--after", "0"},
		{"lobby", "--follow", "--json", "--after", "0"},
	} {
		t.Run(strings.Join(arguments[:2], " "), func(t *testing.T) {
			hub := &largeEntryHub{posts: 25}
			command := startFollowedCommand(t, mailWaitTestEnvironment(t, hub.handle), arguments...)
			command.requireOutput(t, "post 25")
			command.requireStillWaiting(t)
			lines := command.stop(t)
			require.Len(t, lines, 25)
			for index, line := range lines {
				assert.Contains(t, line, fmt.Sprintf(`"seq":%d,`, index+1))
			}
		})
	}
}

func TestCLIMailWatchDeliversMailWhileALargeLobbyBacklogDrains(t *testing.T) {
	hub := &largeEntryHub{posts: 25, mail: 12}
	command := startFollowedCommand(t, mailWaitTestEnvironment(t, hub.handle), "mail", "watch", "worker@node", "--json", "--lobby-after", "0")
	command.requireOutput(t, "post 25")
	command.requireOutput(t, "mail 12")
	assert.Len(t, command.stop(t), 37)
}

func TestCLIRoomTailDeliversMoreThanOnePageOfEventsOnce(t *testing.T) {
	hub := &largeEntryHub{events: 23}
	command := startFollowedCommand(t, mailWaitTestEnvironment(t, hub.handle), "room", "tail", "lobby", "--json", "--after", "0")
	command.requireOutput(t, `"eventCursor":"23"`)
	assert.Len(t, command.stop(t), 23)
}

func TestCLIRoomTailReportsAFailureOnALaterPage(t *testing.T) {
	exitCode, stdout, stderr := runAgainstStub(t,
		(&largeEntryHub{posts: 25, failAfter: 10}).handle, "room", "tail", "lobby", "--json", "--after", "0")
	assert.Equal(t, 1, exitCode)
	assert.Equal(t, 10, strings.Count(stdout, "\n"))
	assert.Contains(t, stderr, "hub failed on a later page")
}

func TestCLIMailInboxPagesLargeMail(t *testing.T) {
	for _, testCase := range []struct {
		limit, expected int
		hasMore         bool
	}{
		{0, 25, false},
		{4, 4, true},
		{10, 10, true},
		{15, 15, true},
		{25, 25, false},
	} {
		t.Run(fmt.Sprintf("limit %d", testCase.limit), func(t *testing.T) {
			hub := &largeEntryHub{mail: 25}
			arguments := []string{"mail", "inbox", "worker@node", "--unread", "--mark-read", "--json"}
			if testCase.limit > 0 {
				arguments = append(arguments, "--limit", strconv.Itoa(testCase.limit))
			}
			exitCode, stdout, stderr := runAgainstStub(t, hub.handle, arguments...)
			require.Equal(t, 0, exitCode, stderr)
			result := decodeSequencedEntries(t, stdout)
			requireSequences(t, result.Messages, 1, testCase.expected)
			assert.Equal(t, testCase.hasMore, result.HasMore)
			assert.Equal(t, 25-testCase.expected, result.Mailbox.UnreadCount)
			assert.Equal(t, testCase.expected, hub.marked, "only printed mail is marked read")
		})
	}
}

func TestCLIMailInboxPrintsReceivedMailWhenALaterPageFails(t *testing.T) {
	hub := &largeEntryHub{mail: 25, failAfter: 10}
	exitCode, stdout, stderr := runAgainstStub(t, hub.handle, "mail", "inbox", "worker@node", "--mark-read", "--json")
	assert.Equal(t, 1, exitCode)
	result := decodeSequencedEntries(t, stdout)
	requireSequences(t, result.Messages, 1, 10)
	assert.True(t, result.HasMore)
	assert.Contains(t, stderr, "hub failed on a later page")
}

func TestCLIMailInboxPrintsReceivedMailWhenInterrupted(t *testing.T) {
	operationContext, cancel := context.WithCancel(t.Context())
	defer cancel()
	hub := &largeEntryHub{mail: 25}
	lookupEnvironment := mailWaitTestEnvironment(t, func(writer http.ResponseWriter, request *http.Request) {
		if queryInteger(request, "afterSequence") > 0 {
			cancel()
			<-request.Context().Done()
			return
		}
		hub.handle(writer, request)
	})
	var stdout, stderr bytes.Buffer
	exitCode := cli.Run(operationContext, []string{"mail", "inbox", "worker@node", "--mark-read", "--json"}, nil, &stdout, &stderr, lookupEnvironment)
	assert.Equal(t, 1, exitCode)
	result := decodeSequencedEntries(t, stdout.String())
	requireSequences(t, result.Messages, 1, 10)
	assert.True(t, result.HasMore)
}

func TestCLIMailInboxStopsWhenTheAddressMovesBetweenPages(t *testing.T) {
	hub := &largeEntryHub{mail: 25}
	exitCode, stdout, stderr := runAgainstStub(t, func(writer http.ResponseWriter, request *http.Request) {
		if queryInteger(request, "afterSequence") > 0 {
			assert.Equal(t, "mbox-1", request.URL.Query().Get("mailboxId"))
			_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-2","address":"worker@node"},"messages":[{"sequence":11,"body":"not yours"}]}`))
			return
		}
		hub.handle(writer, request)
	}, "mail", "inbox", "worker@node")
	assert.Equal(t, 1, exitCode)
	assert.Contains(t, stdout, "mail 10")
	assert.NotContains(t, stdout, "not yours")
	assert.Contains(t, stderr, "different mailbox")
}

func TestCLIMailInboxMarkReadFollowsTheMailboxWhenAnAliasMovesOnAnOlderHub(t *testing.T) {
	// An older hub ignores the pinned mailbox id, so asking for the alias again
	// would mark the new owner's mail read.
	var laterAddresses []string
	exitCode, stdout, stderr := runAgainstStub(t, func(writer http.ResponseWriter, request *http.Request) {
		after := queryInteger(request, "afterSequence")
		if after > 0 {
			laterAddresses = append(laterAddresses, request.URL.Query().Get("address"))
		}
		messages := []protocol.MailMessage{}
		for sequence := after + 1; sequence <= min(after+queryInteger(request, "limit"), 15); sequence++ {
			messages = append(messages, protocol.MailMessage{Sequence: int64(sequence)})
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"mailbox":  protocol.AgentMailbox{ID: "mbox-1", Address: "worker@node"},
			"messages": messages, "hasMore": after == 0,
		})
	}, "mail", "inbox", "old-alias@node", "--mark-read", "--json")
	require.Equal(t, 0, exitCode, stderr)
	requireSequences(t, decodeSequencedEntries(t, stdout).Messages, 1, 15)
	assert.Equal(t, []string{"worker@node"}, laterAddresses)
}

func TestCLIMailInboxMarksOnlyTheRequestedMailRead(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	for index := range 23 {
		sendTestMail(t, service, listener.Address, "mark-read-"+strconv.Itoa(index), "Message "+strconv.Itoa(index))
	}
	exitCode, stdout, stderr := runCLI(t.Context(), "mail", "inbox", listener.Address, "--unread", "--limit", "15", "--mark-read", "--json")
	require.Equal(t, 0, exitCode, stderr)
	result := decodeSequencedEntries(t, stdout)
	requireSequences(t, result.Messages, 1, 15)
	assert.True(t, result.HasMore)
	assert.Equal(t, 8, result.Mailbox.UnreadCount)

	exitCode, stdout, stderr = runCLI(t.Context(), "mail", "inbox", listener.Address, "--unread", "--json")
	require.Equal(t, 0, exitCode, stderr)
	requireSequences(t, decodeSequencedEntries(t, stdout).Messages, 16, 8)
}
