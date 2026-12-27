package cli_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

// sentMailHub serves a sent folder whose pages of more than ten messages
// exceed the response limit. Every message carries the same recipient sequence
// so only the sent cursor can page it.
type sentMailHub struct {
	count     int
	failAfter int
	older     bool
	smallMail bool
	requests  int
}

func (hub *sentMailHub) handle(writer http.ResponseWriter, request *http.Request) {
	hub.requests++
	after, limit := queryInteger(request, "afterSentSequence"), queryInteger(request, "limit")
	if hub.older {
		after = 0
	}
	if hub.failAfter > 0 && after >= hub.failAfter {
		http.Error(writer, `{"error":{"code":"internal_error","message":"hub failed on a later page"}}`, http.StatusInternalServerError)
		return
	}
	through := min(after+limit, hub.count)
	messages := []protocol.MailMessage{}
	for sequence := after + 1; sequence <= through; sequence++ {
		message := protocol.MailMessage{ID: "mail-" + strconv.Itoa(sequence), Sequence: 1, Body: "sent " + strconv.Itoa(sequence)}
		if !hub.older {
			message.SentSequence = int64(sequence)
		}
		messages = append(messages, message)
	}
	entryCount := len(messages)
	if hub.smallMail {
		entryCount = 0
	}
	writeStubPage(writer, entryCount, orchestrator.ReadMailResult{
		Mailbox: protocol.AgentMailbox{ID: "mbox-1", Address: "worker@node"}, Messages: messages, HasMore: through < hub.count,
	})
}

func requireSentMail(t *testing.T, output string, first int, count int) orchestrator.ReadMailResult {
	t.Helper()
	var result orchestrator.ReadMailResult
	require.NoError(t, json.Unmarshal([]byte(output), &result), "output=%s", output)
	require.Len(t, result.Messages, count)
	for index, message := range result.Messages {
		require.Equal(t, "mail-"+strconv.Itoa(first+index), message.ID)
	}
	return result
}

func TestCLIMailInboxPagesTheSentFolder(t *testing.T) {
	for _, testCase := range []struct {
		name              string
		arguments         []string
		first, count      int
		hasMore           bool
		expectedRequested int
	}{
		{"default limit", nil, 1, 35, false, 4},
		{"below a page", []string{"--limit", "4"}, 1, 4, true, 1},
		{"one page", []string{"--limit", "10"}, 1, 10, true, 1},
		{"partial last page", []string{"--limit", "23"}, 1, 23, true, 3},
		{"exact end", []string{"--limit", "35"}, 1, 35, false, 4},
		{"after", []string{"--after", "20"}, 21, 15, false, 2},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			hub := &sentMailHub{count: 35}
			arguments := append([]string{"mail", "inbox", "worker@node", "--box", "sent", "--json"}, testCase.arguments...)
			exitCode, stdout, stderr := runAgainstStub(t, hub.handle, arguments...)
			require.Equal(t, 0, exitCode, stderr)
			assert.Equal(t, testCase.hasMore, requireSentMail(t, stdout, testCase.first, testCase.count).HasMore)
			assert.Equal(t, testCase.expectedRequested, hub.requests)
		})
	}
}

func TestCLIMailInboxPrintsReceivedSentMailWhenALaterPageFails(t *testing.T) {
	exitCode, stdout, stderr := runAgainstStub(t, (&sentMailHub{count: 35, failAfter: 10}).handle,
		"mail", "inbox", "worker@node", "--box", "sent", "--json")
	assert.Equal(t, 1, exitCode)
	assert.True(t, requireSentMail(t, stdout, 1, 10).HasMore)
	assert.Contains(t, stderr, "hub failed on a later page")
}

func TestCLIMailInboxReadsTheSentFolderOfAnOlderHub(t *testing.T) {
	exitCode, stdout, stderr := runAgainstStub(t, (&sentMailHub{count: 35, older: true, smallMail: true}).handle,
		"mail", "inbox", "worker@node", "--box", "sent", "--limit", "30", "--json")
	require.Equal(t, 0, exitCode, stderr)
	assert.True(t, requireSentMail(t, stdout, 1, 30).HasMore)

	exitCode, stdout, stderr = runAgainstStub(t, (&sentMailHub{count: 5, older: true}).handle,
		"mail", "inbox", "worker@node", "--box", "sent", "--after", "2", "--json")
	assert.Equal(t, 1, exitCode)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "hub does not support paging sent mail")
}

func TestCLIMailInboxSentTextNumbersResumeTheFolder(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)
	listener := registerMailFollowListener(t, service)
	second, err := service.RegisterClientMailbox("client-second", "sess-second", &protocol.ClientMailRegistration{
		Host: "workstation", RequestedName: "second",
	})
	require.NoError(t, err)
	// Each recipient numbers its first message 1.
	sender := sendTestMail(t, service, listener.Address, "text-1", "For the listener").FromAddress
	sendTestMail(t, service, second.Address, "text-2", "For the second mailbox")

	exitCode, stdout, stderr := runCLI(t.Context(), "mail", "inbox", sender, "--box", "sent")
	require.Equal(t, 0, exitCode, stderr)
	assert.Contains(t, stdout, "[#1 ")
	assert.Contains(t, stdout, "[#2 ")

	exitCode, stdout, stderr = runCLI(t.Context(), "mail", "inbox", sender, "--box", "sent", "--after", "1")
	require.Equal(t, 0, exitCode, stderr)
	assert.NotContains(t, stdout, "For the listener")
	assert.Contains(t, stdout, "For the second mailbox")
}

func TestCLIMailInboxRejectsAMovedAddressWhenRereadingAnOlderHub(t *testing.T) {
	hub := &sentMailHub{count: 35, older: true, smallMail: true}
	exitCode, stdout, stderr := runAgainstStub(t, func(writer http.ResponseWriter, request *http.Request) {
		if hub.requests > 0 {
			_, _ = writer.Write([]byte(`{"mailbox":{"id":"mbox-2","address":"other@node"},"messages":[{"sequence":1,"body":"not yours"}]}`))
			return
		}
		hub.handle(writer, request)
	}, "mail", "inbox", "worker@node", "--box", "sent", "--limit", "30")
	assert.Equal(t, 1, exitCode)
	assert.Empty(t, stdout)
	assert.Contains(t, stderr, "different mailbox")
}
