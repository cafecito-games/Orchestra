package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cafecito-games/Orchestra/internal/cli"
	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCLILobbyUsageAndFlagValidation(t *testing.T) {
	noEnvironment := func(string) (string, bool) { return "", false }

	testCases := []struct {
		name           string
		arguments      []string
		expectedCode   int
		expectedStdout string
		expectedStderr []string
	}{
		{
			name:           "top-level help mentions lobby",
			arguments:      []string{"--help"},
			expectedCode:   0,
			expectedStdout: "lobby",
		},
		{
			name:           "lobby help prints usage",
			arguments:      []string{"lobby", "--help"},
			expectedCode:   0,
			expectedStdout: "orchestra lobby post <message>",
		},
		{
			name:           "tail help describes live controls",
			arguments:      []string{"lobby", "tail", "--help"},
			expectedStdout: "Press / to search",
		},
		{
			name:           "bad mention rejected before connecting",
			arguments:      []string{"lobby", "tail", "--mentions", "@"},
			expectedCode:   2,
			expectedStderr: []string{"--mentions"},
		},
		{
			name:           "lobby who help prints usage",
			arguments:      []string{"lobby", "who", "--help"},
			expectedCode:   0,
			expectedStdout: "Usage: orchestra lobby who [flags]",
		},
		{
			name:           "lobby post help prints usage",
			arguments:      []string{"lobby", "post", "--help"},
			expectedCode:   0,
			expectedStdout: "Usage: orchestra lobby post <message> [flags]",
		},
		{
			name:           "unknown subcommand prints usage and exits non-zero",
			arguments:      []string{"lobby", "bogus"},
			expectedCode:   2,
			expectedStderr: []string{"unknown subcommand", "Usage:"},
		},
		{
			name:           "bad flag on lobby read prints usage and exits non-zero",
			arguments:      []string{"lobby", "--not-a-flag"},
			expectedCode:   2,
			expectedStderr: []string{"flag provided but not defined", "Usage:"},
		},
		{
			name:           "unexpected positional argument after flag prints usage",
			arguments:      []string{"lobby", "--channel", "main", "extra"},
			expectedCode:   2,
			expectedStderr: []string{"unexpected arguments", "Usage:"},
		},
		{
			name:           "negative after rejected with usage",
			arguments:      []string{"lobby", "--after", "-1"},
			expectedCode:   2,
			expectedStderr: []string{"--after", "Usage:"},
		},
		{
			name:           "negative limit rejected with usage",
			arguments:      []string{"lobby", "--limit", "-5"},
			expectedCode:   2,
			expectedStderr: []string{"--limit", "Usage:"},
		},
		{
			name:           "lobby who rejects bad flag with usage",
			arguments:      []string{"lobby", "who", "--bogus"},
			expectedCode:   2,
			expectedStderr: []string{"flag provided but not defined", "Usage: orchestra lobby who"},
		},
		{
			name:           "lobby who rejects positional argument with usage",
			arguments:      []string{"lobby", "who", "extra"},
			expectedCode:   2,
			expectedStderr: []string{"unexpected arguments", "Usage: orchestra lobby who"},
		},
		{
			name:           "lobby post missing message prints usage",
			arguments:      []string{"lobby", "post"},
			expectedCode:   2,
			expectedStderr: []string{"expected <message>", "Usage: orchestra lobby post"},
		},
		{
			name:           "lobby post extra positional argument prints usage",
			arguments:      []string{"lobby", "post", "first", "second"},
			expectedCode:   2,
			expectedStderr: []string{"expected <message>", "Usage: orchestra lobby post"},
		},
		{
			name:           "lobby post bad flag prints usage",
			arguments:      []string{"lobby", "post", "hello", "--unknown-flag"},
			expectedCode:   2,
			expectedStderr: []string{"flag provided but not defined", "Usage: orchestra lobby post"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := cli.Run(t.Context(), testCase.arguments, nil, &stdout, &stderr, noEnvironment)
			assert.Equal(t, testCase.expectedCode, code)
			if testCase.expectedStdout != "" {
				assert.Contains(t, stdout.String(), testCase.expectedStdout)
			}
			for _, expectedText := range testCase.expectedStderr {
				assert.Contains(t, stderr.String(), expectedText)
			}
		})
	}
}

func startLobbyCLITestHub(t *testing.T) (*orchestrator.Service, func(context.Context, ...string) (int, string, string), func(string) (string, bool)) {
	t.Helper()
	dataDirectory := t.TempDir()
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = openedStore.Close()
	})

	bearerToken := "cli-lobby-test-secret-token"
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: bearerToken,
	})
	require.NoError(t, err)
	t.Cleanup(service.Close)

	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)

	environment := map[string]string{
		"ORCHESTRA_ENDPOINT": server.URL,
		"ORCHESTRA_TOKEN":    bearerToken,
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}
	runCLI := func(ctx context.Context, arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		exitCode := cli.Run(ctx, arguments, nil, &stdout, &stderr, lookupEnvironment)
		return exitCode, stdout.String(), stderr.String()
	}
	return service, runCLI, lookupEnvironment
}

func TestCLILobbyReadFiltersAndPost(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)

	// Register an online member to generate a presence join entry (#1).
	onlineMailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "workstation",
		Harness:       "claude",
		Repository:    "orchestra",
		Branch:        "feat/lobby",
	})
	require.NoError(t, err)
	assert.Equal(t, "alpha@workstation", onlineMailbox.Address)

	// Post with default channel (main) and default kind (guidance) -> #2.
	code, stdout, stderr := runCLI(t.Context(), "lobby", "post", "Welcome to the lobby")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Posted lobby message #2")
	assert.Contains(t, stdout, "channel=main")
	assert.Contains(t, stdout, "kind=guidance")

	// Post with explicit channel, kind, and mention -> #3.
	code, stdout, stderr = runCLI(
		t.Context(),
		"lobby", "post", "Need review on the CLI",
		"--channel", "repo",
		"--kind", "question",
		"--mention", "alpha",
		"--json",
	)
	require.Equal(t, 0, code, stderr)
	var posted orchestrator.PostRoomMessageResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &posted))
	assert.Equal(t, protocol.LobbyThreadID, posted.ThreadID)
	assert.Equal(t, int64(3), posted.Message.Sequence)
	assert.Equal(t, "repo", posted.Message.Channel)
	assert.Equal(t, "question", posted.Message.Kind)
	assert.Equal(t, "operator", posted.Message.Author.Kind)
	assert.Equal(t, []string{"@alpha"}, posted.Message.Mentions)

	// Post another entry as an agent on main -> #4.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-alpha",
		SessionID: "sess-alpha",
	}, orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "agent-lobby-finding-1",
		Channel:        "main",
		Kind:           "finding",
		Body:           "All unit tests passing",
	})
	require.NoError(t, err)

	// Default `orchestra lobby` returns all channels in sequence order, including presence.
	code, stdout, stderr = runCLI(t.Context(), "lobby")
	require.Equal(t, 0, code, stderr)
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	require.Len(t, lines, 4)
	assert.Contains(t, lines[0], "#1")
	assert.Contains(t, lines[0], "[main]")
	assert.Contains(t, lines[0], "presence")
	assert.Contains(t, lines[0], "alpha@workstation joined (orchestra, branch feat/lobby)")
	assert.Contains(t, lines[1], "#2")
	assert.Contains(t, lines[1], "[main]")
	assert.Contains(t, lines[1], "guidance")
	assert.Contains(t, lines[1], "operator")
	assert.Contains(t, lines[1], "Welcome to the lobby")
	assert.Contains(t, lines[2], "#3")
	assert.Contains(t, lines[2], "[repo]")
	assert.Contains(t, lines[2], "question")
	assert.Contains(t, lines[2], "operator")
	assert.Contains(t, lines[2], "Need review on the CLI")
	assert.Contains(t, lines[3], "#4")
	assert.Contains(t, lines[3], "[main]")
	assert.Contains(t, lines[3], "finding")
	assert.Contains(t, lines[3], onlineMailbox.Handle)
	assert.Contains(t, lines[3], "All unit tests passing")

	// Table-driven filter checks using --json (NDJSON: one RoomMessage per line).
	filterCases := []struct {
		name              string
		arguments         []string
		expectedSequences []int64
	}{
		{
			name:              "all channels default NDJSON",
			arguments:         []string{"lobby", "--json"},
			expectedSequences: []int64{1, 2, 3, 4},
		},
		{
			name:              "explicit wildcard channel",
			arguments:         []string{"lobby", "--channel", "*", "--json"},
			expectedSequences: []int64{1, 2, 3, 4},
		},
		{
			name:              "filter by specific channel",
			arguments:         []string{"lobby", "--channel", "repo", "--json"},
			expectedSequences: []int64{3},
		},
		{
			name:              "filter by single kind",
			arguments:         []string{"lobby", "--kind", "question", "--json"},
			expectedSequences: []int64{3},
		},
		{
			name:              "filter by multiple kinds",
			arguments:         []string{"lobby", "--kind", "guidance", "--kind", "finding", "--json"},
			expectedSequences: []int64{2, 4},
		},
		{
			name:              "filter by presence kind only",
			arguments:         []string{"lobby", "--kind", "presence", "--json"},
			expectedSequences: []int64{1},
		},
		{
			name:              "filter by after sequence",
			arguments:         []string{"lobby", "--after", "2", "--json"},
			expectedSequences: []int64{3, 4},
		},
		{
			name:              "filter by limit",
			arguments:         []string{"lobby", "--limit", "2", "--json"},
			expectedSequences: []int64{1, 2},
		},
		{
			name:              "combine after and limit",
			arguments:         []string{"lobby", "--after", "1", "--limit", "2", "--json"},
			expectedSequences: []int64{2, 3},
		},
		{
			name:              "no presence",
			arguments:         []string{"lobby", "--no-presence", "--json"},
			expectedSequences: []int64{2, 3, 4},
		},
		{
			name:              "repeated author and text match before limit",
			arguments:         []string{"lobby", "--from", "missing", "--from", "@ALPHA", "--search", "UNIT TESTS", "--limit", "1", "--json"},
			expectedSequences: []int64{4},
		},
		{
			name:              "mentions include group targets",
			arguments:         []string{"lobby", "--mentions", "@alpha-2", "--json"},
			expectedSequences: []int64{3},
		},
		{
			name:              "author and channel and kind and search",
			arguments:         []string{"lobby", "--from", "operator", "--channel", "repo", "--kind", "question", "--search", "cli", "--json"},
			expectedSequences: []int64{3},
		},
		{
			name:              "label filters",
			arguments:         []string{"lobby", "--label", "event=join", "--json"},
			expectedSequences: []int64{1},
		},
		{
			name:              "no matching entries emits empty NDJSON",
			arguments:         []string{"lobby", "--channel", "nonexistent", "--json"},
			expectedSequences: nil,
		},
	}

	for _, testCase := range filterCases {
		t.Run(testCase.name, func(t *testing.T) {
			filterCode, filterOut, filterErr := runCLI(t.Context(), testCase.arguments...)
			require.Equal(t, 0, filterCode, filterErr)
			trimmed := strings.TrimSpace(filterOut)
			if len(testCase.expectedSequences) == 0 {
				assert.Empty(t, trimmed)
				return
			}
			rawLines := strings.Split(trimmed, "\n")
			require.Len(t, rawLines, len(testCase.expectedSequences))
			gotSequences := make([]int64, 0, len(rawLines))
			for _, rawLine := range rawLines {
				var message protocol.RoomMessage
				require.NoError(t, json.Unmarshal([]byte(rawLine), &message), "line=%s", rawLine)
				assert.Equal(t, protocol.LobbyThreadID, message.ThreadID)
				gotSequences = append(gotSequences, message.Sequence)
			}
			assert.Equal(t, testCase.expectedSequences, gotSequences)
		})
	}
}

func TestCLILobbyFollowReceivesNewEntriesAndExitsCleanlyOnInterrupt(t *testing.T) {
	service, _, lookupEnvironment := startLobbyCLITestHub(t)

	// Seed an initial entry before follow starts.
	_, err := service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "seed"}, orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-follow-seed-1",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "Initial lobby message",
	})
	require.NoError(t, err)

	followCtx, cancelFollow := context.WithCancel(t.Context())
	defer cancelFollow()

	var followStdout, followStderr synchronizedBuffer
	followDone := make(chan int, 1)
	go func() {
		followDone <- cli.Run(
			followCtx,
			[]string{"lobby", "--follow", "--json"},
			nil,
			&followStdout,
			&followStderr,
			lookupEnvironment,
		)
	}()

	// Wait until the initial entry has been printed so the command is actively following.
	require.Eventually(t, func() bool {
		return strings.Contains(followStdout.String(), "Initial lobby message")
	}, 5*time.Second, 20*time.Millisecond, "stdout=%s stderr=%s", followStdout.String(), followStderr.String())

	// Post a new entry after the follow command started.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "live"}, orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-follow-live-2",
		Channel:        "repo",
		Kind:           "question",
		Body:           "Live follow check",
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return strings.Contains(followStdout.String(), "Live follow check")
	}, 5*time.Second, 20*time.Millisecond, "stdout=%s stderr=%s", followStdout.String(), followStderr.String())

	// Interrupt the follow command and verify clean exit (code 0).
	cancelFollow()
	select {
	case exitCode := <-followDone:
		assert.Equal(t, 0, exitCode, followStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for orchestra lobby --follow to exit on interrupt")
	}

	rawLines := strings.Split(strings.TrimSpace(followStdout.String()), "\n")
	require.Len(t, rawLines, 2)
	var first, second protocol.RoomMessage
	require.NoError(t, json.Unmarshal([]byte(rawLines[0]), &first))
	require.NoError(t, json.Unmarshal([]byte(rawLines[1]), &second))
	assert.Equal(t, int64(1), first.Sequence)
	assert.Equal(t, "Initial lobby message", first.Body)
	assert.Equal(t, int64(2), second.Sequence)
	assert.Equal(t, "repo", second.Channel)
	assert.Equal(t, "question", second.Kind)
	assert.Equal(t, "Live follow check", second.Body)
}

func TestCLILobbyWhoFiltersMembersAndOnlineStatus(t *testing.T) {
	service, runCLI, _ := startLobbyCLITestHub(t)

	// Register an online member and set its status summary and extra channel.
	onlineMember, err := service.RegisterClientMailbox("client-online", "sess-online", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "devbox",
		Harness:       "codex",
		Repository:    "orchestra",
		Branch:        "issue-59",
	})
	require.NoError(t, err)
	extraChannels := []string{"cli"}
	_, err = service.SetStatus(orchestrator.CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-online",
		SessionID: "sess-online",
	}, orchestrator.SetStatusInput{
		Summary:  "Implementing orchestra lobby CLI",
		Channels: &extraChannels,
	})
	require.NoError(t, err)

	// Register a second member and disconnect it so its status becomes offline.
	offlineMember, err := service.RegisterClientMailbox("client-offline", "sess-offline", &protocol.ClientMailRegistration{
		RequestedName: "reviewer",
		Host:          "laptop",
		Harness:       "claude",
		Repository:    "frontend",
		Branch:        "main",
	})
	require.NoError(t, err)
	_, err = service.SetStatus(orchestrator.CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "client-offline",
		SessionID: "sess-offline",
	}, orchestrator.SetStatusInput{
		Summary: "Reviewing web console",
	})
	require.NoError(t, err)
	service.DisconnectClientMailbox("sess-offline")

	// Create an operator mailbox to verify non-member mailboxes are excluded.
	operatorMailbox, err := service.GetMailIdentity(orchestrator.CallerIdentity{
		Kind:       "operator",
		OperatorID: "cli-op",
	})
	require.NoError(t, err)
	assert.Equal(t, "operator", operatorMailbox.Kind)

	// `orchestra lobby who` lists both online and offline members, excluding operator.
	code, stdout, stderr := runCLI(t.Context(), "lobby", "who")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "ADDRESS")
	assert.Contains(t, stdout, "STATUS")
	assert.Contains(t, stdout, "HARNESS")
	assert.Contains(t, stdout, "REPOSITORY")
	assert.Contains(t, stdout, "BRANCH")
	assert.Contains(t, stdout, "CHANNELS")
	assert.Contains(t, stdout, "SUMMARY")
	assert.Contains(t, stdout, onlineMember.Address)
	assert.Contains(t, stdout, "orchestra")
	assert.Contains(t, stdout, "issue-59")
	assert.Contains(t, stdout, "Implementing orchestra lobby CLI")
	assert.Contains(t, stdout, offlineMember.Address)
	assert.Contains(t, stdout, "frontend")
	assert.Contains(t, stdout, "Reviewing web console")
	assert.NotContains(t, stdout, operatorMailbox.Address)

	// `orchestra lobby who --online` hides offline members and excludes operator.
	code, stdout, stderr = runCLI(t.Context(), "lobby", "who", "--online")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, onlineMember.Address)
	assert.NotContains(t, stdout, offlineMember.Address)
	assert.NotContains(t, stdout, operatorMailbox.Address)

	// `orchestra lobby who --json` emits filtered members JSON without operator mailbox.
	code, stdout, stderr = runCLI(t.Context(), "lobby", "who", "--json")
	require.Equal(t, 0, code, stderr)
	var allResult orchestrator.ListMailboxesResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &allResult))
	require.Len(t, allResult.Mailboxes, 2)
	addresses := []string{allResult.Mailboxes[0].Address, allResult.Mailboxes[1].Address}
	assert.Contains(t, addresses, onlineMember.Address)
	assert.Contains(t, addresses, offlineMember.Address)

	// `orchestra lobby who --online --json` returns only the online member with its lobby fields.
	code, stdout, stderr = runCLI(t.Context(), "lobby", "who", "--online", "--json")
	require.Equal(t, 0, code, stderr)
	var onlineResult orchestrator.ListMailboxesResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &onlineResult))
	require.Len(t, onlineResult.Mailboxes, 1)
	assert.Equal(t, onlineMember.Address, onlineResult.Mailboxes[0].Address)
	assert.Equal(t, "orchestra", onlineResult.Mailboxes[0].Repository)
	assert.Equal(t, "issue-59", onlineResult.Mailboxes[0].Branch)
	assert.Equal(t, "Implementing orchestra lobby CLI", onlineResult.Mailboxes[0].Summary)
	assert.Contains(t, onlineResult.Mailboxes[0].Channels, "main")
	assert.Contains(t, onlineResult.Mailboxes[0].Channels, "orchestra")
	assert.Contains(t, onlineResult.Mailboxes[0].Channels, "cli")
}

func TestCLILobbyEmptyStateTextFollowAndConnectionFileDiscovery(t *testing.T) {
	service, runCLI, lookupEnvironment := startLobbyCLITestHub(t)

	// Empty lobby and empty roster print clean empty-state messages.
	code, stdout, stderr := runCLI(t.Context(), "lobby")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "(no matching lobby entries)")

	code, stdout, stderr = runCLI(t.Context(), "lobby", "who")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "No lobby members registered.")

	// Verify connection.json discovery works identically to `orchestra room`.
	endpoint, _ := lookupEnvironment("ORCHESTRA_ENDPOINT")
	token, _ := lookupEnvironment("ORCHESTRA_TOKEN")
	connectionFilePath := filepath.Join(t.TempDir(), "connection.json")
	err := localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint: endpoint,
		AuthMode: "token",
		Token:    token,
	})
	require.NoError(t, err)

	var discoveryStdout, discoveryStderr bytes.Buffer
	discoveryCode := cli.Run(
		t.Context(),
		[]string{"lobby", "post", "Posted via connection.json"},
		nil,
		&discoveryStdout,
		&discoveryStderr,
		func(name string) (string, bool) {
			if name == "ORCHESTRA_CONNECTION_FILE" {
				return connectionFilePath, true
			}
			return "", false
		},
	)
	require.Equal(t, 0, discoveryCode, discoveryStderr.String())
	assert.Contains(t, discoveryStdout.String(), "Posted lobby message #1")

	// Text-mode --follow with --channel filter only prints matching new entries and exits 0 on interrupt.
	followCtx, cancelFollow := context.WithCancel(t.Context())
	defer cancelFollow()
	var followStdout, followStderr synchronizedBuffer
	followDone := make(chan int, 1)
	go func() {
		followDone <- cli.Run(
			followCtx,
			[]string{"lobby", "--follow", "--channel", "ops"},
			nil,
			&followStdout,
			&followStderr,
			lookupEnvironment,
		)
	}()

	time.Sleep(60 * time.Millisecond)

	// Non-matching post on main should not appear in --channel ops follow output.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-text-follow-main",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "Unrelated main channel update",
	})
	require.NoError(t, err)

	// Matching post on ops should appear in text mode.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		IdempotencyKey: "lobby-text-follow-ops",
		Channel:        "ops",
		Kind:           "decision",
		Body:           "Cut release branch now",
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return strings.Contains(followStdout.String(), "Cut release branch now")
	}, 5*time.Second, 20*time.Millisecond, "stdout=%s stderr=%s", followStdout.String(), followStderr.String())

	cancelFollow()
	select {
	case exitCode := <-followDone:
		assert.Equal(t, 0, exitCode, followStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for text-mode lobby follow to exit")
	}

	output := followStdout.String()
	assert.Contains(t, output, "#3")
	assert.Contains(t, output, "[ops]")
	assert.Contains(t, output, "decision")
	assert.Contains(t, output, "operator")
	assert.Contains(t, output, "Cut release branch now")
	assert.NotContains(t, output, "Unrelated main channel update")
	assert.NotContains(t, output, "Posted via connection.json")
}

func TestCLILobbyFollowPreservesAfterBoundaryAcrossWaitTimeout(t *testing.T) {
	var mutex sync.Mutex
	var waitAfterQueries []string

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/threads/lobby/room":
			_ = json.NewEncoder(writer).Encode(orchestrator.ReadRoomResult{
				ThreadID:        protocol.LobbyThreadID,
				Messages:        []protocol.RoomMessage{},
				HeadSequence:    90,
				ThroughSequence: 90,
			})
		case "/api/threads/lobby/room/wait":
			mutex.Lock()
			waitAfterQueries = append(waitAfterQueries, request.URL.Query().Get("after"))
			callIndex := len(waitAfterQueries)
			mutex.Unlock()

			if callIndex == 1 {
				// Simulate a wait timeout while head (90) is still below the requested --after (100).
				_ = json.NewEncoder(writer).Encode(orchestrator.WaitRoomResult{
					ThreadID:        protocol.LobbyThreadID,
					Messages:        []protocol.RoomMessage{},
					HeadSequence:    90,
					ThroughSequence: 90,
					TimedOut:        true,
				})
				return
			}
			_ = json.NewEncoder(writer).Encode(orchestrator.WaitRoomResult{
				ThreadID: protocol.LobbyThreadID,
				Messages: []protocol.RoomMessage{
					{
						Sequence: 101,
						ID:       "msg_101",
						ThreadID: protocol.LobbyThreadID,
						Channel:  "main",
						Kind:     "guidance",
						Author:   protocol.RoomAuthor{Kind: "operator"},
						Body:     "Past the boundary",
					},
				},
				HeadSequence:    101,
				ThroughSequence: 101,
			})
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	followCtx, cancelFollow := context.WithCancel(t.Context())
	defer cancelFollow()

	var stdout, stderr synchronizedBuffer
	done := make(chan int, 1)
	go func() {
		done <- cli.Run(
			followCtx,
			[]string{"lobby", "--follow", "--after", "100", "--json"},
			nil,
			&stdout,
			&stderr,
			func(name string) (string, bool) {
				if name == "ORCHESTRA_ENDPOINT" {
					return server.URL, true
				}
				return "", false
			},
		)
	}()

	require.Eventually(t, func() bool {
		return strings.Contains(stdout.String(), "Past the boundary")
	}, 5*time.Second, 15*time.Millisecond, "stdout=%s stderr=%s", stdout.String(), stderr.String())

	cancelFollow()
	select {
	case exitCode := <-done:
		assert.Equal(t, 0, exitCode, stderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for lobby follow to stop")
	}

	mutex.Lock()
	recordedQueries := append([]string(nil), waitAfterQueries...)
	mutex.Unlock()
	require.GreaterOrEqual(t, len(recordedQueries), 2)
	assert.Equal(t, "100", recordedQueries[0])
	assert.Equal(t, "100", recordedQueries[1])
}

func TestCLILobbyMaintenance(t *testing.T) {
	_, runCLI, _ := startLobbyCLITestHub(t)
	for _, tc := range []struct {
		args     []string
		code     int
		expected string
	}{
		{[]string{"post", "keep this"}, 0, "#1"},
		{[]string{"pin", "1", "--json"}, 0, `"pinned": true`},
		{[]string{}, 0, "[pinned]"},
		{[]string{"cleanup"}, 0, "Dry run"},
		{[]string{"cleanup", "--help"}, 0, "--apply"},
		{[]string{"cleanup", "--dry-run", "--json"}, 0, `"dryRun": true`},
		{[]string{"cleanup", "--apply", "--json"}, 0, `"dryRun": false`},
		{[]string{"unpin", "1"}, 0, "unpinned"},
		{[]string{"pin", "9"}, 1, "no retained lobby message"},
		{[]string{"pin", "0"}, 2, "Usage:"},
		{[]string{"unpin"}, 2, "Usage:"},
		{[]string{"cleanup", "--apply", "--dry-run"}, 2, "Usage:"},
		{[]string{"cleanup", "extra"}, 2, "Usage:"},
	} {
		code, out, errText := runCLI(t.Context(), append([]string{"lobby"}, tc.args...)...)
		require.Equal(t, tc.code, code, "lobby %v: %s", tc.args, errText)
		assert.Contains(t, out+errText, tc.expected, "lobby %v", tc.args)
		assert.NotContains(t, out+errText, "cli-lobby-test-secret-token")
	}
}

func TestCLILobbyTailNewestAndLiveFilters(t *testing.T) {
	_, runCLI, lookup := startLobbyCLITestHub(t)
	post := func(body string) {
		t.Helper()
		code, _, errText := runCLI(t.Context(), "lobby", "post", body, "--kind", "decision")
		require.Equal(t, 0, code, errText)
	}
	post("release 1")
	post("unrelated")
	post("release 2")
	post("release 3")
	post("skip me too")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stdout, stderr synchronizedBuffer
	done := make(chan int, 1)
	go func() {
		done <- cli.Run(ctx, []string{"lobby", "tail", "--limit", "2", "--kind", "decision",
			"--search", "RELEASE", "--from", "operator", "--json"}, nil, &stdout, &stderr, lookup)
	}()
	require.Eventually(t, func() bool { return strings.Contains(stdout.String(), "release 3") }, 5*time.Second, 10*time.Millisecond)
	post("hidden live")
	post("release 4")
	require.Eventually(t, func() bool { return strings.Contains(stdout.String(), "release 4") }, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case code := <-done:
		require.Equal(t, 0, code, stderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "tail did not stop")
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	require.Len(t, lines, 3)
	for index, sequence := range []int64{3, 4, 7} {
		var entry protocol.RoomMessage
		require.NoError(t, json.Unmarshal([]byte(lines[index]), &entry))
		assert.Equal(t, sequence, entry.Sequence)
	}
	assert.Empty(t, stderr.String())
}

func TestCLILobbyPinnedFilterAndPlain(t *testing.T) {
	_, runCLI, _ := startLobbyCLITestHub(t)
	for _, body := range []string{"not kept", "pinned body"} {
		code, _, errText := runCLI(t.Context(), "lobby", "post", body)
		require.Equal(t, 0, code, errText)
	}
	code, _, errText := runCLI(t.Context(), "lobby", "pin", "2")
	require.Equal(t, 0, code, errText)
	code, text, errText := runCLI(t.Context(), "lobby", "--pinned", "--plain")
	require.Equal(t, 0, code, errText)
	assert.Contains(t, text, "[pinned] #2")
	assert.NotContains(t, text, "not kept")
	assert.NotContains(t, text, "\x1b")
	code, text, errText = runCLI(t.Context(), "lobby", "--pinned", "--json")
	require.Equal(t, 0, code, errText)
	var entry protocol.RoomMessage
	require.NoError(t, json.Unmarshal([]byte(text), &entry))
	assert.True(t, entry.Pinned)
	assert.Equal(t, int64(2), entry.Sequence)
}
