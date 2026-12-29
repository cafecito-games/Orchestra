package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/subscriptions"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func contractTestRepo(t *testing.T, name string) (string, func(...string) string) {
	t.Helper()
	git, err := workspace.FindGit()
	require.NoError(t, err)
	directory := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.Mkdir(directory, 0o700))
	run := func(arguments ...string) string {
		t.Helper()
		output, runErr := git.Run(t.Context(), directory, arguments...)
		require.NoError(t, runErr, "git %v", arguments)
		return strings.TrimSpace(string(output))
	}
	run("init", "-b", "main")
	run("config", "user.name", "Orchestra Test")
	run("config", "user.email", "test@orchestra.local")
	run("config", "commit.gpgSign", "false")
	run("commit", "--allow-empty", "-m", "Initial")
	run("remote", "add", "origin", "git@github.com:cafecito-games/"+name+".git")
	return directory, run
}

func TestIssueBranchSyncAndExplicitIssueClaims(t *testing.T) {
	for _, testCase := range []struct {
		checkout   string
		repository string
		channel    string
	}{
		{"Uzir", "cafecito-games/uzir", "uzir"},
		{"foo.js", "cafecito-games/foo.js", "main"},
	} {
		t.Run(testCase.checkout, func(t *testing.T) {
			directory, run := contractTestRepo(t, testCase.checkout)
			worktree := filepath.Join(t.TempDir(), "work")
			run("worktree", "add", "-b", "issue-7575", worktree)
			git, err := workspace.FindGit()
			require.NoError(t, err)
			database, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer database.Close()
			service, err := orchestrator.NewService(orchestrator.ServiceOptions{
				Store: database,
				Token: "test-token",
				Mode:  orchestrator.ServiceModeRelay,
			})
			require.NoError(t, err)
			defer service.Close()
			server := httptest.NewServer(service.Handler())
			defer server.Close()

			// Connect an online subscriber watching the repository so subscriber discovery can be verified.
			subscriberDirectory := filepath.Join(t.TempDir(), "subscriber")
			require.NoError(t, os.MkdirAll(subscriberDirectory, 0o700))
			_, err = git.Run(t.Context(), subscriberDirectory, "init", "-b", "main")
			require.NoError(t, err)
			watchJSON := `{"subscriptions":[{"repository":"` + testCase.repository + `","events":["implementing","merged"]}]}`
			require.NoError(t, os.WriteFile(filepath.Join(subscriberDirectory, subscriptions.LegacyFile), []byte(watchJSON), 0o600))
			subscriberBridge := NewBridge(Configuration{
				Workspace: subscriberDirectory,
				Endpoint:  server.URL,
				Token:     "test-token",
				ClientID:  "subscriber-client",
				MailName:  "subscriber",
				MailHost:  "fabrica",
			})
			subscriberContext, cancelSubscriber := context.WithCancel(t.Context())
			subscriberDone := make(chan struct{})
			go func() {
				defer close(subscriberDone)
				subscriberBridge.maintainWebSocketLoop(subscriberContext)
			}()
			defer func() { cancelSubscriber(); <-subscriberDone }()
			require.Eventually(t, func() bool { return subscriberBridge.Mailbox() != nil }, 5*time.Second, 10*time.Millisecond)

			// Starting a bridge on an issue-N branch must not publish an implementing event automatically.
			worktreeBridge := NewBridge(Configuration{
				Workspace: worktree,
				Endpoint:  server.URL,
				Token:     "test-token",
				ClientID:  "codex",
				MailName:  "author",
				MailHost:  "fabrica",
			})
			worktreeContext, cancelWorktree := context.WithCancel(t.Context())
			worktreeDone := make(chan struct{})
			go func() {
				defer close(worktreeDone)
				worktreeBridge.maintainWebSocketLoop(worktreeContext)
			}()
			defer func() { cancelWorktree(); <-worktreeDone }()
			require.Eventually(t, func() bool {
				mailbox := worktreeBridge.Mailbox()
				return mailbox != nil && mailbox.Branch == "issue-7575"
			}, 5*time.Second, 10*time.Millisecond)

			contractPosts := func() []protocol.RoomMessage {
				var messages []protocol.RoomMessage
				_ = database.Read(func(state *store.State) error {
					for _, message := range state.RoomMessages[protocol.LobbyThreadID] {
						if message.Kind == "contract" {
							messages = append(messages, message)
						}
					}
					return nil
				})
				return messages
			}

			last := worktreeBridge.syncGitRegistration(worktreeContext, protocol.ClientMailRegistration{})
			last = worktreeBridge.syncGitRegistration(worktreeContext, last)
			assert.Empty(t, contractPosts())

			// Calling set_status without an issue claim (such as a reviewer in the worktree) publishes nothing.
			localTransport, remoteTransport := mcp.NewInMemoryTransports()
			protocolServer, err := worktreeBridge.newProtocolServer().Connect(t.Context(), localTransport, nil)
			require.NoError(t, err)
			defer protocolServer.Close()
			mcpClient, err := mcp.NewClient(&mcp.Implementation{Name: "codex-test", Version: "1"}, nil).Connect(t.Context(), remoteTransport, nil)
			require.NoError(t, err)
			defer mcpClient.Close()

			reviewStatus, err := mcpClient.CallTool(t.Context(), &mcp.CallToolParams{
				Name:      "set_status",
				Arguments: json.RawMessage(`{"summary":"Reviewing issue #7575","channels":["backend"]}`),
			})
			require.NoError(t, err)
			require.False(t, reviewStatus.IsError)
			assert.Empty(t, contractPosts())

			// Branch switches update mailbox metadata while preserving explicit status and staying silent.
			switchBranch := func(arguments ...string) {
				t.Helper()
				_, switchErr := git.Run(worktreeContext, worktree, arguments...)
				require.NoError(t, switchErr)
				worktreeBridge.refreshGitRegistration(worktreeContext)
				last = worktreeBridge.syncGitRegistration(worktreeContext, last)
			}
			switchBranch("switch", "--detach")
			assert.Empty(t, worktreeBridge.Mailbox().Branch)
			switchBranch("switch", "-c", "issue-7575-@all")
			switchBranch("switch", "issue-7575")
			assert.Equal(t, "issue-7575", worktreeBridge.Mailbox().Branch)
			assert.Equal(t, "Reviewing issue #7575", worktreeBridge.Mailbox().Summary)
			assert.Contains(t, worktreeBridge.Mailbox().Channels, "backend")
			assert.Empty(t, contractPosts())

			// Explicit set_status claim in the worktree enriches repository and branch and surfaces subscribers.
			claimStatus, err := mcpClient.CallTool(t.Context(), &mcp.CallToolParams{
				Name:      "set_status",
				Arguments: json.RawMessage(`{"summary":"Implementing #7575","issue":7575}`),
			})
			require.NoError(t, err)
			require.False(t, claimStatus.IsError)
			require.Len(t, claimStatus.Content, 2)
			subscriberHint := claimStatus.Content[1].(*mcp.TextContent).Text
			assert.Contains(t, subscriberHint, "Repository subscribers for "+testCase.repository+"#7575: subscriber@fabrica")

			require.Len(t, contractPosts(), 1)
			first := contractPosts()[0]
			assert.Equal(t, testCase.channel, protocol.EffectiveRoomChannel(first.Channel))
			assert.Equal(t, "author", first.Author.Handle)
			assert.Empty(t, first.Mentions)
			require.NotNil(t, first.Wake)
			assert.False(t, *first.Wake)
			require.Len(t, first.Blocks, 1)
			event, err := protocol.ParseContractEvent(first.Blocks[0])
			require.NoError(t, err)
			assert.Equal(t, protocol.ContractEvent{
				Repository: testCase.repository,
				Branch:     "issue-7575",
				Issue:      7575,
				Event:      "implementing",
			}, event)
			assert.NotContains(t, first.Body, "git@")
			assert.NotContains(t, first.Body, directory)
			assert.NotContains(t, first.Body, worktree)

			// Repeating the claim in the same session with an updated summary does not create duplicate posts.
			repeatedClaim, err := mcpClient.CallTool(t.Context(), &mcp.CallToolParams{
				Name:      "set_status",
				Arguments: json.RawMessage(`{"summary":"Implementing #7575: tests","issue":7575}`),
			})
			require.NoError(t, err)
			require.False(t, repeatedClaim.IsError)
			require.Len(t, contractPosts(), 1)
			assert.Equal(t, "Implementing #7575: tests", worktreeBridge.Mailbox().Summary)

			// A bridge registered in the main checkout can claim an issue worked in a separate worktree.
			mainBridge := NewBridge(Configuration{
				Workspace: directory,
				Endpoint:  server.URL,
				Token:     "test-token",
				ClientID:  "main-client",
				MailName:  "main-author",
				MailHost:  "fabrica",
			})
			mainContext, cancelMain := context.WithCancel(t.Context())
			mainDone := make(chan struct{})
			go func() {
				defer close(mainDone)
				mainBridge.maintainWebSocketLoop(mainContext)
			}()
			defer func() { cancelMain(); <-mainDone }()
			require.Eventually(t, func() bool {
				mailbox := mainBridge.Mailbox()
				return mailbox != nil && mailbox.Branch == "main"
			}, 5*time.Second, 10*time.Millisecond)

			separateClaimArgs := json.RawMessage(`{"summary":"Implementing #7576 from main checkout","issue":7576,"branch":"issue-7576"}`)
			_, rpcErr := mainBridge.invokeTool(t.Context(), "set_status", separateClaimArgs, nil)
			require.Nil(t, rpcErr)

			posts := contractPosts()
			require.Len(t, posts, 2)
			secondEvent, err := protocol.ParseContractEvent(posts[1].Blocks[0])
			require.NoError(t, err)
			assert.Equal(t, protocol.ContractEvent{
				Repository: testCase.repository,
				Branch:     "issue-7576",
				Issue:      7576,
				Event:      "implementing",
			}, secondEvent)
			assert.Equal(t, "main-author", posts[1].Author.Handle)
		})
	}
}

func TestContractPaths(t *testing.T) {
	directory, run := contractTestRepo(t, "Uzir")
	base := run("rev-parse", "HEAD")
	fixtures := filepath.Join(directory, "fixtures")
	require.NoError(t, os.Mkdir(fixtures, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(fixtures, "input one"), []byte("private file contents"), 0o600))
	run("add", "fixtures")
	run("commit", "-m", "Change fixture")
	fixture := run("rev-parse", "HEAD")
	run("mv", "fixtures/input one", "scriptsim.go")
	run("commit", "-m", "Rename")
	head := run("rev-parse", "HEAD")
	require.NoError(t, os.MkdirAll(fixtures, 0o700))
	bridge := NewBridge(Configuration{Workspace: fixtures})

	for _, testCase := range []struct {
		name, repository, from, to string
		explicit, want             []string
	}{
		{"fixture-only", "cafecito-games/Uzir", base, fixture, nil, []string{"fixtures/input one"}},
		{"rename", "cafecito-games/uzir", fixture, head, nil, []string{"fixtures/input one", "scriptsim.go"}},
		{"known empty", "cafecito-games/uzir", head, head, nil, []string{}},
		{"unknown revision", "cafecito-games/uzir", strings.Repeat("a", 40), head, nil, nil},
		{"option", "cafecito-games/uzir", "--help", head, nil, nil},
		{"unrelated repo", "other/uzir", base, head, nil, nil},
		{"preserve explicit list", "cafecito-games/uzir", base, head, []string{"one"}, []string{"one"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			data := map[string]any{"repository": testCase.repository, "issue": 7575, "event": "ci_failing", "commit": testCase.to, "baseCommit": testCase.from}
			if testCase.explicit != nil {
				data["paths"] = testCase.explicit
			}
			raw, err := json.Marshal(orchestrator.PostRoomMessageInput{
				ThreadID: protocol.LobbyThreadID, Kind: "contract", IdempotencyKey: "one", Body: "CI repair",
				Blocks: []protocol.StructuredBlock{{Schema: "contract-event@1", Data: data}},
			})
			require.NoError(t, err)
			payload := bridge.withContractPaths(t.Context(), raw)
			assert.NotContains(t, string(payload), "private file contents")
			if testCase.want == nil {
				assert.JSONEq(t, string(raw), string(payload))
			}
			var post orchestrator.PostRoomMessageInput
			require.NoError(t, json.Unmarshal(payload, &post))
			assert.Equal(t, "one", post.IdempotencyKey)
			assert.Equal(t, "CI repair", post.Body)
			require.Len(t, post.Blocks, 1)
			if testCase.want != nil {
				event, err := protocol.ParseContractEvent(post.Blocks[0])
				require.NoError(t, err)
				assert.Equal(t, testCase.want, event.Paths)
			}
		})
	}

	for _, remote := range []string{"https://token:password@example.com/org/repo.git", "file:///private/path/to/repo", "/tmp/repo", "git@example.com:org/ghp_01234567890123456789.git"} {
		run("remote", "set-url", "origin", remote)
		assert.Equal(t, "Uzir", contractRepository(t.Context(), directory, "Uzir"))
	}
}
