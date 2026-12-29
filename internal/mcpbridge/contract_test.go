package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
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

func TestLegacyHubIssueClaimFallback(t *testing.T) {
	directory, run := contractTestRepo(t, "Uzir")
	worktree := filepath.Join(t.TempDir(), "work")
	run("worktree", "add", "-b", "issue-7575", worktree)

	git, err := workspace.FindGit()
	require.NoError(t, err)
	database, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer database.Close()
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: database,
		Token: "legacy-token",
		Mode:  orchestrator.ServiceModeRelay,
	})
	require.NoError(t, err)
	defer service.Close()
	upstreamServer := httptest.NewServer(service.Handler())
	defer upstreamServer.Close()

	// Proxy simulates an older hub that omits ServerCapabilityStatusIssueClaim on welcome
	// and strictly rejects issue-claim fields on set_status.
	var legacySetStatusCalls atomic.Int32
	legacyHub := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/orchestrator-client" {
			service.Handler().ServeHTTP(writer, request)
			return
		}
		downstreamConnection, acceptErr := websocket.Accept(writer, request, nil)
		if acceptErr != nil {
			return
		}
		defer downstreamConnection.Close(websocket.StatusNormalClosure, "closing")

		upstreamURL := "ws" + strings.TrimPrefix(upstreamServer.URL, "http") + "/orchestrator-client"
		upstreamConnection, upstreamResponse, dialErr := websocket.Dial(request.Context(), upstreamURL, &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": []string{request.Header.Get("Authorization")}},
		})
		if upstreamResponse != nil && upstreamResponse.Body != nil {
			_ = upstreamResponse.Body.Close()
		}
		if dialErr != nil {
			return
		}
		defer upstreamConnection.Close(websocket.StatusNormalClosure, "closing")

		proxyContext, cancelProxy := context.WithCancel(request.Context())
		defer cancelProxy()

		go func() {
			defer cancelProxy()
			for {
				messageType, rawPayload, readErr := upstreamConnection.Read(proxyContext)
				if readErr != nil {
					return
				}
				var serverMessage protocol.OrchestratorServerMessage
				if json.Unmarshal(rawPayload, &serverMessage) == nil && serverMessage.Type == "welcome" {
					serverMessage.Capabilities = slices.DeleteFunc(serverMessage.Capabilities, func(capability string) bool {
						return capability == protocol.ServerCapabilityStatusIssueClaim
					})
					rawPayload, _ = json.Marshal(serverMessage)
				}
				if downstreamConnection.Write(proxyContext, messageType, rawPayload) != nil {
					return
				}
			}
		}()

		for {
			messageType, rawPayload, readErr := downstreamConnection.Read(proxyContext)
			if readErr != nil {
				return
			}
			var clientMessage protocol.OrchestratorClientMessage
			if json.Unmarshal(rawPayload, &clientMessage) == nil && clientMessage.Type == "tool.call" && clientMessage.Tool == "set_status" {
				legacySetStatusCalls.Add(1)
				var rawFields map[string]json.RawMessage
				if json.Unmarshal(clientMessage.Arguments, &rawFields) == nil {
					if _, hasRepo := rawFields["repository"]; hasRepo {
						reply, _ := json.Marshal(protocol.OrchestratorServerMessage{
							Type:      "tool.result",
							RequestID: clientMessage.RequestID,
							Error:     &protocol.HubRPCError{Code: "invalid_request", Message: "legacy hub rejects repository"},
						})
						_ = downstreamConnection.Write(proxyContext, websocket.MessageText, reply)
						continue
					}
					if _, hasIssue := rawFields["issue"]; hasIssue {
						reply, _ := json.Marshal(protocol.OrchestratorServerMessage{
							Type:      "tool.result",
							RequestID: clientMessage.RequestID,
							Error:     &protocol.HubRPCError{Code: "invalid_request", Message: "legacy hub rejects issue"},
						})
						_ = downstreamConnection.Write(proxyContext, websocket.MessageText, reply)
						continue
					}
					if _, hasBranch := rawFields["branch"]; hasBranch {
						reply, _ := json.Marshal(protocol.OrchestratorServerMessage{
							Type:      "tool.result",
							RequestID: clientMessage.RequestID,
							Error:     &protocol.HubRPCError{Code: "invalid_request", Message: "legacy hub rejects branch"},
						})
						_ = downstreamConnection.Write(proxyContext, websocket.MessageText, reply)
						continue
					}
				}
			}
			if upstreamConnection.Write(proxyContext, messageType, rawPayload) != nil {
				return
			}
		}
	}))
	defer legacyHub.Close()

	// Connect an online subscriber watching cafecito-games/uzir.
	subscriberDirectory := filepath.Join(t.TempDir(), "subscriber")
	require.NoError(t, os.MkdirAll(subscriberDirectory, 0o700))
	_, err = git.Run(t.Context(), subscriberDirectory, "init", "-b", "main")
	require.NoError(t, err)
	watchJSON := `{"subscriptions":[{"repository":"cafecito-games/uzir","events":["implementing","merged"]}]}`
	require.NoError(t, os.WriteFile(filepath.Join(subscriberDirectory, subscriptions.LegacyFile), []byte(watchJSON), 0o600))
	subscriberBridge := NewBridge(Configuration{
		Workspace: subscriberDirectory,
		Endpoint:  legacyHub.URL,
		Token:     "legacy-token",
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

	// Connect the author bridge in the issue-7575 worktree and a plain non-Git bridge.
	authorBridge := NewBridge(Configuration{
		Workspace: worktree,
		Endpoint:  legacyHub.URL,
		Token:     "legacy-token",
		ClientID:  "author-client",
		MailName:  "author",
		MailHost:  "fabrica",
	})
	authorContext, cancelAuthor := context.WithCancel(t.Context())
	authorDone := make(chan struct{})
	go func() {
		defer close(authorDone)
		authorBridge.maintainWebSocketLoop(authorContext)
	}()
	defer func() { cancelAuthor(); <-authorDone }()
	require.Eventually(t, func() bool {
		mailbox := authorBridge.Mailbox()
		return mailbox != nil && mailbox.Branch == "issue-7575"
	}, 5*time.Second, 10*time.Millisecond)
	assert.False(t, authorBridge.supportsStatusIssueClaim())

	plainBridge := NewBridge(Configuration{
		Workspace: t.TempDir(),
		Endpoint:  legacyHub.URL,
		Token:     "legacy-token",
		ClientID:  "plain-client",
		MailName:  "plain",
		MailHost:  "fabrica",
	})
	plainContext, cancelPlain := context.WithCancel(t.Context())
	plainDone := make(chan struct{})
	go func() {
		defer close(plainDone)
		plainBridge.maintainWebSocketLoop(plainContext)
	}()
	defer func() { cancelPlain(); <-plainDone }()
	require.Eventually(t, func() bool { return plainBridge.Mailbox() != nil }, 5*time.Second, 10*time.Millisecond)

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

	// Malformed claims must fail closed locally before calling set_status on the legacy hub.
	for _, invalidArguments := range []string{
		`{"summary":"Zero issue","issue":0}`,
		`{"summary":"Negative issue","issue":-2}`,
		`{"summary":"Repository without issue","repository":"cafecito-games/uzir"}`,
		`{"summary":"Branch without issue","branch":"issue-7575"}`,
		`{"summary":"URL repository","repository":"https://github.com/cafecito-games/uzir","issue":7575}`,
		`{"summary":"Secret branch","issue":7575,"branch":"feat/sk-ant-api03-1234567890abcdef"}`,
		`{"summary":"Broadcast mention branch","issue":7575,"branch":"@all"}`,
		`{"summary":"Handle mention branch","issue":7575,"branch":"@subscriber"}`,
		`{"summary":"Whitespace branch","issue":7575,"branch":"feat branch"}`,
	} {
		_, rpcErr := authorBridge.invokeTool(t.Context(), "set_status", json.RawMessage(invalidArguments), nil)
		require.NotNil(t, rpcErr, "expected error for %s", invalidArguments)
		assert.Equal(t, "invalid_request", rpcErr.Code)
	}
	_, plainErr := plainBridge.invokeTool(t.Context(), "set_status", json.RawMessage(`{"summary":"Missing repo","issue":7575}`), nil)
	require.NotNil(t, plainErr)
	assert.Equal(t, "invalid_request", plainErr.Code)
	assert.Zero(t, legacySetStatusCalls.Load(), "failed local validation must not mutate status on legacy hub")
	assert.Empty(t, authorBridge.Mailbox().Summary)
	assert.Empty(t, contractPosts())

	// Valid claim against the legacy hub strips claim fields for set_status, posts implementing, and surfaces subscribers.
	localTransport, remoteTransport := mcp.NewInMemoryTransports()
	protocolServer, err := authorBridge.newProtocolServer().Connect(t.Context(), localTransport, nil)
	require.NoError(t, err)
	defer protocolServer.Close()
	mcpClient, err := mcp.NewClient(&mcp.Implementation{Name: "codex-legacy", Version: "1"}, nil).Connect(t.Context(), remoteTransport, nil)
	require.NoError(t, err)
	defer mcpClient.Close()

	claimCall, err := mcpClient.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      "set_status",
		Arguments: json.RawMessage(`{"summary":"Implementing #7575 against legacy hub","issue":7575}`),
	})
	require.NoError(t, err)
	require.False(t, claimCall.IsError)
	require.Len(t, claimCall.Content, 2)

	var decodedResult orchestrator.SetStatusResult
	require.NoError(t, json.Unmarshal([]byte(claimCall.Content[0].(*mcp.TextContent).Text), &decodedResult))
	assert.Equal(t, "Implementing #7575 against legacy hub", decodedResult.Mailbox.Summary)
	assert.Equal(t, []string{"subscriber@fabrica"}, decodedResult.InterestedConsumers)
	assert.Contains(t, claimCall.Content[1].(*mcp.TextContent).Text, "Repository subscribers for cafecito-games/uzir#7575: subscriber@fabrica")

	posts := contractPosts()
	require.Len(t, posts, 1)
	assert.Equal(t, "uzir", protocol.EffectiveRoomChannel(posts[0].Channel))
	assert.Equal(t, "Implementing cafecito-games/uzir#7575 on issue-7575", posts[0].Body)
	assert.NotContains(t, posts[0].Body, directory)

	// Repeating the claim in the same session—even with a changed branch and updated summary—must not duplicate or fail.
	followUpCall, err := mcpClient.CallTool(t.Context(), &mcp.CallToolParams{
		Name:      "set_status",
		Arguments: json.RawMessage(`{"summary":"Implementing #7575: renamed branch","issue":7575,"branch":"feat/renamed-7575"}`),
	})
	require.NoError(t, err)
	require.False(t, followUpCall.IsError)
	assert.Equal(t, "Implementing #7575: renamed branch", authorBridge.Mailbox().Summary)
	require.Len(t, contractPosts(), 1)
}
