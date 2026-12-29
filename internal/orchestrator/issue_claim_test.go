package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestSetStatusIssueClaims_ExplicitOnlySeparateWorktreeAndDeduplication(t *testing.T) {
	openedStore, err := store.Open(filepath.Join(t.TempDir(), "hub"))
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "issue-claim-secret",
	})
	require.NoError(t, err)
	defer service.Close()

	contractMessages := func() []protocol.RoomMessage {
		var messages []protocol.RoomMessage
		readErr := openedStore.Read(func(state *store.State) error {
			for _, entry := range state.RoomMessages[protocol.LobbyThreadID] {
				if entry.Kind == "contract" {
					messages = append(messages, entry)
				}
			}
			return nil
		})
		require.NoError(t, readErr)
		return messages
	}

	// Registering on an issue-N branch and calling set_status without an issue claim must not publish implementing.
	reviewerMailbox, err := service.RegisterClientMailbox("reviewer-client", "reviewer-session", &protocol.ClientMailRegistration{
		RequestedName: "reviewer",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "issue-114",
	})
	require.NoError(t, err)
	assert.Empty(t, contractMessages())

	reviewerCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "reviewer-client", SessionID: "reviewer-session"}
	reviewerResult, err := service.SetStatusWithResult(reviewerCaller, SetStatusInput{
		Summary: "Reviewing #114 changes",
	})
	require.NoError(t, err)
	assert.Equal(t, reviewerMailbox.ID, reviewerResult.Mailbox.ID)
	assert.Equal(t, "Reviewing #114 changes", reviewerResult.Mailbox.Summary)
	assert.Empty(t, reviewerResult.InterestedConsumers)
	assert.Empty(t, contractMessages())

	// An agent registered in a main checkout can claim an issue in a separate worktree (same or different repository).
	authorMailbox, err := service.RegisterClientMailbox("author-client", "author-session-1", &protocol.ClientMailRegistration{
		RequestedName: "author",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)
	authorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "author-client", SessionID: "author-session-1"}

	firstClaim, err := service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary:    "Implementing #114 in separate worktree",
		Repository: "Cafecito-Games/Orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	require.NoError(t, err)
	assert.Equal(t, "Implementing #114 in separate worktree", firstClaim.Mailbox.Summary)

	posted := contractMessages()
	require.Len(t, posted, 1)
	assert.Equal(t, "orchestra", protocol.EffectiveRoomChannel(posted[0].Channel))
	assert.Equal(t, "author", posted[0].Author.Handle)
	assert.Equal(t, "Implementing cafecito-games/orchestra#114 on issue-114", posted[0].Body)
	assert.Empty(t, posted[0].Mentions)
	require.NotNil(t, posted[0].Wake)
	assert.False(t, *posted[0].Wake)
	require.Len(t, posted[0].Blocks, 1)
	parsedEvent, err := protocol.ParseContractEvent(posted[0].Blocks[0])
	require.NoError(t, err)
	assert.Equal(t, protocol.ContractEvent{
		Repository: "cafecito-games/orchestra",
		Issue:      114,
		Branch:     "issue-114",
		Event:      "implementing",
	}, parsedEvent)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, authorMailbox.ID, state.LobbyMessageAuthorMailboxes[posted[0].ID])
		return nil
	}))

	// Repeating the exact claim or updating summary/channels in the same session does not create duplicate posts.
	_, err = service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary:    "Implementing #114 in separate worktree",
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	require.NoError(t, err)
	require.Len(t, contractMessages(), 1)

	extraChannels := []string{"backend"}
	updatedClaim, err := service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary:    "Implementing #114: adding regression tests",
		Channels:   &extraChannels,
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	require.NoError(t, err)
	assert.Equal(t, "Implementing #114: adding regression tests", updatedClaim.Mailbox.Summary)
	assert.Contains(t, updatedClaim.Mailbox.Channels, "backend")
	require.Len(t, contractMessages(), 1)

	// Updating summary in the same main-checkout session while omitting branch (or passing a different branch) must not duplicate the post.
	omittedBranchFollowUp, err := service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary:    "Implementing #114: omitted branch follow-up",
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
	})
	require.NoError(t, err)
	assert.Equal(t, "Implementing #114: omitted branch follow-up", omittedBranchFollowUp.Mailbox.Summary)
	require.Len(t, contractMessages(), 1)

	// Claiming an issue on main before switching to issue-N and calling set_status again must not duplicate the post.
	_, err = service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary: "Starting #222 before branch creation",
		Issue:   new(222),
	})
	require.NoError(t, err)
	require.Len(t, contractMessages(), 2)
	_, err = service.RegisterClientMailbox("author-client", "author-session-1", &protocol.ClientMailRegistration{
		RequestedName: "author",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "issue-222",
	})
	require.NoError(t, err)
	afterBranchSwitch, err := service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary: "Continuing #222 after switching to issue-222",
		Issue:   new(222),
	})
	require.NoError(t, err)
	assert.Equal(t, "Continuing #222 after switching to issue-222", afterBranchSwitch.Mailbox.Summary)
	require.Len(t, contractMessages(), 2)

	// Concurrent set_status calls in the same session for the same issue with different branches must both succeed with one post.
	var concurrentGroup sync.WaitGroup
	concurrentErrors := make([]error, 2)
	for index, branchName := range []string{"issue-333-a", "issue-333-b"} {
		concurrentGroup.Go(func() {
			_, callErr := service.SetStatusWithResult(authorCaller, SetStatusInput{
				Summary:    "Concurrent #333 on " + branchName,
				Repository: "cafecito-games/orchestra",
				Issue:      new(333),
				Branch:     branchName,
			})
			concurrentErrors[index] = callErr
		})
	}
	concurrentGroup.Wait()
	require.NoError(t, concurrentErrors[0])
	require.NoError(t, concurrentErrors[1])
	require.Len(t, contractMessages(), 3)

	// Claiming an issue in a different repository whose name is not a room channel falls back to main.
	_, err = service.SetStatusWithResult(authorCaller, SetStatusInput{
		Summary:    "Implementing cross-repo fix",
		Repository: "cafecito-games/foo.js",
		Issue:      new(42),
	})
	require.NoError(t, err)
	posted = contractMessages()
	require.Len(t, posted, 4)
	assert.Equal(t, protocol.DefaultRoomChannel, protocol.EffectiveRoomChannel(posted[3].Channel))
	assert.Equal(t, "Implementing cafecito-games/foo.js#42", posted[3].Body)
	secondEvent, err := protocol.ParseContractEvent(posted[3].Blocks[0])
	require.NoError(t, err)
	assert.Equal(t, protocol.ContractEvent{
		Repository: "cafecito-games/foo.js",
		Issue:      42,
		Event:      "implementing",
	}, secondEvent)

	// A new session claiming the same issue publishes its own announcement.
	service.DisconnectClientMailbox("author-session-1")
	_, err = service.RegisterClientMailbox("author-client", "author-session-2", &protocol.ClientMailRegistration{
		RequestedName: "author",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)
	newSessionCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "author-client", SessionID: "author-session-2"}
	_, err = service.SetStatusWithResult(newSessionCaller, SetStatusInput{
		Summary:    "Resuming #114 in new session",
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	require.NoError(t, err)
	require.Len(t, contractMessages(), 5)
}

func TestSetStatusIssueClaims_SubscriberDiscoveryAndResidentInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, openedStore, server := openTestLobbyNotifyHarness(t, ServiceModeOrchestrator)

		wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/orchestrator-client"
		dialSession := func(clientID string, sessionID string, mail *protocol.ClientMailRegistration, watches *protocol.ContractWatchState) *websocket.Conn {
			connection, response, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
				HTTPClient: server.Client(),
				HTTPHeader: http.Header{"Authorization": []string{"Bearer lobby-notify-secret"}},
			})
			if response != nil && response.Body != nil {
				_ = response.Body.Close()
			}
			require.NoError(t, err)
			t.Cleanup(func() {
				_ = connection.Close(websocket.StatusNormalClosure, "done")
			})

			registerBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
				Type:            "register",
				ProtocolVersion: protocol.ProtocolVersion,
				ClientID:        clientID,
				SessionID:       sessionID,
				Mail:            mail,
				ContractWatches: watches,
			})
			require.NoError(t, err)
			require.NoError(t, connection.Write(t.Context(), websocket.MessageText, registerBytes))

			readContext, cancelRead := context.WithTimeout(t.Context(), 2*time.Second)
			_, welcomeBytes, err := connection.Read(readContext)
			cancelRead()
			require.NoError(t, err)
			var welcome protocol.OrchestratorServerMessage
			require.NoError(t, json.Unmarshal(welcomeBytes, &welcome))
			require.Equal(t, "welcome", welcome.Type)
			assert.Contains(t, welcome.Capabilities, protocol.ServerCapabilityStatusIssueClaim)
			return connection
		}

		consumerConnection := dialSession(
			"consumer-client",
			"consumer-session",
			&protocol.ClientMailRegistration{
				RequestedName: "editor",
				Host:          "fabrica",
				Repository:    "UzirEdit",
				Branch:        "main",
			},
			&protocol.ContractWatchState{
				Subscriptions: []protocol.ContractWatch{{
					Repository: "cafecito-games/uzir",
					Events:     []string{"implementing", "merged"},
				}},
			},
		)

		// Temporary watches must remain private from producer subscriber discovery.
		temporaryConnection := dialSession(
			"temp-client",
			"temp-session",
			&protocol.ClientMailRegistration{
				RequestedName: "observer",
				Host:          "fabrica",
				Repository:    "Other",
				Branch:        "main",
			},
			&protocol.ContractWatchState{},
		)
		addWatchBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
			Type:      "tool.call",
			RequestID: "watch-add-1",
			Tool:      "watch_contract",
			Arguments: json.RawMessage(`{"action":"add","id":"temp-uzir","repository":"cafecito-games/uzir","issue":7575,"events":["implementing"]}`),
		})
		require.NoError(t, err)
		require.NoError(t, temporaryConnection.Write(t.Context(), websocket.MessageText, addWatchBytes))
		readContext, cancelRead := context.WithTimeout(t.Context(), 2*time.Second)
		_, _, err = temporaryConnection.Read(readContext)
		cancelRead()
		require.NoError(t, err)

		// Producer starts on main in another checkout and claims cafecito-games/uzir#7575 on issue-7575.
		producerConnection := dialSession(
			"producer-client",
			"producer-session",
			&protocol.ClientMailRegistration{
				RequestedName: "engine-author",
				Host:          "fabrica",
				Repository:    "MainRepo",
				Branch:        "main",
			},
			&protocol.ContractWatchState{},
		)

		callSetStatus := func(requestID string, arguments string) SetStatusResult {
			callBytes, marshalErr := json.Marshal(protocol.OrchestratorClientMessage{
				Type:      "tool.call",
				RequestID: requestID,
				Tool:      "set_status",
				Arguments: json.RawMessage(arguments),
			})
			require.NoError(t, marshalErr)
			require.NoError(t, producerConnection.Write(t.Context(), websocket.MessageText, callBytes))

			for {
				waitContext, cancelWait := context.WithTimeout(t.Context(), 2*time.Second)
				_, rawResponse, readErr := producerConnection.Read(waitContext)
				cancelWait()
				require.NoError(t, readErr)
				var response protocol.OrchestratorServerMessage
				require.NoError(t, json.Unmarshal(rawResponse, &response))
				if response.Type == "tool.result" && response.RequestID == requestID {
					require.Nil(t, response.Error)
					var parsed SetStatusResult
					require.NoError(t, json.Unmarshal(response.Result, &parsed))
					return parsed
				}
			}
		}

		claimResult := callSetStatus(
			"claim-1",
			`{"summary":"Implementing Uzir #7575","repository":"cafecito-games/uzir","issue":7575,"branch":"issue-7575"}`,
		)
		assert.Equal(t, []string{"editor@fabrica"}, claimResult.InterestedConsumers)

		waitConsumer, cancelConsumer := context.WithTimeout(t.Context(), 2*time.Second)
		_, updateBytes, err := consumerConnection.Read(waitConsumer)
		cancelConsumer()
		require.NoError(t, err)
		var liveUpdate protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(updateBytes, &liveUpdate))
		require.Equal(t, "contract.update", liveUpdate.Type)
		require.NotNil(t, liveUpdate.ContractUpdate)
		require.Len(t, liveUpdate.ContractUpdate.Notices, 1)
		assert.Contains(t, liveUpdate.ContractUpdate.Notices[0].Summary, "cafecito-games/uzir#7575 implementing")
		assert.Contains(t, liveUpdate.ContractUpdate.Notices[0].Summary, "from @engine-author")

		// Resident worker instance can also claim an issue via set_status, discover subscribers, and deduplicate across runs.
		nowText := service.nowUTC()
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			state.Nodes["node-1"] = protocol.ComputeNode{
				ID: "node-1", Name: "bunker", Kind: "remote", Platform: "linux-amd64", Status: "online", LastSeen: nowText, Concurrency: 2,
			}
			state.Threads["thread-work"] = protocol.Thread{
				ID: "thread-work", Title: "Work", Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			}
			instance := protocol.AgentInstance{
				ID: "inst-resident", ThreadID: "thread-work", Handle: "resident-worker", Status: "busy", AutoManaged: false, CreatedAt: nowText, UpdatedAt: nowText,
			}
			allocation := protocol.InstanceAllocation{
				ID: "alloc-1", InstanceID: "inst-resident", NodeID: "node-1", HarnessID: "codex-cli", Workspace: "/srv/repos/Uzir", Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			}
			leaseOne := "lease-1"
			leaseTwo := "lease-2"
			state.Instances[instance.ID] = instance
			state.Allocations[allocation.ID] = allocation
			state.Runs["run-1"] = protocol.Run{
				ID: "run-1", ThreadID: "thread-work", InstanceID: "inst-resident", AllocationID: "alloc-1", NodeID: "node-1", Status: "running", WorkspaceLeaseID: &leaseOne, CreatedAt: nowText,
			}
			state.Runs["run-2"] = protocol.Run{
				ID: "run-2", ThreadID: "thread-work", InstanceID: "inst-resident", AllocationID: "alloc-1", NodeID: "node-1", Status: "running", WorkspaceLeaseID: &leaseTwo, CreatedAt: nowText,
			}
			state.WorkspaceLeases[leaseOne] = protocol.WorkspaceLease{
				ID: leaseOne, ThreadID: "thread-work", RunID: "run-1", NodeID: "node-1",
				Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Repository: "https://github.com/cafecito-games/Uzir", SourcePath: "/srv/repos/Uzir",
				Branch: "orchestra/task-1/run-1", WorktreePath: "/srv/repos/.orchestra/worktrees/lease-1",
				Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			}
			service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
			return nil
		})
		require.NoError(t, err)

		rawResidentFirst, err := service.executeHubToolForSlave(
			t.Context(),
			"node-1",
			"run-1",
			"set_status",
			json.RawMessage(`{"summary":"Resident implementing #7576","repository":"cafecito-games/uzir","issue":7576}`),
		)
		require.NoError(t, err)
		var residentFirst SetStatusResult
		require.NoError(t, json.Unmarshal(rawResidentFirst, &residentFirst))
		assert.Equal(t, []string{"editor@fabrica"}, residentFirst.InterestedConsumers)

		// Advance the resident instance to a new task run with a different workspace lease branch.
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			lease := state.WorkspaceLeases["lease-1"]
			lease.Status = "cleaned"
			state.WorkspaceLeases["lease-1"] = lease
			state.WorkspaceLeases["lease-2"] = protocol.WorkspaceLease{
				ID: "lease-2", ThreadID: "thread-work", RunID: "run-2", NodeID: "node-1",
				Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Repository: "https://github.com/cafecito-games/Uzir", SourcePath: "/srv/repos/Uzir",
				Branch: "orchestra/task-2/run-2", WorktreePath: "/srv/repos/.orchestra/worktrees/lease-2",
				Status: "active", CreatedAt: "2099-01-01T00:00:00Z", UpdatedAt: "2099-01-01T00:00:00Z",
			}
			service.syncInstanceMailboxInState(state, "inst-resident", service.nowUTC())
			return nil
		})
		require.NoError(t, err)

		rawResidentSecond, err := service.executeHubToolForSlave(
			t.Context(),
			"node-1",
			"run-2",
			"set_status",
			json.RawMessage(`{"summary":"Resident finishing #7576","repository":"cafecito-games/uzir","issue":7576}`),
		)
		require.NoError(t, err)
		var residentSecond SetStatusResult
		require.NoError(t, json.Unmarshal(rawResidentSecond, &residentSecond))
		assert.Equal(t, "Resident finishing #7576", residentSecond.Mailbox.Summary)
		assert.Empty(t, residentSecond.InterestedConsumers)

		var uzir7576Count int
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			for _, entry := range state.RoomMessages[protocol.LobbyThreadID] {
				if entry.Kind == "contract" && strings.Contains(entry.Body, "cafecito-games/uzir#7576") {
					uzir7576Count++
				}
			}
			return nil
		}))
		assert.Equal(t, 1, uzir7576Count)
	})
}

func TestSetStatusIssueClaims_ValidationAndScopeFailClosed(t *testing.T) {
	openedStore, err := store.Open(filepath.Join(t.TempDir(), "hub"))
	require.NoError(t, err)
	defer openedStore.Close()

	hubSecret := "hub-top-secret-token-value-123"
	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: hubSecret,
	})
	require.NoError(t, err)
	defer service.Close()

	_, err = service.RegisterClientMailbox("repo-client", "repo-session", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "issue-114",
	})
	require.NoError(t, err)
	repoCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "repo-client", SessionID: "repo-session"}
	_, err = service.SetStatus(repoCaller, SetStatusInput{Summary: "Baseline summary"})
	require.NoError(t, err)

	_, err = service.RegisterClientMailbox("plain-client", "plain-session", &protocol.ClientMailRegistration{
		RequestedName: "plain",
		Host:          "fabrica",
		Workspace:     "/tmp/scratch",
	})
	require.NoError(t, err)
	plainCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "plain-client", SessionID: "plain-session"}

	invalidCases := []struct {
		name   string
		caller CallerIdentity
		input  SetStatusInput
	}{
		{
			name:   "zero issue",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Claim zero", Issue: new(0)},
		},
		{
			name:   "negative issue",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Claim negative", Issue: new(-4)},
		},
		{
			name:   "repository without issue",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Missing issue", Repository: "cafecito-games/orchestra"},
		},
		{
			name:   "branch without issue",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Missing issue", Branch: "issue-114"},
		},
		{
			name:   "missing repository outside registered repository",
			caller: plainCaller,
			input:  SetStatusInput{Summary: "No repo", Issue: new(114), Branch: "issue-114"},
		},
		{
			name:   "url as repository",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Bad repo", Repository: "https://github.com/cafecito-games/orchestra", Issue: new(114)},
		},
		{
			name:   "local path as repository",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Bad repo path", Repository: "../secret/repo", Issue: new(114)},
		},
		{
			name:   "secret in repository",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Secret repo", Repository: "org/" + hubSecret, Issue: new(114)},
		},
		{
			name:   "secret in branch",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Secret branch", Issue: new(114), Branch: "feat/sk-ant-api03-1234567890abcdef"},
		},
		{
			name:   "broadcast mention in branch",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Mention branch", Issue: new(114), Branch: "@all"},
		},
		{
			name:   "handle mention in branch",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Handle mention branch", Issue: new(114), Branch: "@builder"},
		},
		{
			name:   "whitespace in branch",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Whitespace branch", Issue: new(114), Branch: "feat @builder"},
		},
		{
			name:   "oversized branch",
			caller: repoCaller,
			input:  SetStatusInput{Summary: "Long branch", Issue: new(114), Branch: strings.Repeat("b", 257)},
		},
	}

	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, callErr := service.SetStatusWithResult(testCase.caller, testCase.input)
			assertOperationErrorCode(t, callErr, "invalid_request")
		})
	}

	// Restricted scope without access to the claimed repository's lobby channel fails closed without mutating summary.
	restrictedChannelCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "repo-client",
		SessionID: "repo-session",
		Scope: &protocol.AccessGrantScope{
			Operations:   []string{protocol.AccessOpPost, protocol.AccessOpRead},
			ThreadIDs:    []string{protocol.LobbyThreadID},
			RoomChannels: []string{"frontend"},
		},
	}
	_, scopeErr := service.SetStatusWithResult(restrictedChannelCaller, SetStatusInput{
		Summary:    "Should not apply",
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	assertOperationErrorCode(t, scopeErr, "forbidden")

	restrictedThreadCaller := CallerIdentity{
		Kind:      "orchestrator-client",
		ClientID:  "repo-client",
		SessionID: "repo-session",
		Scope: &protocol.AccessGrantScope{
			Operations: []string{protocol.AccessOpPost, protocol.AccessOpRead},
			ThreadIDs:  []string{"thread-other"},
		},
	}
	_, threadErr := service.SetStatusWithResult(restrictedThreadCaller, SetStatusInput{
		Summary:    "Should not apply",
		Repository: "cafecito-games/orchestra",
		Issue:      new(114),
		Branch:     "issue-114",
	})
	assertOperationErrorCode(t, threadErr, "forbidden")

	identity, err := service.GetMailIdentity(repoCaller)
	require.NoError(t, err)
	assert.Equal(t, "Baseline summary", identity.Summary)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		for _, entry := range state.RoomMessages[protocol.LobbyThreadID] {
			assert.NotEqual(t, "contract", entry.Kind)
		}
		return nil
	}))
}
