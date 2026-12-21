package orchestrator

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestClientMailboxRegistrationMetadataChannelsAndReconnect(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	withRepo, err := service.RegisterClientMailbox("client-repo", "sess-repo-1", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     "/workspaces/Orchestra",
		Repository:    "Orchestra",
		Branch:        "feature-x",
		PushCapable:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, "Orchestra", withRepo.Repository)
	assert.Equal(t, "feature-x", withRepo.Branch)
	assert.Equal(t, []string{"main", "orchestra"}, withRepo.Channels)

	withoutRepo, err := service.RegisterClientMailbox("client-plain", "sess-plain-1", &protocol.ClientMailRegistration{
		RequestedName: "observer",
		Host:          "fabrica",
		Harness:       "codex",
		Workspace:     "/tmp/scratch",
		PushCapable:   true,
	})
	require.NoError(t, err)
	assert.Empty(t, withoutRepo.Repository)
	assert.Empty(t, withoutRepo.Branch)
	assert.Equal(t, []string{"main"}, withoutRepo.Channels)

	unnormalizableRepo, err := service.RegisterClientMailbox("client-dots", "sess-dots-1", &protocol.ClientMailRegistration{
		RequestedName: "dotted",
		Host:          "fabrica",
		Harness:       "codex",
		Repository:    "my.weird.repo",
		Branch:        "main",
	})
	require.NoError(t, err)
	assert.Equal(t, "my.weird.repo", unnormalizableRepo.Repository)
	assert.Equal(t, "main", unnormalizableRepo.Branch)
	assert.Equal(t, []string{"main"}, unnormalizableRepo.Channels)

	mainNamedRepo, err := service.RegisterClientMailbox("client-main", "sess-main-1", &protocol.ClientMailRegistration{
		RequestedName: "main-repo-agent",
		Host:          "fabrica",
		Repository:    "main",
		Branch:        "dev",
	})
	require.NoError(t, err)
	assert.Equal(t, "main", mainNamedRepo.Repository)
	assert.Equal(t, "dev", mainNamedRepo.Branch)
	assert.Equal(t, []string{"main"}, mainNamedRepo.Channels)

	builderCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-repo", SessionID: "sess-repo-1"}
	extraChannels := []string{"backend", "QA_1"}
	updatedBuilder, err := service.SetStatus(builderCaller, SetStatusInput{
		Summary:  "Working on mailbox roster metadata",
		Channels: &extraChannels,
	})
	require.NoError(t, err)
	assert.Equal(t, "Working on mailbox roster metadata", updatedBuilder.Summary)
	assert.Equal(t, []string{"main", "backend", "orchestra", "qa_1"}, updatedBuilder.Channels)

	// Reconnect on a new branch: preserves summary and agent-added channels, refreshes branch.
	service.DisconnectClientMailbox("sess-repo-1")
	reconnectedBuilder, err := service.RegisterClientMailbox("client-repo", "sess-repo-2", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     "/workspaces/Orchestra",
		Repository:    "Orchestra",
		Branch:        "feature-y",
		PushCapable:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, withRepo.ID, reconnectedBuilder.ID)
	assert.Equal(t, "Working on mailbox roster metadata", reconnectedBuilder.Summary)
	assert.Equal(t, "Orchestra", reconnectedBuilder.Repository)
	assert.Equal(t, "feature-y", reconnectedBuilder.Branch)
	assert.Equal(t, []string{"main", "backend", "orchestra", "qa_1"}, reconnectedBuilder.Channels)

	// Reconnect in a different repository: swaps automatic repository channel while keeping agent-added channels.
	service.DisconnectClientMailbox("sess-repo-2")
	switchedRepoBuilder, err := service.RegisterClientMailbox("client-repo", "sess-repo-3", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     "/workspaces/Billing",
		Repository:    "Billing",
		Branch:        "main",
		PushCapable:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, withRepo.ID, switchedRepoBuilder.ID)
	assert.Equal(t, "Working on mailbox roster metadata", switchedRepoBuilder.Summary)
	assert.Equal(t, "Billing", switchedRepoBuilder.Repository)
	assert.Equal(t, "main", switchedRepoBuilder.Branch)
	assert.Equal(t, []string{"main", "backend", "billing", "qa_1"}, switchedRepoBuilder.Channels)

	// Explicitly subscribing to a channel that overlaps the current repository preserves it across later repo switches.
	explicitBilling := []string{"backend", "billing", "QA_1"}
	_, err = service.SetStatus(
		CallerIdentity{Kind: "orchestrator-client", ClientID: "client-repo", SessionID: "sess-repo-3"},
		SetStatusInput{
			Summary:  "Working on mailbox roster metadata",
			Channels: &explicitBilling,
		},
	)
	require.NoError(t, err)

	service.DisconnectClientMailbox("sess-repo-3")
	movedAgainBuilder, err := service.RegisterClientMailbox("client-repo", "sess-repo-4", &protocol.ClientMailRegistration{
		RequestedName: "builder",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     "/workspaces/Core",
		Repository:    "Core",
		Branch:        "release",
		PushCapable:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, withRepo.ID, movedAgainBuilder.ID)
	assert.Equal(t, "Core", movedAgainBuilder.Repository)
	assert.Equal(t, "release", movedAgainBuilder.Branch)
	assert.Equal(t, []string{"main", "backend", "billing", "core", "qa_1"}, movedAgainBuilder.Channels)

	// Verify ListMailboxes and /api/mail/agents return all new fields.
	listed, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	var listedBuilder protocol.AgentMailbox
	for _, mailbox := range listed.Mailboxes {
		if mailbox.ID == withRepo.ID {
			listedBuilder = mailbox
		}
	}
	assert.Equal(t, "Working on mailbox roster metadata", listedBuilder.Summary)
	assert.Equal(t, "Core", listedBuilder.Repository)
	assert.Equal(t, "release", listedBuilder.Branch)
	assert.Equal(t, []string{"main", "backend", "billing", "core", "qa_1"}, listedBuilder.Channels)

	server := httptest.NewServer(service.Handler())
	defer server.Close()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/api/mail/agents", nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer master-secret-token")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	var apiResult ListMailboxesResult
	require.NoError(t, json.NewDecoder(response.Body).Decode(&apiResult))
	require.NoError(t, response.Body.Close())

	var apiBuilder protocol.AgentMailbox
	for _, mailbox := range apiResult.Mailboxes {
		if mailbox.ID == withRepo.ID {
			apiBuilder = mailbox
		}
	}
	assert.Equal(t, "Working on mailbox roster metadata", apiBuilder.Summary)
	assert.Equal(t, "Core", apiBuilder.Repository)
	assert.Equal(t, "release", apiBuilder.Branch)
	assert.Equal(t, []string{"main", "backend", "billing", "core", "qa_1"}, apiBuilder.Channels)
}

func TestClientMailboxRegistrationMalformedFieldsDroppedAndLoggedOnce(t *testing.T) {
	testCases := []struct {
		name               string
		repository         string
		branch             string
		expectedRepository string
		expectedBranch     string
		expectedLogFields  []string
	}{
		{
			name:               "repository over identifier length is dropped",
			repository:         strings.Repeat("r", protocol.IdentifierMaximumBytes+1),
			branch:             "feature-x",
			expectedRepository: "",
			expectedBranch:     "feature-x",
			expectedLogFields:  []string{"repository"},
		},
		{
			name:               "repository with invalid UTF-8 is dropped",
			repository:         "repo-\xff-bad",
			branch:             "main",
			expectedRepository: "",
			expectedBranch:     "main",
			expectedLogFields:  []string{"repository"},
		},
		{
			name:               "branch over identifier length is dropped",
			repository:         "Orchestra",
			branch:             strings.Repeat("b", protocol.IdentifierMaximumBytes+1),
			expectedRepository: "Orchestra",
			expectedBranch:     "",
			expectedLogFields:  []string{"branch"},
		},
		{
			name:               "branch with invalid UTF-8 is dropped",
			repository:         "Orchestra",
			branch:             string([]byte{0xff, 0xfe}),
			expectedRepository: "Orchestra",
			expectedBranch:     "",
			expectedLogFields:  []string{"branch"},
		},
		{
			name:               "both malformed fields are dropped and logged once each",
			repository:         strings.Repeat("r", protocol.IdentifierMaximumBytes+5),
			branch:             string([]byte{'a', 0xff, 'b'}),
			expectedRepository: "",
			expectedBranch:     "",
			expectedLogFields:  []string{"repository", "branch"},
		},
		{
			name:               "credential-shaped branch is dropped and never published",
			repository:         "Orchestra",
			branch:             "feature/sk-ant-api03-1234567890abcdef",
			expectedRepository: "Orchestra",
			expectedBranch:     "",
			expectedLogFields:  []string{"branch"},
		},
		{
			name:               "configured hub secret in repository is dropped and never published",
			repository:         "repo-malformed-reg-token",
			branch:             "main",
			expectedRepository: "",
			expectedBranch:     "main",
			expectedLogFields:  []string{"repository"},
		},
		{
			name:               "newline in branch is dropped",
			repository:         "Orchestra",
			branch:             "feature\ninjected",
			expectedRepository: "Orchestra",
			expectedBranch:     "",
			expectedLogFields:  []string{"branch"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			var logBuffer bytes.Buffer
			logger := activitylog.New(activitylog.Options{
				Writer: &logBuffer,
				Level:  activitylog.LevelWarn,
				Format: activitylog.FormatJSON,
			})

			service, err := NewService(ServiceOptions{
				Store:  openedStore,
				Token:  "malformed-reg-token",
				Logger: logger,
			})
			require.NoError(t, err)
			defer service.Close()

			mailbox, err := service.RegisterClientMailbox("client-bad", "sess-bad-1", &protocol.ClientMailRegistration{
				Host:       "fabrica",
				Repository: testCase.repository,
				Branch:     testCase.branch,
			})
			require.NoError(t, err)
			assert.Equal(t, testCase.expectedRepository, mailbox.Repository)
			assert.Equal(t, testCase.expectedBranch, mailbox.Branch)
			if testCase.expectedRepository == "" {
				assert.Equal(t, []string{"main"}, mailbox.Channels)
			} else {
				assert.Equal(t, []string{"main", "orchestra"}, mailbox.Channels)
			}

			// Re-registering with the same malformed fields must not spam warnings.
			_, err = service.RegisterClientMailbox("client-bad", "sess-bad-2", &protocol.ClientMailRegistration{
				Host:       "fabrica",
				Repository: testCase.repository,
				Branch:     testCase.branch,
			})
			require.NoError(t, err)

			logLines := strings.Split(strings.TrimSpace(logBuffer.String()), "\n")
			require.Len(t, logLines, len(testCase.expectedLogFields))
			for index, expectedField := range testCase.expectedLogFields {
				assert.Contains(t, logLines[index], `"field":"`+expectedField+`"`)
			}
		})
	}
}

func TestInstanceMailboxDerivesWorkspaceLeaseMetadataAndMergesRoomChannels(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "instance-mailbox-token",
	})
	require.NoError(t, err)
	defer service.Close()

	nowText := service.nowUTC()
	var instanceMailbox protocol.AgentMailbox
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "bunker", Kind: "remote", Platform: "linux-amd64", Status: "online", LastSeen: nowText, Concurrency: 2,
		}
		state.Threads["thread-work"] = protocol.Thread{
			ID: "thread-work", Title: "Work", Status: "open", CreatedAt: nowText, UpdatedAt: nowText,
		}
		instanceName := "verifier"
		instance := protocol.AgentInstance{
			ID:           "inst-resident",
			ThreadID:     "thread-work",
			Purpose:      &protocol.InstancePurpose{Name: &instanceName},
			RoomChannels: []string{"review", "qa"},
			Status:       "busy",
			AutoManaged:  false,
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}
		allocation := protocol.InstanceAllocation{
			ID: "alloc-1", InstanceID: "inst-resident", NodeID: "node-1", HarnessID: "codex-cli", Workspace: "/srv/repos/Orchestra", Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
		}
		leaseID := "lease-active"
		state.Instances[instance.ID] = instance
		state.Allocations[allocation.ID] = allocation
		state.Runs["run-resident"] = protocol.Run{
			ID: "run-resident", ThreadID: "thread-work", InstanceID: "inst-resident", AllocationID: "alloc-1", NodeID: "node-1", Status: "running", WorkspaceLeaseID: &leaseID, CreatedAt: nowText,
		}
		state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
			ID:           leaseID,
			ThreadID:     "thread-work",
			RunID:        "run-resident",
			NodeID:       "node-1",
			Policy:       protocol.WorkspaceIsolationGitWorktree,
			Cleanup:      protocol.WorkspaceCleanupRetain,
			Repository:   "https://github.com/cafecito-games/Orchestra",
			Root:         "/srv/repos",
			SourcePath:   "/srv/repos/Orchestra",
			Branch:       "orchestra/task-1/run-resident",
			WorktreePath: "/srv/repos/.orchestra/worktrees/lease-active",
			Status:       "active",
			CreatedAt:    nowText,
			UpdatedAt:    nowText,
		}
		state.WorkspaceLeases["lease-cleaned"] = protocol.WorkspaceLease{
			ID:         "lease-cleaned",
			ThreadID:   "thread-work",
			RunID:      "run-resident",
			NodeID:     "node-1",
			Policy:     protocol.WorkspaceIsolationGitWorktree,
			Cleanup:    protocol.WorkspaceCleanupWhenUnchanged,
			Repository: "https://github.com/cafecito-games/Old-Repo",
			Branch:     "orchestra/old",
			Status:     "cleaned",
			CreatedAt:  "2099-01-01T00:00:00Z",
			UpdatedAt:  "2099-01-01T00:00:00Z",
		}
		instanceMailbox = service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, "Orchestra", instanceMailbox.Repository)
	assert.Equal(t, "orchestra/task-1/run-resident", instanceMailbox.Branch)
	assert.Equal(t, []string{"main", "orchestra", "qa", "review"}, instanceMailbox.Channels)

	// Resident instance calls set_status via Hub RPC path; extra channel is added while keeping main, repo, and RoomChannels.
	rawResult, err := service.executeHubToolForSlave(
		t.Context(),
		"node-1",
		"run-resident",
		"set_status",
		json.RawMessage(`{"summary":"Reviewing issue #55","channels":["security"]}`),
	)
	require.NoError(t, err)
	var statusPayload struct {
		Mailbox protocol.AgentMailbox `json:"mailbox"`
	}
	require.NoError(t, json.Unmarshal(rawResult, &statusPayload))
	assert.Equal(t, "Reviewing issue #55", statusPayload.Mailbox.Summary)
	assert.Equal(t, []string{"main", "orchestra", "qa", "review", "security"}, statusPayload.Mailbox.Channels)

	// Subsequent sync preserves summary and agent-added channels.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		service.syncInstanceMailboxInState(state, "inst-resident", service.nowUTC())
		return nil
	})
	require.NoError(t, err)

	listed, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, listed.Mailboxes, 1)
	assert.Equal(t, "Reviewing issue #55", listed.Mailboxes[0].Summary)
	assert.Equal(t, "Orchestra", listed.Mailboxes[0].Repository)
	assert.Equal(t, "orchestra/task-1/run-resident", listed.Mailboxes[0].Branch)
	assert.Equal(t, []string{"main", "orchestra", "qa", "review", "security"}, listed.Mailboxes[0].Channels)

	// Switching the instance's active workspace lease repository drops the old automatic repo channel
	// while retaining RoomChannels and agent-added channels.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		lease := state.WorkspaceLeases["lease-active"]
		lease.Repository = "https://github.com/cafecito-games/Billing"
		lease.SourcePath = "/srv/repos/Billing"
		lease.Branch = "orchestra/task-2/run-resident"
		lease.UpdatedAt = "2098-01-01T00:00:00Z"
		state.WorkspaceLeases["lease-active"] = lease
		service.syncInstanceMailboxInState(state, "inst-resident", service.nowUTC())
		return nil
	})
	require.NoError(t, err)

	listedAfterLeaseSwitch, err := service.ListMailboxes(ListMailboxesInput{})
	require.NoError(t, err)
	require.Len(t, listedAfterLeaseSwitch.Mailboxes, 1)
	assert.Equal(t, "Billing", listedAfterLeaseSwitch.Mailboxes[0].Repository)
	assert.Equal(t, "orchestra/task-2/run-resident", listedAfterLeaseSwitch.Mailboxes[0].Branch)
	assert.Equal(t, []string{"main", "billing", "qa", "review", "security"}, listedAfterLeaseSwitch.Mailboxes[0].Channels)
}

func TestSetStatusValidationAndFailClosedContract(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	hubToken := "super-secret-hub-bearer-token-999"
	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: hubToken,
	})
	require.NoError(t, err)
	defer service.Close()

	alphaMailbox, err := service.RegisterClientMailbox("client-alpha", "sess-alpha", &protocol.ClientMailRegistration{
		RequestedName: "alpha",
		Host:          "fabrica",
		Repository:    "Orchestra",
		Branch:        "main",
	})
	require.NoError(t, err)
	betaMailbox, err := service.RegisterClientMailbox("client-beta", "sess-beta", &protocol.ClientMailRegistration{
		RequestedName: "beta",
		Host:          "fabrica",
		Repository:    "Other",
		Branch:        "dev",
	})
	require.NoError(t, err)

	alphaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-alpha", SessionID: "sess-alpha"}
	initialChannels := []string{"backend", "alerts"}
	baseline, err := service.SetStatus(alphaCaller, SetStatusInput{
		Summary:  "Baseline summary",
		Channels: &initialChannels,
	})
	require.NoError(t, err)
	assert.Equal(t, "Baseline summary", baseline.Summary)
	assert.Equal(t, []string{"main", "alerts", "backend", "orchestra"}, baseline.Channels)

	// Verify peer mailbox beta was untouched.
	betaCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "client-beta", SessionID: "sess-beta"}
	betaIdentity, err := service.GetMailIdentity(betaCaller)
	require.NoError(t, err)
	assert.Equal(t, betaMailbox.ID, betaIdentity.ID)
	assert.Empty(t, betaIdentity.Summary)
	assert.Equal(t, []string{"main", "other"}, betaIdentity.Channels)

	seventeenChannels := make([]string, protocol.MaximumMailboxStatusChannels+1)
	for index := range seventeenChannels {
		seventeenChannels[index] = "chan-" + string(rune('a'+index))
	}
	invalidChannel := []string{"valid", "bad channel!"}
	secretChannel := []string{"sk-ant-api03-1234567890abcdef"}

	invalidCases := []struct {
		name  string
		input SetStatusInput
	}{
		{name: "empty summary", input: SetStatusInput{Summary: ""}},
		{name: "whitespace summary", input: SetStatusInput{Summary: "   \t\n  "}},
		{name: "multiline summary with LF", input: SetStatusInput{Summary: "Reviewing changes\nWaiting for approval"}},
		{name: "multiline summary with CR", input: SetStatusInput{Summary: "Reviewing changes\rWaiting for approval"}},
		{name: "summary over 280 ASCII bytes", input: SetStatusInput{Summary: strings.Repeat("a", protocol.MailboxSummaryMaximumBytes+1)}},
		{name: "summary over 280 UTF-8 bytes", input: SetStatusInput{Summary: strings.Repeat("é", (protocol.MailboxSummaryMaximumBytes/2)+1)}},
		{name: "summary invalid UTF-8", input: SetStatusInput{Summary: "bad-\xff-utf8"}},
		{name: "summary with OpenAI/Anthropic key", input: SetStatusInput{Summary: "token sk-ant-api03-1234567890abcdef leaked"}},
		{name: "summary with Bearer header", input: SetStatusInput{Summary: "Authorization: Bearer supersecrettoken12345"}},
		{name: "summary with PEM private key", input: SetStatusInput{Summary: "-----BEGIN PRIVATE KEY-----abc"}},
		{name: "invalid channel name", input: SetStatusInput{Summary: "Valid summary", Channels: &invalidChannel}},
		{name: "secret-like channel name", input: SetStatusInput{Summary: "Valid summary", Channels: &secretChannel}},
		{name: "more than 16 channels", input: SetStatusInput{Summary: "Valid summary", Channels: &seventeenChannels}},
	}

	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, callErr := service.SetStatus(alphaCaller, testCase.input)
			assertOperationErrorCode(t, callErr, "invalid_request")

			current, idErr := service.GetMailIdentity(alphaCaller)
			require.NoError(t, idErr)
			assert.Equal(t, alphaMailbox.ID, current.ID)
			assert.Equal(t, "Baseline summary", current.Summary)
			assert.Equal(t, []string{"main", "alerts", "backend", "orchestra"}, current.Channels)
		})
	}

	// Exact 280 bytes after trimming succeeds and preserves existing channels when channels is omitted.
	maxSummary := strings.Repeat("x", protocol.MailboxSummaryMaximumBytes)
	updatedMax, err := service.SetStatus(alphaCaller, SetStatusInput{
		Summary: "  " + maxSummary + "  ",
	})
	require.NoError(t, err)
	assert.Equal(t, maxSummary, updatedMax.Summary)
	assert.Equal(t, []string{"main", "alerts", "backend", "orchestra"}, updatedMax.Channels)

	// Passing channels replaces agent-added set while retaining main and automatic repo channel.
	replaced := []string{"frontend"}
	updatedReplaced, err := service.SetStatus(alphaCaller, SetStatusInput{
		Summary:  "Switched to frontend with " + hubToken,
		Channels: &replaced,
	})
	require.NoError(t, err)
	assert.NotContains(t, updatedReplaced.Summary, hubToken)
	assert.Contains(t, updatedReplaced.Summary, protocol.RedactionMarker)
	assert.Equal(t, []string{"main", "frontend", "orchestra"}, updatedReplaced.Channels)

	// Passing empty channels slice clears agent-added channels but cannot remove main or repo channel.
	emptyChannels := []string{}
	updatedEmpty, err := service.SetStatus(alphaCaller, SetStatusInput{
		Summary:  "Only defaults",
		Channels: &emptyChannels,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"main", "orchestra"}, updatedEmpty.Channels)

	// Passing 16 channels succeeds.
	sixteenChannels := make([]string, protocol.MaximumMailboxStatusChannels)
	for index := range sixteenChannels {
		sixteenChannels[index] = "chan-" + string(rune('a'+index))
	}
	updatedSixteen, err := service.SetStatus(alphaCaller, SetStatusInput{
		Summary:  "Max extra channels",
		Channels: &sixteenChannels,
	})
	require.NoError(t, err)
	assert.Contains(t, updatedSixteen.Channels, "main")
	assert.Contains(t, updatedSixteen.Channels, "orchestra")
	assert.Len(t, updatedSixteen.Channels, 18)
}

func TestSetStatusAuthorizationRelayAndCallerRestrictions(t *testing.T) {
	t.Run("relay mode exposes and executes set_status", func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		relayService, err := NewService(ServiceOptions{
			Mode:  ServiceModeRelay,
			Store: openedStore,
			Token: "relay-secret",
		})
		require.NoError(t, err)
		defer relayService.Close()

		var relayToolNames []string
		for _, definition := range RelayToolDefinitions() {
			relayToolNames = append(relayToolNames, definition.Name)
		}
		assert.Contains(t, relayToolNames, "set_status")

		_, err = relayService.RegisterClientMailbox("relay-client", "relay-sess", &protocol.ClientMailRegistration{
			RequestedName: "relay-agent",
			Host:          "mac",
			Repository:    "Orchestra",
			Branch:        "main",
		})
		require.NoError(t, err)

		caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "relay-client", SessionID: "relay-sess"}
		rawResult, err := relayService.ExecuteOrchestratorTool(
			t.Context(),
			caller,
			"set_status",
			json.RawMessage(`{"summary":"Online in relay mode","channels":["ops"]}`),
		)
		require.NoError(t, err)
		var decoded struct {
			Mailbox protocol.AgentMailbox `json:"mailbox"`
		}
		require.NoError(t, json.Unmarshal(rawResult, &decoded))
		assert.Equal(t, "Online in relay mode", decoded.Mailbox.Summary)
		assert.Equal(t, []string{"main", "ops", "orchestra"}, decoded.Mailbox.Channels)
	})

	t.Run("plain task runs operator and read-only grants are forbidden", func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: "auth-secret",
		})
		require.NoError(t, err)
		defer service.Close()

		nowText := service.nowUTC()
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			state.Nodes["node-1"] = protocol.ComputeNode{
				ID: "node-1", Name: "bunker", Kind: "remote", Platform: "linux-amd64", Status: "online", LastSeen: nowText, Concurrency: 4,
			}
			state.Threads["thread-1"] = protocol.Thread{
				ID: "thread-1", Title: "Work", Status: "open", CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Instances["inst-resident"] = protocol.AgentInstance{
				ID: "inst-resident", ThreadID: "thread-1", Status: "busy", AutoManaged: false, CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Instances["inst-auto"] = protocol.AgentInstance{
				ID: "inst-auto", ThreadID: "thread-1", Status: "busy", AutoManaged: true, CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Instances["inst-released"] = protocol.AgentInstance{
				ID: "inst-released", ThreadID: "thread-1", Status: "released", AutoManaged: false, CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Allocations["alloc-resident"] = protocol.InstanceAllocation{
				ID: "alloc-resident", InstanceID: "inst-resident", NodeID: "node-1", HarnessID: "codex-cli", Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Runs["run-resident"] = protocol.Run{
				ID: "run-resident", ThreadID: "thread-1", InstanceID: "inst-resident", NodeID: "node-1", Status: "running", CreatedAt: nowText,
			}
			state.Runs["run-auto"] = protocol.Run{
				ID: "run-auto", ThreadID: "thread-1", InstanceID: "inst-auto", NodeID: "node-1", Status: "running", CreatedAt: nowText,
			}
			state.Runs["run-plain"] = protocol.Run{
				ID: "run-plain", ThreadID: "thread-1", NodeID: "node-1", Status: "running", CreatedAt: nowText,
			}
			state.Runs["run-released"] = protocol.Run{
				ID: "run-released", ThreadID: "thread-1", InstanceID: "inst-released", NodeID: "node-1", Status: "running", CreatedAt: nowText,
			}
			return nil
		})
		require.NoError(t, err)

		_, err = service.RegisterClientMailbox("scoped-client", "scoped-sess", &protocol.ClientMailRegistration{
			RequestedName: "scoped",
			Host:          "fabrica",
		})
		require.NoError(t, err)

		testCases := []struct {
			name        string
			caller      CallerIdentity
			expectAllow bool
		}{
			{
				name:        "resident instance with explicit InstanceID succeeds",
				caller:      CallerIdentity{Kind: "run", RunID: "run-resident", ThreadID: "thread-1", InstanceID: "inst-resident"},
				expectAllow: true,
			},
			{
				name:        "resident instance resolved from run record succeeds",
				caller:      CallerIdentity{Kind: "run", RunID: "run-resident", ThreadID: "thread-1"},
				expectAllow: true,
			},
			{
				name:        "plain task run without instance is forbidden",
				caller:      CallerIdentity{Kind: "run", RunID: "run-plain", ThreadID: "thread-1"},
				expectAllow: false,
			},
			{
				name:        "plain dispatched run on auto-managed instance is forbidden",
				caller:      CallerIdentity{Kind: "run", RunID: "run-auto", ThreadID: "thread-1", InstanceID: "inst-auto"},
				expectAllow: false,
			},
			{
				name:        "run on released instance is forbidden",
				caller:      CallerIdentity{Kind: "run", RunID: "run-released", ThreadID: "thread-1", InstanceID: "inst-released"},
				expectAllow: false,
			},
			{
				name:        "operator caller is forbidden",
				caller:      CallerIdentity{Kind: "operator", OperatorID: "cli"},
				expectAllow: false,
			},
			{
				name: "scoped grant with read-only permission is forbidden",
				caller: CallerIdentity{
					Kind:      "orchestrator-client",
					ClientID:  "scoped-client",
					SessionID: "scoped-sess",
					Scope: &protocol.AccessGrantScope{
						Operations: []string{protocol.AccessOpRead},
					},
				},
				expectAllow: false,
			},
			{
				name: "scoped grant with claim-only permission is forbidden",
				caller: CallerIdentity{
					Kind:      "orchestrator-client",
					ClientID:  "scoped-client",
					SessionID: "scoped-sess",
					Scope: &protocol.AccessGrantScope{
						Operations: []string{protocol.AccessOpClaim},
					},
				},
				expectAllow: false,
			},
			{
				name: "scoped grant with post permission succeeds",
				caller: CallerIdentity{
					Kind:      "orchestrator-client",
					ClientID:  "scoped-client",
					SessionID: "scoped-sess",
					Scope: &protocol.AccessGrantScope{
						Operations: []string{protocol.AccessOpPost},
					},
				},
				expectAllow: true,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				_, callErr := service.ExecuteOrchestratorTool(
					t.Context(),
					testCase.caller,
					"set_status",
					json.RawMessage(`{"summary":"Checking permissions"}`),
				)
				if testCase.expectAllow {
					require.NoError(t, callErr)
				} else {
					assertOperationErrorCode(t, callErr, "forbidden")
				}
			})
		}

		// Also verify plain task runs over Hub RPC receive forbidden.
		_, hubErr := service.executeHubToolForSlave(t.Context(), "node-1", "run-plain", "set_status", json.RawMessage(`{"summary":"Plain run"}`))
		assertOperationErrorCode(t, hubErr, "forbidden")
		_, autoHubErr := service.executeHubToolForSlave(t.Context(), "node-1", "run-auto", "set_status", json.RawMessage(`{"summary":"Auto run"}`))
		assertOperationErrorCode(t, autoHubErr, "forbidden")
	})
}
