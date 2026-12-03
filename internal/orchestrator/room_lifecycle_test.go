package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/harness"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/slave"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func TestRoomWake_ReattachesAuthorRetainedWorktreeLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Retained worktree wake"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "alpha-service")
	oldWorktreePath := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-old-cleaned")
	activeWorktreePath := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-author-retained")
	nowText := service.nowUTC()
	earlierText := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339Nano)
	authorName := "author"
	verifierName := "verifier"
	initialAuthorTaskID := "task-author-initial"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		state.CapabilityReports["node-1"] = protocol.NodeCapabilityReport{
			NodeID: "node-1", At: nowText,
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "workspace-writable", Success: true, NormalizedValue: "true", ObservedAt: nowText},
				{CapabilityID: "workspace-lease:" + protocol.WorkspaceIsolationGitWorktree, Success: true, NormalizedValue: "true", ObservedAt: nowText},
			},
		}
		state.RepositoryReports["node-1"] = protocol.NodeRepositoryReport{
			NodeID: "node-1", Roots: []string{workspaceRoot}, ObservedAt: nowText,
			Repositories: []protocol.DiscoveredRepository{{
				Root: workspaceRoot, Path: checkoutPath, RelativePath: "alpha-service",
				Repository: "https://github.com/cafecito-games/alpha-service", DefaultBranch: "main",
			}},
		}

		repoURL := "https://github.com/cafecito-games/alpha-service"
		authorInstance := protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{
					Repository: &repoURL,
					Writable:   true,
				},
			},
			Status:    "idle",
			CreatedAt: earlierText,
			UpdatedAt: nowText,
			Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		authorAllocation := protocol.InstanceAllocation{
			ID: "alloc-author", InstanceID: "inst-author", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: checkoutPath, Status: "active", CreatedAt: earlierText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[authorInstance.ID] = authorInstance
		state.Allocations[authorAllocation.ID] = authorAllocation
		service.ensureInstanceMailboxInState(state, authorInstance, authorAllocation, nowText)

		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Status:  "busy", CreatedAt: earlierText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: checkoutPath, Status: "active", CreatedAt: earlierText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.Tasks[initialAuthorTaskID] = protocol.Task{
			ID: initialAuthorTaskID, ThreadID: thread.ID, Title: "Author initial implementation", Instructions: "Write code",
			Status: "completed", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-author",
			CreatedAt: earlierText, UpdatedAt: nowText, FinishedAt: nowText,
		}
		retainedLeaseID := "lease-author-retained"
		state.Runs["run-author-initial"] = protocol.Run{
			ID: "run-author-initial", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-author",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Workspace: activeWorktreePath, WorkspaceLeaseID: &retainedLeaseID, Status: "completed",
			TaskID: &initialAuthorTaskID, CreatedAt: earlierText, FinishedAt: &nowText,
		}
		state.Runs["run-verifier-1"] = protocol.Run{
			ID: "run-verifier-1", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Workspace: activeWorktreePath, Status: "running", CreatedAt: nowText,
		}
		state.SessionBindings["bind-author-wt"] = protocol.HarnessSessionBinding{
			ID: "bind-author-wt", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-author",
			NodeID: "node-1", HarnessID: "claude-cli", Transport: protocol.TransportACP,
			Workspace: activeWorktreePath, WorkspaceLeaseID: retainedLeaseID, ProviderSessionID: "prov-author-wt-1",
			Status: "idle", CreatedByRunID: "run-author-initial", LastRunID: "run-author-initial",
			CreatedAt: earlierText, UpdatedAt: nowText,
		}

		// Older cleaned lease and a read-only inspector lease must be ignored in favor of the retained writable lease.
		state.WorkspaceLeases["lease-old-cleaned"] = protocol.WorkspaceLease{
			ID: "lease-old-cleaned", ThreadID: thread.ID, TaskID: initialAuthorTaskID, RunID: "run-author-initial",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Repository: repoURL, Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch(initialAuthorTaskID, "run-author-old"), WorktreePath: oldWorktreePath,
			Status: "cleaned", CreatedAt: earlierText, UpdatedAt: earlierText,
		}
		state.WorkspaceLeases[retainedLeaseID] = protocol.WorkspaceLease{
			ID: retainedLeaseID, ThreadID: thread.ID, TaskID: initialAuthorTaskID, RunID: "run-author-initial",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Repository: repoURL, Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch(initialAuthorTaskID, "run-author-initial"), WorktreePath: activeWorktreePath,
			Status: "retained", RetentionReason: "policy", CreatedAt: earlierText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-verifier-ro"] = protocol.WorkspaceLease{
			ID: "lease-verifier-ro", ThreadID: thread.ID, TaskID: "task-verifier-1", RunID: "run-verifier-1",
			NodeID: "node-1", SourceLeaseID: retainedLeaseID, ReadOnly: true,
			Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupWhenUnchanged,
			Repository: repoURL, Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch(initialAuthorTaskID, "run-author-initial"), WorktreePath: activeWorktreePath,
			Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	verifierCaller := CallerIdentity{
		Kind: "run", RunID: "run-verifier-1", ThreadID: thread.ID, InstanceID: "inst-verifier",
	}
	postResult, err := service.PostRoomMessage(verifierCaller, PostRoomMessageInput{
		IdempotencyKey: "verifier-feedback-1",
		Kind:           "finding",
		Body:           "@author please fix the nil check in parser.go",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"inst-author"}, postResult.WokenInstanceIDs)
	require.Len(t, postResult.WakeTaskIDs, 1)
	wakeTaskID := postResult.WakeTaskIDs[0]

	var wakeTaskSnapshot protocol.Task
	var dispatchedWake protocol.MasterControlMessage
	var leaseCountAfterDispatch int
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[wakeTaskID]
		wakeTaskSnapshot = wakeTask
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		instance := state.Instances["inst-author"]
		allocation := state.Allocations["alloc-author"]
		dispatchedWake = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		leaseCountAfterDispatch = len(state.WorkspaceLeases)
		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, "lease-author-retained", wakeTaskSnapshot.RetainedLeaseID)
	require.NotNil(t, wakeTaskSnapshot.Requirements.Workspace)
	assert.True(t, wakeTaskSnapshot.Requirements.Workspace.Writable)
	assert.Empty(t, wakeTaskSnapshot.Requirements.Workspace.Isolation)

	require.NotNil(t, dispatchedWake.WorkspaceLease)
	assert.Equal(t, "lease-author-retained", dispatchedWake.WorkspaceLease.ID)
	assert.Equal(t, "retained", dispatchedWake.WorkspaceLease.Status)
	assert.Equal(t, activeWorktreePath, dispatchedWake.WorkspaceLease.WorktreePath)
	assert.False(t, dispatchedWake.WorkspaceLease.ReadOnly)
	require.NotNil(t, dispatchedWake.Run)
	require.NotNil(t, dispatchedWake.Run.WorkspaceLeaseID)
	assert.Equal(t, "lease-author-retained", *dispatchedWake.Run.WorkspaceLeaseID)
	assert.Equal(t, activeWorktreePath, dispatchedWake.Run.Workspace)
	assert.Equal(t, 3, leaseCountAfterDispatch, "re-attaching retained worktree must not create a new lease")
	require.NotNil(t, dispatchedWake.SessionBinding)
	assert.Equal(t, "prov-author-wt-1", dispatchedWake.SessionBinding.ProviderSessionID)

	// Complete wake turn 1 and verify a second consecutive room mention STILL re-attaches the same retained lease.
	wakeOneOutput := "fixed nil check on retained branch"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type:   "run.completed",
		RunID:  dispatchedWake.RunID,
		Output: &wakeOneOutput,
	})

	secondPost, err := service.PostRoomMessage(verifierCaller, PostRoomMessageInput{
		IdempotencyKey: "verifier-feedback-2",
		Kind:           "finding",
		Body:           "@author one more edge case in lexer.go",
	})
	require.NoError(t, err)
	require.Len(t, secondPost.WakeTaskIDs, 1)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		secondWakeTask := state.Tasks[secondPost.WakeTaskIDs[0]]
		assert.Equal(t, "lease-author-retained", secondWakeTask.RetainedLeaseID)
		return nil
	}))
}

func TestRoomWake_ReadOnlyVerifierSourceLeasePropagationAndValidation(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Verifier sourceLeaseId propagation"})
	require.NoError(t, err)
	otherThread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Other thread"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	authorWorktreePath := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-author-1")
	nowText := service.nowUTC()
	repoURL := "https://github.com/cafecito-games/repo"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		for _, nodeID := range []string{"node-1", "node-2"} {
			state.Nodes[nodeID] = protocol.ComputeNode{
				ID: nodeID, Name: nodeID, Kind: "local", Platform: "darwin-arm64",
				Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
				Harnesses: []protocol.HarnessProfile{{
					ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
					AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
				}},
			}
			state.CapabilityReports[nodeID] = protocol.NodeCapabilityReport{
				NodeID: nodeID, At: nowText,
				Evidence: []protocol.NodeCapabilityEvidence{
					{CapabilityID: "workspace-writable", Success: true, NormalizedValue: "true", ObservedAt: nowText},
					{CapabilityID: "workspace-lease:" + protocol.WorkspaceIsolationGitWorktree, Success: true, NormalizedValue: "true", ObservedAt: nowText},
				},
			}
		}

		registerResident := func(id, handle, nodeID, status string, writable bool, workspacePath string) {
			nameCopy := handle
			instance := protocol.AgentInstance{
				ID: id, ThreadID: thread.ID, Handle: handle,
				Purpose: &protocol.InstancePurpose{Name: &nameCopy},
				Requirements: protocol.InstanceExecutionRequirements{
					Workspace: &protocol.InstanceWorkspaceRequirements{Writable: writable},
				},
				Status: status, CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
			}
			allocation := protocol.InstanceAllocation{
				ID: "alloc-" + id, InstanceID: id, NodeID: nodeID, HarnessID: "claude-cli", Model: "sonnet",
				Transport: protocol.TransportACP, Workspace: workspacePath, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
				Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
			}
			state.Instances[id] = instance
			state.Allocations[allocation.ID] = allocation
			service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
		}

		registerResident("inst-author", "author", "node-1", "busy", true, checkoutPath)
		registerResident("inst-verifier-local", "verifier-local", "node-1", "idle", false, workspaceRoot)
		registerResident("inst-verifier-explicit", "verifier-explicit", "node-1", "idle", false, workspaceRoot)
		registerResident("inst-verifier-remote", "verifier-remote", "node-2", "idle", false, workspaceRoot)
		registerResident("inst-peer-writable", "peer-writable", "node-1", "idle", true, checkoutPath)

		authorLeaseID := "lease-author-1"
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-inst-author",
			NodeID: "node-1", Workspace: authorWorktreePath, WorkspaceLeaseID: &authorLeaseID,
			Status: "running", CreatedAt: nowText,
		}
		state.WorkspaceLeases[authorLeaseID] = protocol.WorkspaceLease{
			ID: authorLeaseID, ThreadID: thread.ID, TaskID: "task-author-1", RunID: "run-author-1",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Repository: repoURL, Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch("task-author-1", "run-author-1"), WorktreePath: authorWorktreePath,
			Status: "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-other-thread"] = protocol.WorkspaceLease{
			ID: "lease-other-thread", ThreadID: otherThread.ID, TaskID: "task-other", RunID: "run-other",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, WorktreePath: authorWorktreePath,
			Status: "retained", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-ro-inspector"] = protocol.WorkspaceLease{
			ID: "lease-ro-inspector", ThreadID: thread.ID, TaskID: "task-insp", RunID: "run-insp",
			NodeID: "node-1", SourceLeaseID: authorLeaseID, ReadOnly: true,
			Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupWhenUnchanged,
			Root: workspaceRoot, SourcePath: checkoutPath, WorktreePath: authorWorktreePath,
			Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-cleaned"] = protocol.WorkspaceLease{
			ID: "lease-cleaned", ThreadID: thread.ID, TaskID: "task-clean", RunID: "run-clean",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupWhenUnchanged,
			Root: workspaceRoot, SourcePath: checkoutPath, WorktreePath: authorWorktreePath,
			Status: "cleaned", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Validation rejection cases for sourceLeaseId on post_room_message.
	invalidLeaseCases := []struct {
		name          string
		sourceLeaseID string
		expectedCode  string
	}{
		{name: "malformed lease id", sourceLeaseID: "not valid!", expectedCode: "invalid_request"},
		{name: "unknown lease id", sourceLeaseID: "lease-missing", expectedCode: "not_found"},
		{name: "cross-thread lease", sourceLeaseID: "lease-other-thread", expectedCode: "forbidden"},
		{name: "read-only inspector lease", sourceLeaseID: "lease-ro-inspector", expectedCode: "invalid_request"},
		{name: "cleaned terminal lease", sourceLeaseID: "lease-cleaned", expectedCode: "source_lease_unavailable"},
	}
	for index, testCase := range invalidLeaseCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, postErr := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
				ThreadID:       thread.ID,
				IdempotencyKey: "invalid-lease-" + string(rune('a'+index)),
				Kind:           "finding",
				Body:           "check worktree",
				SourceLeaseID:  testCase.sourceLeaseID,
			})
			assertOperationErrorCode(t, postErr, testCase.expectedCode)
		})
	}

	// 1. Coordinator explicit sourceLeaseId wakes read-only verifier on node-1 with read-only mount.
	explicitPost, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "explicit-source-lease-1",
		Kind:           "guidance",
		Body:           "@verifier-explicit please inspect the author worktree",
		SourceLeaseID:  "lease-author-1",
	})
	require.NoError(t, err)
	assert.Equal(t, "lease-author-1", explicitPost.Message.SourceLeaseID)
	require.Len(t, explicitPost.WakeTaskIDs, 1)

	var explicitDispatched protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[explicitPost.WakeTaskIDs[0]]
		assert.Empty(t, wakeTask.RetainedLeaseID)
		require.NotNil(t, wakeTask.Requirements.Workspace)
		assert.Equal(t, "lease-author-1", wakeTask.Requirements.Workspace.SourceLeaseID)
		assert.False(t, wakeTask.Requirements.Workspace.Writable)
		assert.Contains(t, wakeTask.Instructions, "Workspace Lease: lease-author-1")

		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		instance := state.Instances["inst-verifier-explicit"]
		allocation := state.Allocations["alloc-inst-verifier-explicit"]
		explicitDispatched = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, explicitDispatched.WorkspaceLease)
	assert.True(t, explicitDispatched.WorkspaceLease.ReadOnly)
	assert.Equal(t, "lease-author-1", explicitDispatched.WorkspaceLease.SourceLeaseID)
	assert.Equal(t, authorWorktreePath, explicitDispatched.WorkspaceLease.WorktreePath)
	assert.Equal(t, authorWorktreePath, explicitDispatched.Run.Workspace)

	// 2. Author run implicit propagation wakes same-node read-only verifier with read-only SourceLeaseID,
	// while NOT forcing read-only SourceLeaseID onto a writable peer or a different-node verifier.
	authorCaller := CallerIdentity{
		Kind: "run", RunID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author",
	}
	implicitPost, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "implicit-source-lease-2",
		Kind:           "finding",
		Body:           "@verifier-local @verifier-remote @peer-writable feature ready for review",
	})
	require.NoError(t, err)
	require.Len(t, implicitPost.WakeTaskIDs, 3)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		for _, wakeTaskID := range implicitPost.WakeTaskIDs {
			wakeTask := state.Tasks[wakeTaskID]
			switch wakeTask.PlacementInstanceID {
			case "inst-verifier-local":
				require.NotNil(t, wakeTask.Requirements.Workspace)
				assert.Equal(t, "lease-author-1", wakeTask.Requirements.Workspace.SourceLeaseID)
				assert.False(t, wakeTask.Requirements.Workspace.Writable)
			case "inst-verifier-remote":
				assert.True(t, wakeTask.Requirements.Workspace == nil || wakeTask.Requirements.Workspace.SourceLeaseID == "",
					"remote verifier on another node must not attach cross-node sourceLeaseId")
			case "inst-peer-writable":
				require.NotNil(t, wakeTask.Requirements.Workspace)
				assert.Empty(t, wakeTask.Requirements.Workspace.SourceLeaseID,
					"writable peer must not mount author worktree read-only")
				assert.True(t, wakeTask.Requirements.Workspace.Writable)
			default:
				assert.Failf(t, "unexpected wake instance", "instance=%s", wakeTask.PlacementInstanceID)
			}
		}
		return nil
	}))
}

func TestRoomWake_AuthorAndVerifierRetainedWorktreeEndToEnd(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell stub and canonical path test")
	}

	gitTool, err := workspace.FindGit()
	require.NoError(t, err)

	temporaryDirectory := t.TempDir()
	fakeCodex := filepath.Join(temporaryDirectory, "codex")
	script := `#!/bin/sh
set -eu
prompt=""
sandbox=""
prev=""
for arg in "$@"; do
	if [ "$prev" = "--sandbox" ]; then
		sandbox="$arg"
	fi
	prev="$arg"
	prompt="$arg"
done
cwd=$(pwd -P)
case "$prompt" in
	*STEP=author_initial*)
		printf 'package demo\n' > feature.go
		git add feature.go
		git -c user.name="Author Agent" -c user.email="author@orchestra.local" commit -q -m "initial feature"
		text="step=initial cwd=$cwd sandbox=$sandbox"
		;;
	*STEP=verify_worktree*)
		first_line=$(head -n 1 feature.go)
		text="step=verify cwd=$cwd sandbox=$sandbox file=$first_line"
		;;
	*STEP=author_followup*)
		printf 'package demo\n// followup\n' > followup.go
		git add followup.go
		git -c user.name="Author Agent" -c user.email="author@orchestra.local" commit -q -m "followup commit"
		branch=$(git rev-parse --abbrev-ref HEAD)
		text="step=followup cwd=$cwd sandbox=$sandbox branch=$branch"
		;;
	*)
		text="cwd=$cwd sandbox=$sandbox"
		;;
esac
printf '{"type":"thread.started","thread_id":"thread-codex-wake"}\n'
printf '{"type":"item.completed","item":{"id":"item-1","type":"agent_message","text":"%s"}}\n' "$text"
`
	require.NoError(t, os.WriteFile(fakeCodex, []byte(script), 0o755))

	nodeRoots, err := slave.CanonicalizeWorkspaceRoots([]string{t.TempDir()})
	require.NoError(t, err)
	workspaceRoot := nodeRoots[0]

	repoPath := filepath.Join(workspaceRoot, "demo-repo")
	require.NoError(t, os.MkdirAll(repoPath, 0o755))
	_, err = gitTool.Run(t.Context(), repoPath, "init", "--initial-branch=main")
	require.NoError(t, err)
	_, err = gitTool.Run(t.Context(), repoPath, "remote", "add", "origin", "https://github.com/cafecito-games/demo-repo.git")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(repoPath, "README.md"), []byte("# demo\n"), 0o644))
	_, err = gitTool.Run(t.Context(), repoPath, "add", "README.md")
	require.NoError(t, err)
	_, err = gitTool.Run(t.Context(), repoPath, "-c", "user.name=Test", "-c", "user.email=test@orchestra.local", "commit", "-m", "init")
	require.NoError(t, err)

	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	const bearerToken = "wake-worktree-e2e-token"
	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: bearerToken,
	})
	require.NoError(t, err)
	defer service.Close()

	masterServer := httptest.NewServer(service.Handler())
	defer masterServer.Close()

	profiles := []protocol.HarnessProfile{{
		ID:             protocol.HarnessCodexCLI,
		Label:          "Codex",
		Description:    "0.40.0",
		Binary:         fakeCodex,
		Available:      true,
		AuthMode:       "local-account",
		ApprovalPolicy: protocol.ApprovalPolicyAuto,
		Models:         []string{"gpt-5.5"},
		Transports:     []string{protocol.TransportNativeCLI},
	}}

	instanceCapacity := 4
	client := slave.NewClient(slave.ClientOptions{
		Endpoint: masterServer.URL,
		Token:    bearerToken,
		Node: protocol.ComputeNode{
			ID:               "node-e2e",
			Name:             "node-e2e",
			Kind:             "home-server",
			Platform:         runtime.GOOS + "-" + runtime.GOARCH,
			Status:           "online",
			Concurrency:      4,
			InstanceCapacity: &instanceCapacity,
			WorkspaceRoots:   nodeRoots,
			Version:          "0.3.0",
			Harnesses:        profiles,
		},
		Runner:           harness.NewRunner(profiles),
		WorkspaceManager: workspace.NewManager(nodeRoots, gitTool),
		CapabilityReport: &protocol.NodeCapabilityReport{
			NodeID: "node-e2e",
			At:     protocol.NowTimestamp(),
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "workspace-writable", Success: true, NormalizedValue: "true", ObservedAt: protocol.NowTimestamp()},
				{CapabilityID: "workspace-lease:" + protocol.WorkspaceIsolationGitWorktree, Success: true, NormalizedValue: "true", ObservedAt: protocol.NowTimestamp()},
			},
		},
	})
	workerContext, cancelWorker := context.WithCancel(t.Context())
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- client.Run(workerContext)
	}()
	defer func() {
		cancelWorker()
		require.NoError(t, <-workerDone)
	}()

	require.Eventually(t, func() bool {
		inventory, inventoryErr := service.GetExecutionInventory()
		return inventoryErr == nil && len(inventory.Nodes) == 1 && inventory.Nodes[0].Synced
	}, 5*time.Second, 25*time.Millisecond)

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-e2e", SessionID: "sess-e2e"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "E2E Room Wake Worktree", Attach: true})
	require.NoError(t, err)

	repositoryURL := "https://github.com/cafecito-games/demo-repo"
	authorSpawn, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-author-e2e",
		Handle:         "author",
		Requirements: &protocol.InstanceExecutionRequirements{
			Workspace: &protocol.InstanceWorkspaceRequirements{Repository: &repositoryURL, Writable: true},
		},
	})
	require.NoError(t, err)

	verifierSpawn, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-verifier-e2e",
		Handle:         "verifier",
		Requirements: &protocol.InstanceExecutionRequirements{
			Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
		},
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		authorSnapshot, authorErr := service.GetInstance(caller, GetInstanceInput{InstanceID: authorSpawn.Instance.ID})
		verifierSnapshot, verifierErr := service.GetInstance(caller, GetInstanceInput{InstanceID: verifierSpawn.Instance.ID})
		return authorErr == nil && verifierErr == nil && authorSnapshot.Instance.Status == "ready" && verifierSnapshot.Instance.Status == "ready"
	}, 5*time.Second, 25*time.Millisecond)

	waitForTaskRun := func(taskID string) protocol.Run {
		t.Helper()
		var finishedRun protocol.Run
		require.Eventually(t, func() bool {
			detail, detailErr := service.GetThreadDetail(thread.ID)
			if detailErr != nil {
				return false
			}
			completed := false
			for _, candidate := range detail.Tasks {
				if candidate.ID == taskID && candidate.Status == "completed" {
					completed = true
					break
				}
			}
			if !completed {
				return false
			}
			for _, runRecord := range detail.Runs {
				if runRecord.TaskID != nil && *runRecord.TaskID == taskID && runRecord.Status == "completed" {
					finishedRun = runRecord
					return true
				}
			}
			return false
		}, 8*time.Second, 25*time.Millisecond)
		return finishedRun
	}

	// 1. Author creates isolated git-worktree lease and commits feature.go.
	initialSubmission, err := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "author-initial-sub",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-initial",
			Title:        "Author initial",
			Instructions: "STEP=author_initial",
			InstanceID:   authorSpawn.Instance.ID,
			Requirements: protocol.ExecutionRequirements{
				Workspace: &protocol.WorkspaceRequirements{
					Repository: repositoryURL,
					Writable:   true,
					Isolation:  protocol.WorkspaceIsolationGitWorktree,
					Cleanup:    protocol.WorkspaceCleanupRetain,
					BaseBranch: "main",
				},
			},
		}},
	})
	require.NoError(t, err)
	initialRun := waitForTaskRun(initialSubmission.ClientTaskMap["author-initial"])
	require.NotNil(t, initialRun.WorkspaceLeaseID)
	authorLeaseID := *initialRun.WorkspaceLeaseID

	require.Eventually(t, func() bool {
		leases, listErr := service.ListWorkspaceLeases(caller, ListWorkspaceLeasesInput{ThreadID: thread.ID})
		return listErr == nil && len(leases.WorkspaceLeases) == 1 && leases.WorkspaceLeases[0].Status == "retained"
	}, 5*time.Second, 25*time.Millisecond)

	leasesResponse, err := service.ListWorkspaceLeases(caller, ListWorkspaceLeasesInput{ThreadID: thread.ID})
	require.NoError(t, err)
	authorLease := leasesResponse.WorkspaceLeases[0]

	// 2. Wake read-only @verifier with explicit sourceLeaseId pointing at author's retained worktree.
	verifyPost, err := service.PostRoomMessage(caller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-verifier-e2e",
		Kind:           "guidance",
		Body:           "@verifier STEP=verify_worktree please inspect feature.go",
		SourceLeaseID:  authorLeaseID,
	})
	require.NoError(t, err)
	require.Len(t, verifyPost.WakeTaskIDs, 1)
	verifyRun := waitForTaskRun(verifyPost.WakeTaskIDs[0])
	assert.Equal(t, authorLease.WorktreePath, verifyRun.Workspace)
	assert.True(t, verifyRun.WorkspaceReadOnly)
	assert.Contains(t, verifyRun.Output, "cwd="+authorLease.WorktreePath)
	assert.Contains(t, verifyRun.Output, "sandbox=read-only")
	assert.Contains(t, verifyRun.Output, "file=package demo")

	// 3. Wake @author via room @mention -> re-attaches author's retained git-worktree lease and commits followup.go!
	followUpPost, err := service.PostRoomMessage(caller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-author-e2e",
		Kind:           "guidance",
		Body:           "@author STEP=author_followup please add followup.go",
	})
	require.NoError(t, err)
	require.Len(t, followUpPost.WakeTaskIDs, 1)
	followUpRun := waitForTaskRun(followUpPost.WakeTaskIDs[0])
	require.NotNil(t, followUpRun.WorkspaceLeaseID)
	assert.Equal(t, authorLeaseID, *followUpRun.WorkspaceLeaseID)
	assert.False(t, followUpRun.WorkspaceReadOnly)
	assert.Equal(t, authorLease.WorktreePath, followUpRun.Workspace)
	assert.Contains(t, followUpRun.Output, "cwd="+authorLease.WorktreePath)
	assert.Contains(t, followUpRun.Output, "sandbox=workspace-write")
	assert.Contains(t, followUpRun.Output, "branch="+authorLease.Branch)

	_, statErr := os.Stat(filepath.Join(authorLease.WorktreePath, "followup.go"))
	require.NoError(t, statErr, "follow-up commit must be written inside the retained author worktree")
	_, mainCheckoutErr := os.Stat(filepath.Join(repoPath, "followup.go"))
	assert.True(t, os.IsNotExist(mainCheckoutErr), "main checkout must remain untouched")
}

func TestExpireIdleInstances_AutoRenewsDuringActiveOpenThreadAndExpiresOtherwise(t *testing.T) {
	currentTime := time.Date(2026, 12, 3, 18, 0, 0, 0, time.UTC)
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
		Now:   func() time.Time { return currentTime },
	})
	require.NoError(t, err)
	defer service.Close()

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Long build thread"})
	require.NoError(t, err)

	pastExpiry := currentTime.Add(-1 * time.Minute).Format(time.RFC3339Nano)
	nowText := currentTime.Format(time.RFC3339Nano)

	setExpiredVerifierAndTask := func(threadStatus string, taskStatus string, withRunningRun bool, blockedDependency bool) {
		_, mutateErr := openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			threadCopy := state.Threads[thread.ID]
			threadCopy.Status = threadStatus
			state.Threads[thread.ID] = threadCopy

			state.Tasks = map[string]protocol.Task{}
			state.Runs = map[string]protocol.Run{}
			delete(state.ReleaseIntents, "inst-verifier")

			state.Instances["inst-verifier"] = protocol.AgentInstance{
				ID: "inst-verifier", ThreadID: thread.ID, Handle: "verifier", Status: "idle",
				Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
				CreatedAt: nowText, UpdatedAt: nowText,
			}
			state.Allocations["alloc-verifier"] = protocol.InstanceAllocation{
				ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1",
				Status: "active", Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
				CreatedAt: nowText, UpdatedAt: nowText,
			}

			if taskStatus != "" {
				task := protocol.Task{
					ID: "task-build", ThreadID: thread.ID, Title: "Long build", Instructions: "build",
					Status: taskStatus, CreatedAt: nowText, UpdatedAt: nowText,
				}
				if blockedDependency {
					state.Tasks["task-blocker"] = protocol.Task{
						ID: "task-blocker", ThreadID: thread.ID, Title: "Blocker", Instructions: "blocked",
						Status: "blocked", CreatedAt: nowText, UpdatedAt: nowText,
					}
					task.Dependencies = []protocol.TaskDependency{{TaskID: "task-blocker", Policy: "require-success"}}
				}
				state.Tasks[task.ID] = task
			}
			if withRunningRun {
				state.Runs["run-active-build"] = protocol.Run{
					ID: "run-active-build", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
					Status: "running", CreatedAt: nowText,
				}
			}
			return nil
		})
		require.NoError(t, mutateErr)
	}

	testCases := []struct {
		name              string
		threadStatus      string
		taskStatus        string
		withRunningRun    bool
		blockedDependency bool
		expectAutoRenew   bool
	}{
		{name: "open thread with running task auto-renews idle verifier", threadStatus: "open", taskStatus: "running", expectAutoRenew: true},
		{name: "open thread with ready task auto-renews idle verifier", threadStatus: "open", taskStatus: "ready", expectAutoRenew: true},
		{name: "open thread with pending task auto-renews idle verifier", threadStatus: "open", taskStatus: "pending", expectAutoRenew: true},
		{name: "open thread with active run auto-renews idle verifier", threadStatus: "open", taskStatus: "", withRunningRun: true, expectAutoRenew: true},
		{name: "open quiescent thread with only completed tasks expires idle verifier", threadStatus: "open", taskStatus: "completed", expectAutoRenew: false},
		{name: "open thread with only blocked dependency chain expires idle verifier", threadStatus: "open", taskStatus: "pending", blockedDependency: true, expectAutoRenew: false},
		{name: "resolved thread expires idle verifier even if tasks remain", threadStatus: "resolved", taskStatus: "running", expectAutoRenew: false},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			setExpiredVerifierAndTask(testCase.threadStatus, testCase.taskStatus, testCase.withRunningRun, testCase.blockedDependency)
			service.expireIdleInstances()

			require.NoError(t, openedStore.Read(func(state *store.State) error {
				verifier := state.Instances["inst-verifier"]
				allocation := state.Allocations["alloc-verifier"]
				if testCase.expectAutoRenew {
					assert.Equal(t, "idle", verifier.Status)
					renewedExpiry, parsed := protocol.ParseTimestamp(verifier.Lease.ExpiresAt)
					require.True(t, parsed)
					assert.True(t, renewedExpiry.After(currentTime), "expected renewed lease expiry in the future")
					assert.Equal(t, verifier.Lease.ExpiresAt, allocation.Lease.ExpiresAt)
				} else {
					assert.Equal(t, "draining", verifier.Status)
				}
				return nil
			}))
		})
	}

	// Explicit ReleaseInstance still drains immediately even when the open thread has active work.
	setExpiredVerifierAndTask("open", "running", true, false)
	releaseResult, err := service.ReleaseInstance(caller, ReleaseInstanceInput{
		InstanceID:     "inst-verifier",
		IdempotencyKey: "explicit-release-1",
		Mode:           "drain",
	})
	require.NoError(t, err)
	assert.Equal(t, "draining", releaseResult.Instance.Status)

	// Verify idleTimeoutSeconds bounds allow long-build durations (e.g. 2h and 24h) and reject out-of-bounds values.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{t.TempDir()}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		return nil
	})
	require.NoError(t, err)

	tooShort := protocol.MinimumInstanceIdleTimeoutSeconds - 1
	_, err = service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID: thread.ID, IdempotencyKey: "timeout-short", IdleTimeoutSeconds: &tooShort,
	})
	assertOperationErrorCode(t, err, "invalid_request")

	tooLong := protocol.MaximumInstanceIdleTimeoutSeconds + 1
	_, err = service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID: thread.ID, IdempotencyKey: "timeout-long", IdleTimeoutSeconds: &tooLong,
	})
	assertOperationErrorCode(t, err, "invalid_request")

	// RenewInstance accepts a 2-hour timeout (7200s) for long builds.
	setExpiredVerifierAndTask("open", "running", true, false)
	twoHours := 7200
	renewed, err := service.RenewInstance(caller, RenewInstanceInput{
		InstanceID: "inst-verifier", IdempotencyKey: "renew-2h", IdleTimeoutSeconds: &twoHours,
	})
	require.NoError(t, err)
	assert.Equal(t, 7200, renewed.Instance.Lease.IdleTimeoutSeconds)
}

func TestRoomMentionTargetReleased_EventDoorbellStallAndClearing(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store:            openedStore,
		Token:            "master-secret-token",
		DoorbellDebounce: 2 * time.Second,
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/orchestrator-client"
	coordinatorSocket, dialResponse, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPHeader: map[string][]string{"Authorization": {"Bearer master-secret-token"}},
	})
	if dialResponse != nil && dialResponse.Body != nil {
		_ = dialResponse.Body.Close()
	}
	require.NoError(t, err)
	defer coordinatorSocket.CloseNow()

	registerPayload, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        "coord-client",
		SessionID:       "coord-session",
		Mail: &protocol.ClientMailRegistration{
			RequestedName: "lead",
			Harness:       "claude",
			PushCapable:   true,
		},
	})
	require.NoError(t, err)
	require.NoError(t, coordinatorSocket.Write(t.Context(), websocket.MessageText, registerPayload))

	readDeadline, cancelRead := context.WithTimeout(t.Context(), 2*time.Second)
	_, rawWelcome, err := coordinatorSocket.Read(readDeadline)
	cancelRead()
	require.NoError(t, err)
	var welcome protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(rawWelcome, &welcome))
	sessionID := welcome.SessionID
	if sessionID == "" {
		sessionID = "coord-session"
	}

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-client", SessionID: sessionID}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Released mention thread"})
	require.NoError(t, err)
	_, _, err = service.AttachThread(coordinatorCaller, AttachThreadInput{ThreadID: thread.ID})
	require.NoError(t, err)

	nowText := service.nowUTC()
	authorName := "author"
	verifierName := "verifier"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-verifier-old"] = protocol.AgentInstance{
			ID: "inst-verifier-old", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Status:  "released", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: nowText},
		}
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author"}

	// Passive mention (wake: false) targeting a released instance must NOT emit event or stall.
	wakeFalse := false
	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "passive-released-mention-1",
		Kind:           "finding",
		Body:           "Historical note referencing @verifier from earlier build",
		Wake:           &wakeFalse,
	})
	require.NoError(t, err)

	eventsAfterPassive, err := service.GetThreadEvents(coordinatorCaller, GetThreadEventsInput{
		ThreadID: thread.ID,
		Types:    []string{"room.mention_target_released"},
	})
	require.NoError(t, err)
	assert.Empty(t, eventsAfterPassive.Events)

	// Active mention targeting released @verifier emits room.mention_target_released and rings urgent doorbell.
	postResult, err := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "active-released-mention-2",
		Kind:           "question",
		Body:           "@verifier please review the completed build",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), postResult.Message.Sequence)
	assert.Empty(t, postResult.WokenInstanceIDs)

	doorbellDeadline, cancelDoorbell := context.WithTimeout(t.Context(), 2*time.Second)
	_, rawDoorbell, err := coordinatorSocket.Read(doorbellDeadline)
	cancelDoorbell()
	require.NoError(t, err)
	var doorbellMessage protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(rawDoorbell, &doorbellMessage))
	require.Equal(t, "doorbell", doorbellMessage.Type)
	require.NotNil(t, doorbellMessage.Doorbell)
	assert.True(t, doorbellMessage.Doorbell.Urgent)

	releasedEvents, err := service.GetThreadEvents(coordinatorCaller, GetThreadEventsInput{
		ThreadID: thread.ID,
		Types:    []string{"room.mention_target_released"},
	})
	require.NoError(t, err)
	require.Len(t, releasedEvents.Events, 1)
	assert.Equal(t, "inst-verifier-old", releasedEvents.Events[0].InstanceID)
	assert.Equal(t, "verifier", releasedEvents.Events[0].Detail["handle"])
	assert.Equal(t, "released", releasedEvents.Events[0].Detail["status"])

	// Finish author's run -> thread becomes quiescent and GetThreadContext surfaces mention_target_released stall!
	doneOutput := "author finished"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &doneOutput,
	})

	contextBeforeClear, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, contextBeforeClear.Stall)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, contextBeforeClear.Stall.Kind)
	assert.Contains(t, contextBeforeClear.Stall.Reasons, protocol.StallKindMentionTargetReleased)
	assert.Equal(t, int64(2), contextBeforeClear.Stall.RoomSequence)
	require.NotEmpty(t, contextBeforeClear.Stall.Conditions)
	assert.Equal(t, "verifier", contextBeforeClear.Stall.Conditions[0].Handle)
	assert.Equal(t, "inst-verifier-old", contextBeforeClear.Stall.Conditions[0].InstanceID)

	// Clearing path 1: Spawning a live replacement instance with handle @verifier clears mention_target_released!
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-verifier-new"] = protocol.AgentInstance{
			ID: "inst-verifier-new", ThreadID: thread.ID, Handle: verifierName, Status: "idle",
			CreatedAt: service.nowUTC(), UpdatedAt: service.nowUTC(),
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(service.nowUTC(), 1800)},
		}
		return nil
	})
	require.NoError(t, err)

	contextAfterSpawn, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, contextAfterSpawn.Stall)
	assert.NotContains(t, contextAfterSpawn.Stall.Reasons, protocol.StallKindMentionTargetReleased)

	// Remove replacement to test clearing path 2 (coordinator read_room) and path 3 (superseding message).
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		delete(state.Instances, "inst-verifier-new")
		return nil
	})
	require.NoError(t, err)

	contextRestalled, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, contextRestalled.Stall)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, contextRestalled.Stall.Kind)

	// Clearing path 2: Coordinator reads the room -> mention_target_released and unread_by_coordinator both clear cleanly!
	_, err = service.ReadRoom(coordinatorCaller, ReadRoomInput{ThreadID: thread.ID})
	require.NoError(t, err)

	contextAfterRead, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	assert.Nil(t, contextAfterRead.Stall)

	// Clearing path 3: Coordinator posts a new message mentioning released @verifier -> stalls until superseded or events acknowledged.
	coordinatorPost, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "coord-mention-released-3",
		Kind:           "guidance",
		Body:           "@verifier checking if you are still around",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(3), coordinatorPost.Message.Sequence)

	contextAfterCoordinatorPost, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, contextAfterCoordinatorPost.Stall)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, contextAfterCoordinatorPost.Stall.Kind)

	// Superseding #3 clears mention_target_released cleanly.
	supersededSequence := int64(3)
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:           thread.ID,
		IdempotencyKey:     "supersede-3",
		Kind:               "guidance",
		Body:               "Handling verification manually instead",
		SupersedesSequence: &supersededSequence,
	})
	require.NoError(t, err)

	contextAfterSupersede, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	assert.Nil(t, contextAfterSupersede.Stall)

	// Clearing path 4: Replying to a released-mention message also clears mention_target_released cleanly.
	coordinatorPostFour, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "coord-mention-released-4",
		Kind:           "question",
		Body:           "@verifier can you double check?",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(5), coordinatorPostFour.Message.Sequence)

	contextAfterPostFour, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, contextAfterPostFour.Stall)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, contextAfterPostFour.Stall.Kind)

	replyToSequence := int64(5)
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:        thread.ID,
		IdempotencyKey:  "reply-5",
		Kind:            "answer",
		Body:            "Handled directly by coordinator",
		ReplyToSequence: &replyToSequence,
	})
	require.NoError(t, err)

	contextAfterReply, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	assert.Nil(t, contextAfterReply.Stall)
}

func TestBusyInstanceMention_QueuesCoalescedWakeWithoutRerunningOriginalTask(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Busy mention without rerun"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	worktreePath := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-author-busy")
	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-busy-build",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "long-build",
			Title:        "Long 30-min Build",
			Instructions: "RUN_FULL_30_MIN_BUILD_AND_TEST_SUITE",
		}},
	})
	require.NoError(t, err)
	buildTaskID := submitted.ClientTaskMap["long-build"]

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		state.CapabilityReports["node-1"] = protocol.NodeCapabilityReport{
			NodeID: "node-1", At: nowText,
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "workspace-writable", Success: true, NormalizedValue: "true", ObservedAt: nowText},
				{CapabilityID: "workspace-lease:" + protocol.WorkspaceIsolationGitWorktree, Success: true, NormalizedValue: "true", ObservedAt: nowText},
			},
		}

		authorInstance := protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: true},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		authorAllocation := protocol.InstanceAllocation{
			ID: "alloc-author", InstanceID: "inst-author", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: checkoutPath, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[authorInstance.ID] = authorInstance
		state.Allocations[authorAllocation.ID] = authorAllocation
		service.ensureInstanceMailboxInState(state, authorInstance, authorAllocation, nowText)

		peerInstance := protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[peerInstance.ID] = peerInstance

		attempt := 1
		leaseID := "lease-author-busy"
		buildTask := state.Tasks[buildTaskID]
		buildTask.Status = "running"
		buildTask.AttemptCount = 1
		buildTask.PlacementInstanceID = "inst-author"
		buildTask.Assignment = &protocol.TaskAssignment{
			RunID: "run-build-1", InstanceID: "inst-author", AllocationID: "alloc-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[buildTaskID] = buildTask

		state.Runs["run-build-1"] = protocol.Run{
			ID: "run-build-1", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-author",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Workspace: worktreePath, WorkspaceLeaseID: &leaseID, Status: "running",
			TaskID: &buildTaskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
			ID: leaseID, ThreadID: thread.ID, TaskID: buildTaskID, RunID: "run-build-1",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch(buildTaskID, "run-build-1"), WorktreePath: worktreePath,
			Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}

	// Sibling mentions @author on a sibling channel, then again on main while the 30-min build is still running.
	mentionOne, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "busy-mention-1",
		Channel:        "reviews",
		Kind:           "question",
		Body:           "@author when your build finishes, can you check the export header?",
	})
	require.NoError(t, err)
	assert.Empty(t, mentionOne.NudgedTaskIDs, "peer @mention must not hijack busy task into RequiredRoomSequence nudge")
	require.Len(t, mentionOne.WakeTaskIDs, 1)

	mentionTwo, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "busy-mention-2",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@author also note the updated ABI version.",
	})
	require.NoError(t, err)
	assert.Empty(t, mentionTwo.NudgedTaskIDs)
	assert.Equal(t, mentionOne.WakeTaskIDs, mentionTwo.WakeTaskIDs, "multiple mentions while busy must coalesce into one queued room-wake task")

	// Passive no-wake mention must never nudge or create wake tasks.
	wakeDisabled := false
	passivePost, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "busy-passive-3",
		Kind:           "finding",
		Body:           "Passive reference to @author's earlier commit.",
		Wake:           &wakeDisabled,
	})
	require.NoError(t, err)
	assert.Empty(t, passivePost.NudgedTaskIDs)
	assert.Empty(t, passivePost.WokenInstanceIDs)
	assert.Empty(t, passivePost.WakeTaskIDs)
	require.NotNil(t, passivePost.Message.Wake)
	assert.False(t, *passivePost.Message.Wake)

	// Verify build task was NOT nudged.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, int64(0), state.Tasks[buildTaskID].RequiredRoomSequence)
		return nil
	}))

	// Slave retains worktree and completes the 30-min build run cleanly.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		lease := state.WorkspaceLeases["lease-author-busy"]
		lease.Status = "retained"
		lease.RetentionReason = "policy"
		state.WorkspaceLeases[lease.ID] = lease
		return nil
	})
	require.NoError(t, err)

	buildOutput := "30-min build succeeded and committed"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type:   "run.completed",
		RunID:  "run-build-1",
		Output: &buildOutput,
	})

	// Build task MUST stay completed (attemptCount=1), and coalesced wake task dispatches into retained worktree!
	var dispatchedWake protocol.MasterControlMessage
	var wakeTaskSnapshot protocol.Task
	var buildTaskSnapshot protocol.Task
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		buildTaskSnapshot = state.Tasks[buildTaskID]
		wakeTask := state.Tasks[mentionOne.WakeTaskIDs[0]]
		wakeTaskSnapshot = wakeTask
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		instance := state.Instances["inst-author"]
		allocation := state.Allocations["alloc-author"]
		dispatchedWake = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, "completed", buildTaskSnapshot.Status)
	assert.Equal(t, 1, buildTaskSnapshot.AttemptCount)
	assert.Equal(t, "ready", wakeTaskSnapshot.Status)
	assert.Equal(t, "room-wake", wakeTaskSnapshot.Origin.Kind)
	assert.NotContains(t, wakeTaskSnapshot.Instructions, "RUN_FULL_30_MIN_BUILD_AND_TEST_SUITE")
	assert.Contains(t, wakeTaskSnapshot.Instructions, "Room #1")
	assert.Contains(t, wakeTaskSnapshot.Instructions, "Room #2")
	require.NotNil(t, dispatchedWake.WorkspaceLease)
	assert.Equal(t, "lease-author-busy", dispatchedWake.WorkspaceLease.ID)
	assert.Equal(t, worktreePath, dispatchedWake.Run.Workspace)
}

func TestExplicitNudgeFollowUp_InheritsRetainedWorktreeLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Nudge follow-up with worktree"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	worktreePath := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-nudge-wt")
	nowText := service.nowUTC()

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-nudge-wt",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Build Feature",
			Instructions: "EXPENSIVE_BUILD_INSTRUCTIONS",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		state.CapabilityReports["node-1"] = protocol.NodeCapabilityReport{
			NodeID: "node-1", At: nowText,
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "workspace-writable", Success: true, NormalizedValue: "true", ObservedAt: nowText},
				{CapabilityID: "workspace-lease:" + protocol.WorkspaceIsolationGitWorktree, Success: true, NormalizedValue: "true", ObservedAt: nowText},
			},
		}
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: "author", Status: "busy",
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: true},
			},
			CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Allocations["alloc-author"] = protocol.InstanceAllocation{
			ID: "alloc-author", InstanceID: "inst-author", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: checkoutPath, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		leaseID := "lease-nudge-wt"
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-1", InstanceID: "inst-author", AllocationID: "alloc-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-1"] = protocol.Run{
			ID: "run-1", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-author",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Workspace: worktreePath, WorkspaceLeaseID: &leaseID, Status: "running",
			TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
			ID: leaseID, ThreadID: thread.ID, TaskID: taskID, RunID: "run-1",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch: protocol.WorkspaceLeaseBranch(taskID, "run-1"), WorktreePath: worktreePath,
			Status: "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "explicit-nudge-subchannel",
		Channel:        "verification",
		Kind:           "guidance",
		Body:           "Please add a short changelog note",
		NudgeTaskIDs:   []string{taskID},
	})
	require.NoError(t, err)

	runOutput := "built feature cleanly"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-1", Output: &runOutput,
	})

	var originalTask protocol.Task
	var followUpTaskSnapshot protocol.Task
	var dispatchedFollowUp protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		originalTask = state.Tasks[taskID]
		var followUpTask protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == taskID {
				followUpTask = candidate
				break
			}
		}
		followUpTaskSnapshot = followUpTask
		if followUpTask.ID != "" {
			effectiveRequirements := mergeProjectProfileRequirements(state, followUpTask.Requirements)
			instance := state.Instances["inst-author"]
			allocation := state.Allocations["alloc-author"]
			dispatchedFollowUp = service.assignTaskToResident(state, &followUpTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		}
		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, "completed", originalTask.Status)
	require.NotEmpty(t, followUpTaskSnapshot.ID)
	assert.Equal(t, "lease-nudge-wt", followUpTaskSnapshot.RetainedLeaseID)
	assert.NotContains(t, followUpTaskSnapshot.Instructions, "EXPENSIVE_BUILD_INSTRUCTIONS")
	assert.Contains(t, followUpTaskSnapshot.Instructions, "Do NOT re-run")
	assert.Contains(t, followUpTaskSnapshot.Instructions, `channel: "verification"`)
	require.NotNil(t, dispatchedFollowUp.WorkspaceLease)
	assert.Equal(t, "lease-nudge-wt", dispatchedFollowUp.WorkspaceLease.ID)
	assert.Equal(t, worktreePath, dispatchedFollowUp.Run.Workspace)
}

func TestOrchestratorMCPToolSchemas_RoomAndInstanceOptionsDocumented(t *testing.T) {
	definitions := OrchestratorToolDefinitions()
	byName := map[string]MCPToolDefinition{}
	for _, definition := range definitions {
		byName[definition.Name] = definition
	}

	postRoom, ok := byName["post_room_message"]
	require.True(t, ok)
	postProperties, ok := postRoom.InputSchema["properties"].(map[string]any)
	require.True(t, ok)
	sourceLeaseProperty, ok := postProperties["sourceLeaseId"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "string", sourceLeaseProperty["type"])
	wakeProperty, ok := postProperties["wake"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "boolean", wakeProperty["type"])
	assert.NotEmpty(t, wakeProperty["description"])

	for _, toolName := range []string{"spawn_instance", "renew_instance"} {
		toolDefinition, exists := byName[toolName]
		require.True(t, exists, "missing tool %s", toolName)
		properties, propertiesOK := toolDefinition.InputSchema["properties"].(map[string]any)
		require.True(t, propertiesOK)
		idleProperty, idleOK := properties["idleTimeoutSeconds"].(map[string]any)
		require.True(t, idleOK)
		assert.Equal(t, protocol.MinimumInstanceIdleTimeoutSeconds, idleProperty["minimum"])
		assert.Equal(t, protocol.MaximumInstanceIdleTimeoutSeconds, idleProperty["maximum"])
	}
}

func TestBusyRunCompletion_DoesNotCancelUnseenUnsubscribedWakeOnUnrelatedPost(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Unsubscribed wake preservation"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-unseen-wake",
		Tasks: []SubmittedTaskSpec{
			{ClientTaskID: "author-work-1", Title: "Author work 1", Instructions: "Work 1"},
			{ClientTaskID: "author-work-2", Title: "Author work 2", Instructions: "Work 2"},
		},
	})
	require.NoError(t, err)
	taskOneID := submitted.ClientTaskMap["author-work-1"]
	taskTwoID := submitted.ClientTaskMap["author-work-2"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		taskOne := state.Tasks[taskOneID]
		taskOne.Status = "running"
		taskOne.AttemptCount = 1
		taskOne.PlacementInstanceID = "inst-author"
		taskOne.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskOneID] = taskOne
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskOneID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-1", TaskID: taskOneID, ThreadID: thread.ID, InstanceID: "inst-author"}
	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}

	// 1. Peer mentions busy @author on unsubscribed channel "reviews" (#1).
	mentionOne, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "reviews-mention-1",
		Channel:        "reviews",
		Kind:           "question",
		Body:           "@author please check the unsubscribed reviews channel",
	})
	require.NoError(t, err)
	require.Len(t, mentionOne.WakeTaskIDs, 1)
	wakeOneTaskID := mentionOne.WakeTaskIDs[0]

	// 2. Author calls default ReadRoom (reads main only, advancing LastReadRoomSequence past #1 without showing reviews)
	// and posts an unrelated message (#2 without replyToSequence), then completes.
	readResult, err := service.ReadRoom(authorCaller, ReadRoomInput{})
	require.NoError(t, err)
	assert.Empty(t, readResult.Messages, "default read_room on main-only resident skips unsubscribed reviews channel")
	assert.Equal(t, int64(1), readResult.LastReadSequence)

	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "author-unrelated-2",
		Kind:           "finding",
		Body:           "Unrelated progress update on main",
	})
	require.NoError(t, err)

	outputOne := "finished task 1"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &outputOne,
	})

	// Queued wake for #1 MUST remain ready so @author does not miss the unsubscribed mention!
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "ready", state.Tasks[wakeOneTaskID].Status)
		return nil
	}))

	// 3. Direct reply via replyToSequence during a run DOES cancel a queued wake whose triggering sequence was answered.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeOne := state.Tasks[wakeOneTaskID]
		wakeOne.Status = "completed"
		state.Tasks[wakeOneTaskID] = wakeOne

		attempt := 1
		taskTwo := state.Tasks[taskTwoID]
		taskTwo.Status = "running"
		taskTwo.AttemptCount = 1
		taskTwo.PlacementInstanceID = "inst-author"
		taskTwo.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-2", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: service.nowUTC(),
		}
		state.Tasks[taskTwoID] = taskTwo
		authorInstance := state.Instances["inst-author"]
		authorInstance.Status = "busy"
		state.Instances["inst-author"] = authorInstance
		state.Runs["run-author-2"] = protocol.Run{
			ID: "run-author-2", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskTwoID, Attempt: &attempt, CreatedAt: service.nowUTC(),
		}
		return nil
	})
	require.NoError(t, err)

	mentionThree, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "direct-reply-mention-3",
		Kind:           "question",
		Body:           "@author quick question about schema version",
	})
	require.NoError(t, err)
	require.Len(t, mentionThree.WakeTaskIDs, 1)
	wakeThreeTaskID := mentionThree.WakeTaskIDs[0]

	authorTwoCaller := CallerIdentity{Kind: "run", RunID: "run-author-2", TaskID: taskTwoID, ThreadID: thread.ID, InstanceID: "inst-author"}
	replySequence := mentionThree.Message.Sequence
	_, err = service.PostRoomMessage(authorTwoCaller, PostRoomMessageInput{
		IdempotencyKey:  "author-direct-reply-4",
		Kind:            "answer",
		Body:            "Schema version is v2",
		ReplyToSequence: &replySequence,
	})
	require.NoError(t, err)

	outputTwo := "finished task 2 after directly replying"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-2", Output: &outputTwo,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "cancelled", state.Tasks[wakeThreeTaskID].Status)
		return nil
	}))
}

func TestUnreadNudgeFollowUpMerge_PreservesEarlierUnsubscribedNudgeSequence(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Merge earlier nudge"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-merge-earlier",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author Work",
			Instructions: "Do work",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Coordinator explicitly nudges running task in unsubscribed channel "verification" (#1).
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-verification-1",
		Channel:        "verification",
		Kind:           "guidance",
		Body:           "Verification checklist item from #1",
		NudgeTaskIDs:   []string{taskID},
	})
	require.NoError(t, err)

	// 2. Peer mentions @author in "main" (#2), creating a queued wake task with SubmissionID="room-seq-2".
	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}
	peerMention, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "peer-main-mention-2",
		Channel:        "main",
		Kind:           "question",
		Body:           "@author follow-up question from #2",
	})
	require.NoError(t, err)
	require.Len(t, peerMention.WakeTaskIDs, 1)
	queuedWakeTaskID := peerMention.WakeTaskIDs[0]

	// 3. Running task completes cleanly without reading #1 -> merge MUST include earlier #1 (with verification hint) AND #2!
	completedOutput := "author finished main build"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &completedOutput,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "completed", state.Tasks[taskID].Status)
		mergedWake := state.Tasks[queuedWakeTaskID]
		assert.Equal(t, "ready", mergedWake.Status)
		assert.Contains(t, mergedWake.Instructions, "--- Room #1 ---")
		assert.Contains(t, mergedWake.Instructions, "Verification checklist item from #1")
		assert.Contains(t, mergedWake.Instructions, `channel: "verification"`)
		assert.Contains(t, mergedWake.Instructions, "--- Room #2 ---")
		assert.Contains(t, mergedWake.Instructions, "follow-up question from #2")
		assert.Equal(t, []int64{1, 2}, roomWakeEmbeddedSequences(mergedWake))
		return nil
	}))
}

func TestQueuedVerifierWake_DistinctAndSupersedingSourceLeases(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Verifier distinct and superseded leases"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.Tasks["task-verifier-busy"] = protocol.Task{
			ID: "task-verifier-busy", ThreadID: thread.ID, Title: "Current verify", Instructions: "Busy",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{RunID: "run-v-busy", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText},
			CreatedAt:  nowText, UpdatedAt: nowText,
		}

		for _, leaseID := range []string{"lease-a", "lease-b", "lease-c"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}
		return nil
	})
	require.NoError(t, err)

	// 1. First mention binds queued wake A to lease-a.
	postA, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-lease-a",
		Kind:           "guidance",
		Body:           "@verifier inspect lease-a",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Len(t, postA.WakeTaskIDs, 1)
	wakeTaskA := postA.WakeTaskIDs[0]

	// 2. Non-superseding mention with different sourceLeaseId lease-b creates a SEPARATE queued wake B.
	postB, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-lease-b",
		Kind:           "guidance",
		Body:           "@verifier also inspect lease-b",
		SourceLeaseID:  "lease-b",
	})
	require.NoError(t, err)
	require.Len(t, postB.WakeTaskIDs, 1)
	wakeTaskB := postB.WakeTaskIDs[0]
	require.NotEqual(t, wakeTaskA, wakeTaskB, "distinct non-superseding sourceLeaseId must create a separate wake task")

	// 3. Superseding mention targeting #1 with lease-c coalesces into wake A and updates its SourceLeaseID to lease-c.
	supersedeOne := postA.Message.Sequence
	postC, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:           thread.ID,
		IdempotencyKey:     "wake-lease-c-supersedes-a",
		Kind:               "guidance",
		Body:               "@verifier inspect updated lease-c instead of lease-a",
		SourceLeaseID:      "lease-c",
		SupersedesSequence: &supersedeOne,
	})
	require.NoError(t, err)
	require.Equal(t, []string{wakeTaskA}, postC.WakeTaskIDs)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		taskA := state.Tasks[wakeTaskA]
		require.NotNil(t, taskA.Requirements.Workspace)
		assert.Equal(t, "lease-c", taskA.Requirements.Workspace.SourceLeaseID)
		assert.False(t, taskA.Requirements.Workspace.Writable)

		taskB := state.Tasks[wakeTaskB]
		require.NotNil(t, taskB.Requirements.Workspace)
		assert.Equal(t, "lease-b", taskB.Requirements.Workspace.SourceLeaseID)
		assert.False(t, taskB.Requirements.Workspace.Writable)
		return nil
	}))
}

func TestCleanedSourceLease_BlocksQueuedVerifierWakeAndAllowsIdleExpiration(t *testing.T) {
	currentTime := time.Date(2026, 12, 3, 19, 0, 0, 0, time.UTC)
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
		Now:   func() time.Time { return currentTime },
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Cleaned source lease wake"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := currentTime.Format(time.RFC3339Nano)
	pastExpiry := currentTime.Add(-1 * time.Minute).Format(time.RFC3339Nano)
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.Tasks["task-verifier-running"] = protocol.Task{
			ID: "task-verifier-running", ThreadID: thread.ID, Title: "Busy work", Instructions: "Busy",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{RunID: "run-v-1", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText},
			CreatedAt:  nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-landed-and-cleaned"] = protocol.WorkspaceLease{
			ID: "lease-landed-and-cleaned", ThreadID: thread.ID, TaskID: "task-author", RunID: "run-author",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author", "run-author"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-landed-and-cleaned"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Queue verifier wake referencing lease-landed-and-cleaned while verifier is busy.
	postResult, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-before-cleanup",
		Kind:           "guidance",
		Body:           "@verifier inspect before landing",
		SourceLeaseID:  "lease-landed-and-cleaned",
	})
	require.NoError(t, err)
	require.Len(t, postResult.WakeTaskIDs, 1)
	wakeTaskID := postResult.WakeTaskIDs[0]

	// Lease is landed & cleaned and verifier finishes its prior work (idle with expired lease).
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		lease := state.WorkspaceLeases["lease-landed-and-cleaned"]
		lease.Status = "cleaned"
		state.WorkspaceLeases[lease.ID] = lease

		busyTask := state.Tasks["task-verifier-running"]
		busyTask.Status = "completed"
		busyTask.FinishedAt = nowText
		state.Tasks[busyTask.ID] = busyTask

		verifier := state.Instances["inst-verifier"]
		verifier.Status = "idle"
		verifier.Lease.ExpiresAt = pastExpiry
		state.Instances[verifier.ID] = verifier
		return nil
	})
	require.NoError(t, err)

	// Scheduler transitions undispatchable wake to blocked with workspace_lease_unavailable.
	service.scheduleReadyTasks()

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[wakeTaskID]
		assert.Equal(t, "blocked", wakeTask.Status)
		assert.Equal(t, protocol.TaskBlockerKindWorkspaceLeaseUnavailable, wakeTask.BlockerKind)
		assert.Contains(t, wakeTask.BlockerReason, "lease-landed-and-cleaned")
		assert.Contains(t, wakeTask.BlockerReason, "cleaned")
		return nil
	}))

	// Idle verifier can now expire cleanly instead of being renewed forever.
	service.expireIdleInstances()

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "draining", state.Instances["inst-verifier"].Status)
		return nil
	}))
}

func TestExpireIdleInstances_TransitiveBlockedDependencyChainExpiresIdleResidents(t *testing.T) {
	currentTime := time.Date(2026, 12, 3, 19, 30, 0, 0, time.UTC)
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
		Now:   func() time.Time { return currentTime },
	})
	require.NoError(t, err)
	defer service.Close()

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Transitive blocked DAG"})
	require.NoError(t, err)

	nowText := currentTime.Format(time.RFC3339Nano)
	pastExpiry := currentTime.Add(-1 * time.Minute).Format(time.RFC3339Nano)

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-verifier"] = protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: "verifier", Status: "idle",
			Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Allocations["alloc-verifier"] = protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", Status: "active",
			Lease:     protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: pastExpiry},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		// 3-task chain: A(blocked) -> B(pending) -> C(pending).
		state.Tasks["task-a"] = protocol.Task{
			ID: "task-a", ThreadID: thread.ID, Title: "A", Instructions: "A",
			Status: "blocked", BlockerKind: protocol.TaskBlockerKindNeedsInput, BlockerReason: "waiting for input",
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Tasks["task-b"] = protocol.Task{
			ID: "task-b", ThreadID: thread.ID, Title: "B", Instructions: "B",
			Status:       "pending",
			Dependencies: []protocol.TaskDependency{{TaskID: "task-a", Policy: "require-success"}},
			CreatedAt:    nowText, UpdatedAt: nowText,
		}
		state.Tasks["task-c"] = protocol.Task{
			ID: "task-c", ThreadID: thread.ID, Title: "C", Instructions: "C",
			Status:       "pending",
			Dependencies: []protocol.TaskDependency{{TaskID: "task-b", Policy: "require-success"}},
			CreatedAt:    nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	service.expireIdleInstances()

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "draining", state.Instances["inst-verifier"].Status,
			"transitive blocked chain A(blocked)->B(pending)->C(pending) must not renew idle instances")
		return nil
	}))
}

func TestQueuedWakeTruncation_PreservesUnansweredFifthMentionBeyondPromptLimit(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Prompt truncation room sequences"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-truncate-wake",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author work",
			Instructions: "Work",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}
	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-1", TaskID: taskID, ThreadID: thread.ID, InstanceID: "inst-author"}

	// Post 4 max-size mentions (~65,500 bytes each, within room body limit) plus a 5th mention so combined prompt exceeds 256 KiB.
	largePadding := strings.Repeat("x", 65500)
	var wakeTaskID string
	mentionSequences := make([]int64, 0, 5)
	for index := 1; index <= 5; index++ {
		body := fmt.Sprintf("@author message %d ", index)
		if index <= 4 {
			body += largePadding
		} else {
			body += "CRITICAL_UNANSWERED_FIFTH_MENTION"
		}
		posted, postErr := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
			IdempotencyKey: fmt.Sprintf("large-mention-%d", index),
			Kind:           "question",
			Body:           body,
		})
		require.NoError(t, postErr)
		require.Len(t, posted.WakeTaskIDs, 1)
		wakeTaskID = posted.WakeTaskIDs[0]
		mentionSequences = append(mentionSequences, posted.Message.Sequence)
	}

	// Confirm the 5th block was truncated out of Instructions, while Origin.RoomSequences still tracks all 5.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[wakeTaskID]
		assert.NotContains(t, wakeTask.Instructions, "--- Room #5 ---")
		assert.Equal(t, mentionSequences, wakeTask.Origin.RoomSequences)
		return nil
	}))

	// Busy author replies directly to #1..#4 (leaving #5 unanswered) and completes.
	for index := range 4 {
		replySequence := mentionSequences[index]
		_, replyErr := service.PostRoomMessage(authorCaller, PostRoomMessageInput{
			IdempotencyKey:  fmt.Sprintf("reply-%d", index+1),
			Kind:            "answer",
			Body:            fmt.Sprintf("Answered #%d", replySequence),
			ReplyToSequence: &replySequence,
		})
		require.NoError(t, replyErr)
	}

	completedOutput := "completed after replying to 1..4 only"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &completedOutput,
	})

	// Queued wake MUST remain ready because #5 is still unanswered.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "ready", state.Tasks[wakeTaskID].Status)
		assert.Equal(t, mentionSequences, state.Tasks[wakeTaskID].Origin.RoomSequences)
		return nil
	}))
}

func TestVerifierFollowUpNudge_PreservesCompletedTaskSourceLeaseWhenNudgeOmitsLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Verifier nudge inherits source lease"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "codex-cli", Label: "Codex", Binary: "/bin/echo", Available: true,
				AuthMode: "local-account", Models: []string{"gpt-5.4"}, Transports: []string{harness.TransportNative},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4",
			Transport: harness.TransportNative, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.WorkspaceLeases["lease-author-1"] = protocol.WorkspaceLease{
			ID: "lease-author-1", ThreadID: thread.ID, TaskID: "task-author", RunID: "run-author",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author", "run-author"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-author-1"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		taskID := "task-verify-1"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Verify author worktree", Instructions: "Verify",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Requirements: protocol.ExecutionRequirements{
				Workspace: &protocol.WorkspaceRequirements{
					SourceLeaseID: "lease-author-1",
					Writable:      false,
				},
			},
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-1", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-1"] = protocol.Run{
			ID: "run-verify-1", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4", Transport: harness.TransportNative,
			Status: "running", TaskID: &taskID, Attempt: &attempt, WorkspaceReadOnly: true, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Coordinator sends an ordinary explicit nudge WITHOUT sourceLeaseId.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-without-source-lease",
		Kind:           "guidance",
		Body:           "Please also check race detector output",
		NudgeTaskIDs:   []string{"task-verify-1"},
	})
	require.NoError(t, err)

	verifyOutput := "initial verification finished"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-1", Output: &verifyOutput,
	})

	var followUpTaskSnapshot protocol.Task
	var dispatched protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == "task-verify-1" {
				followUpTaskSnapshot = candidate
				effectiveRequirements := mergeProjectProfileRequirements(state, candidate.Requirements)
				instance := state.Instances["inst-verifier"]
				allocation := state.Allocations["alloc-verifier"]
				dispatched = service.assignTaskToResident(state, &candidate, &instance, &allocation, effectiveRequirements, service.nowUTC())
				break
			}
		}
		return nil
	})
	require.NoError(t, err)

	require.NotEmpty(t, followUpTaskSnapshot.ID)
	require.NotNil(t, followUpTaskSnapshot.Requirements.Workspace)
	assert.Equal(t, "lease-author-1", followUpTaskSnapshot.Requirements.Workspace.SourceLeaseID)
	assert.False(t, followUpTaskSnapshot.Requirements.Workspace.Writable)
	require.NotNil(t, dispatched.WorkspaceLease)
	assert.True(t, dispatched.WorkspaceLease.ReadOnly)
	assert.Equal(t, "lease-author-1", dispatched.WorkspaceLease.SourceLeaseID)
	require.NotNil(t, dispatched.Run)
	assert.True(t, dispatched.Run.WorkspaceReadOnly)
}

func TestVerifierFollowUpNudge_DistinctSourceLeaseCreatesSeparateWakeInsteadOfMerging(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Verifier nudge distinct source lease"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}

		taskID := "task-verify-busy"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Busy verify", Instructions: "Verify",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Requirements: protocol.ExecutionRequirements{
				Workspace: &protocol.WorkspaceRequirements{SourceLeaseID: "lease-a", Writable: false},
			},
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-busy", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-busy"] = protocol.Run{
			ID: "run-verify-busy", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskID, Attempt: &attempt, WorkspaceReadOnly: true, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Mention queues a wake bound to lease-a.
	mentionA, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-a",
		Kind:           "guidance",
		Body:           "@verifier inspect lease-a",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Len(t, mentionA.WakeTaskIDs, 1)
	wakeTaskA := mentionA.WakeTaskIDs[0]

	// 2. Explicit nudge carries distinct non-superseding sourceLeaseId lease-b.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-b",
		Kind:           "guidance",
		Body:           "Please inspect lease-b next",
		SourceLeaseID:  "lease-b",
		NudgeTaskIDs:   []string{"task-verify-busy"},
	})
	require.NoError(t, err)

	busyOutput := "finished current verification"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-busy", Output: &busyOutput,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTasks := map[string]protocol.Task{}
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Status == "ready" {
				require.NotNil(t, candidate.Requirements.Workspace)
				wakeTasks[candidate.Requirements.Workspace.SourceLeaseID] = candidate
			}
		}
		require.Len(t, wakeTasks, 2, "distinct non-superseding lease-b nudge must create a separate follow-up wake")
		assert.Equal(t, wakeTaskA, wakeTasks["lease-a"].ID)
		assert.Equal(t, []int64{1}, wakeTasks["lease-a"].Origin.RoomSequences)
		assert.NotEqual(t, wakeTaskA, wakeTasks["lease-b"].ID)
		assert.Equal(t, []int64{2}, wakeTasks["lease-b"].Origin.RoomSequences)
		assert.False(t, wakeTasks["lease-b"].Requirements.Workspace.Writable)
		return nil
	}))
}

func TestMultipleExplicitNudgesOnDistinctUnsubscribedChannels_IncludesAllInFollowUp(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Multiple unsubscribed channel nudges"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-multi-nudge",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author build",
			Instructions: "Build",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Two explicit nudges on distinct unsubscribed channels WITHOUT @mentions.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-reviews-1",
		Channel:        "reviews",
		Kind:           "guidance",
		Body:           "First nudge on reviews channel",
		NudgeTaskIDs:   []string{taskID},
	})
	require.NoError(t, err)

	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-verification-2",
		Channel:        "verification",
		Kind:           "guidance",
		Body:           "Second nudge on verification channel",
		NudgeTaskIDs:   []string{taskID},
	})
	require.NoError(t, err)

	buildOutput := "build finished"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &buildOutput,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "completed", state.Tasks[taskID].Status)
		var followUp protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == taskID {
				followUp = candidate
				break
			}
		}
		require.NotEmpty(t, followUp.ID)
		assert.Equal(t, []int64{1, 2}, followUp.Origin.RoomSequences)
		assert.Contains(t, followUp.Instructions, "--- Room #1 ---")
		assert.Contains(t, followUp.Instructions, "First nudge on reviews channel")
		assert.Contains(t, followUp.Instructions, "--- Room #2 ---")
		assert.Contains(t, followUp.Instructions, "Second nudge on verification channel")
		assert.Contains(t, followUp.Instructions, `channel: "*"`)
		assert.Contains(t, followUp.Instructions, `"reviews"`)
		assert.Contains(t, followUp.Instructions, `"verification"`)
		return nil
	}))
}

func TestAnsweredQueuedWake_CancelledWhenWorkerCompletesViaUpdateTask(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "UpdateTask completion cancels answered wake"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-update-task-cancel",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author work",
			Instructions: "Work",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}
	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-1", TaskID: taskID, ThreadID: thread.ID, InstanceID: "inst-author"}

	mention, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "peer-question-1",
		Kind:           "question",
		Body:           "@author which branch should I rebase onto?",
	})
	require.NoError(t, err)
	require.Len(t, mention.WakeTaskIDs, 1)
	wakeTaskID := mention.WakeTaskIDs[0]

	// Author replies directly, calls update_task(status: "completed"), and then exits cleanly.
	replySequence := mention.Message.Sequence
	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey:  "author-reply-2",
		Kind:            "answer",
		Body:            "Rebase onto main",
		ReplyToSequence: &replySequence,
	})
	require.NoError(t, err)

	completedSummary := "Completed work and answered peer"
	_, err = service.UpdateTask(authorCaller, UpdateTaskInput{
		TaskID:         taskID,
		IdempotencyKey: "author-complete-via-tool",
		Status:         "completed",
		Summary:        &completedSummary,
	})
	require.NoError(t, err)

	output := "done"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &output,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "completed", state.Tasks[taskID].Status)
		assert.Equal(t, "cancelled", state.Tasks[wakeTaskID].Status)
		return nil
	}))
}

func TestCleanedNudgeSourceLease_FollowUpWakePreservesLeaseAndBlocksUnavailable(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Cleaned nudge source lease blocks follow-up"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "codex-cli", Label: "Codex", Binary: "/bin/echo", Available: true,
				AuthMode: "local-account", Models: []string{"gpt-5.4"}, Transports: []string{harness.TransportNative},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4",
			Transport: harness.TransportNative, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.WorkspaceLeases["lease-b"] = protocol.WorkspaceLease{
			ID: "lease-b", ThreadID: thread.ID, TaskID: "task-author-b", RunID: "run-author-b",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-b", "run-author-b"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-b"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		taskID := "task-verify-running"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Busy verify", Instructions: "Verify",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-1", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-1"] = protocol.Run{
			ID: "run-verify-1", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4", Transport: harness.TransportNative,
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Nudge running verifier referencing retained lease-b.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-lease-b-before-clean",
		Kind:           "guidance",
		Body:           "Please inspect lease-b next",
		SourceLeaseID:  "lease-b",
		NudgeTaskIDs:   []string{"task-verify-running"},
	})
	require.NoError(t, err)

	// 2. Lease-b is landed and cleaned BEFORE the verifier run finishes.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		lease := state.WorkspaceLeases["lease-b"]
		lease.Status = "cleaned"
		state.WorkspaceLeases[lease.ID] = lease
		return nil
	})
	require.NoError(t, err)

	// 3. Verifier run completes -> follow-up wake preserves SourceLeaseID "lease-b" and blocks with workspace_lease_unavailable.
	output := "finished prior verify"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-1", Output: &output,
	})
	service.scheduleReadyTasks()

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		var followUp protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == "task-verify-running" {
				followUp = candidate
				break
			}
		}
		require.NotEmpty(t, followUp.ID)
		require.NotNil(t, followUp.Requirements.Workspace)
		assert.Equal(t, "lease-b", followUp.Requirements.Workspace.SourceLeaseID)
		assert.False(t, followUp.Requirements.Workspace.Writable)
		assert.Equal(t, "blocked", followUp.Status)
		assert.Equal(t, protocol.TaskBlockerKindWorkspaceLeaseUnavailable, followUp.BlockerKind)
		assert.Contains(t, followUp.BlockerReason, "lease-b")
		return nil
	}))
}

func TestQueuedVerifierWake_PartialSupersedePreservesUnsupersededLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Partial supersede preserves unsuperseded lease"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.Tasks["task-verifier-busy"] = protocol.Task{
			ID: "task-verifier-busy", ThreadID: thread.ID, Title: "Busy", Instructions: "Busy",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{RunID: "run-v-busy", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText},
			CreatedAt:  nowText, UpdatedAt: nowText,
		}
		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Two mentions (#1 and #2) coalesce into wake A on lease-a.
	postOne, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-1-lease-a",
		Kind:           "guidance",
		Body:           "@verifier inspect first check on lease-a",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Len(t, postOne.WakeTaskIDs, 1)
	wakeTaskA := postOne.WakeTaskIDs[0]

	postTwo, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-2-lease-a",
		Kind:           "guidance",
		Body:           "@verifier inspect second check on lease-a",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Equal(t, []string{wakeTaskA}, postTwo.WakeTaskIDs)

	// 2. #3 supersedes ONLY #1 and switches to lease-b -> unsuperseded #2 MUST keep wake A on lease-a, and #3 gets a separate wake B on lease-b!
	supersedeOne := postOne.Message.Sequence
	postThree, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:           thread.ID,
		IdempotencyKey:     "mention-3-supersedes-1-lease-b",
		Kind:               "guidance",
		Body:               "@verifier inspect updated check on lease-b",
		SourceLeaseID:      "lease-b",
		SupersedesSequence: &supersedeOne,
	})
	require.NoError(t, err)
	require.Len(t, postThree.WakeTaskIDs, 1)
	wakeTaskB := postThree.WakeTaskIDs[0]
	require.NotEqual(t, wakeTaskA, wakeTaskB, "partial supersede must not hijack unsuperseded #2 on lease-a")

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		taskA := state.Tasks[wakeTaskA]
		require.NotNil(t, taskA.Requirements.Workspace)
		assert.Equal(t, "lease-a", taskA.Requirements.Workspace.SourceLeaseID)
		assert.Equal(t, []int64{1, 2}, taskA.Origin.RoomSequences)

		taskB := state.Tasks[wakeTaskB]
		require.NotNil(t, taskB.Requirements.Workspace)
		assert.Equal(t, "lease-b", taskB.Requirements.Workspace.SourceLeaseID)
		assert.Equal(t, []int64{3}, taskB.Origin.RoomSequences)
		return nil
	}))
}

func TestPassiveWakeFalseMessage_DoesNotSpawnFollowUpWakeOnNudgeCompletion(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Passive wake=false excluded from follow-up"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}

		taskID := "task-verify-running"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Busy verify", Instructions: "Verify",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-1", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-1"] = protocol.Run{
			ID: "run-verify-1", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Passive FYI on main with wake: false, @verifier, and sourceLeaseId: lease-b.
	wakeFalse := false
	passivePost, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "passive-lease-b",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@verifier FYI lease-b exists (passive, do not wake)",
		SourceLeaseID:  "lease-b",
		Wake:           &wakeFalse,
	})
	require.NoError(t, err)
	assert.Empty(t, passivePost.WakeTaskIDs)

	// 2. Explicit nudge with sourceLeaseId: lease-a.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-lease-a",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "Verify lease-a after finishing current run",
		SourceLeaseID:  "lease-a",
		NudgeTaskIDs:   []string{"task-verify-running"},
	})
	require.NoError(t, err)

	output := "finished current run"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-1", Output: &output,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		var wakeTasks []protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" {
				wakeTasks = append(wakeTasks, candidate)
			}
		}
		require.Len(t, wakeTasks, 1, "passive wake:false message for lease-b must not create a second follow-up wake")
		require.NotNil(t, wakeTasks[0].Requirements.Workspace)
		assert.Equal(t, "lease-a", wakeTasks[0].Requirements.Workspace.SourceLeaseID)
		assert.Equal(t, []int64{2}, wakeTasks[0].Origin.RoomSequences)
		return nil
	}))
}

func TestVerifierWake_ProjectProfileDefaultBranchDoesNotBlockReleaseAuthorLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Release branch verifier wake with main project profile"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"
	profileID := "proj-main"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.ProjectProfiles[profileID] = protocol.ProjectProfile{
			ID:   profileID,
			Name: "Main Repo Profile",
			Repository: &protocol.ProjectRepository{
				URL:           "https://example.com/cafecito/repo.git",
				DefaultBranch: "main",
			},
			WorkspacePolicy: protocol.ProjectWorkspacePolicy{
				Isolation: protocol.WorkspaceIsolationGitWorktree,
				Cleanup:   protocol.WorkspaceCleanupRetain,
			},
		}
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "codex-cli", Label: "Codex", Binary: "/bin/echo", Available: true,
				AuthMode: "local-account", Models: []string{"gpt-5.4"}, Transports: []string{harness.TransportNative},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				ProjectProfileID: &profileID,
				Workspace:        &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4",
			Transport: harness.TransportNative, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.WorkspaceLeases["lease-release"] = protocol.WorkspaceLease{
			ID: "lease-release", ThreadID: thread.ID, TaskID: "task-author-release", RunID: "run-author-release",
			NodeID: "node-1", ProjectProfileID: profileID, Repository: "https://example.com/cafecito/repo.git",
			Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/release",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-release", "run-author-release"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-release"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	postResult, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-verifier-release-lease",
		Kind:           "guidance",
		Body:           "@verifier inspect the release branch worktree",
		SourceLeaseID:  "lease-release",
	})
	require.NoError(t, err)
	require.Len(t, postResult.WakeTaskIDs, 1)
	wakeTaskID := postResult.WakeTaskIDs[0]

	var workspaceFailure string
	var dispatched protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[wakeTaskID]
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		_, _, workspaceFailure = resolveTaskWorkspaceInState(state, thread.ID, state.Nodes["node-1"], state.RepositoryReports["node-1"], effectiveRequirements)
		if workspaceFailure == "" {
			instance := state.Instances["inst-verifier"]
			allocation := state.Allocations["alloc-verifier"]
			dispatched = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		}
		return nil
	})
	require.NoError(t, err)
	assert.Empty(t, workspaceFailure, "project profile defaultBranch=main must not reject release-based sourceLeaseId")
	require.NotNil(t, dispatched.WorkspaceLease)
	assert.Equal(t, "lease-release", dispatched.WorkspaceLease.SourceLeaseID)
	assert.Equal(t, "refs/heads/release", dispatched.WorkspaceLease.BaseRevision)
	assert.True(t, dispatched.WorkspaceLease.ReadOnly)
	require.NotNil(t, dispatched.Run)
	assert.True(t, dispatched.Run.WorkspaceReadOnly)
}

func TestCoalescedWakePromptHeader_PreservesChannelHintWithinResumeLimit(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Resume prompt header preservation"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-resume-header",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author work",
			Instructions: "Work",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}

	// #1 is a 65,500-byte message on main; #2 is on unsubscribed reviews; #3 is on main.
	postOne, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "huge-main-1",
		Channel:        "main",
		Kind:           "question",
		Body:           "@author " + strings.Repeat("a", 65500),
	})
	require.NoError(t, err)
	require.Len(t, postOne.WakeTaskIDs, 1)
	wakeTaskID := postOne.WakeTaskIDs[0]

	postTwo, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "reviews-2",
		Channel:        "reviews",
		Kind:           "question",
		Body:           "@author please check the review blocker",
	})
	require.NoError(t, err)
	require.Equal(t, []string{wakeTaskID}, postTwo.WakeTaskIDs)

	postThree, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "main-3",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@author additional main context",
	})
	require.NoError(t, err)
	require.Equal(t, []string{wakeTaskID}, postThree.WakeTaskIDs)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[wakeTaskID]
		resumePrefix := protocol.TruncateUTF8Head(wakeTask.Instructions, protocol.SessionResumePromptMaximumBytes)
		assert.Contains(t, resumePrefix, "- #1 (main/question")
		assert.Contains(t, resumePrefix, "- #2 (reviews/question")
		assert.Contains(t, resumePrefix, "- #3 (main/finding")
		assert.Contains(t, resumePrefix, `channel: "reviews"`)
		assert.Equal(t, []int64{1, 2, 3}, wakeTask.Origin.RoomSequences)
		return nil
	}))
}

func TestReleasedResidentNamedCoordinator_EmitsEventAndStallWhenUnattached(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "op-1"}
	thread, _, err := service.CreateThread(operatorCaller, CreateThreadInput{Title: "Unattached released coordinator handle"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	coordinatorHandle := "coordinator"
	peerHandle := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-coord-released"] = protocol.AgentInstance{
			ID: "inst-coord-released", ThreadID: thread.ID, Handle: coordinatorHandle,
			Purpose: &protocol.InstancePurpose{Name: &coordinatorHandle},
			Status:  "released", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: nowText},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerHandle,
			Purpose: &protocol.InstancePurpose{Name: &peerHandle},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}
	_, err = service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "mention-released-coordinator",
		Kind:           "question",
		Body:           "@coordinator need approval to proceed",
	})
	require.NoError(t, err)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		foundEvent := false
		for _, event := range state.ThreadEvents[thread.ID] {
			if event.Type == "room.mention_target_released" && event.InstanceID == "inst-coord-released" {
				foundEvent = true
				assert.Equal(t, "coordinator", event.Detail["handle"])
				break
			}
		}
		assert.True(t, foundEvent, "unattached thread mentioning released @coordinator resident must emit room.mention_target_released")
		return nil
	}))

	peerOutput := "waiting for coordinator"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-peer-1", Output: &peerOutput,
	})

	threadContext, err := service.GetThreadContext(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, threadContext.Stall)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, threadContext.Stall.Kind)
	require.NotEmpty(t, threadContext.Stall.Conditions)
	assert.Equal(t, "coordinator", threadContext.Stall.Conditions[0].Handle)
	assert.Equal(t, "inst-coord-released", threadContext.Stall.Conditions[0].InstanceID)
}

func TestProvisioningSourceLease_WakePreservesLeaseWaitsAndDispatchesWhenActive(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Provisioning source lease wake"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "codex-cli", Label: "Codex", Binary: "/bin/echo", Available: true,
				AuthMode: "local-account", Models: []string{"gpt-5.4"}, Transports: []string{harness.TransportNative},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "codex-cli", Model: "gpt-5.4",
			Transport: harness.TransportNative, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.WorkspaceLeases["lease-prov"] = protocol.WorkspaceLease{
			ID: "lease-prov", ThreadID: thread.ID, TaskID: "task-author", RunID: "run-author",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author", "run-author"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-prov"),
			Status:       "provisioning", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Post mention referencing provisioning lease-prov -> wake preserves SourceLeaseID instead of dropping to allocation root.
	postResult, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-provisioning-lease",
		Kind:           "guidance",
		Body:           "@verifier inspect lease-prov once ready",
		SourceLeaseID:  "lease-prov",
	})
	require.NoError(t, err)
	require.Len(t, postResult.WakeTaskIDs, 1)
	wakeTaskID := postResult.WakeTaskIDs[0]

	// 2. While provisioning, scheduleReadyTasks keeps wake ready (not blocked, not dispatched to allocation root).
	service.scheduleReadyTasks()
	var provisioningFailure string
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[wakeTaskID]
		assert.Equal(t, "ready", wakeTask.Status)
		require.NotNil(t, wakeTask.Requirements.Workspace)
		assert.Equal(t, "lease-prov", wakeTask.Requirements.Workspace.SourceLeaseID)
		assert.False(t, wakeTask.Requirements.Workspace.Writable)
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		_, _, provisioningFailure = resolveTaskWorkspaceInState(state, thread.ID, state.Nodes["node-1"], state.RepositoryReports["node-1"], effectiveRequirements)
		return nil
	}))
	assert.Contains(t, provisioningFailure, "provisioning")

	// 3. Once lease-prov becomes active, workspace resolution succeeds and dispatches onto lease-prov's worktree.
	var activeFailure string
	var dispatched protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		lease := state.WorkspaceLeases["lease-prov"]
		lease.Status = "active"
		state.WorkspaceLeases[lease.ID] = lease

		wakeTask := state.Tasks[wakeTaskID]
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		_, _, activeFailure = resolveTaskWorkspaceInState(state, thread.ID, state.Nodes["node-1"], state.RepositoryReports["node-1"], effectiveRequirements)
		if activeFailure == "" {
			instance := state.Instances["inst-verifier"]
			allocation := state.Allocations["alloc-verifier"]
			dispatched = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		}
		return nil
	})
	require.NoError(t, err)
	assert.Empty(t, activeFailure)
	require.NotNil(t, dispatched.WorkspaceLease)
	assert.Equal(t, "lease-prov", dispatched.WorkspaceLease.SourceLeaseID)
	assert.True(t, dispatched.WorkspaceLease.ReadOnly)
}

func TestAnsweredMention_NotResurrectedByFollowUpCollectorOnUnrelatedNudge(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Answered mention not resurrected"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}

		taskID := "task-verify-running"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Busy verify", Instructions: "Verify",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-1", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-1"] = protocol.Run{
			ID: "run-verify-1", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	verifierCaller := CallerIdentity{Kind: "run", RunID: "run-verify-1", TaskID: "task-verify-running", ThreadID: thread.ID, InstanceID: "inst-verifier"}

	// 1. Mention #1 (@verifier, lease-a) queues wake A.
	mentionOne, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-1-lease-a",
		Kind:           "question",
		Body:           "@verifier quick check on lease-a",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Len(t, mentionOne.WakeTaskIDs, 1)
	wakeTaskA := mentionOne.WakeTaskIDs[0]

	// 2. Verifier replies #2 (replyToSequence: 1) WITHOUT calling read_room.
	replyOne := mentionOne.Message.Sequence
	_, err = service.PostRoomMessage(verifierCaller, PostRoomMessageInput{
		IdempotencyKey:  "reply-2-to-1",
		Kind:            "answer",
		Body:            "Already checked lease-a and it looks good",
		ReplyToSequence: &replyOne,
	})
	require.NoError(t, err)

	// 3. Coordinator sends explicit nudge #3 with lease-b.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-3-lease-b",
		Kind:           "guidance",
		Body:           "Please inspect lease-b next",
		SourceLeaseID:  "lease-b",
		NudgeTaskIDs:   []string{"task-verify-running"},
	})
	require.NoError(t, err)

	// 4. Verifier finishes -> wake A for #1 is cancelled, and ONLY ONE ready follow-up wake for #3 (lease-b) exists!
	output := "done"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-1", Output: &output,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, "cancelled", state.Tasks[wakeTaskA].Status)
		var readyWakes []protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Status == "ready" {
				readyWakes = append(readyWakes, candidate)
			}
		}
		require.Len(t, readyWakes, 1, "answered #1 must not be resurrected alongside nudge #3")
		require.NotNil(t, readyWakes[0].Requirements.Workspace)
		assert.Equal(t, "lease-b", readyWakes[0].Requirements.Workspace.SourceLeaseID)
		assert.Equal(t, []int64{3}, readyWakes[0].Origin.RoomSequences)
		return nil
	}))
}

func TestSameWorktreeVerifierFollowUp_ResumesIdleACPSessionBinding(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Same worktree verifier resumes ACP session"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	worktreePathA := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-a")
	worktreePathB := protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-b")
	nowText := service.nowUTC()
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.SessionBindings["binding-verifier-a"] = protocol.HarnessSessionBinding{
			ID:                "binding-verifier-a",
			ThreadID:          thread.ID,
			InstanceID:        "inst-verifier",
			AllocationID:      "alloc-verifier",
			NodeID:            "node-1",
			HarnessID:         "claude-cli",
			Transport:         protocol.TransportACP,
			Workspace:         worktreePathA,
			ProviderSessionID: "acp-verifier-sess-a",
			Status:            "idle",
			CreatedByRunID:    "run-verifier-prev",
			LastRunID:         "run-verifier-prev",
			CreatedAt:         nowText,
			UpdatedAt:         nowText,
		}

		state.WorkspaceLeases["lease-a"] = protocol.WorkspaceLease{
			ID: "lease-a", ThreadID: thread.ID, TaskID: "task-author-a", RunID: "run-author-a",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-a", "run-author-a"),
			WorktreePath: worktreePathA,
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-b"] = protocol.WorkspaceLease{
			ID: "lease-b", ThreadID: thread.ID, TaskID: "task-author-b", RunID: "run-author-b",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-b", "run-author-b"),
			WorktreePath: worktreePathB,
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Wake on same worktree (lease-a) MUST resume binding-verifier-a.
	postA, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-same-lease-a",
		Kind:           "guidance",
		Body:           "@verifier re-check lease-a after follow-up",
		SourceLeaseID:  "lease-a",
	})
	require.NoError(t, err)
	require.Len(t, postA.WakeTaskIDs, 1)

	var dispatchA protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[postA.WakeTaskIDs[0]]
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		instance := state.Instances["inst-verifier"]
		allocation := state.Allocations["alloc-verifier"]
		dispatchA = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, dispatchA.SessionBinding, "same-worktree read-only verifier wake must resume idle ACP session binding")
	assert.Equal(t, "binding-verifier-a", dispatchA.SessionBinding.ID)
	assert.Equal(t, "acp-verifier-sess-a", dispatchA.SessionBinding.ProviderSessionID)
	require.NotNil(t, dispatchA.WorkspaceLease)
	assert.True(t, dispatchA.WorkspaceLease.ReadOnly)
	assert.Equal(t, worktreePathA, dispatchA.Run.Workspace)

	// 2. Wake on a DIFFERENT worktree (lease-b) MUST NOT resume binding-verifier-a.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		instance := state.Instances["inst-verifier"]
		instance.Status = "idle"
		state.Instances[instance.ID] = instance
		return nil
	})
	require.NoError(t, err)

	postB, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-different-lease-b",
		Kind:           "guidance",
		Body:           "@verifier inspect different lease-b",
		SourceLeaseID:  "lease-b",
	})
	require.NoError(t, err)
	require.Len(t, postB.WakeTaskIDs, 1)

	var dispatchB protocol.MasterControlMessage
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[postB.WakeTaskIDs[0]]
		effectiveRequirements := mergeProjectProfileRequirements(state, wakeTask.Requirements)
		instance := state.Instances["inst-verifier"]
		allocation := state.Allocations["alloc-verifier"]
		dispatchB = service.assignTaskToResident(state, &wakeTask, &instance, &allocation, effectiveRequirements, service.nowUTC())
		return nil
	})
	require.NoError(t, err)
	assert.Nil(t, dispatchB.SessionBinding, "different worktree lease-b must start a fresh session")
	require.NotNil(t, dispatchB.WorkspaceLease)
	assert.True(t, dispatchB.WorkspaceLease.ReadOnly)
	assert.Equal(t, worktreePathB, dispatchB.Run.Workspace)
}

func TestUnreadFollowUpCollector_IgnoresUnrelatedMainMentionForOtherVerifier(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Ignore other verifier main mention"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierAName := "verifier-a"
	verifierBName := "verifier-b"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierA := protocol.AgentInstance{
			ID: "inst-verifier-a", ThreadID: thread.ID, Handle: verifierAName,
			Purpose: &protocol.InstancePurpose{Name: &verifierAName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		allocationA := protocol.InstanceAllocation{
			ID: "alloc-verifier-a", InstanceID: "inst-verifier-a", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierB := protocol.AgentInstance{
			ID: "inst-verifier-b", ThreadID: thread.ID, Handle: verifierBName,
			Purpose: &protocol.InstancePurpose{Name: &verifierBName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		allocationB := protocol.InstanceAllocation{
			ID: "alloc-verifier-b", InstanceID: "inst-verifier-b", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierA.ID] = verifierA
		state.Allocations[allocationA.ID] = allocationA
		service.ensureInstanceMailboxInState(state, verifierA, allocationA, nowText)
		state.Instances[verifierB.ID] = verifierB
		state.Allocations[allocationB.ID] = allocationB
		service.ensureInstanceMailboxInState(state, verifierB, allocationB, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}

		taskAID := "task-verifier-a-running"
		attempt := 1
		state.Tasks[taskAID] = protocol.Task{
			ID: taskAID, ThreadID: thread.ID, Title: "Verifier A work", Instructions: "Verify A",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier-a",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verifier-a-1", InstanceID: "inst-verifier-a", AllocationID: "alloc-verifier-a", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verifier-a-1"] = protocol.Run{
			ID: "run-verifier-a-1", ThreadID: thread.ID, InstanceID: "inst-verifier-a", AllocationID: "alloc-verifier-a",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskAID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Unrelated main-channel message mentions @verifier-b with lease-b.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-verifier-b",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "@verifier-b please inspect lease-b",
		SourceLeaseID:  "lease-b",
	})
	require.NoError(t, err)

	// 2. Explicit nudge targets verifier-a's running task with lease-a.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-verifier-a",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "Please re-check lease-a",
		SourceLeaseID:  "lease-a",
		NudgeTaskIDs:   []string{"task-verifier-a-running"},
	})
	require.NoError(t, err)

	output := "done"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verifier-a-1", Output: &output,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		var verifierAWakes []protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.PlacementInstanceID == "inst-verifier-a" {
				verifierAWakes = append(verifierAWakes, candidate)
			}
		}
		require.Len(t, verifierAWakes, 1, "verifier-a must only get one follow-up wake for lease-a, not verifier-b's lease-b")
		require.NotNil(t, verifierAWakes[0].Requirements.Workspace)
		assert.Equal(t, "lease-a", verifierAWakes[0].Requirements.Workspace.SourceLeaseID)
		assert.Equal(t, []int64{2}, verifierAWakes[0].Origin.RoomSequences)
		return nil
	}))
}

func TestAuthorNudgeWithoutSourceLease_InfersAuthorWorktreeOverVerifierPreviousLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Author nudge infers new worktree lease"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	authorName := "author"
	verifierName := "verifier"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		authorInstance := protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: true},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		authorAllocation := protocol.InstanceAllocation{
			ID: "alloc-author", InstanceID: "inst-author", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[authorInstance.ID] = authorInstance
		state.Allocations[authorAllocation.ID] = authorAllocation
		service.ensureInstanceMailboxInState(state, authorInstance, authorAllocation, nowText)
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		state.WorkspaceLeases["lease-old"] = protocol.WorkspaceLease{
			ID: "lease-old", ThreadID: thread.ID, TaskID: "task-old", RunID: "run-old",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-old", "run-old"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-old"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.WorkspaceLeases["lease-new"] = protocol.WorkspaceLease{
			ID: "lease-new", ThreadID: thread.ID, TaskID: "task-author-new", RunID: "run-author-new",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-new", "run-author-new"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-new"),
			Status:       "active", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
		}

		authorLeaseID := "lease-new"
		authorTaskID := "task-author-new"
		verifierTaskID := "task-verifier-old"
		attempt := 1
		state.Tasks[authorTaskID] = protocol.Task{
			ID: authorTaskID, ThreadID: thread.ID, Title: "Author new feature", Instructions: "Author",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-author",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-author-new", InstanceID: "inst-author", AllocationID: "alloc-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-author-new"] = protocol.Run{
			ID: "run-author-new", ThreadID: thread.ID, InstanceID: "inst-author", AllocationID: "alloc-author",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &authorTaskID, Attempt: &attempt, WorkspaceLeaseID: &authorLeaseID, CreatedAt: nowText,
		}
		state.Tasks[verifierTaskID] = protocol.Task{
			ID: verifierTaskID, ThreadID: thread.ID, Title: "Verify old worktree", Instructions: "Verify old",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Requirements: protocol.ExecutionRequirements{
				Workspace: &protocol.WorkspaceRequirements{SourceLeaseID: "lease-old", Writable: false},
			},
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verifier-old", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verifier-old"] = protocol.Run{
			ID: "run-verifier-old", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &verifierTaskID, Attempt: &attempt, WorkspaceReadOnly: true, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Author running on lease-new posts @verifier + nudgeTaskIds WITHOUT explicit sourceLeaseId.
	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-new", TaskID: "task-author-new", ThreadID: thread.ID, InstanceID: "inst-author"}
	_, err = service.PostRoomMessage(authorCaller, PostRoomMessageInput{
		IdempotencyKey: "author-nudge-new-lease",
		Kind:           "finding",
		Body:           "@verifier ready for review on my updated branch",
		NudgeTaskIDs:   []string{"task-verifier-old"},
	})
	require.NoError(t, err)

	verifierOutput := "finished old verification"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verifier-old", Output: &verifierOutput,
	})

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		var followUp protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.Origin.TaskID == "task-verifier-old" {
				followUp = candidate
				break
			}
		}
		require.NotEmpty(t, followUp.ID)
		require.NotNil(t, followUp.Requirements.Workspace)
		assert.Equal(t, "lease-new", followUp.Requirements.Workspace.SourceLeaseID,
			"author nudge omitting sourceLeaseId must infer author's lease-new instead of verifier's lease-old")
		assert.False(t, followUp.Requirements.Workspace.Writable)
		return nil
	}))
}

func TestUnreadFollowUpCollector_DoesNotFallbackToOtherVerifierAfterAnsweringOwnNudge(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "No fallback to other verifier after answering own nudge"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierAName := "verifier-a"
	verifierBName := "verifier-b"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierA := protocol.AgentInstance{
			ID: "inst-verifier-a", ThreadID: thread.ID, Handle: verifierAName,
			Purpose: &protocol.InstancePurpose{Name: &verifierAName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		allocationA := protocol.InstanceAllocation{
			ID: "alloc-verifier-a", InstanceID: "inst-verifier-a", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierB := protocol.AgentInstance{
			ID: "inst-verifier-b", ThreadID: thread.ID, Handle: verifierBName,
			Purpose: &protocol.InstancePurpose{Name: &verifierBName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		allocationB := protocol.InstanceAllocation{
			ID: "alloc-verifier-b", InstanceID: "inst-verifier-b", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierA.ID] = verifierA
		state.Allocations[allocationA.ID] = allocationA
		service.ensureInstanceMailboxInState(state, verifierA, allocationA, nowText)
		state.Instances[verifierB.ID] = verifierB
		state.Allocations[allocationB.ID] = allocationB
		service.ensureInstanceMailboxInState(state, verifierB, allocationB, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}

		taskAID := "task-verifier-a-running"
		attempt := 1
		state.Tasks[taskAID] = protocol.Task{
			ID: taskAID, ThreadID: thread.ID, Title: "Verifier A work", Instructions: "Verify A",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier-a",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verifier-a-1", InstanceID: "inst-verifier-a", AllocationID: "alloc-verifier-a", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verifier-a-1"] = protocol.Run{
			ID: "run-verifier-a-1", ThreadID: thread.ID, InstanceID: "inst-verifier-a", AllocationID: "alloc-verifier-a",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskAID, Attempt: &attempt, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. #1 mentions @verifier-b with lease-b.
	_, err = service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-b-1",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "@verifier-b inspect lease-b",
		SourceLeaseID:  "lease-b",
	})
	require.NoError(t, err)

	// 2. #2 nudges @verifier-a with lease-a.
	nudgeTwo, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "nudge-a-2",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "Please inspect lease-a",
		SourceLeaseID:  "lease-a",
		NudgeTaskIDs:   []string{"task-verifier-a-running"},
	})
	require.NoError(t, err)

	// 3. @verifier-a reads #2 with afterSequence: 1 (leaving task LastReadRoomSequence=0 because #1 was skipped), replies to #2, and completes.
	verifierACaller := CallerIdentity{Kind: "run", RunID: "run-verifier-a-1", TaskID: "task-verifier-a-running", ThreadID: thread.ID, InstanceID: "inst-verifier-a"}
	_, err = service.ReadRoom(verifierACaller, ReadRoomInput{AfterSequence: 1})
	require.NoError(t, err)

	replyTwo := nudgeTwo.Message.Sequence
	_, err = service.PostRoomMessage(verifierACaller, PostRoomMessageInput{
		IdempotencyKey:  "verifier-a-reply-3",
		Kind:            "answer",
		Body:            "Inspected lease-a, all green",
		ReplyToSequence: &replyTwo,
	})
	require.NoError(t, err)

	output := "done"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verifier-a-1", Output: &output,
	})

	// ZERO follow-up wakes should be created for verifier-a (must NOT fall back to #1 for verifier-b!).
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		var verifierAWakes []protocol.Task
		for _, candidate := range state.Tasks {
			if candidate.Origin.Kind == "room-wake" && candidate.PlacementInstanceID == "inst-verifier-a" {
				verifierAWakes = append(verifierAWakes, candidate)
			}
		}
		assert.Empty(t, verifierAWakes, "verifier-a answered #2 and must not receive a fallback wake for verifier-b's #1")
		return nil
	}))
}

func TestLatestWorktreeLease_RFC3339NanoSubsecondWinsOverWholeSecond(t *testing.T) {
	state := &store.State{
		Tasks: map[string]protocol.Task{
			"task-1": {ID: "task-1", ThreadID: "thread-1", PlacementInstanceID: "inst-author"},
			"task-2": {ID: "task-2", ThreadID: "thread-1", PlacementInstanceID: "inst-author"},
		},
		WorkspaceLeases: map[string]protocol.WorkspaceLease{
			"lease-whole": {
				ID: "lease-whole", ThreadID: "thread-1", TaskID: "task-1", RunID: "run-1",
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Status: "retained",
				CreatedAt: "2026-12-03T15:44:36Z", UpdatedAt: "2026-12-03T15:44:36Z",
			},
			"lease-subsecond": {
				ID: "lease-subsecond", ThreadID: "thread-1", TaskID: "task-2", RunID: "run-2",
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Status: "retained",
				CreatedAt: "2026-12-03T15:44:36.5Z", UpdatedAt: "2026-12-03T15:44:36.5Z",
			},
		},
	}

	latest, found := latestWorktreeLeaseForInstanceInState(state, "thread-1", "inst-author", true)
	require.True(t, found)
	assert.Equal(t, "lease-subsecond", latest.ID, "2026-12-03T15:44:36.5Z is chronologically after 2026-12-03T15:44:36Z")
}

func TestDeliveredMention_DoesNotTriggerFalseMentionTargetReleasedStallAfterVerifierExpires(t *testing.T) {
	currentTime := time.Date(2026, 12, 3, 20, 0, 0, 0, time.UTC)
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
		Now:   func() time.Time { return currentTime },
	})
	require.NoError(t, err)
	defer service.Close()

	operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "op-1"}
	thread, _, err := service.CreateThread(operatorCaller, CreateThreadInput{Title: "Delivered mention does not false-stall after expiry"})
	require.NoError(t, err)

	nowText := currentTime.Format(time.RFC3339Nano)
	verifierName := "verifier"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-verifier"] = protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Status:  "idle", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		state.Allocations["alloc-verifier"] = protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: t.TempDir(), Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 600, ExpiresAt: extendLeaseTimestamp(nowText, 600)},
		}
		service.ensureInstanceMailboxInState(state, state.Instances["inst-verifier"], state.Allocations["alloc-verifier"], nowText)
		return nil
	})
	require.NoError(t, err)

	// 1. Mention wakes LIVE idle @verifier cleanly (ReleasedMentionHandles must be empty).
	posted, err := service.PostRoomMessage(operatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-live-verifier",
		Kind:           "guidance",
		Body:           "@verifier please run final verification",
	})
	require.NoError(t, err)
	require.Len(t, posted.WakeTaskIDs, 1)
	assert.Empty(t, posted.Message.ReleasedMentionHandles)
	wakeTaskID := posted.WakeTaskIDs[0]

	// 2. Verifier completes wake task and posts a standalone result (no replyToSequence), then later expires and becomes released.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		wakeTask := state.Tasks[wakeTaskID]
		wakeTask.Status = "completed"
		wakeTask.FinishedAt = nowText
		state.Tasks[wakeTaskID] = wakeTask

		state.Runs["run-verifier-1"] = protocol.Run{
			ID: "run-verifier-1", ThreadID: thread.ID, InstanceID: "inst-verifier", NodeID: "node-1",
			Status: "completed", TaskID: &wakeTaskID, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	verifierCaller := CallerIdentity{Kind: "run", RunID: "run-verifier-1", TaskID: wakeTaskID, ThreadID: thread.ID, InstanceID: "inst-verifier"}
	_, err = service.PostRoomMessage(verifierCaller, PostRoomMessageInput{
		IdempotencyKey: "verifier-standalone-result",
		Kind:           "finding",
		Body:           "All tests passed",
	})
	require.NoError(t, err)

	// Verifier's idle lease later expires and transitions to released.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		verifier := state.Instances["inst-verifier"]
		verifier.Status = "released"
		verifier.UpdatedAt = currentTime.Add(15 * time.Minute).Format(time.RFC3339Nano)
		state.Instances[verifier.ID] = verifier
		return nil
	})
	require.NoError(t, err)

	report, _, err := service.CheckThreadStall(thread.ID)
	require.NoError(t, err)
	if report != nil {
		assert.NotEqual(t, protocol.StallKindMentionTargetReleased, report.Kind,
			"a delivered mention to a live verifier must not become a false mention_target_released stall when the verifier later expires")
		for _, condition := range report.Conditions {
			assert.NotEqual(t, protocol.StallKindMentionTargetReleased, condition.Kind)
		}
	}
}

func TestAuthorRoomWake_IgnoresNewerTemporaryWorktreeAndReattachesRetainedLease(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Author wake ignores temporary worktree"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	olderTimestamp := "2026-12-03T15:00:00Z"
	newerTimestamp := "2026-12-03T15:05:00Z"
	authorName := "author"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: newerTimestamp, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		authorInstance := protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: true},
			},
			Status: "busy", CreatedAt: olderTimestamp, UpdatedAt: newerTimestamp,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(newerTimestamp, 1800)},
		}
		authorAllocation := protocol.InstanceAllocation{
			ID: "alloc-author", InstanceID: "inst-author", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: olderTimestamp, UpdatedAt: newerTimestamp,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(newerTimestamp, 1800)},
		}
		state.Instances[authorInstance.ID] = authorInstance
		state.Allocations[authorAllocation.ID] = authorAllocation
		service.ensureInstanceMailboxInState(state, authorInstance, authorAllocation, newerTimestamp)

		state.Tasks["task-author-retained"] = protocol.Task{
			ID: "task-author-retained", ThreadID: thread.ID, Title: "Main feature", Instructions: "Feature",
			Status: "completed", PlacementInstanceID: "inst-author", CreatedAt: olderTimestamp, UpdatedAt: olderTimestamp,
		}
		state.Tasks["task-author-temp"] = protocol.Task{
			ID: "task-author-temp", ThreadID: thread.ID, Title: "Temporary check", Instructions: "Temp check",
			Status: "running", AttemptCount: 1, PlacementInstanceID: "inst-author",
			Assignment: &protocol.TaskAssignment{
				RunID: "run-author-temp", InstanceID: "inst-author", AllocationID: "alloc-author", NodeID: "node-1", Attempt: 1, AssignedAt: newerTimestamp,
			},
			CreatedAt: newerTimestamp, UpdatedAt: newerTimestamp,
		}
		state.WorkspaceLeases["lease-retained"] = protocol.WorkspaceLease{
			ID: "lease-retained", ThreadID: thread.ID, TaskID: "task-author-retained", RunID: "run-author-retained",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-retained", "run-author-retained"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-retained"),
			Status:       "retained", RetentionReason: "policy", CreatedAt: olderTimestamp, UpdatedAt: olderTimestamp,
		}
		state.WorkspaceLeases["lease-temp"] = protocol.WorkspaceLease{
			ID: "lease-temp", ThreadID: thread.ID, TaskID: "task-author-temp", RunID: "run-author-temp",
			NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupWhenUnchanged,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-author-temp", "run-author-temp"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-temp"),
			Status:       "active", CreatedAt: newerTimestamp, UpdatedAt: newerTimestamp,
		}
		return nil
	})
	require.NoError(t, err)

	posted, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "wake-author-retained-not-temp",
		Kind:           "guidance",
		Body:           "@author apply review comment on your feature branch",
	})
	require.NoError(t, err)
	require.Len(t, posted.WakeTaskIDs, 1)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[posted.WakeTaskIDs[0]]
		assert.Equal(t, "lease-retained", wakeTask.RetainedLeaseID,
			"room wake must re-attach the author's retained worktree, not a newer temporary cleanup:when-unchanged worktree")
		return nil
	}))
}

func TestReleasedMention_PostingCoordinatorOwnMailboxDoesNotSuppressDetection(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Self mailbox does not suppress released mention"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	verifierName := "verifier"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Attachments["att-1"] = protocol.ThreadAttachment{
			ID: "att-1", ThreadID: thread.ID, ClientID: "coord-1", SessionID: "sess-1",
			Status: "active", LastHeartbeatAt: nowText, CreatedAt: nowText, UpdatedAt: nowText,
		}
		// Coordinator's own MCP session mailbox has handle "verifier-2", which matches base handle "verifier".
		state.Mailboxes["mb-coord-self"] = protocol.AgentMailbox{
			ID: "mb-coord-self", Address: "verifier-2@local", Handle: "verifier-2", Host: "local",
			Kind: "mcp-session", Status: "online", ClientID: "coord-1", SessionID: "sess-1",
			CreatedAt: nowText, UpdatedAt: nowText, LastSeenAt: nowText,
		}
		state.Instances["inst-verifier-released"] = protocol.AgentInstance{
			ID: "inst-verifier-released", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Status:  "released", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: nowText},
		}
		return nil
	})
	require.NoError(t, err)

	posted, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "coord-mentions-released-verifier",
		Kind:           "guidance",
		Body:           "@verifier please verify this branch",
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"verifier"}, posted.Message.ReleasedMentionHandles)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		foundEvent := false
		for _, event := range state.ThreadEvents[thread.ID] {
			if event.Type == "room.mention_target_released" && event.InstanceID == "inst-verifier-released" {
				foundEvent = true
				assert.Equal(t, "verifier", event.Detail["handle"])
				break
			}
		}
		assert.True(t, foundEvent, "posting session's own verifier-2 mailbox must not suppress room.mention_target_released")
		return nil
	}))

	report, _, err := service.CheckThreadStall(thread.ID)
	require.NoError(t, err)
	require.NotNil(t, report)
	assert.Equal(t, protocol.StallKindMentionTargetReleased, report.Kind)
	require.NotEmpty(t, report.Conditions)
	assert.Equal(t, "verifier", report.Conditions[0].Handle)
	assert.Equal(t, "inst-verifier-released", report.Conditions[0].InstanceID)
}

func TestLegacyWakeFallback_IgnoresQuotedRoomHeadersInInstructions(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Legacy wake ignores quoted headers"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	authorName := "author"
	legacyWakeID := "task-legacy-wake-11"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Tasks["task-running"] = protocol.Task{
			ID: "task-running", ThreadID: thread.ID, Title: "Busy", Instructions: "Busy",
			Status: "running", AttemptCount: 1, PlacementInstanceID: "inst-author", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.RoomHeads[thread.ID] = protocol.ThreadRoomHead{ThreadID: thread.ID, HeadSequence: 11, CreatedAt: nowText, UpdatedAt: nowText}
		roomMessages := make([]protocol.RoomMessage, 0, 11)
		for sequence := int64(1); sequence <= 10; sequence++ {
			roomMessages = append(roomMessages, protocol.RoomMessage{
				Sequence: sequence, ID: fmt.Sprintf("rm-%d", sequence), ThreadID: thread.ID, CreatedAt: nowText,
				Author: protocol.RoomAuthor{Kind: "orchestrator"}, Kind: "finding", Channel: "main",
				Body: fmt.Sprintf("Unrelated earlier message #%d", sequence),
			})
		}
		roomMessages = append(roomMessages, protocol.RoomMessage{
			Sequence: 11, ID: "rm-11", ThreadID: thread.ID, CreatedAt: nowText,
			Author: protocol.RoomAuthor{Kind: "orchestrator"}, Kind: "question", Channel: "main",
			Body: "@author quoting earlier block:\n--- Room #10 ---\nplease see #11",
		})
		state.RoomMessages[thread.ID] = roomMessages
		// Pre-upgrade queued wake: Origin.RoomSequences is nil, SubmissionID is room-seq-11, and Instructions quotes "--- Room #10 ---".
		state.Tasks[legacyWakeID] = protocol.Task{
			ID: legacyWakeID, ThreadID: thread.ID,
			Origin: protocol.TaskOrigin{
				Kind:         "room-wake",
				SubmissionID: "room-seq-11",
			},
			Title:               "Room #11",
			Instructions:        "You were woken on room #11.\n\n--- Room #11 ---\n@author quoting earlier block:\n--- Room #10 ---\nplease see #11\n",
			Status:              "ready",
			AttemptCount:        0,
			MaxAttempts:         3,
			PlacementInstanceID: "inst-author",
			PreferredInstanceID: "inst-author",
			CreatedAt:           nowText,
			UpdatedAt:           nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Coalesce #12 into legacy wake #11 -> RoomSequences MUST be [11, 12], NOT [10, 11, 12]!
	postedTwelve, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-12",
		Kind:           "question",
		Body:           "@author follow-up #12",
	})
	require.NoError(t, err)
	require.Equal(t, []string{legacyWakeID}, postedTwelve.WakeTaskIDs)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[legacyWakeID]
		assert.Equal(t, []int64{11, 12}, wakeTask.Origin.RoomSequences,
			"legacy wake fallback must use SubmissionID only and ignore quoted --- Room #10 --- in instructions")
		assert.NotContains(t, wakeTask.Instructions, "- #10 (")
		return nil
	}))
}

func TestBusyRunCompletion_CancelsMainWakeReadViaReadRoomWithoutReply(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Main mention read cancels queued wake"})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(coordinatorCaller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "sub-read-cancels-wake",
		Tasks: []SubmittedTaskSpec{{
			ClientTaskID: "author-work",
			Title:        "Author work",
			Instructions: "Work",
		}},
	})
	require.NoError(t, err)
	taskID := submitted.ClientTaskMap["author-work"]

	nowText := service.nowUTC()
	authorName := "author"
	peerName := "peer"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances["inst-peer"] = protocol.AgentInstance{
			ID: "inst-peer", ThreadID: thread.ID, Handle: peerName,
			Purpose: &protocol.InstancePurpose{Name: &peerName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		attempt := 1
		task := state.Tasks[taskID]
		task.Status = "running"
		task.AttemptCount = 1
		task.PlacementInstanceID = "inst-author"
		task.Assignment = &protocol.TaskAssignment{
			RunID: "run-author-1", InstanceID: "inst-author", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
		}
		state.Tasks[taskID] = task
		state.Runs["run-author-1"] = protocol.Run{
			ID: "run-author-1", ThreadID: thread.ID, InstanceID: "inst-author", NodeID: "node-1",
			Status: "running", TaskID: &taskID, Attempt: &attempt, CreatedAt: nowText,
		}
		state.Runs["run-peer-1"] = protocol.Run{
			ID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer", NodeID: "node-1",
			Status: "running", CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	peerCaller := CallerIdentity{Kind: "run", RunID: "run-peer-1", ThreadID: thread.ID, InstanceID: "inst-peer"}
	authorCaller := CallerIdentity{Kind: "run", RunID: "run-author-1", TaskID: taskID, ThreadID: thread.ID, InstanceID: "inst-author"}

	// 1. Sibling mentions busy @author on subscribed main channel (#1).
	mention, err := service.PostRoomMessage(peerCaller, PostRoomMessageInput{
		IdempotencyKey: "main-mention-1",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "@author please also include unit test for edge case X",
	})
	require.NoError(t, err)
	require.Len(t, mention.WakeTaskIDs, 1)
	wakeTaskID := mention.WakeTaskIDs[0]

	// 2. Busy @author calls ReadRoom (receiving #1 in result.Messages) and completes WITHOUT posting a reply.
	readResult, err := service.ReadRoom(authorCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, readResult.Messages, 1)
	assert.Equal(t, int64(1), readResult.Messages[0].Sequence)

	output := "included edge case X unit test and finished"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-author-1", Output: &output,
	})

	// Queued wake for #1 MUST be cancelled because #1 was actually delivered to run-author-1 via read_room.
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, []int64{1}, state.Runs["run-author-1"].DeliveredRoomSequences)
		assert.Equal(t, "cancelled", state.Tasks[wakeTaskID].Status)
		return nil
	}))
}

func TestLegacyCoalescedWake_PreservesPreUpgradeEmbeddedMessagesWhenCoalescing(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Legacy coalesced wake preserves pre-upgrade body"})
	require.NoError(t, err)

	nowText := service.nowUTC()
	authorName := "author"
	legacyWakeID := "task-legacy-coalesced-11"
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Instances["inst-author"] = protocol.AgentInstance{
			ID: "inst-author", ThreadID: thread.ID, Handle: authorName,
			Purpose: &protocol.InstancePurpose{Name: &authorName},
			Status:  "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Tasks["task-running"] = protocol.Task{
			ID: "task-running", ThreadID: thread.ID, Title: "Busy", Instructions: "Busy",
			Status: "running", AttemptCount: 1, PlacementInstanceID: "inst-author", CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.RoomHeads[thread.ID] = protocol.ThreadRoomHead{ThreadID: thread.ID, HeadSequence: 12, CreatedAt: nowText, UpdatedAt: nowText}
		roomMessages := make([]protocol.RoomMessage, 0, 12)
		for sequence := int64(1); sequence <= 10; sequence++ {
			roomMessages = append(roomMessages, protocol.RoomMessage{
				Sequence: sequence, ID: fmt.Sprintf("rm-%d", sequence), ThreadID: thread.ID, CreatedAt: nowText,
				Author: protocol.RoomAuthor{Kind: "orchestrator"}, Kind: "finding", Channel: "main",
				Body: fmt.Sprintf("Earlier message #%d", sequence),
			})
		}
		roomMessages = append(roomMessages,
			protocol.RoomMessage{
				Sequence: 11, ID: "rm-11", ThreadID: thread.ID, CreatedAt: nowText,
				Author: protocol.RoomAuthor{Kind: "orchestrator"}, Kind: "question", Channel: "main",
				Body: "@author first legacy message #11",
			},
			protocol.RoomMessage{
				Sequence: 12, ID: "rm-12", ThreadID: thread.ID, CreatedAt: nowText,
				Author: protocol.RoomAuthor{Kind: "orchestrator"}, Kind: "question", Channel: "reviews",
				Body: "@author pre-upgrade coalesced reviews message #12",
			},
		)
		state.RoomMessages[thread.ID] = roomMessages
		// Pre-upgrade queued wake whose Instructions already contain BOTH #11 and #12 on reviews.
		state.Tasks[legacyWakeID] = protocol.Task{
			ID: legacyWakeID, ThreadID: thread.ID,
			Origin: protocol.TaskOrigin{
				Kind:         "room-wake",
				SubmissionID: "room-seq-11",
			},
			Title: "Room messages through #12",
			Instructions: "You were woken on room #11.\n\n--- Room #11 ---\nChannel: main\n\n@author first legacy message #11\n\n" +
				"--- Room #12 ---\nChannel: reviews\n\n@author pre-upgrade coalesced reviews message #12\n",
			Status:              "ready",
			AttemptCount:        0,
			MaxAttempts:         3,
			PlacementInstanceID: "inst-author",
			PreferredInstanceID: "inst-author",
			CreatedAt:           nowText,
			UpdatedAt:           nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// Coalesce #13 and then #14 on main -> Instructions MUST preserve #12 and reviews across both coalesces!
	postThirteen, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-13",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@author new message #13",
	})
	require.NoError(t, err)
	require.Equal(t, []string{legacyWakeID}, postThirteen.WakeTaskIDs)

	postFourteen, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-14",
		Channel:        "main",
		Kind:           "finding",
		Body:           "@author second new message #14",
	})
	require.NoError(t, err)
	require.Equal(t, []string{legacyWakeID}, postFourteen.WakeTaskIDs)

	require.NoError(t, openedStore.Read(func(state *store.State) error {
		wakeTask := state.Tasks[legacyWakeID]
		assert.Contains(t, wakeTask.Instructions, "--- Room #12 ---")
		assert.Contains(t, wakeTask.Instructions, "Channel: reviews")
		assert.Contains(t, wakeTask.Instructions, "pre-upgrade coalesced reviews message #12")
		assert.Contains(t, wakeTask.Instructions, "--- Room #13 ---")
		assert.Contains(t, wakeTask.Instructions, "--- Room #14 ---")
		return nil
	}))
}

func TestDeliveredReadRoom_DoesNotCancelDifferentLeaseOrLegacyWake(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	coordinatorCaller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1", SessionID: "sess-1"}
	thread, _, err := service.CreateThread(coordinatorCaller, CreateThreadInput{Title: "Delivered read preserves different-lease and legacy wakes"})
	require.NoError(t, err)

	workspaceRoot := t.TempDir()
	checkoutPath := filepath.Join(workspaceRoot, "repo")
	nowText := service.nowUTC()
	verifierName := "verifier"
	inspectorLeaseAID := "lease-inspect-a"
	legacyWakeID := "task-legacy-unstructured-wake"

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["node-1"] = protocol.ComputeNode{
			ID: "node-1", Name: "node-1", Kind: "local", Platform: "darwin-arm64",
			Status: "online", LastSeen: nowText, Concurrency: 4, WorkspaceRoots: []string{workspaceRoot}, Version: "1.0.0",
			Harnesses: []protocol.HarnessProfile{{
				ID: "claude-cli", Label: "Claude", Binary: "/bin/echo", Available: true,
				AuthMode: "local-subscription", Models: []string{"sonnet"}, Transports: []string{protocol.TransportACP},
			}},
		}
		verifierInstance := protocol.AgentInstance{
			ID: "inst-verifier", ThreadID: thread.ID, Handle: verifierName,
			Purpose: &protocol.InstancePurpose{Name: &verifierName},
			Requirements: protocol.InstanceExecutionRequirements{
				Workspace: &protocol.InstanceWorkspaceRequirements{Writable: false},
			},
			Status: "busy", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		verifierAllocation := protocol.InstanceAllocation{
			ID: "alloc-verifier", InstanceID: "inst-verifier", NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet",
			Transport: protocol.TransportACP, Workspace: workspaceRoot, Status: "active", CreatedAt: nowText, UpdatedAt: nowText,
			Lease: protocol.InstanceLease{IdleTimeoutSeconds: 1800, ExpiresAt: extendLeaseTimestamp(nowText, 1800)},
		}
		state.Instances[verifierInstance.ID] = verifierInstance
		state.Allocations[verifierAllocation.ID] = verifierAllocation
		service.ensureInstanceMailboxInState(state, verifierInstance, verifierAllocation, nowText)

		for _, leaseID := range []string{"lease-a", "lease-b"} {
			state.WorkspaceLeases[leaseID] = protocol.WorkspaceLease{
				ID: leaseID, ThreadID: thread.ID, TaskID: "task-" + leaseID, RunID: "run-" + leaseID,
				NodeID: "node-1", Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupRetain,
				Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
				Branch:       protocol.WorkspaceLeaseBranch("task-"+leaseID, "run-"+leaseID),
				WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID),
				Status:       "retained", RetentionReason: "policy", CreatedAt: nowText, UpdatedAt: nowText,
			}
		}
		state.WorkspaceLeases[inspectorLeaseAID] = protocol.WorkspaceLease{
			ID: inspectorLeaseAID, ThreadID: thread.ID, TaskID: "task-verify-a", RunID: "run-verify-a",
			NodeID: "node-1", SourceLeaseID: "lease-a", ReadOnly: true,
			Policy: protocol.WorkspaceIsolationGitWorktree, Cleanup: protocol.WorkspaceCleanupWhenUnchanged,
			Root: workspaceRoot, SourcePath: checkoutPath, BaseRevision: "refs/heads/main",
			Branch:       protocol.WorkspaceLeaseBranch("task-lease-a", "run-lease-a"),
			WorktreePath: protocol.WorkspaceLeaseWorktreePath(workspaceRoot, "lease-a"),
			Status:       "active", CreatedAt: nowText, UpdatedAt: nowText,
		}

		taskID := "task-verify-a"
		attempt := 1
		state.Tasks[taskID] = protocol.Task{
			ID: taskID, ThreadID: thread.ID, Title: "Verify lease-a", Instructions: "Verify A",
			Status: "running", AttemptCount: 1, MaxAttempts: 3, PlacementInstanceID: "inst-verifier",
			Requirements: protocol.ExecutionRequirements{
				Workspace: &protocol.WorkspaceRequirements{SourceLeaseID: "lease-a", Writable: false},
			},
			Assignment: &protocol.TaskAssignment{
				RunID: "run-verify-a", InstanceID: "inst-verifier", AllocationID: "alloc-verifier", NodeID: "node-1", Attempt: 1, AssignedAt: nowText,
			},
			CreatedAt: nowText, UpdatedAt: nowText,
		}
		state.Runs["run-verify-a"] = protocol.Run{
			ID: "run-verify-a", ThreadID: thread.ID, InstanceID: "inst-verifier", AllocationID: "alloc-verifier",
			NodeID: "node-1", HarnessID: "claude-cli", Model: "sonnet", Transport: protocol.TransportACP,
			Status: "running", TaskID: &taskID, Attempt: &attempt, WorkspaceLeaseID: &inspectorLeaseAID, WorkspaceReadOnly: true, CreatedAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 1. Coordinator mentions @verifier with DIFFERENT lease-b (#1).
	postLeaseB, err := service.PostRoomMessage(coordinatorCaller, PostRoomMessageInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "mention-lease-b-while-on-a",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "@verifier inspect lease-b next",
		SourceLeaseID:  "lease-b",
	})
	require.NoError(t, err)
	require.Len(t, postLeaseB.WakeTaskIDs, 1)
	wakeLeaseBID := postLeaseB.WakeTaskIDs[0]

	// Also insert a pre-upgrade legacy unstructured wake for #1 (without "Triggering room messages:\n") to verify delivered read does NOT cancel it.
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Tasks[legacyWakeID] = protocol.Task{
			ID: legacyWakeID, ThreadID: thread.ID,
			Origin: protocol.TaskOrigin{
				Kind:         "room-wake",
				SubmissionID: "room-seq-1",
			},
			Title:               "Legacy Room #1",
			Instructions:        "You were woken on room #1.\n\n--- Room #1 ---\nlegacy body + earlier coalesced content\n",
			Status:              "ready",
			AttemptCount:        0,
			MaxAttempts:         3,
			PlacementInstanceID: "inst-verifier",
			PreferredInstanceID: "inst-verifier",
			CreatedAt:           nowText,
			UpdatedAt:           nowText,
		}
		return nil
	})
	require.NoError(t, err)

	// 2. Verifier running on lease-a calls ReadRoom (receiving #1), then completes WITHOUT replying.
	verifierCaller := CallerIdentity{Kind: "run", RunID: "run-verify-a", TaskID: "task-verify-a", ThreadID: thread.ID, InstanceID: "inst-verifier"}
	readResult, err := service.ReadRoom(verifierCaller, ReadRoomInput{})
	require.NoError(t, err)
	require.Len(t, readResult.Messages, 1)

	output := "finished verifying lease-a"
	service.handleRunCompleted("node-1", protocol.SlaveControlMessage{
		Type: "run.completed", RunID: "run-verify-a", Output: &output,
	})

	// BOTH the different-lease wake (lease-b) AND the legacy unstructured wake MUST remain ready!
	require.NoError(t, openedStore.Read(func(state *store.State) error {
		assert.Equal(t, []int64{1}, state.Runs["run-verify-a"].DeliveredRoomSequences)
		assert.Equal(t, "ready", state.Tasks[wakeLeaseBID].Status,
			"reading #1 during lease-a run must NOT cancel queued wake bound to different lease-b")
		assert.Equal(t, "ready", state.Tasks[legacyWakeID].Status,
			"delivered read without reply must NOT auto-cancel a legacy pre-upgrade unstructured wake")
		return nil
	}))
}
