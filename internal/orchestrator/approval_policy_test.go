package orchestrator

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func registerTestLiveNode(
	t *testing.T,
	httpServer *httptest.Server,
	service *Service,
	nodeID string,
	workspaceRoot string,
	harnesses []protocol.HarnessProfile,
) <-chan protocol.MasterControlMessage {
	t.Helper()
	nowText := time.Now().UTC().Format(time.RFC3339Nano)
	instanceCapacity := 8
	activeInstances := 0

	_, inboundMessages := connectMockSlaveNode(t, httpServer, service, protocol.ComputeNode{
		ID:               nodeID,
		Name:             nodeID,
		Kind:             "local",
		Platform:         "darwin-arm64",
		Status:           "online",
		LastSeen:         nowText,
		Concurrency:      4,
		InstanceCapacity: &instanceCapacity,
		ActiveInstances:  &activeInstances,
		WorkspaceRoots:   []string{workspaceRoot},
		Version:          "0.3.0",
		Harnesses:        harnesses,
	})

	_, err := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		state.CapabilityReports[nodeID] = protocol.NodeCapabilityReport{
			NodeID: nodeID,
			At:     nowText,
			Evidence: []protocol.NodeCapabilityEvidence{
				{CapabilityID: "os", Source: "runtime", Success: true, NormalizedValue: "darwin", ObservedAt: nowText},
				{CapabilityID: "architecture", Source: "runtime", Success: true, NormalizedValue: "arm64", ObservedAt: nowText},
				{CapabilityID: "workspace-writable", Source: "runtime", Success: true, NormalizedValue: "true", ObservedAt: nowText},
			},
		}
		return nil
	})
	require.NoError(t, err)
	return inboundMessages
}

func waitForDispatchedRunForTask(
	t *testing.T,
	inboundMessages <-chan protocol.MasterControlMessage,
	taskID string,
) protocol.MasterControlMessage {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case message, open := <-inboundMessages:
			require.True(t, open, "mock slave inbound channel closed before dispatch for task %s", taskID)
			if message.Type == "dispatch" && message.Run != nil && message.Run.TaskID != nil && *message.Run.TaskID == taskID {
				return message
			}
		case <-timeout.C:
			t.Fatalf("timed out waiting for dispatch message for task %s", taskID)
		}
	}
}

func TestApprovalPolicy_SpawnSubmitSchedulerAndPermissionHandling(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	_ = registerTestLiveNode(t, httpServer, service, "node-manual", workspaceRoot, []protocol.HarnessProfile{{
		ID:         protocol.HarnessCodexCLI,
		Label:      "Codex",
		Available:  true,
		AuthMode:   "local-account",
		Models:     []string{"gpt-5.4"},
		Transports: []string{protocol.TransportACP},
	}})
	autoInbound := registerTestLiveNode(t, httpServer, service, "node-auto", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
		SupportsApprovalPolicyOverride: true,
	}})

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-1"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Approval Policy Thread"})
	require.NoError(t, err)

	t.Run("spawn_instance validates conflicts and invalid values", func(t *testing.T) {
		autoValue := protocol.ApprovalPolicyAuto
		_, conflictErr := service.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "spawn-conflict",
			ApprovalPolicy: protocol.ApprovalPolicyManual,
			Requirements: &protocol.InstanceExecutionRequirements{
				ApprovalPolicy: &autoValue,
			},
		})
		require.Error(t, conflictErr)
		assert.Contains(t, conflictErr.Error(), "conflicts")

		_, invalidErr := service.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "spawn-invalid",
			ApprovalPolicy: "root-access",
		})
		require.Error(t, invalidErr)
		assert.Contains(t, invalidErr.Error(), "invalid")
	})

	t.Run("spawn_instance routes auto-read-only to auto node and rejects bypass above ceiling", func(t *testing.T) {
		_, bypassErr := service.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "spawn-bypass-denied",
			ApprovalPolicy: protocol.ApprovalPolicyBypass,
		})
		require.Error(t, bypassErr)
		assert.Contains(t, bypassErr.Error(), "cannot enforce approvalPolicy")

		spawned, spawnErr := service.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "spawn-ro-verifier",
			ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessCodexCLI},
				Workspace:  &protocol.InstanceWorkspaceRequirements{Writable: false, ExplicitReadOnly: true},
			},
		})
		require.NoError(t, spawnErr)
		require.NotNil(t, spawned.Allocation)
		assert.Equal(t, "node-auto", spawned.Allocation.NodeID)
		require.NotNil(t, spawned.Instance.Requirements.ApprovalPolicy)
		assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, *spawned.Instance.Requirements.ApprovalPolicy)

		// Mark the spawned instance ready/active so tasks can be dispatched onto it.
		_, mutateErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
			instance := state.Instances[spawned.Instance.ID]
			instance.Status = "ready"
			state.Instances[instance.ID] = instance
			allocation := state.Allocations[spawned.Allocation.ID]
			allocation.Status = "active"
			state.Allocations[allocation.ID] = allocation
			return nil
		})
		require.NoError(t, mutateErr)

		// Task pinned to auto-read-only instance cannot escalate to auto.
		_, escalateErr := service.SubmitTasks(caller, SubmitTasksInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "submit-escalate-pinned",
			Tasks: []SubmittedTaskSpec{{
				Title:          "Escalate",
				Instructions:   "Attempt escalation",
				InstanceID:     spawned.Instance.ID,
				ApprovalPolicy: protocol.ApprovalPolicyAuto,
			}},
		})
		require.Error(t, escalateErr)
		assert.Contains(t, escalateErr.Error(), "exceeds pinned instance")

		// Task pinned to auto-read-only instance inherits approvalPolicy and read-only workspace.
		submitted, submitErr := service.SubmitTasks(caller, SubmitTasksInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "submit-inherit-ro",
			Tasks: []SubmittedTaskSpec{{
				Title:        "Verify tests",
				Instructions: "Run go test ./...",
				InstanceID:   spawned.Instance.ID,
			}},
		})
		require.NoError(t, submitErr)
		require.Len(t, submitted.Tasks, 1)

		dispatched := waitForDispatchedRunForTask(t, autoInbound, submitted.Tasks[0].ID)
		require.NotNil(t, dispatched.Run)
		assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, dispatched.Run.ApprovalPolicy)
		assert.True(t, dispatched.Run.ReadOnlyWorkspace)
	})

	t.Run("submit_tasks per-task tightening and bypass node manual override create approvals", func(t *testing.T) {
		bypassInbound := registerTestLiveNode(t, httpServer, service, "node-bypass", workspaceRoot, []protocol.HarnessProfile{{
			ID:                             protocol.HarnessCodexCLI,
			Label:                          "Codex",
			Available:                      true,
			AuthMode:                       "local-account",
			Models:                         []string{"gpt-5.4"},
			Transports:                     []string{protocol.TransportACP},
			ApprovalPolicy:                 protocol.ApprovalPolicyBypass,
			SupportsApprovalPolicyOverride: true,
		}})

		spawnedBypass, spawnErr := service.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "spawn-bypass-inst",
			ApprovalPolicy: protocol.ApprovalPolicyBypass,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessCodexCLI},
			},
		})
		require.NoError(t, spawnErr)
		assert.Equal(t, "node-bypass", spawnedBypass.Allocation.NodeID)

		_, mutateErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
			instance := state.Instances[spawnedBypass.Instance.ID]
			instance.Status = "ready"
			state.Instances[instance.ID] = instance
			allocation := state.Allocations[spawnedBypass.Allocation.ID]
			allocation.Status = "active"
			state.Allocations[allocation.ID] = allocation
			return nil
		})
		require.NoError(t, mutateErr)

		// Tightening a task pinned to a bypass instance down to manual is allowed.
		submittedManual, submitErr := service.SubmitTasks(caller, SubmitTasksInput{
			ThreadID:       thread.ID,
			IdempotencyKey: "submit-tighten-manual",
			Tasks: []SubmittedTaskSpec{{
				Title:          "Sensitive deploy",
				Instructions:   "Ask approval before running",
				InstanceID:     spawnedBypass.Instance.ID,
				ApprovalPolicy: protocol.ApprovalPolicyManual,
			}},
		})
		require.NoError(t, submitErr)

		dispatched := waitForDispatchedRunForTask(t, bypassInbound, submittedManual.Tasks[0].ID)
		require.NotNil(t, dispatched.Run)
		assert.Equal(t, protocol.ApprovalPolicyManual, dispatched.Run.ApprovalPolicy)

		// permission.requested on a manual-tightened run on a bypass node must create a pending approval.
		nowText := time.Now().UTC().Format(time.RFC3339Nano)
		service.handleHarnessEvent("node-bypass", protocol.SlaveControlMessage{
			Type:  "harness.event",
			RunID: dispatched.Run.ID,
			Event: &protocol.HarnessEvent{
				Type:       "permission.requested",
				RunID:      dispatched.Run.ID,
				Sequence:   1,
				At:         nowText,
				ApprovalID: dispatched.Run.ID + "-acp-permission-1",
				Title:      "Run deployment command",
				Options: []protocol.ApprovalOption{
					{ID: "allow-once", Label: "Allow once", Kind: "allow-once"},
					{ID: "reject-once", Label: "Reject", Kind: "reject-once"},
				},
			},
		})

		approvals, listErr := service.ListApprovals(ListApprovalsInput{
			ThreadID: thread.ID,
			Status:   "pending",
		})
		require.NoError(t, listErr)
		require.Len(t, approvals, 1)
		assert.Equal(t, dispatched.Run.ID+"-acp-permission-1", approvals[0].ID)

		// Verify get_thread_context mirrors pending approvals in both pendingApprovals and approvals.
		threadContext, contextErr := service.GetThreadContext(thread.ID)
		require.NoError(t, contextErr)
		require.Len(t, threadContext.PendingApprovals, 1)
		require.Len(t, threadContext.Approvals, 1)
		assert.Equal(t, threadContext.PendingApprovals, threadContext.Approvals)
		assert.Equal(t, approvals[0].ID, threadContext.Approvals[0].ID)
	})
}

func TestApprovalPolicy_LegacyWorkerWithoutOverrideCapabilityRejectedForOverrides(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	registerTestLiveNode(t, httpServer, service, "node-legacy-bypass", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyBypass,
		SupportsApprovalPolicyOverride: false,
	}})

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-legacy"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Legacy Worker Override Guard"})
	require.NoError(t, err)

	// Legacy bypass worker must NOT be selected when requesting manual or auto-read-only overrides.
	_, manualErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-manual-on-legacy",
		ApprovalPolicy: protocol.ApprovalPolicyManual,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.Error(t, manualErr)
	assert.Contains(t, manualErr.Error(), "lacks per-run approvalPolicy override support")

	_, readOnlyErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-ro-on-legacy",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.Error(t, readOnlyErr)
	assert.Contains(t, readOnlyErr.Error(), "lacks per-run approvalPolicy override support")

	// Legacy bypass worker IS still eligible when requesting its own default policy (bypass).
	spawnedLegacy, legacyErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-bypass-on-legacy",
		ApprovalPolicy: protocol.ApprovalPolicyBypass,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.NoError(t, legacyErr)
	assert.Equal(t, "node-legacy-bypass", spawnedLegacy.Allocation.NodeID)

	// Pinning a manual task to an instance on the legacy bypass worker must be rejected.
	_, pinnedManualErr := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "submit-manual-on-legacy-pin",
		Tasks: []SubmittedTaskSpec{{
			Title:          "Tightened task on legacy node",
			Instructions:   "Should fail because worker ignores Run.ApprovalPolicy",
			InstanceID:     spawnedLegacy.Instance.ID,
			ApprovalPolicy: protocol.ApprovalPolicyManual,
		}},
	})
	require.Error(t, pinnedManualErr)
	assert.Contains(t, pinnedManualErr.Error(), "does not support per-run approvalPolicy overrides")

	// Adding an updated bypass worker with SupportsApprovalPolicyOverride=true allows manual and auto-read-only placement.
	registerTestLiveNode(t, httpServer, service, "node-updated-bypass", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyBypass,
		SupportsApprovalPolicyOverride: true,
	}})

	spawnedManual, updatedManualErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-manual-on-updated",
		ApprovalPolicy: protocol.ApprovalPolicyManual,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.NoError(t, updatedManualErr)
	assert.Equal(t, "node-updated-bypass", spawnedManual.Allocation.NodeID)

	spawnedReadOnly, updatedReadOnlyErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-ro-on-updated",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
		},
	})
	require.NoError(t, updatedReadOnlyErr)
	assert.Equal(t, "node-updated-bypass", spawnedReadOnly.Allocation.NodeID)
}

func TestApprovalPolicy_ProjectProfilePersistsOnInstanceAndPathOnlyWorkspaceIsNotReadOnly(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	bypassInbound := registerTestLiveNode(t, httpServer, service, "node-bypass-profile", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyBypass,
		SupportsApprovalPolicyOverride: true,
	}})

	_, mutateErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		state.ProjectProfiles["strict-manual"] = protocol.ProjectProfile{
			ID:   "strict-manual",
			Name: "Strict Manual Project",
			Requirements: protocol.ExecutionRequirements{
				ApprovalPolicy: protocol.ApprovalPolicyManual,
			},
		}
		return nil
	})
	require.NoError(t, mutateErr)

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-profile"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Project Profile Policy Thread"})
	require.NoError(t, err)

	profileID := "strict-manual"
	spawned, spawnErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-profile-manual",
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs:       &[]string{protocol.HarnessCodexCLI},
			ProjectProfileID: &profileID,
		},
	})
	require.NoError(t, spawnErr)
	require.NotNil(t, spawned.Instance.Requirements.ApprovalPolicy)
	assert.Equal(t, protocol.ApprovalPolicyManual, *spawned.Instance.Requirements.ApprovalPolicy)

	_, readyErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		instance := state.Instances[spawned.Instance.ID]
		instance.Status = "ready"
		state.Instances[instance.ID] = instance
		allocation := state.Allocations[spawned.Allocation.ID]
		allocation.Status = "active"
		state.Allocations[allocation.ID] = allocation
		return nil
	})
	require.NoError(t, readyErr)

	// Pinned task omitting approvalPolicy inherits the persisted project profile's manual policy.
	// Path-only workspace omitting writable must NOT set ReadOnlyWorkspace=true.
	var pathOnlyInput SubmitTasksInput
	rawPathOnly, marshalErr := json.Marshal(map[string]any{
		"threadId":       thread.ID,
		"idempotencyKey": "submit-profile-path-only",
		"tasks": []map[string]any{{
			"title":        "Inspect path-only checkout",
			"instructions": "Check status",
			"instanceId":   spawned.Instance.ID,
			"requirements": map[string]any{
				"workspace": map[string]any{
					"path": workspaceRoot,
				},
			},
		}},
	})
	require.NoError(t, marshalErr)
	require.NoError(t, json.Unmarshal(rawPathOnly, &pathOnlyInput))

	submitted, submitErr := service.SubmitTasks(caller, pathOnlyInput)
	require.NoError(t, submitErr)
	require.Len(t, submitted.Tasks, 1)

	dispatched := waitForDispatchedRunForTask(t, bypassInbound, submitted.Tasks[0].ID)
	require.NotNil(t, dispatched.Run)
	assert.Equal(t, protocol.ApprovalPolicyManual, dispatched.Run.ApprovalPolicy)
	assert.False(t, dispatched.Run.ReadOnlyWorkspace, "path-only workspace omitting writable must not be treated as read-only")

	// Pinned task attempting to escalate above persisted project profile manual policy is rejected.
	_, escalateErr := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "submit-profile-escalate",
		Tasks: []SubmittedTaskSpec{{
			Title:          "Escalate above profile",
			Instructions:   "Should fail",
			InstanceID:     spawned.Instance.ID,
			ApprovalPolicy: protocol.ApprovalPolicyBypass,
		}},
	})
	require.Error(t, escalateErr)
	assert.Contains(t, escalateErr.Error(), "exceeds pinned instance")

	// Submitting via hub MCP "pin": {"instanceId": ...} must enforce the pinned instance ceiling
	// and reject conflicting instanceId vs pin.instanceId.
	var pinnedViaPinInput SubmitTasksInput
	rawPinPayload, err := json.Marshal(map[string]any{
		"threadId":       thread.ID,
		"idempotencyKey": "submit-via-pin-escalate",
		"tasks": []map[string]any{{
			"title":          "Escalate via pin",
			"instructions":   "Should fail against pinned instance manual policy",
			"approvalPolicy": protocol.ApprovalPolicyBypass,
			"pin": map[string]any{
				"instanceId": spawned.Instance.ID,
			},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(rawPinPayload, &pinnedViaPinInput))
	_, pinEscalateErr := service.SubmitTasks(caller, pinnedViaPinInput)
	require.Error(t, pinEscalateErr)
	assert.Contains(t, pinEscalateErr.Error(), "exceeds pinned instance")

	_, pinConflictErr := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "submit-via-pin-conflict",
		Tasks: []SubmittedTaskSpec{{
			Title:        "Conflicting pin",
			Instructions: "Should fail",
			InstanceID:   spawned.Instance.ID,
			Pin:          &protocol.PlacementOverride{InstanceID: "inst-other"},
		}},
	})
	require.Error(t, pinConflictErr)
	assert.Contains(t, pinConflictErr.Error(), "conflicts")

	// Null writable ("writable": null) must NOT be treated as explicit writable:false.
	var nullWritableSpawn SpawnInstanceInput
	require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
		`{"threadId":%q,"idempotencyKey":"null-writable-spawn","requirements":{"workspace":{"path":%q,"writable":null}}}`,
		thread.ID,
		workspaceRoot,
	), &nullWritableSpawn))
	require.NotNil(t, nullWritableSpawn.Requirements)
	require.NotNil(t, nullWritableSpawn.Requirements.Workspace)
	assert.False(t, nullWritableSpawn.Requirements.Workspace.ExplicitReadOnly)
	assert.False(t, nullWritableSpawn.Requirements.Workspace.IsExplicitlyReadOnly())

	var nullWritableTask SubmittedTaskSpec
	require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
		`{"title":"Null writable","instructions":"Check","requirements":{"workspace":{"path":%q,"writable":null}}}`,
		workspaceRoot,
	), &nullWritableTask))
	require.NotNil(t, nullWritableTask.Requirements.Workspace)
	assert.False(t, nullWritableTask.Requirements.Workspace.ExplicitReadOnly)
	assert.False(t, nullWritableTask.Requirements.Workspace.IsExplicitlyReadOnly())

	// Smuggled explicitReadOnly:true without explicit writable:false must be ignored on API ingress.
	var smuggledSpawn SpawnInstanceInput
	require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
		`{"threadId":%q,"idempotencyKey":"smuggled-spawn","requirements":{"workspace":{"path":%q,"explicitReadOnly":true}}}`,
		thread.ID,
		workspaceRoot,
	), &smuggledSpawn))
	require.NotNil(t, smuggledSpawn.Requirements)
	require.NotNil(t, smuggledSpawn.Requirements.Workspace)
	assert.False(t, smuggledSpawn.Requirements.Workspace.ExplicitReadOnly)
	assert.False(t, smuggledSpawn.Requirements.Workspace.IsExplicitlyReadOnly())

	var smuggledTask SubmittedTaskSpec
	require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
		`{"title":"Smuggled","instructions":"Check","requirements":{"workspace":{"path":%q,"explicitReadOnly":true}}}`,
		workspaceRoot,
	), &smuggledTask))
	require.NotNil(t, smuggledTask.Requirements.Workspace)
	assert.False(t, smuggledTask.Requirements.Workspace.ExplicitReadOnly)
	assert.False(t, smuggledTask.Requirements.Workspace.IsExplicitlyReadOnly())

	var smuggledDelegate DelegateTaskInput
	require.NoError(t, json.Unmarshal(fmt.Appendf(nil,
		`{"idempotencyKey":"smuggled-delegate","title":"Smuggled","instructions":"Check","requirements":{"workspace":{"path":%q,"explicitReadOnly":true}}}`,
		workspaceRoot,
	), &smuggledDelegate))
	require.NotNil(t, smuggledDelegate.Requirements.Workspace)
	assert.False(t, smuggledDelegate.Requirements.Workspace.ExplicitReadOnly)
	assert.False(t, smuggledDelegate.Requirements.Workspace.IsExplicitlyReadOnly())

	// Spawning an instance with a path-only workspace (omitting writable) must remain non-read-only
	// even after State.Clone() persistence round-trips.
	var pathOnlySpawnInput SpawnInstanceInput
	rawPathOnlySpawn, err := json.Marshal(map[string]any{
		"threadId":       thread.ID,
		"idempotencyKey": "spawn-path-only-instance",
		"approvalPolicy": protocol.ApprovalPolicyAutoReadOnly,
		"requirements": map[string]any{
			"harnessIds": []string{protocol.HarnessCodexCLI},
			"workspace": map[string]any{
				"path": workspaceRoot,
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(rawPathOnlySpawn, &pathOnlySpawnInput))

	spawnedPathOnly, err := service.SpawnInstance(caller, pathOnlySpawnInput)
	require.NoError(t, err)
	require.NotNil(t, spawnedPathOnly.Instance.Requirements.Workspace)
	assert.False(t, spawnedPathOnly.Instance.Requirements.Workspace.IsExplicitlyReadOnly())

	var clonedIsExplicitlyReadOnly bool
	_, err = service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		clonedState := state.Clone()
		clonedInstance := clonedState.Instances[spawnedPathOnly.Instance.ID]
		clonedIsExplicitlyReadOnly = clonedInstance.Requirements.Workspace.IsExplicitlyReadOnly()

		instance := state.Instances[spawnedPathOnly.Instance.ID]
		instance.Status = "ready"
		state.Instances[instance.ID] = instance
		allocation := state.Allocations[spawnedPathOnly.Allocation.ID]
		allocation.Status = "active"
		state.Allocations[allocation.ID] = allocation
		return nil
	})
	require.NoError(t, err)
	assert.False(t, clonedIsExplicitlyReadOnly, "State.Clone must not flip path-only instance workspace into explicit read-only")

	submittedToPathOnlyInstance, err := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "submit-to-path-only-instance",
		Tasks: []SubmittedTaskSpec{{
			Title:        "Pinned to path-only instance",
			Instructions: "Inspect workspace",
			InstanceID:   spawnedPathOnly.Instance.ID,
		}},
	})
	require.NoError(t, err)
	dispatchedPathOnly := waitForDispatchedRunForTask(t, bypassInbound, submittedToPathOnlyInstance.Tasks[0].ID)
	require.NotNil(t, dispatchedPathOnly.Run)
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, dispatchedPathOnly.Run.ApprovalPolicy)
	assert.False(t, dispatchedPathOnly.Run.ReadOnlyWorkspace)

	// API-ingress SpawnInstanceInput with explicit writable:false must set ExplicitReadOnly=true,
	// persist it through State.Clone(), and dispatch pinned tasks with ReadOnlyWorkspace=true.
	var explicitReadOnlySpawnInput SpawnInstanceInput
	rawExplicitReadOnlySpawn, err := json.Marshal(map[string]any{
		"threadId":       thread.ID,
		"idempotencyKey": "spawn-explicit-ro-instance",
		"approvalPolicy": protocol.ApprovalPolicyAutoReadOnly,
		"requirements": map[string]any{
			"harnessIds": []string{protocol.HarnessCodexCLI},
			"workspace": map[string]any{
				"path":     workspaceRoot,
				"writable": false,
			},
		},
	})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(rawExplicitReadOnlySpawn, &explicitReadOnlySpawnInput))
	require.NotNil(t, explicitReadOnlySpawnInput.Requirements)
	require.NotNil(t, explicitReadOnlySpawnInput.Requirements.Workspace)
	assert.True(t, explicitReadOnlySpawnInput.Requirements.Workspace.IsExplicitlyReadOnly())

	spawnedExplicitRO, err := service.SpawnInstance(caller, explicitReadOnlySpawnInput)
	require.NoError(t, err)

	var clonedExplicitRO bool
	_, err = service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		clonedState := state.Clone()
		clonedExplicitRO = clonedState.Instances[spawnedExplicitRO.Instance.ID].Requirements.Workspace.IsExplicitlyReadOnly()

		instance := state.Instances[spawnedExplicitRO.Instance.ID]
		instance.Status = "ready"
		state.Instances[instance.ID] = instance
		allocation := state.Allocations[spawnedExplicitRO.Allocation.ID]
		allocation.Status = "active"
		state.Allocations[allocation.ID] = allocation
		return nil
	})
	require.NoError(t, err)
	assert.True(t, clonedExplicitRO, "explicit writable:false from API ingress must persist ExplicitReadOnly across State.Clone")

	submittedToExplicitRO, err := service.SubmitTasks(caller, SubmitTasksInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "submit-to-explicit-ro-instance",
		Tasks: []SubmittedTaskSpec{{
			Title:        "Pinned to explicit read-only instance",
			Instructions: "Inspect workspace",
			InstanceID:   spawnedExplicitRO.Instance.ID,
		}},
	})
	require.NoError(t, err)
	dispatchedExplicitRO := waitForDispatchedRunForTask(t, bypassInbound, submittedToExplicitRO.Tasks[0].ID)
	require.NotNil(t, dispatchedExplicitRO.Run)
	assert.True(t, dispatchedExplicitRO.Run.ReadOnlyWorkspace)
}

func TestApprovalPolicy_PreUpgradeIdempotencyReceiptsReplayCleanly(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	registerTestLiveNode(t, httpServer, service, "node-idempotency", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
		SupportsApprovalPolicyOverride: true,
	}})

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-upgrade"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Pre-Upgrade Receipt Replay"})
	require.NoError(t, err)

	hashRawJSON := func(raw string) string {
		sum := sha256.Sum256([]byte(raw))
		return hex.EncodeToString(sum[:])
	}
	encodedWorkspaceRoot, err := json.Marshal(workspaceRoot)
	require.NoError(t, err)

	// Verify SubmitTasks replays cleanly against pre-upgrade origin/main receipts for both writable:true and writable:false.
	for _, testCase := range []struct {
		name               string
		key                string
		writable           bool
		preUpgradeJSONBody string
	}{
		{
			name:     "writable true",
			key:      "submit-legacy-writable-true",
			writable: true,
			preUpgradeJSONBody: fmt.Sprintf(
				`{"threadId":%q,"tasks":[{"title":"Legacy task writable true","instructions":"Run check","requirements":{"workspace":{"path":%s,"writable":true}}}]}`,
				thread.ID,
				string(encodedWorkspaceRoot),
			),
		},
		{
			name:     "writable false",
			key:      "submit-legacy-writable-false",
			writable: false,
			preUpgradeJSONBody: fmt.Sprintf(
				`{"threadId":%q,"tasks":[{"title":"Legacy task writable false","instructions":"Run check","requirements":{"workspace":{"path":%s}}}]}`,
				thread.ID,
				string(encodedWorkspaceRoot),
			),
		},
	} {
		t.Run("submit_tasks "+testCase.name, func(t *testing.T) {
			var input SubmitTasksInput
			rawPayload, marshalErr := json.Marshal(map[string]any{
				"threadId":       thread.ID,
				"idempotencyKey": testCase.key,
				"tasks": []map[string]any{{
					"title":        "Legacy task " + testCase.name,
					"instructions": "Run check",
					"requirements": map[string]any{
						"workspace": map[string]any{
							"path":     workspaceRoot,
							"writable": testCase.writable,
						},
					},
				}},
			})
			require.NoError(t, marshalErr)
			require.NoError(t, json.Unmarshal(rawPayload, &input))

			initial, submitErr := service.SubmitTasks(caller, input)
			require.NoError(t, submitErr)
			require.False(t, initial.Replayed)

			// Overwrite the stored receipt digest with the exact pre-upgrade origin/main SHA-256 digest (DigestVersion=0).
			receiptKey := caller.SourceKey() + "\x00" + thread.ID + "\x00" + testCase.key
			_, mutateErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
				receipt := state.TaskSubmissions[receiptKey]
				receipt.Digest = hashRawJSON(testCase.preUpgradeJSONBody)
				receipt.DigestVersion = 0
				state.TaskSubmissions[receiptKey] = receipt
				return nil
			})
			require.NoError(t, mutateErr)

			replayed, replayErr := service.SubmitTasks(caller, input)
			require.NoError(t, replayErr)
			assert.True(t, replayed.Replayed)
			require.Len(t, replayed.Tasks, 1)
			assert.Equal(t, initial.Tasks[0].ID, replayed.Tasks[0].ID)

			// Flipping writable must still return idempotency_conflict.
			var conflictingInput SubmitTasksInput
			conflictPayload, marshalErr := json.Marshal(map[string]any{
				"threadId":       thread.ID,
				"idempotencyKey": testCase.key,
				"tasks": []map[string]any{{
					"title":        "Legacy task " + testCase.name,
					"instructions": "Run check",
					"requirements": map[string]any{
						"workspace": map[string]any{
							"path":     workspaceRoot,
							"writable": !testCase.writable,
						},
					},
				}},
			})
			require.NoError(t, marshalErr)
			require.NoError(t, json.Unmarshal(conflictPayload, &conflictingInput))
			_, conflictErr := service.SubmitTasks(caller, conflictingInput)
			require.Error(t, conflictErr)
			assert.Contains(t, conflictErr.Error(), "different task batch")
		})
	}

	// Verify SpawnInstance replays cleanly against pre-upgrade origin/main receipts for writable:true, writable:false, and path-only.
	for _, testCase := range []struct {
		name               string
		key                string
		workspacePayload   map[string]any
		conflictWritable   bool
		preUpgradeJSONBody string
	}{
		{
			name:             "writable true",
			key:              "spawn-legacy-writable-true",
			workspacePayload: map[string]any{"path": workspaceRoot, "writable": true},
			conflictWritable: false,
			preUpgradeJSONBody: fmt.Sprintf(
				`{"threadId":%q,"idempotencyKey":"spawn-legacy-writable-true","requirements":{"harnessIds":["codex-cli"],"workspace":{"path":%s,"writable":true}}}`,
				thread.ID,
				string(encodedWorkspaceRoot),
			),
		},
		{
			name:             "writable false",
			key:              "spawn-legacy-writable-false",
			workspacePayload: map[string]any{"path": workspaceRoot, "writable": false},
			conflictWritable: true,
			preUpgradeJSONBody: fmt.Sprintf(
				`{"threadId":%q,"idempotencyKey":"spawn-legacy-writable-false","requirements":{"harnessIds":["codex-cli"],"workspace":{"path":%s,"writable":false}}}`,
				thread.ID,
				string(encodedWorkspaceRoot),
			),
		},
		{
			name:             "path only",
			key:              "spawn-legacy-path-only",
			workspacePayload: map[string]any{"path": workspaceRoot},
			conflictWritable: true,
			preUpgradeJSONBody: fmt.Sprintf(
				`{"threadId":%q,"idempotencyKey":"spawn-legacy-path-only","requirements":{"harnessIds":["codex-cli"],"workspace":{"path":%s,"writable":false}}}`,
				thread.ID,
				string(encodedWorkspaceRoot),
			),
		},
	} {
		t.Run("spawn_instance "+testCase.name, func(t *testing.T) {
			var input SpawnInstanceInput
			rawPayload, marshalErr := json.Marshal(map[string]any{
				"threadId":       thread.ID,
				"idempotencyKey": testCase.key,
				"requirements": map[string]any{
					"harnessIds": []string{protocol.HarnessCodexCLI},
					"workspace":  testCase.workspacePayload,
				},
			})
			require.NoError(t, marshalErr)
			require.NoError(t, json.Unmarshal(rawPayload, &input))

			initial, spawnErr := service.SpawnInstance(caller, input)
			require.NoError(t, spawnErr)
			require.False(t, initial.Replayed)

			receiptKey := caller.SourceKey() + "\x00create\x00" + thread.ID + "\x00" + testCase.key
			_, mutateErr := service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
				receipt := state.InstanceReceipts[receiptKey]
				receipt.Digest = hashRawJSON(testCase.preUpgradeJSONBody)
				receipt.DigestVersion = 0
				state.InstanceReceipts[receiptKey] = receipt
				return nil
			})
			require.NoError(t, mutateErr)

			replayed, replayErr := service.SpawnInstance(caller, input)
			require.NoError(t, replayErr)
			assert.True(t, replayed.Replayed)
			assert.Equal(t, initial.Instance.ID, replayed.Instance.ID)

			// Flipping writable must still return idempotency_conflict.
			var conflictingInput SpawnInstanceInput
			conflictPayload, marshalErr := json.Marshal(map[string]any{
				"threadId":       thread.ID,
				"idempotencyKey": testCase.key,
				"requirements": map[string]any{
					"harnessIds": []string{protocol.HarnessCodexCLI},
					"workspace": map[string]any{
						"path":     workspaceRoot,
						"writable": testCase.conflictWritable,
					},
				},
			})
			require.NoError(t, marshalErr)
			require.NoError(t, json.Unmarshal(conflictPayload, &conflictingInput))
			_, conflictErr := service.SpawnInstance(caller, conflictingInput)
			require.Error(t, conflictErr)
			assert.Contains(t, conflictErr.Error(), "different spawn_instance request")
		})
	}

	// Post-upgrade receipts (DigestVersion >= 2) must strictly reject changing omitted writable to writable:false.
	t.Run("post-upgrade submit_tasks rejects path-only to writable:false change", func(t *testing.T) {
		var pathOnlyInput SubmitTasksInput
		pathOnlyPayload, marshalErr := json.Marshal(map[string]any{
			"threadId":       thread.ID,
			"idempotencyKey": "submit-v2-strict-read-only",
			"tasks": []map[string]any{{
				"title":        "Strict v2 task",
				"instructions": "Run check",
				"requirements": map[string]any{
					"workspace": map[string]any{
						"path": workspaceRoot,
					},
				},
			}},
		})
		require.NoError(t, marshalErr)
		require.NoError(t, json.Unmarshal(pathOnlyPayload, &pathOnlyInput))

		created, createErr := service.SubmitTasks(caller, pathOnlyInput)
		require.NoError(t, createErr)
		require.False(t, created.Replayed)

		var explicitReadOnlyInput SubmitTasksInput
		explicitPayload, marshalErr := json.Marshal(map[string]any{
			"threadId":       thread.ID,
			"idempotencyKey": "submit-v2-strict-read-only",
			"tasks": []map[string]any{{
				"title":        "Strict v2 task",
				"instructions": "Run check",
				"requirements": map[string]any{
					"workspace": map[string]any{
						"path":     workspaceRoot,
						"writable": false,
					},
				},
			}},
		})
		require.NoError(t, marshalErr)
		require.NoError(t, json.Unmarshal(explicitPayload, &explicitReadOnlyInput))

		_, conflictErr := service.SubmitTasks(caller, explicitReadOnlyInput)
		require.Error(t, conflictErr)
		assert.Contains(t, conflictErr.Error(), "different task batch")
	})

	t.Run("post-upgrade spawn_instance rejects path-only to writable:false change", func(t *testing.T) {
		var pathOnlyInput SpawnInstanceInput
		pathOnlyPayload, marshalErr := json.Marshal(map[string]any{
			"threadId":       thread.ID,
			"idempotencyKey": "spawn-v2-strict-read-only",
			"requirements": map[string]any{
				"harnessIds": []string{protocol.HarnessCodexCLI},
				"workspace": map[string]any{
					"path": workspaceRoot,
				},
			},
		})
		require.NoError(t, marshalErr)
		require.NoError(t, json.Unmarshal(pathOnlyPayload, &pathOnlyInput))

		created, createErr := service.SpawnInstance(caller, pathOnlyInput)
		require.NoError(t, createErr)
		require.False(t, created.Replayed)

		var explicitReadOnlyInput SpawnInstanceInput
		explicitPayload, marshalErr := json.Marshal(map[string]any{
			"threadId":       thread.ID,
			"idempotencyKey": "spawn-v2-strict-read-only",
			"requirements": map[string]any{
				"harnessIds": []string{protocol.HarnessCodexCLI},
				"workspace": map[string]any{
					"path":     workspaceRoot,
					"writable": false,
				},
			},
		})
		require.NoError(t, marshalErr)
		require.NoError(t, json.Unmarshal(explicitPayload, &explicitReadOnlyInput))

		_, conflictErr := service.SpawnInstance(caller, explicitReadOnlyInput)
		require.Error(t, conflictErr)
		assert.Contains(t, conflictErr.Error(), "different spawn_instance request")
	})
}

func TestApprovalPolicy_ChooseTransportFiltersByEffectivePolicy(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "master-secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	workspaceRoot := t.TempDir()
	registerTestLiveNode(t, httpServer, service, "node-opencode-explicit", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessOpenCodeCLI,
		Label:                          "OpenCode",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"glm-5"},
		Transports:                     []string{protocol.TransportNativeCLI, protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
		SupportsApprovalPolicyOverride: true,
	}})

	registerTestLiveNode(t, httpServer, service, "node-opencode-default-ro", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessOpenCodeCLI,
		Label:                          "OpenCode",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"glm-5"},
		Transports:                     []string{protocol.TransportNativeCLI, protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAutoReadOnly,
		SupportsApprovalPolicyOverride: true,
	}})

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "coord-transport"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "Transport Policy Filtering"})
	require.NoError(t, err)

	// Explicit auto-read-only on OpenCode with requested transports ["native-cli", "acp-v1"]
	// must skip unsupported native-cli and select acp-v1.
	spawnedExplicit, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-opencode-explicit-ro",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessOpenCodeCLI},
			Transports: &[]string{protocol.TransportNativeCLI, protocol.TransportACP},
			Preferences: &protocol.InstanceExecutionPreferences{
				NodeIDs: &[]string{"node-opencode-explicit"},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, spawnedExplicit.Allocation)
	assert.Equal(t, "node-opencode-explicit", spawnedExplicit.Allocation.NodeID)
	assert.Equal(t, protocol.TransportACP, spawnedExplicit.Allocation.Transport)

	// Worker-inherited default auto-read-only on OpenCode (task/instance omits approvalPolicy)
	// with requested transports ["native-cli", "acp-v1"] must also skip native-cli and select acp-v1.
	spawnedInherited, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-opencode-inherited-ro",
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessOpenCodeCLI},
			Transports: &[]string{protocol.TransportNativeCLI, protocol.TransportACP},
			Preferences: &protocol.InstanceExecutionPreferences{
				NodeIDs: &[]string{"node-opencode-default-ro"},
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, spawnedInherited.Allocation)
	assert.Equal(t, "node-opencode-default-ro", spawnedInherited.Allocation.NodeID)
	assert.Equal(t, protocol.TransportACP, spawnedInherited.Allocation.Transport)

	// Explicit native-cli + auto-read-only must be rejected even on Codex, while allowing both selects acp-v1.
	registerTestLiveNode(t, httpServer, service, "node-codex-both", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessCodexCLI,
		Label:                          "Codex",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gpt-5.4"},
		Transports:                     []string{protocol.TransportNativeCLI, protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
		SupportsApprovalPolicyOverride: true,
	}})

	_, nativeOnlyErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-codex-native-only-ro",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
			Transports: &[]string{protocol.TransportNativeCLI},
		},
	})
	require.Error(t, nativeOnlyErr)
	assert.Contains(t, nativeOnlyErr.Error(), "cannot enforce approvalPolicy")

	spawnedCodexACP, err := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-codex-auto-ro-selects-acp",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessCodexCLI},
			Transports: &[]string{protocol.TransportNativeCLI, protocol.TransportACP},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, spawnedCodexACP.Allocation)
	assert.Equal(t, protocol.TransportACP, spawnedCodexACP.Allocation.Transport)

	// Antigravity ACP bridge does not emit ACP permission callbacks, so auto-read-only must be rejected.
	registerTestLiveNode(t, httpServer, service, "node-antigravity-acp", workspaceRoot, []protocol.HarnessProfile{{
		ID:                             protocol.HarnessAntigravityCLI,
		Label:                          "Antigravity",
		Available:                      true,
		AuthMode:                       "local-account",
		Models:                         []string{"gemini-2.5-pro"},
		Transports:                     []string{protocol.TransportACP},
		ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
		SupportsApprovalPolicyOverride: true,
	}})

	_, antigravityROErr := service.SpawnInstance(caller, SpawnInstanceInput{
		ThreadID:       thread.ID,
		IdempotencyKey: "spawn-antigravity-auto-ro-denied",
		ApprovalPolicy: protocol.ApprovalPolicyAutoReadOnly,
		Requirements: &protocol.InstanceExecutionRequirements{
			HarnessIDs: &[]string{protocol.HarnessAntigravityCLI},
		},
	})
	require.Error(t, antigravityROErr)
	assert.Contains(t, antigravityROErr.Error(), "cannot enforce approvalPolicy")

	// Explicit approvalPolicy: "manual" on a Claude auto worker must reject native-cli and select acp-v1 when offered.
	t.Run("claude auto worker rejects native-cli for manual override and selects acp-v1", func(t *testing.T) {
		claudeStore, storeErr := store.Open(t.TempDir())
		require.NoError(t, storeErr)
		defer claudeStore.Close()

		claudeService, serviceErr := NewService(ServiceOptions{
			Store: claudeStore,
			Token: "master-secret-token",
		})
		require.NoError(t, serviceErr)
		defer claudeService.Close()

		claudeHTTPServer := httptest.NewServer(claudeService.Handler())
		defer claudeHTTPServer.Close()

		claudeWorkspaceRoot := t.TempDir()
		registerTestLiveNode(t, claudeHTTPServer, claudeService, "node-claude-auto-both", claudeWorkspaceRoot, []protocol.HarnessProfile{{
			ID:                             protocol.HarnessClaudeCLI,
			Label:                          "Claude",
			Available:                      true,
			AuthMode:                       "local-account",
			Models:                         []string{"claude-sonnet-4-6"},
			Transports:                     []string{protocol.TransportNativeCLI, protocol.TransportACP},
			ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
			SupportsApprovalPolicyOverride: true,
		}})

		claudeThread, _, threadErr := claudeService.CreateThread(caller, CreateThreadInput{Title: "Claude Manual Override"})
		require.NoError(t, threadErr)

		_, claudeNativeManualErr := claudeService.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       claudeThread.ID,
			IdempotencyKey: "spawn-claude-native-manual-denied",
			ApprovalPolicy: protocol.ApprovalPolicyManual,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessClaudeCLI},
				Transports: &[]string{protocol.TransportNativeCLI},
			},
		})
		require.Error(t, claudeNativeManualErr)
		assert.Contains(t, claudeNativeManualErr.Error(), "cannot enforce approvalPolicy")

		spawnedClaudeManualACP, spawnErr := claudeService.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       claudeThread.ID,
			IdempotencyKey: "spawn-claude-manual-selects-acp",
			ApprovalPolicy: protocol.ApprovalPolicyManual,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessClaudeCLI},
				Transports: &[]string{protocol.TransportNativeCLI, protocol.TransportACP},
			},
		})
		require.NoError(t, spawnErr)
		require.NotNil(t, spawnedClaudeManualACP.Allocation)
		assert.Equal(t, protocol.TransportACP, spawnedClaudeManualACP.Allocation.Transport)
	})

	// Explicit approvalPolicy: "manual" on a Codex native-cli-only worker must also be rejected.
	t.Run("codex native-cli rejects explicit manual override while acp-v1 succeeds", func(t *testing.T) {
		codexStore, storeErr := store.Open(t.TempDir())
		require.NoError(t, storeErr)
		defer codexStore.Close()

		codexService, serviceErr := NewService(ServiceOptions{
			Store: codexStore,
			Token: "master-secret-token",
		})
		require.NoError(t, serviceErr)
		defer codexService.Close()

		codexHTTPServer := httptest.NewServer(codexService.Handler())
		defer codexHTTPServer.Close()

		codexWorkspaceRoot := t.TempDir()
		registerTestLiveNode(t, codexHTTPServer, codexService, "node-codex-auto-both", codexWorkspaceRoot, []protocol.HarnessProfile{{
			ID:                             protocol.HarnessCodexCLI,
			Label:                          "Codex",
			Available:                      true,
			AuthMode:                       "local-account",
			Models:                         []string{"gpt-5.4"},
			Transports:                     []string{protocol.TransportNativeCLI, protocol.TransportACP},
			ApprovalPolicy:                 protocol.ApprovalPolicyAuto,
			SupportsApprovalPolicyOverride: true,
		}})

		codexThread, _, threadErr := codexService.CreateThread(caller, CreateThreadInput{Title: "Codex Manual Override"})
		require.NoError(t, threadErr)

		_, codexNativeManualErr := codexService.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       codexThread.ID,
			IdempotencyKey: "spawn-codex-native-manual-denied",
			ApprovalPolicy: protocol.ApprovalPolicyManual,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessCodexCLI},
				Transports: &[]string{protocol.TransportNativeCLI},
			},
		})
		require.Error(t, codexNativeManualErr)
		assert.Contains(t, codexNativeManualErr.Error(), "cannot enforce approvalPolicy")

		spawnedCodexManualACP, spawnErr := codexService.SpawnInstance(caller, SpawnInstanceInput{
			ThreadID:       codexThread.ID,
			IdempotencyKey: "spawn-codex-manual-selects-acp",
			ApprovalPolicy: protocol.ApprovalPolicyManual,
			Requirements: &protocol.InstanceExecutionRequirements{
				HarnessIDs: &[]string{protocol.HarnessCodexCLI},
				Transports: &[]string{protocol.TransportNativeCLI, protocol.TransportACP},
			},
		})
		require.NoError(t, spawnErr)
		require.NotNil(t, spawnedCodexManualACP.Allocation)
		assert.Equal(t, protocol.TransportACP, spawnedCodexManualACP.Allocation.Transport)
	})
}

func TestMCPToolSchemasAndThreadContextApprovalFieldConsistency(t *testing.T) {
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := NewService(ServiceOptions{
		Store: openedStore,
		Token: "secret-token",
	})
	require.NoError(t, err)
	defer service.Close()

	definitions := OrchestratorToolDefinitions()
	definitionsByName := map[string]MCPToolDefinition{}
	for _, definition := range definitions {
		definitionsByName[definition.Name] = definition
	}

	threadContextDefinition := definitionsByName["get_thread_context"]
	assert.Contains(t, threadContextDefinition.Description, "pendingApprovals")
	assert.Contains(t, threadContextDefinition.Description, "approvals")
	require.NotNil(t, threadContextDefinition.OutputSchema)
	threadContextProperties := threadContextDefinition.OutputSchema["properties"].(map[string]any)
	assert.Contains(t, threadContextProperties, "pendingApprovals")
	assert.Contains(t, threadContextProperties, "approvals")

	listApprovalsDefinition := definitionsByName["list_approvals"]
	require.NotNil(t, listApprovalsDefinition.OutputSchema)
	listApprovalsProperties := listApprovalsDefinition.OutputSchema["properties"].(map[string]any)
	assert.Contains(t, listApprovalsProperties, "approvals")

	spawnDefinition := definitionsByName["spawn_instance"]
	spawnProperties := spawnDefinition.InputSchema["properties"].(map[string]any)
	assert.Equal(t, protocol.ApprovalPolicies, spawnProperties["approvalPolicy"].(map[string]any)["enum"])

	submitDefinition := definitionsByName["submit_tasks"]
	submitTaskProperties := submitDefinition.InputSchema["properties"].(map[string]any)["tasks"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)
	assert.Equal(t, protocol.ApprovalPolicies, submitTaskProperties["approvalPolicy"].(map[string]any)["enum"])

	// Exercise get_thread_context and list_approvals over the actual MCP HTTP endpoint so OutputSchema validation runs.
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "mcp-test"}
	thread, _, err := service.CreateThread(caller, CreateThreadInput{Title: "MCP OutputSchema Test"})
	require.NoError(t, err)

	httpServer := httptest.NewServer(service.Handler())
	defer httpServer.Close()

	callMCP := func(sessionID string, method string, parameters any) (string, []byte, map[string]any) {
		t.Helper()
		payload, marshalErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  parameters,
		})
		require.NoError(t, marshalErr)
		request, requestErr := http.NewRequestWithContext(t.Context(), http.MethodPost, httpServer.URL+"/mcp", bytes.NewReader(payload))
		require.NoError(t, requestErr)
		request.Header.Set("Authorization", "Bearer secret-token")
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Accept", "application/json, text/event-stream")
		request.Header.Set("MCP-Protocol-Version", "2025-06-18")
		if sessionID != "" {
			request.Header.Set("Mcp-Session-Id", sessionID)
		}
		response, doErr := http.DefaultClient.Do(request)
		require.NoError(t, doErr)
		defer response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode)
		var rawBuffer bytes.Buffer
		_, copyErr := rawBuffer.ReadFrom(response.Body)
		require.NoError(t, copyErr)
		rawBytes := rawBuffer.Bytes()
		var decoded map[string]any
		require.NoError(t, json.Unmarshal(rawBytes, &decoded))
		return response.Header.Get("Mcp-Session-Id"), rawBytes, decoded
	}

	sessionID, _, _ := callMCP("", "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "test-client", "version": "1.0.0"},
	})
	require.NotEmpty(t, sessionID)

	_, listToolsRaw, listToolsResponse := callMCP(sessionID, "tools/list", map[string]any{})
	assert.NotContains(t, string(listToolsRaw), `"outputSchema":null`)
	assert.NotContains(t, string(listToolsRaw), `"outputSchema": null`)
	listedTools := listToolsResponse["result"].(map[string]any)["tools"].([]any)
	toolsByName := map[string]map[string]any{}
	for _, rawTool := range listedTools {
		toolMap := rawTool.(map[string]any)
		toolsByName[toolMap["name"].(string)] = toolMap
	}
	_, createHasOutputSchema := toolsByName["create_thread"]["outputSchema"]
	assert.False(t, createHasOutputSchema, "tools without an OutputSchema must omit outputSchema")
	_, threadContextOutputIsObject := toolsByName["get_thread_context"]["outputSchema"].(map[string]any)
	assert.True(t, threadContextOutputIsObject, "get_thread_context must advertise an object outputSchema")
	_, listApprovalsOutputIsObject := toolsByName["list_approvals"]["outputSchema"].(map[string]any)
	assert.True(t, listApprovalsOutputIsObject, "list_approvals must advertise an object outputSchema")

	_, _, threadContextResponse := callMCP(sessionID, "tools/call", map[string]any{
		"name":      "get_thread_context",
		"arguments": map[string]any{"threadId": thread.ID},
	})
	contextResult := threadContextResponse["result"].(map[string]any)
	assert.NotEqual(t, true, contextResult["isError"])
	structuredContext := contextResult["structuredContent"].(map[string]any)
	assert.Equal(t, []any{}, structuredContext["pendingApprovals"])
	assert.Equal(t, []any{}, structuredContext["approvals"])

	_, _, listResponse := callMCP(sessionID, "tools/call", map[string]any{
		"name":      "list_approvals",
		"arguments": map[string]any{"threadId": thread.ID},
	})
	listResult := listResponse["result"].(map[string]any)
	assert.NotEqual(t, true, listResult["isError"])
	structuredList := listResult["structuredContent"].(map[string]any)
	assert.Equal(t, []any{}, structuredList["approvals"])
}
