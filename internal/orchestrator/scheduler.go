package orchestrator

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

const (
	RateLimitedOfferingCooldownDuration    = 60 * time.Second
	QuotaExhaustedOfferingCooldownDuration = 15 * time.Minute
)

type offeringCooldownKey struct {
	nodeID    string
	harnessID string
	model     string
}

type offeringCooldownBook struct {
	mutex   sync.Mutex
	entries map[offeringCooldownKey]protocol.OfferingCooldown
}

var serviceOfferingCooldowns sync.Map

func (service *Service) cooldownBook() *offeringCooldownBook {
	if existing, found := serviceOfferingCooldowns.Load(service); found {
		return existing.(*offeringCooldownBook)
	}
	created := &offeringCooldownBook{
		entries: map[offeringCooldownKey]protocol.OfferingCooldown{},
	}
	actual, _ := serviceOfferingCooldowns.LoadOrStore(service, created)
	return actual.(*offeringCooldownBook)
}

func cooldownDurationForErrorKind(errorKind string) time.Duration {
	switch strings.TrimSpace(errorKind) {
	case protocol.RunErrorKindQuotaExhausted:
		return QuotaExhaustedOfferingCooldownDuration
	case protocol.RunErrorKindRateLimited:
		return RateLimitedOfferingCooldownDuration
	default:
		return 0
	}
}

func normalizeOfferingModel(model string) string {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return "default"
	}
	return trimmed
}

func (service *Service) recordOfferingCooldown(cooldown protocol.OfferingCooldown) {
	if cooldown.NodeID == "" || cooldown.HarnessID == "" || !protocol.IsQuotaOrRateLimitErrorKind(cooldown.ErrorKind) {
		return
	}
	cooldown.Model = normalizeOfferingModel(cooldown.Model)
	book := service.cooldownBook()
	book.mutex.Lock()
	book.entries[offeringCooldownKey{
		nodeID:    cooldown.NodeID,
		harnessID: cooldown.HarnessID,
		model:     cooldown.Model,
	}] = cooldown
	book.mutex.Unlock()
}

func (service *Service) clearOfferingCooldown(nodeID, harnessID, model string) {
	if nodeID == "" || harnessID == "" {
		return
	}
	book := service.cooldownBook()
	book.mutex.Lock()
	delete(book.entries, offeringCooldownKey{
		nodeID:    nodeID,
		harnessID: harnessID,
		model:     normalizeOfferingModel(model),
	})
	book.mutex.Unlock()
}

func (service *Service) activeOfferingCooldownsInState(
	state *store.State,
	filterNodeID string,
	referenceTime time.Time,
) []protocol.OfferingCooldown {
	merged := map[offeringCooldownKey]protocol.OfferingCooldown{}

	book := service.cooldownBook()
	book.mutex.Lock()
	for key, entry := range book.entries {
		if !entry.IsActiveAt(referenceTime) {
			delete(book.entries, key)
			continue
		}
		if filterNodeID != "" && entry.NodeID != filterNodeID {
			continue
		}
		merged[key] = entry
	}
	book.mutex.Unlock()

	if state != nil {
		latestCompletedAt := map[offeringCooldownKey]time.Time{}
		for _, runRecord := range state.Runs {
			if runRecord.Status != "completed" || runRecord.FinishedAt == nil {
				continue
			}
			if filterNodeID != "" && runRecord.NodeID != filterNodeID {
				continue
			}
			finishedTime, valid := protocol.ParseTimestamp(*runRecord.FinishedAt)
			if !valid {
				continue
			}
			key := offeringCooldownKey{
				nodeID:    runRecord.NodeID,
				harnessID: runRecord.HarnessID,
				model:     normalizeOfferingModel(runRecord.Model),
			}
			if previous, exists := latestCompletedAt[key]; !exists || finishedTime.After(previous) {
				latestCompletedAt[key] = finishedTime
			}
		}

		for _, runRecord := range state.Runs {
			if runRecord.Status != "failed" || !protocol.IsQuotaOrRateLimitErrorKind(runRecord.ErrorKind) || runRecord.FinishedAt == nil {
				continue
			}
			if filterNodeID != "" && runRecord.NodeID != filterNodeID {
				continue
			}
			occurredTime, valid := protocol.ParseTimestamp(*runRecord.FinishedAt)
			if !valid {
				continue
			}
			duration := cooldownDurationForErrorKind(runRecord.ErrorKind)
			if duration <= 0 {
				continue
			}
			expiresTime := occurredTime.Add(duration)
			if !referenceTime.Before(expiresTime) {
				continue
			}
			key := offeringCooldownKey{
				nodeID:    runRecord.NodeID,
				harnessID: runRecord.HarnessID,
				model:     normalizeOfferingModel(runRecord.Model),
			}
			if completedTime, hasCompleted := latestCompletedAt[key]; hasCompleted && !completedTime.Before(occurredTime) {
				continue
			}
			detail := ""
			if runRecord.Error != nil {
				detail = *runRecord.Error
			}
			candidate := protocol.OfferingCooldown{
				NodeID:     runRecord.NodeID,
				HarnessID:  runRecord.HarnessID,
				Model:      key.model,
				ErrorKind:  runRecord.ErrorKind,
				Detail:     detail,
				RunID:      runRecord.ID,
				OccurredAt: *runRecord.FinishedAt,
				ExpiresAt:  expiresTime.UTC().Format(time.RFC3339Nano),
			}
			existing, alreadyPresent := merged[key]
			if !alreadyPresent {
				merged[key] = candidate
				continue
			}
			existingExpires, existingValid := protocol.ParseTimestamp(existing.ExpiresAt)
			if !existingValid || expiresTime.After(existingExpires) {
				merged[key] = candidate
			}
		}
	}

	cooldowns := make([]protocol.OfferingCooldown, 0, len(merged))
	for _, entry := range merged {
		cooldowns = append(cooldowns, entry)
	}
	slices.SortFunc(cooldowns, func(left, right protocol.OfferingCooldown) int {
		if compared := cmp.Compare(left.NodeID, right.NodeID); compared != 0 {
			return compared
		}
		if compared := cmp.Compare(left.HarnessID, right.HarnessID); compared != 0 {
			return compared
		}
		return cmp.Compare(left.Model, right.Model)
	})
	return cooldowns
}

func isOfferingCooledDown(cooldowns []protocol.OfferingCooldown, nodeID, harnessID, model string) bool {
	normalizedModel := normalizeOfferingModel(model)
	for _, entry := range cooldowns {
		if entry.NodeID == nodeID && entry.HarnessID == harnessID && entry.Model == normalizedModel {
			return true
		}
	}
	return false
}

func hasAnyHarnessCooldown(cooldowns []protocol.OfferingCooldown, nodeID, harnessID string) bool {
	for _, entry := range cooldowns {
		if entry.NodeID == nodeID && entry.HarnessID == harnessID {
			return true
		}
	}
	return false
}

type matchedOffering struct {
	node          protocol.ComputeNode
	harnessID     string
	model         string
	transport     string
	workspaceRoot string
	workspacePath string
	cooledDown    bool
	preferenceHit int
	activeRuns    int
}

func (service *Service) TriggerSchedule() {
	select {
	case service.scheduleWakeup <- struct{}{}:
	default:
	}
}

func (service *Service) runSchedulerLoop(operationContext context.Context) {
	for {
		select {
		case <-operationContext.Done():
			return
		case <-service.scheduleWakeup:
			service.scheduleReadyTasks()
		}
	}
}

func (service *Service) scheduleReadyTasks() {
	type pendingProvision struct {
		nodeID     string
		instance   protocol.AgentInstance
		allocation protocol.InstanceAllocation
	}
	type pendingDispatch struct {
		nodeID  string
		message protocol.MasterControlMessage
	}

	var provisions []pendingProvision
	var dispatches []pendingDispatch
	var drains []struct {
		nodeID       string
		instanceID   string
		allocationID string
	}

	_, _ = service.store.Mutate(func(state *store.State, mutation *store.Mutation) error {
		readyTasks := make([]protocol.Task, 0)
		for _, task := range state.Tasks {
			if task.Status == "ready" &&
				task.EffectiveExecutionMode() == protocol.TaskExecutionModeDispatched &&
				!protocol.IsLobbyThreadID(task.ThreadID) {
				readyTasks = append(readyTasks, task)
			}
		}
		if len(readyTasks) == 0 {
			return nil
		}

		slices.SortFunc(readyTasks, func(left, right protocol.Task) int {
			if compared := cmp.Compare(left.CreatedAt, right.CreatedAt); compared != 0 {
				return compared
			}
			return cmp.Compare(left.ID, right.ID)
		})

		nowText := service.nowUTC()

		for _, readyTask := range readyTasks {
			task := state.Tasks[readyTask.ID]
			if task.Status != "ready" {
				continue
			}

			effectiveRequirements := mergeProjectProfileRequirements(state, task.Requirements)
			if unavailableReason := permanentlyUnavailableTaskLeaseReasonInState(state, task, effectiveRequirements); unavailableReason != "" {
				task.Status = "blocked"
				task.BlockerKind = protocol.TaskBlockerKindWorkspaceLeaseUnavailable
				task.BlockerReason = unavailableReason
				task.PlacementDiagnostic = nil
				task.UpdatedAt = nowText
				state.Tasks[task.ID] = task
				recomputeThreadTaskReadiness(state, task.ThreadID, nowText)
				if thread, hasThread := state.Threads[task.ThreadID]; hasThread && !isCoordinatorOwnedTask(thread, task) {
					summary := fmt.Sprintf("Task %q (%s) became blocked: %s", task.Title, task.ID, unavailableReason)
					service.scheduleCoordinatorWakeInState(state, mutation, task.ThreadID, "task.blocked", summary, "", 0, nowText)
				}
				continue
			}
			effectiveOverride := task.PlacementOverride
			if retainedLease, hasRetained := retainedWorkspaceLeaseForTask(state, task); hasRetained {
				if effectiveOverride == nil {
					effectiveOverride = &protocol.PlacementOverride{NodeID: retainedLease.NodeID}
				} else if effectiveOverride.NodeID == "" {
					overrideCopy := *effectiveOverride
					overrideCopy.NodeID = retainedLease.NodeID
					effectiveOverride = &overrideCopy
				}
			}

			if resident, allocation, found := service.findReusableResident(state, task, effectiveRequirements); found {
				dispatchMessage := service.assignTaskToResident(state, &task, &resident, &allocation, effectiveRequirements, nowText)
				dispatches = append(dispatches, pendingDispatch{
					nodeID:  allocation.NodeID,
					message: dispatchMessage,
				})
				continue
			}

			if task.PlacementInstanceID != "" {
				pinnedInstance, exists := state.Instances[task.PlacementInstanceID]
				if !exists || protocol.IsTerminalInstanceStatus(pinnedInstance.Status) || pinnedInstance.Status == "draining" {
					task.Status = "failed"
					task.Summary = fmt.Sprintf("pinned instance %s is no longer available", task.PlacementInstanceID)
					task.UpdatedAt = nowText
					task.FinishedAt = nowText
					state.Tasks[task.ID] = task
					recomputeThreadTaskReadiness(state, task.ThreadID, nowText)
					continue
				}
				task.PlacementDiagnostic = &protocol.PlacementDiagnostic{
					EvaluatedAt:     nowText,
					EligibleNodeIDs: []string{},
					Unsatisfied: []protocol.UnsatisfiedRequirement{{
						Kind:        "instance",
						Requirement: "placementInstanceId=" + pinnedInstance.ID,
						InstanceID:  pinnedInstance.ID,
						Detail:      fmt.Sprintf("pinned instance %s is currently %s", pinnedInstance.ID, pinnedInstance.Status),
					}},
				}
				state.Tasks[task.ID] = task
				continue
			}

			if service.hasProvisioningCompatibleInstance(state, task.ThreadID, effectiveRequirements, effectiveOverride) {
				continue
			}

			selection, diagnostic := service.selectOfferingForRequirements(state, effectiveRequirements, effectiveOverride, true)
			if selection == nil {
				if drainedNodeID, drainedInstanceID, drainedAllocationID, didDrain := service.evictIdleAutoManagedInstance(state, effectiveRequirements, effectiveOverride, nowText); didDrain {
					drains = append(drains, struct {
						nodeID       string
						instanceID   string
						allocationID string
					}{nodeID: drainedNodeID, instanceID: drainedInstanceID, allocationID: drainedAllocationID})
				}
				task.PlacementDiagnostic = &diagnostic
				state.Tasks[task.ID] = task
				continue
			}

			timeoutSeconds := 300
			expiresAt := extendLeaseTimestamp(nowText, timeoutSeconds)
			instanceID := protocol.NewIdentifier("inst")
			allocationID := protocol.NewIdentifier("alloc")

			instance := protocol.AgentInstance{
				ID:       instanceID,
				ThreadID: task.ThreadID,
				Creator:  protocol.InstanceCreator{Kind: "operator", OperatorID: "scheduler"},
				Delegation: protocol.InstanceDelegationPolicy{
					CanDelegate: false,
				},
				Lease: protocol.InstanceLease{
					IdleTimeoutSeconds: timeoutSeconds,
					ExpiresAt:          expiresAt,
				},
				Status:      "provisioning",
				AutoManaged: true,
				CreatedAt:   nowText,
				UpdatedAt:   nowText,
			}
			allocation := protocol.InstanceAllocation{
				ID:         allocationID,
				InstanceID: instanceID,
				NodeID:     selection.node.ID,
				HarnessID:  selection.harnessID,
				Model:      selection.model,
				Transport:  selection.transport,
				Workspace:  selection.workspacePath,
				Lease: protocol.InstanceLease{
					IdleTimeoutSeconds: timeoutSeconds,
					ExpiresAt:          expiresAt,
				},
				Status:    "provisioning",
				CreatedAt: nowText,
				UpdatedAt: nowText,
			}
			state.Instances[instanceID] = instance
			state.Allocations[allocationID] = allocation
			mailbox := service.ensureInstanceMailboxInState(state, instance, allocation, nowText)
			instance.Handle = mailbox.Handle
			state.Instances[instanceID] = instance
			delivery := store.InstanceDelivery{
				ID:           protocol.NewIdentifier("idlv"),
				NodeID:       selection.node.ID,
				InstanceID:   instanceID,
				AllocationID: allocationID,
				Kind:         "provision",
				CreatedAt:    nowText,
			}
			state.InstanceDeliveries[delivery.ID] = delivery

			provisions = append(provisions, pendingProvision{
				nodeID:     selection.node.ID,
				instance:   instance,
				allocation: allocation,
			})
		}

		if len(provisions) > 0 || len(dispatches) > 0 || len(drains) > 0 {
			mutation.OnCommit(func() {
				for _, drainItem := range drains {
					_ = service.sendToSlave(drainItem.nodeID, protocol.MasterControlMessage{
						Type:         "instance.release",
						InstanceID:   drainItem.instanceID,
						AllocationID: drainItem.allocationID,
						Mode:         "drain",
						At:           service.nowUTC(),
					})
				}
				for _, provisionItem := range provisions {
					instanceCopy := provisionItem.instance
					allocationCopy := provisionItem.allocation
					service.logger.Info(
						"schedule",
						"provisioning instance",
						activitylog.String("instance", instanceCopy.ID),
						activitylog.String("node", provisionItem.nodeID),
						activitylog.String("harness", allocationCopy.HarnessID),
						activitylog.String("model", allocationCopy.Model),
						activitylog.String("thread", instanceCopy.ThreadID),
					)
					_ = service.sendToSlave(provisionItem.nodeID, protocol.MasterControlMessage{
						Type:       "instance.provision",
						Instance:   &instanceCopy,
						Allocation: &allocationCopy,
						At:         service.nowUTC(),
					})
				}
				for _, dispatchItem := range dispatches {
					taskID := ""
					harnessID := ""
					modelName := ""
					if dispatchItem.message.Run != nil {
						harnessID = dispatchItem.message.Run.HarnessID
						modelName = dispatchItem.message.Run.Model
						if dispatchItem.message.Run.TaskID != nil {
							taskID = *dispatchItem.message.Run.TaskID
						}
					}
					service.logger.Info(
						"run",
						"dispatched",
						activitylog.String("run", dispatchItem.message.RunID),
						activitylog.String("task", taskID),
						activitylog.String("node", dispatchItem.nodeID),
						activitylog.String("harness", harnessID),
						activitylog.String("model", modelName),
						activitylog.String("instance", dispatchItem.message.InstanceID),
					)
					_ = service.sendToSlave(dispatchItem.nodeID, dispatchItem.message)
				}
			})
		}
		return nil
	})
}

func (service *Service) findReusableResident(
	state *store.State,
	task protocol.Task,
	requirements protocol.ExecutionRequirements,
) (protocol.AgentInstance, protocol.InstanceAllocation, bool) {
	type candidate struct {
		instance          protocol.AgentInstance
		allocation        protocol.InstanceAllocation
		preferredInstance bool
		cooledDown        bool
		hasBinding        bool
		preferenceHit     int
		activeRuns        int
	}

	activeCooldowns := service.activeOfferingCooldownsInState(state, "", service.now())
	var candidates []candidate

	retainedLease, hasRetainedLease := retainedWorkspaceLeaseForTask(state, task)
	boundCoordinatorID := ""
	if thread, hasThread := state.Threads[task.ThreadID]; hasThread &&
		thread.Orchestrator != nil &&
		thread.Orchestrator.Kind == "instance" {
		boundCoordinatorID = thread.Orchestrator.InstanceID
	}

	for _, instance := range state.Instances {
		if instance.ThreadID != task.ThreadID {
			continue
		}
		if instance.Status != "ready" && instance.Status != "idle" {
			continue
		}
		if task.PlacementInstanceID != "" && instance.ID != task.PlacementInstanceID {
			continue
		}
		if task.PlacementInstanceID == "" && boundCoordinatorID != "" && instance.ID == boundCoordinatorID {
			continue
		}
		allocation, hasAlloc := state.ActiveAllocationForInstance(instance.ID)
		if !hasAlloc || allocation.Status != "active" {
			continue
		}
		if task.PlacementOverride != nil && task.PlacementOverride.NodeID != "" && allocation.NodeID != task.PlacementOverride.NodeID {
			continue
		}
		if hasRetainedLease && allocation.NodeID != retainedLease.NodeID {
			continue
		}

		node, nodeExists := state.Nodes[allocation.NodeID]
		if !nodeExists || !service.isNodeLiveAndSynced(node.ID) || isNodeUpdatingInState(state, node.ID) {
			continue
		}
		activeRuns := countActiveRunsOnNode(state, node.ID)
		if activeRuns >= node.Concurrency {
			continue
		}

		if len(requirements.HarnessIDs) > 0 && !slices.Contains(requirements.HarnessIDs, allocation.HarnessID) {
			continue
		}
		if len(requirements.Models) > 0 && !slices.Contains(requirements.Models, allocation.Model) {
			continue
		}
		if len(requirements.Transports) > 0 && !slices.Contains(requirements.Transports, allocation.Transport) {
			continue
		}
		instancePolicy := ""
		if instance.Requirements.ApprovalPolicy != nil {
			instancePolicy = *instance.Requirements.ApprovalPolicy
		}
		requestedRunPolicy := effectiveRunRequestedApprovalPolicy(requirements, instance)
		if requirements.ApprovalPolicy != "" && instancePolicy != "" &&
			!protocol.ApprovalPolicyPermits(instancePolicy, requirements.ApprovalPolicy) {
			continue
		}
		if requestedRunPolicy != "" && !nodeHarnessPermitsApprovalPolicy(node, allocation.HarnessID, requestedRunPolicy) {
			continue
		}
		effectivePolicy, policyErr := protocol.EffectiveApprovalPolicy(nodeHarnessApprovalPolicy(node, allocation.HarnessID), requestedRunPolicy)
		if policyErr != nil ||
			!protocol.TransportSupportsApprovalPolicy(allocation.HarnessID, allocation.Transport, effectivePolicy) ||
			!protocol.TransportSupportsRequestedApprovalPolicy(allocation.HarnessID, allocation.Transport, requestedRunPolicy) {
			continue
		}

		report := state.CapabilityReports[node.ID]
		if reason := checkNodeCapabilities(node, report, requirements); reason != "" {
			continue
		}
		repositoryReport := state.RepositoryReports[node.ID]
		_, resolvedSourcePath, workspaceFailure := resolveTaskWorkspaceInState(state, task.ThreadID, node, repositoryReport, requirements)
		if workspaceFailure != "" {
			continue
		}
		hasExplicitWorkspaceTarget := requirements.Workspace != nil && (requirements.Workspace.Path != "" || requirements.Workspace.Repository != "" || requirements.Workspace.SourceLeaseID != "")
		usesPinnedLeaseWorkspace := task.PlacementInstanceID != "" && (hasRetainedLease || (requirements.Workspace != nil && requirements.Workspace.SourceLeaseID != ""))
		requiresResolvedWorkspace := (hasExplicitWorkspaceTarget || (instance.AutoManaged && task.PlacementInstanceID == "")) && !usesPinnedLeaseWorkspace
		if requiresResolvedWorkspace && allocation.Workspace != resolvedSourcePath {
			continue
		}

		candidateWorkspace := allocation.Workspace
		if requiresResolvedWorkspace && resolvedSourcePath != "" {
			candidateWorkspace = resolvedSourcePath
		} else if candidateWorkspace == "" {
			candidateWorkspace = resolvedSourcePath
		}
		hasBinding := false
		switch {
		case hasRetainedLease:
			_, hasBinding = findIdleSessionBinding(
				state,
				instance.ID,
				allocation.ID,
				allocation.HarnessID,
				allocation.Transport,
				retainedLease.WorktreePath,
			)
		case requirements.Workspace != nil && requirements.Workspace.SourceLeaseID != "":
			if sourceLease, exists := state.WorkspaceLeases[strings.TrimSpace(requirements.Workspace.SourceLeaseID)]; exists && sourceLease.WorktreePath != "" {
				_, hasBinding = findIdleSessionBinding(
					state,
					instance.ID,
					allocation.ID,
					allocation.HarnessID,
					allocation.Transport,
					sourceLease.WorktreePath,
				)
			}
		case requirements.Workspace == nil || requirements.Workspace.Isolation == "":
			_, hasBinding = findIdleSessionBinding(
				state,
				instance.ID,
				allocation.ID,
				allocation.HarnessID,
				allocation.Transport,
				candidateWorkspace,
			)
		}

		cooledDown := isOfferingCooledDown(activeCooldowns, allocation.NodeID, allocation.HarnessID, allocation.Model)
		if cooledDown && instance.AutoManaged && task.PlacementInstanceID == "" {
			continue
		}

		candidates = append(candidates, candidate{
			instance:          instance,
			allocation:        allocation,
			preferredInstance: task.PreferredInstanceID != "" && instance.ID == task.PreferredInstanceID,
			cooledDown:        cooledDown,
			hasBinding:        hasBinding,
			preferenceHit:     scorePreferences(node, report, allocation.HarnessID, allocation.Model, requirements.Preferences),
			activeRuns:        activeRuns,
		})
	}

	if len(candidates) == 0 {
		return protocol.AgentInstance{}, protocol.InstanceAllocation{}, false
	}

	slices.SortFunc(candidates, func(left, right candidate) int {
		if task.PlacementInstanceID == "" && left.cooledDown != right.cooledDown {
			if !left.cooledDown {
				return -1
			}
			return 1
		}
		if left.preferredInstance != right.preferredInstance {
			if left.preferredInstance {
				return -1
			}
			return 1
		}
		if left.instance.AutoManaged != right.instance.AutoManaged {
			if !left.instance.AutoManaged {
				return -1
			}
			return 1
		}
		if left.hasBinding != right.hasBinding {
			if left.hasBinding {
				return -1
			}
			return 1
		}
		if compared := cmp.Compare(right.preferenceHit, left.preferenceHit); compared != 0 {
			return compared
		}
		if compared := cmp.Compare(left.activeRuns, right.activeRuns); compared != 0 {
			return compared
		}
		return cmp.Compare(left.instance.ID, right.instance.ID)
	})

	winner := candidates[0]
	return winner.instance, winner.allocation, true
}

func (service *Service) assignTaskToResident(
	state *store.State,
	task *protocol.Task,
	instance *protocol.AgentInstance,
	allocation *protocol.InstanceAllocation,
	requirements protocol.ExecutionRequirements,
	nowText string,
) protocol.MasterControlMessage {
	runID := protocol.NewIdentifier("run")
	attempt := task.AttemptCount + 1
	taskID := task.ID

	depth := 0
	var parentRunID *string
	if task.CreatedByRunID != "" {
		if parentRun, exists := state.Runs[task.CreatedByRunID]; exists {
			depth = parentRun.Depth + 1
			parentIDCopy := parentRun.ID
			parentRunID = &parentIDCopy
		}
	}

	workspacePath := allocation.Workspace
	node := state.Nodes[allocation.NodeID]
	repositoryReport := state.RepositoryReports[node.ID]
	workspaceRoot, resolvedSourcePath, _ := resolveTaskWorkspaceInState(state, task.ThreadID, node, repositoryReport, requirements)
	hasExplicitWorkspaceTarget := requirements.Workspace != nil && (requirements.Workspace.Path != "" || requirements.Workspace.Repository != "" || requirements.Workspace.SourceLeaseID != "")
	usesPinnedLeaseWorkspace := task.PlacementInstanceID != "" && (task.RetainedLeaseID != "" || (requirements.Workspace != nil && requirements.Workspace.SourceLeaseID != ""))
	requiresResolvedWorkspace := (hasExplicitWorkspaceTarget || (instance.AutoManaged && task.PlacementInstanceID == "")) && !usesPinnedLeaseWorkspace
	if requiresResolvedWorkspace && resolvedSourcePath != "" {
		workspacePath = resolvedSourcePath
	} else if workspacePath == "" {
		workspacePath = resolvedSourcePath
	}
	if workspacePath != "" && (workspaceRoot == "" || (workspacePath != workspaceRoot && !strings.HasPrefix(workspacePath, workspaceRoot+"/"))) {
		if matchedRoot := matchingWorkspaceRoot(node, workspacePath); matchedRoot != "" {
			workspaceRoot = matchedRoot
		}
	}

	var leaseGrantPtr *protocol.WorkspaceLeaseGrant
	var leaseIDPtr *string
	reusedLease := false
	if retainedLease, hasRetained := retainedWorkspaceLeaseForTask(state, *task); hasRetained && retainedLease.NodeID == node.ID {
		retainedLease.Status = "retained"
		retainedLease.RunID = runID
		retainedLease.UpdatedAt = nowText
		state.WorkspaceLeases[retainedLease.ID] = retainedLease
		leaseIDCopy := retainedLease.ID
		leaseIDPtr = &leaseIDCopy
		grant := retainedLease.Grant()
		leaseGrantPtr = &grant
		workspacePath = retainedLease.WorktreePath
		task.RetainedLeaseID = ""
		reusedLease = true
	} else if requirements.Workspace != nil && (requirements.Workspace.Isolation != "" || requirements.Workspace.SourceLeaseID != "") {
		lease := buildTaskWorkspaceLeaseInState(
			state,
			*task,
			runID,
			node.ID,
			workspaceRoot,
			workspacePath,
			requirements,
			nowText,
		)
		state.WorkspaceLeases[lease.ID] = lease
		leaseIDCopy := lease.ID
		leaseIDPtr = &leaseIDCopy
		grant := lease.Grant()
		leaseGrantPtr = &grant
		workspacePath = lease.WorktreePath
	}

	prompt := composeTaskPrompt(state, *task)

	var dispatchBindingPtr *protocol.DispatchSessionBinding
	var bindingIDPtr *string
	canResumeReadOnlyInspector := leaseGrantPtr != nil && leaseGrantPtr.ReadOnly && workspacePath != ""
	if leaseIDPtr == nil || reusedLease || canResumeReadOnlyInspector {
		if foundBinding, exists := findIdleSessionBinding(
			state,
			instance.ID,
			allocation.ID,
			allocation.HarnessID,
			allocation.Transport,
			workspacePath,
		); exists {
			bindingIDCopy := foundBinding.ID
			bindingIDPtr = &bindingIDCopy
			dispatchBindingPtr = &protocol.DispatchSessionBinding{
				ID:                foundBinding.ID,
				ProviderSessionID: foundBinding.ProviderSessionID,
				Transport:         foundBinding.Transport,
				ResumePrompt:      protocol.TruncateUTF8Head(prompt, protocol.SessionResumePromptMaximumBytes),
			}
		}
	}

	runRecord := protocol.Run{
		ID:                runID,
		ThreadID:          task.ThreadID,
		InstanceID:        instance.ID,
		AllocationID:      allocation.ID,
		NodeID:            allocation.NodeID,
		HarnessID:         allocation.HarnessID,
		Model:             allocation.Model,
		Workspace:         workspacePath,
		Prompt:            prompt,
		Status:            "queued",
		Output:            "",
		Depth:             depth,
		ParentRunID:       parentRunID,
		DispatchedAt:      &nowText,
		CreatedAt:         nowText,
		TaskID:            &taskID,
		Attempt:           &attempt,
		Transport:         allocation.Transport,
		ApprovalPolicy:    effectiveRunRequestedApprovalPolicy(requirements, *instance),
		ReadOnlyWorkspace: isRunReadOnlyWorkspace(requirements, *instance, leaseGrantPtr),
		SessionBindingID:  bindingIDPtr,
		WorkspaceLeaseID:  leaseIDPtr,
		WorkspaceReadOnly: leaseGrantPtr != nil && leaseGrantPtr.ReadOnly,
	}
	state.Runs[runID] = runRecord

	instance.Status = "busy"
	instance.UpdatedAt = nowText
	state.Instances[instance.ID] = *instance
	service.syncInstanceMailboxInState(state, instance.ID, nowText)

	task.Status = "running"
	task.AttemptCount = attempt
	task.PlacementDiagnostic = nil
	task.Assignment = &protocol.TaskAssignment{
		RunID:        runID,
		InstanceID:   instance.ID,
		AllocationID: allocation.ID,
		NodeID:       allocation.NodeID,
		Attempt:      attempt,
		AssignedAt:   nowText,
	}
	task.UpdatedAt = nowText
	state.Tasks[task.ID] = *task
	service.markCoordinatorRunDispatchedInState(state, task.ThreadID, instance.ID, task.ID, nowText)

	instanceSnapshot := *instance
	allocationSnapshot := *allocation
	return protocol.MasterControlMessage{
		Type:           "dispatch",
		At:             nowText,
		RunID:          runID,
		InstanceID:     instance.ID,
		AllocationID:   allocation.ID,
		Instance:       &instanceSnapshot,
		Allocation:     &allocationSnapshot,
		Run:            &runRecord,
		SessionBinding: dispatchBindingPtr,
		WorkspaceLease: leaseGrantPtr,
	}
}

func findIdleSessionBinding(
	state *store.State,
	instanceID string,
	allocationID string,
	harnessID string,
	transport string,
	workspacePath string,
) (protocol.HarnessSessionBinding, bool) {
	if !slices.Contains(protocol.HarnessTransports, transport) {
		return protocol.HarnessSessionBinding{}, false
	}
	var best protocol.HarnessSessionBinding
	found := false
	for _, binding := range state.SessionBindings {
		if binding.InstanceID != instanceID ||
			binding.AllocationID != allocationID ||
			binding.HarnessID != harnessID ||
			binding.Transport != transport ||
			binding.Workspace != workspacePath ||
			binding.Status != "idle" {
			continue
		}
		if !found ||
			binding.UpdatedAt > best.UpdatedAt ||
			(binding.UpdatedAt == best.UpdatedAt && binding.ID < best.ID) {
			best = binding
			found = true
		}
	}
	return best, found
}

func (service *Service) selectOfferingForRequirements(
	state *store.State,
	requirements protocol.ExecutionRequirements,
	override *protocol.PlacementOverride,
	requireInstanceSlot bool,
) (*matchedOffering, protocol.PlacementDiagnostic) {
	effectiveRequirements := mergeProjectProfileRequirements(state, requirements)
	referenceTime := service.now()
	nowText := referenceTime.UTC().Format(time.RFC3339Nano)
	activeCooldowns := service.activeOfferingCooldownsInState(state, "", referenceTime)
	diagnostic := protocol.PlacementDiagnostic{
		EvaluatedAt:     nowText,
		EligibleNodeIDs: []string{},
		Unsatisfied:     []protocol.UnsatisfiedRequirement{},
	}

	var offerings []matchedOffering

	for _, nodeID := range sortedNodeIDs(state) {
		node := state.Nodes[nodeID]
		if override != nil && override.NodeID != "" && nodeID != override.NodeID {
			continue
		}
		if !service.isNodeLiveAndSynced(nodeID) {
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "node-liveness",
				Requirement: "online-and-synced",
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s is offline or still synchronizing", nodeID),
			})
			continue
		}
		if update, updating := activeNodeUpdateInState(state, nodeID); updating {
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "node-updating",
				Requirement: "not-updating",
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s is updating to %s", nodeID, update.TargetVersion),
			})
			continue
		}

		activeRuns := countActiveRunsOnNode(state, nodeID)
		if !requireInstanceSlot && activeRuns >= node.Concurrency {
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "concurrency",
				Requirement: fmt.Sprintf("activeRuns<%d", node.Concurrency),
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s is at run concurrency (%d/%d)", nodeID, activeRuns, node.Concurrency),
			})
			continue
		}

		if requireInstanceSlot && node.InstanceCapacity != nil {
			occupying := countOccupyingAllocationsOnNode(state, nodeID)
			if occupying >= *node.InstanceCapacity {
				diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
					Kind:        "instance-capacity",
					Requirement: fmt.Sprintf("activeInstances<%d", *node.InstanceCapacity),
					NodeID:      nodeID,
					Detail:      fmt.Sprintf("node %s is at resident instance capacity (%d/%d)", nodeID, occupying, *node.InstanceCapacity),
				})
				continue
			}
		}

		report := state.CapabilityReports[nodeID]
		if capFailure := checkNodeCapabilities(node, report, effectiveRequirements); capFailure != "" {
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "capability",
				Requirement: capFailure,
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s does not satisfy %s", nodeID, capFailure),
			})
			continue
		}

		repositoryReport := state.RepositoryReports[nodeID]
		workspaceRoot, workspacePath, workspaceFailure := resolveWorkspaceForNodeInState(state, node, repositoryReport, effectiveRequirements)
		if workspaceFailure != "" {
			requirementLabel := "workspace-root"
			if effectiveRequirements.Workspace != nil {
				switch {
				case effectiveRequirements.Workspace.SourceLeaseID != "":
					requirementLabel = "sourceLeaseId:" + effectiveRequirements.Workspace.SourceLeaseID
				case effectiveRequirements.Workspace.Path == "" && effectiveRequirements.Workspace.Repository != "":
					requirementLabel = "repository:" + effectiveRequirements.Workspace.Repository
				case effectiveRequirements.Workspace.Path != "":
					requirementLabel = "path:" + effectiveRequirements.Workspace.Path
				}
			}
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "workspace",
				Requirement: requirementLabel,
				NodeID:      nodeID,
				Detail:      workspaceFailure,
			})
			continue
		}

		nodeMatchedOffering := false
		approvalPolicyRejected := false
		rejectedApprovalPolicy := effectiveRequirements.ApprovalPolicy
		for _, harnessProfile := range node.Harnesses {
			if !harnessProfile.Available {
				continue
			}
			if len(effectiveRequirements.HarnessIDs) > 0 && !slices.Contains(effectiveRequirements.HarnessIDs, harnessProfile.ID) {
				continue
			}

			selectedModel, modelCooledDown := chooseModelForOffering(harnessProfile, effectiveRequirements, nodeID, activeCooldowns)
			if selectedModel == "" && len(effectiveRequirements.Models) > 0 {
				continue
			}

			if chooseTransport(harnessProfile, effectiveRequirements, "", "") == "" {
				continue
			}

			if effectiveRequirements.ApprovalPolicy != "" &&
				!protocol.HarnessProfilePermitsApprovalPolicy(harnessProfile, effectiveRequirements.ApprovalPolicy) {
				approvalPolicyRejected = true
				continue
			}

			effectivePolicy, policyErr := protocol.EffectiveApprovalPolicy(harnessProfile.ApprovalPolicy, effectiveRequirements.ApprovalPolicy)
			if policyErr != nil {
				approvalPolicyRejected = true
				continue
			}

			selectedTransport := chooseTransport(harnessProfile, effectiveRequirements, effectivePolicy, effectiveRequirements.ApprovalPolicy)
			if selectedTransport == "" {
				approvalPolicyRejected = true
				if rejectedApprovalPolicy == "" {
					rejectedApprovalPolicy = effectivePolicy
				}
				continue
			}

			nodeMatchedOffering = true
			offerings = append(offerings, matchedOffering{
				node:          node,
				harnessID:     harnessProfile.ID,
				model:         selectedModel,
				transport:     selectedTransport,
				workspaceRoot: workspaceRoot,
				workspacePath: workspacePath,
				cooledDown:    modelCooledDown,
				preferenceHit: scorePreferences(node, report, harnessProfile.ID, selectedModel, effectiveRequirements.Preferences),
				activeRuns:    activeRuns,
			})
		}

		switch {
		case nodeMatchedOffering:
			diagnostic.EligibleNodeIDs = append(diagnostic.EligibleNodeIDs, nodeID)
		case approvalPolicyRejected:
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "approval-policy",
				Requirement: "approvalPolicy=" + rejectedApprovalPolicy,
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s cannot enforce approvalPolicy %q for matching harnesses (ceiling exceeded, unsupported transport, or worker lacks per-run approvalPolicy override support)", nodeID, rejectedApprovalPolicy),
			})
		default:
			diagnostic.Unsatisfied = append(diagnostic.Unsatisfied, protocol.UnsatisfiedRequirement{
				Kind:        "harness",
				Requirement: "harness/model/transport",
				NodeID:      nodeID,
				Detail:      fmt.Sprintf("node %s has no available harness matching requested harness/model/transport", nodeID),
			})
		}
	}

	if len(offerings) == 0 {
		return nil, diagnostic
	}

	slices.SortFunc(offerings, func(left, right matchedOffering) int {
		if left.cooledDown != right.cooledDown {
			if !left.cooledDown {
				return -1
			}
			return 1
		}
		if compared := cmp.Compare(right.preferenceHit, left.preferenceHit); compared != 0 {
			return compared
		}
		if compared := cmp.Compare(left.activeRuns, right.activeRuns); compared != 0 {
			return compared
		}
		if left.transport != right.transport {
			if left.transport == protocol.TransportACP {
				return -1
			}
			return 1
		}
		if compared := cmp.Compare(left.node.ID, right.node.ID); compared != 0 {
			return compared
		}
		return cmp.Compare(left.harnessID, right.harnessID)
	})

	winner := offerings[0]
	return &winner, diagnostic
}

func (service *Service) hasProvisioningCompatibleInstance(
	state *store.State,
	threadID string,
	requirements protocol.ExecutionRequirements,
	override *protocol.PlacementOverride,
) bool {
	for _, instance := range state.Instances {
		if instance.ThreadID != threadID || (instance.Status != "requested" && instance.Status != "provisioning") {
			continue
		}
		allocation, found := state.ActiveAllocationForInstance(instance.ID)
		if !found {
			continue
		}
		if override != nil && override.NodeID != "" && allocation.NodeID != override.NodeID {
			continue
		}
		if len(requirements.HarnessIDs) > 0 && !slices.Contains(requirements.HarnessIDs, allocation.HarnessID) {
			continue
		}
		if len(requirements.Transports) > 0 && !slices.Contains(requirements.Transports, allocation.Transport) {
			continue
		}
		instancePolicy := ""
		if instance.Requirements.ApprovalPolicy != nil {
			instancePolicy = *instance.Requirements.ApprovalPolicy
		}
		requestedRunPolicy := effectiveRunRequestedApprovalPolicy(requirements, instance)
		if requirements.ApprovalPolicy != "" && instancePolicy != "" &&
			!protocol.ApprovalPolicyPermits(instancePolicy, requirements.ApprovalPolicy) {
			continue
		}
		if node, exists := state.Nodes[allocation.NodeID]; exists {
			if requestedRunPolicy != "" && !nodeHarnessPermitsApprovalPolicy(node, allocation.HarnessID, requestedRunPolicy) {
				continue
			}
			effectivePolicy, policyErr := protocol.EffectiveApprovalPolicy(nodeHarnessApprovalPolicy(node, allocation.HarnessID), requestedRunPolicy)
			if policyErr != nil ||
				!protocol.TransportSupportsApprovalPolicy(allocation.HarnessID, allocation.Transport, effectivePolicy) ||
				!protocol.TransportSupportsRequestedApprovalPolicy(allocation.HarnessID, allocation.Transport, requestedRunPolicy) {
				continue
			}
		} else if requestedRunPolicy != "" && !protocol.TransportSupportsRequestedApprovalPolicy(allocation.HarnessID, allocation.Transport, requestedRunPolicy) {
			continue
		}
		requiresResolvedWorkspace := (requirements.Workspace != nil && (requirements.Workspace.Path != "" || requirements.Workspace.Repository != "" || requirements.Workspace.SourceLeaseID != "")) || instance.AutoManaged
		if requiresResolvedWorkspace {
			if node, exists := state.Nodes[allocation.NodeID]; exists {
				_, resolvedSourcePath, failure := resolveWorkspaceForNodeInState(state, node, state.RepositoryReports[node.ID], requirements)
				if failure != "" || allocation.Workspace != resolvedSourcePath {
					continue
				}
			}
		}
		return true
	}
	return false
}

func (service *Service) evictIdleAutoManagedInstance(
	state *store.State,
	requirements protocol.ExecutionRequirements,
	override *protocol.PlacementOverride,
	nowText string,
) (string, string, string, bool) {
	for _, instance := range state.Instances {
		if !instance.AutoManaged || (instance.Status != "ready" && instance.Status != "idle") {
			continue
		}
		allocation, found := state.ActiveAllocationForInstance(instance.ID)
		if !found {
			continue
		}
		if override != nil && override.NodeID != "" && allocation.NodeID != override.NodeID {
			continue
		}
		node, exists := state.Nodes[allocation.NodeID]
		if !exists || node.InstanceCapacity == nil {
			continue
		}
		if countOccupyingAllocationsOnNode(state, node.ID) < *node.InstanceCapacity {
			continue
		}
		_ = requirements
		instanceCopy := instance
		instanceCopy.Status = "draining"
		instanceCopy.UpdatedAt = nowText
		state.Instances[instance.ID] = instanceCopy
		state.ReleaseIntents[instance.ID] = protocol.InstanceReleaseIntent{
			InstanceID:  instance.ID,
			ThreadID:    instance.ThreadID,
			Mode:        "drain",
			RequestedAt: nowText,
			UpdatedAt:   nowText,
		}
		return node.ID, instance.ID, allocation.ID, true
	}
	return "", "", "", false
}

func mergeProjectProfileRequirements(
	state *store.State,
	requirements protocol.ExecutionRequirements,
) protocol.ExecutionRequirements {
	if requirements.ProjectProfileID == "" {
		return requirements
	}
	profile, exists := state.ProjectProfiles[requirements.ProjectProfileID]
	if !exists {
		return requirements
	}
	merged := requirements
	if len(merged.HarnessIDs) == 0 {
		merged.HarnessIDs = slices.Clone(profile.Requirements.HarnessIDs)
	}
	if len(merged.Models) == 0 {
		merged.Models = slices.Clone(profile.Requirements.Models)
	}
	if len(merged.Transports) == 0 {
		merged.Transports = slices.Clone(profile.Requirements.Transports)
	}
	if merged.ApprovalPolicy == "" {
		merged.ApprovalPolicy = profile.Requirements.ApprovalPolicy
	}
	if len(merged.OperatingSystems) == 0 {
		merged.OperatingSystems = slices.Clone(profile.Requirements.OperatingSystems)
	}
	if len(merged.Architectures) == 0 {
		merged.Architectures = slices.Clone(profile.Requirements.Architectures)
	}
	if len(merged.Labels) == 0 {
		merged.Labels = slices.Clone(profile.Requirements.Labels)
	}
	if len(merged.Accelerators) == 0 {
		merged.Accelerators = slices.Clone(profile.Requirements.Accelerators)
	}
	if merged.Toolchains == nil && len(profile.Requirements.Toolchains) > 0 {
		merged.Toolchains = map[string]string{}
		maps.Copy(merged.Toolchains, profile.Requirements.Toolchains)
	}
	if merged.Workspace == nil && (profile.Repository != nil || profile.WorkspacePolicy.Isolation != "") {
		merged.Workspace = &protocol.WorkspaceRequirements{}
	}
	if merged.Workspace != nil {
		if merged.Workspace.Repository == "" && profile.Repository != nil {
			merged.Workspace.Repository = profile.Repository.URL
		}
		if merged.Workspace.SourceLeaseID == "" {
			if merged.Workspace.BaseBranch == "" && profile.Repository != nil {
				merged.Workspace.BaseBranch = profile.Repository.DefaultBranch
			}
			if merged.Workspace.Isolation == "" {
				merged.Workspace.Isolation = profile.WorkspacePolicy.Isolation
			}
			if merged.Workspace.Cleanup == "" {
				merged.Workspace.Cleanup = profile.WorkspacePolicy.Cleanup
			}
		}
	}
	return merged
}

func checkNodeCapabilities(
	node protocol.ComputeNode,
	report protocol.NodeCapabilityReport,
	requirements protocol.ExecutionRequirements,
) string {
	if requirements.MinimumConcurrency != nil && node.Concurrency < *requirements.MinimumConcurrency {
		return fmt.Sprintf("minimumConcurrency>=%d", *requirements.MinimumConcurrency)
	}
	if requirements.ProjectProfileID != "" && len(report.ProjectAllowlist) > 0 && !slices.Contains(report.ProjectAllowlist, requirements.ProjectProfileID) {
		return "projectAllowlist:" + requirements.ProjectProfileID
	}

	evidenceMap := map[string]protocol.NodeCapabilityEvidence{}
	for _, entry := range report.Evidence {
		if entry.Success {
			evidenceMap[entry.CapabilityID] = entry
		}
	}

	operatingSystem, _, _ := strings.Cut(node.Platform, "-")
	_, architecture, _ := strings.Cut(node.Platform, "-")
	if osEvidence, ok := evidenceMap["os"]; ok && osEvidence.NormalizedValue != "" {
		operatingSystem = osEvidence.NormalizedValue
	}
	if archEvidence, ok := evidenceMap["architecture"]; ok && archEvidence.NormalizedValue != "" {
		architecture = archEvidence.NormalizedValue
	}

	if len(requirements.OperatingSystems) > 0 && !slices.Contains(requirements.OperatingSystems, operatingSystem) {
		return "operatingSystems"
	}
	if len(requirements.Architectures) > 0 && !slices.Contains(requirements.Architectures, architecture) {
		return "architectures"
	}
	for _, label := range requirements.Labels {
		if _, found := evidenceMap["label:"+label]; !found {
			return "label:" + label
		}
	}
	for _, accelerator := range requirements.Accelerators {
		if _, found := evidenceMap["accelerator:"+accelerator]; !found {
			return "accelerator:" + accelerator
		}
	}
	for toolID, constraintRaw := range requirements.Toolchains {
		constraint, err := protocol.ParseVersionConstraint(constraintRaw)
		if err != nil {
			return "toolchain:" + toolID
		}
		evidence, found := evidenceMap["toolchain:"+toolID]
		if !found || !protocol.SatisfiesVersionConstraint(evidence.NormalizedValue, constraint) {
			return fmt.Sprintf("toolchain:%s%s%s", toolID, constraint.Comparator, constraint.Version)
		}
	}
	if requirements.MinimumMemoryMegabytes != nil {
		memEvidence, found := evidenceMap["configured-memory-megabytes"]
		if !found {
			return fmt.Sprintf("minimumMemoryMegabytes>=%d", *requirements.MinimumMemoryMegabytes)
		}
		parsedMem, parseErr := strconv.ParseInt(memEvidence.NormalizedValue, 10, 64)
		if parseErr != nil || parsedMem < *requirements.MinimumMemoryMegabytes {
			return fmt.Sprintf("minimumMemoryMegabytes>=%d", *requirements.MinimumMemoryMegabytes)
		}
	}
	if requirements.Workspace != nil {
		if requirements.Workspace.Writable {
			if _, ok := evidenceMap["workspace-writable"]; !ok && len(report.Evidence) > 0 {
				return "workspace-writable"
			}
		}
		if requirements.Workspace.Isolation != "" {
			if _, ok := evidenceMap["workspace-lease:"+requirements.Workspace.Isolation]; !ok && len(report.Evidence) > 0 {
				return "workspace-lease:" + requirements.Workspace.Isolation
			}
		}
	}
	return ""
}

func matchingWorkspaceRoot(node protocol.ComputeNode, targetPath string) string {
	cleanTarget := path.Clean(targetPath)
	for _, root := range node.WorkspaceRoots {
		cleanRoot := path.Clean(root)
		if cleanTarget == cleanRoot || strings.HasPrefix(cleanTarget, cleanRoot+"/") {
			return cleanRoot
		}
	}
	return ""
}

func resolveWorkspaceOnNode(
	node protocol.ComputeNode,
	repositoryReport protocol.NodeRepositoryReport,
	requirements protocol.ExecutionRequirements,
) (string, string, string) {
	if len(node.WorkspaceRoots) == 0 {
		return "", "", fmt.Sprintf("node %s has no configured workspace roots", node.ID)
	}
	if requirements.Workspace == nil || (requirements.Workspace.Path == "" && requirements.Workspace.Repository == "") {
		return node.WorkspaceRoots[0], node.WorkspaceRoots[0], ""
	}

	if requirements.Workspace.Path != "" {
		rawPath := strings.TrimSpace(requirements.Workspace.Path)
		if strings.HasPrefix(rawPath, "/") {
			requestedPath := path.Clean(rawPath)
			if matchedRoot := matchingWorkspaceRoot(node, requestedPath); matchedRoot != "" {
				return matchedRoot, requestedPath, ""
			}
			return "", "", fmt.Sprintf("node %s has no workspace root matching requested path %s", node.ID, requestedPath)
		}

		cleanRelativePath, subpathErr := protocol.ValidateRelativeWorkspaceSubpath(rawPath)
		if subpathErr != nil {
			return "", "", fmt.Sprintf("requested workspace path %q is invalid: %v", rawPath, subpathErr)
		}
		for _, discovered := range repositoryReport.Repositories {
			if discovered.RelativePath != cleanRelativePath {
				continue
			}
			if matchingWorkspaceRoot(node, discovered.Path) == "" {
				continue
			}
			if requirements.Workspace.Repository != "" && !discovered.MatchesRepository(requirements.Workspace.Repository) {
				continue
			}
			return path.Clean(discovered.Root), path.Clean(discovered.Path), ""
		}
		return "", "", fmt.Sprintf("node %s does not have discovered repository at relative path %s", node.ID, cleanRelativePath)
	}

	requestedRepository := strings.TrimSpace(requirements.Workspace.Repository)
	normalizedRequested, ok := protocol.NormalizeRepositoryIdentity(requestedRepository)
	if !ok {
		return "", "", fmt.Sprintf("requested repository %q is invalid", requestedRepository)
	}

	for _, discovered := range repositoryReport.Repositories {
		if matchingWorkspaceRoot(node, discovered.Path) == "" {
			continue
		}
		if discovered.Repository == normalizedRequested || slices.Contains(discovered.Remotes, normalizedRequested) {
			return path.Clean(discovered.Root), path.Clean(discovered.Path), ""
		}
	}
	for _, discovered := range repositoryReport.Repositories {
		if matchingWorkspaceRoot(node, discovered.Path) == "" {
			continue
		}
		if discovered.MatchesRepository(requestedRepository) {
			return path.Clean(discovered.Root), path.Clean(discovered.Path), ""
		}
	}

	return "", "", fmt.Sprintf(
		"node %s does not have repository %s under its workspace roots; clone it with clone_repository or refresh_repositories",
		node.ID,
		normalizedRequested,
	)
}

func isHarnessModelSupported(profile protocol.HarnessProfile, requestedModel string) bool {
	return len(profile.Models) == 0 || slices.Contains(profile.Models, requestedModel) || requestedModel == "default"
}

func chooseModelForOffering(
	profile protocol.HarnessProfile,
	requirements protocol.ExecutionRequirements,
	nodeID string,
	activeCooldowns []protocol.OfferingCooldown,
) (string, bool) {
	if len(requirements.Models) > 0 {
		var firstCooledFallback string
		for _, requestedModel := range requirements.Models {
			if !isHarnessModelSupported(profile, requestedModel) {
				continue
			}
			if !isOfferingCooledDown(activeCooldowns, nodeID, profile.ID, requestedModel) {
				return requestedModel, false
			}
			if firstCooledFallback == "" {
				firstCooledFallback = requestedModel
			}
		}
		if firstCooledFallback != "" {
			return firstCooledFallback, true
		}
		return "", false
	}

	if requirements.Preferences != nil {
		for _, preferred := range requirements.Preferences.Models {
			if slices.Contains(profile.Models, preferred) && !isOfferingCooledDown(activeCooldowns, nodeID, profile.ID, preferred) {
				return preferred, false
			}
		}
	}

	if isOfferingCooledDown(activeCooldowns, nodeID, profile.ID, "default") || hasAnyHarnessCooldown(activeCooldowns, nodeID, profile.ID) {
		for _, advertisedModel := range profile.Models {
			if !isOfferingCooledDown(activeCooldowns, nodeID, profile.ID, advertisedModel) {
				return advertisedModel, false
			}
		}
		if len(profile.Models) == 0 && !isOfferingCooledDown(activeCooldowns, nodeID, profile.ID, "default") {
			return "default", false
		}
		if requirements.Preferences != nil {
			for _, preferred := range requirements.Preferences.Models {
				if slices.Contains(profile.Models, preferred) {
					return preferred, true
				}
			}
		}
		if len(profile.Models) > 0 {
			return profile.Models[0], true
		}
		return "default", true
	}

	return "default", false
}

func chooseTransport(profile protocol.HarnessProfile, requirements protocol.ExecutionRequirements, effectivePolicy, requestedPolicy string) string {
	offered := profile.Transports
	if len(offered) == 0 {
		offered = []string{protocol.TransportNativeCLI}
	}
	supportsPolicy := func(transport string) bool {
		if effectivePolicy != "" && !protocol.TransportSupportsApprovalPolicy(profile.ID, transport, effectivePolicy) {
			return false
		}
		if requestedPolicy != "" && !protocol.TransportSupportsRequestedApprovalPolicy(profile.ID, transport, requestedPolicy) {
			return false
		}
		return true
	}
	if len(requirements.Transports) > 0 {
		for _, requested := range requirements.Transports {
			if slices.Contains(offered, requested) && supportsPolicy(requested) {
				return requested
			}
		}
		return ""
	}
	if slices.Contains(offered, protocol.TransportACP) && supportsPolicy(protocol.TransportACP) {
		return protocol.TransportACP
	}
	for _, candidate := range offered {
		if supportsPolicy(candidate) {
			return candidate
		}
	}
	return ""
}

func scorePreferences(
	node protocol.ComputeNode,
	report protocol.NodeCapabilityReport,
	harnessID string,
	model string,
	preferences *protocol.ExecutionPreferences,
) int {
	if preferences == nil {
		return 0
	}
	score := 0
	if slices.Contains(preferences.NodeIDs, node.ID) {
		score += 8
	}
	if slices.Contains(preferences.HarnessIDs, harnessID) {
		score += 4
	}
	if slices.Contains(preferences.Models, model) {
		score += 2
	}
	for _, preferredLabel := range preferences.Labels {
		for _, entry := range report.Evidence {
			if entry.CapabilityID == "label:"+preferredLabel && entry.Success {
				score++
			}
		}
	}
	return score
}

func buildWorkspaceLease(
	state *store.State,
	task protocol.Task,
	runID string,
	nodeID string,
	workspaceRoot string,
	sourcePath string,
	requirements protocol.ExecutionRequirements,
	nowText string,
) protocol.WorkspaceLease {
	_ = state
	leaseID := protocol.NewIdentifier("lease")
	policy := requirements.Workspace.Isolation
	cleanup := requirements.Workspace.Cleanup
	if cleanup == "" {
		cleanup = protocol.WorkspaceCleanupWhenUnchanged
	}

	lease := protocol.WorkspaceLease{
		ID:               leaseID,
		ThreadID:         task.ThreadID,
		TaskID:           task.ID,
		RunID:            runID,
		NodeID:           nodeID,
		ProjectProfileID: requirements.ProjectProfileID,
		Policy:           policy,
		Cleanup:          cleanup,
		Root:             workspaceRoot,
		SourcePath:       sourcePath,
		WorktreePath:     sourcePath,
		Status:           "requested",
		CreatedAt:        nowText,
		UpdatedAt:        nowText,
	}

	if policy == protocol.WorkspaceIsolationGitWorktree {
		if requirements.Workspace.Repository != "" {
			if normalizedRepo, ok := protocol.NormalizeRepositoryIdentity(requirements.Workspace.Repository); ok {
				lease.Repository = normalizedRepo
			}
		}
		baseRevision := "HEAD"
		if requirements.Workspace.BaseBranch != "" && protocol.IsWorkspaceLeaseBaseBranch(requirements.Workspace.BaseBranch) {
			baseRevision = protocol.WorkspaceLeaseBaseRef(requirements.Workspace.BaseBranch)
		}
		lease.BaseRevision = baseRevision
		lease.Branch = protocol.WorkspaceLeaseBranch(task.ID, runID)
		lease.WorktreePath = protocol.WorkspaceLeaseWorktreePath(workspaceRoot, leaseID)
	}
	return lease
}

func composeTaskPrompt(state *store.State, task protocol.Task) string {
	var builder strings.Builder
	if thread, exists := state.Threads[task.ThreadID]; exists {
		fmt.Fprintf(&builder, "Thread: %s (%s)\n", thread.Title, thread.ID)
		if thread.Summary != "" {
			builder.WriteString("Thread Summary: " + thread.Summary + "\n")
		}
	}
	fmt.Fprintf(&builder, "Task: %s (%s)\n", task.Title, task.ID)
	if len(task.Dependencies) > 0 {
		builder.WriteString("\nCompleted Dependencies:\n")
		for _, dependency := range task.Dependencies {
			if dependencyTask, exists := state.Tasks[dependency.TaskID]; exists {
				fmt.Fprintf(&builder, "- %s [%s]: %s\n", dependencyTask.Title, dependencyTask.Status, dependencyTask.Summary)
			}
		}
	}
	roomHead := state.RoomHeads[task.ThreadID]
	hasUnreadNudge := task.RequiredRoomSequence > task.LastReadRoomSequence
	if roomHead.HeadSequence > 0 || hasUnreadNudge {
		fmt.Fprintf(
			&builder,
			"\nThread Room: headSequence=%d, lastReadSequence=%d, requiredSequence=%d, unreadNudge=%t\n",
			roomHead.HeadSequence,
			task.LastReadRoomSequence,
			task.RequiredRoomSequence,
			hasUnreadNudge,
		)
		builder.WriteString("Use `read_room` to inspect shared thread findings, contracts, decisions, gotchas, and guidance, and `post_room_message` to publish discoveries for sibling tasks.\n")
		if hasUnreadNudge {
			fmt.Fprintf(
				&builder,
				"Action Required: Unread room nudge through sequence %d. Call `read_room` before finalizing, reconcile your work if needed, and then complete the task.\n",
				task.RequiredRoomSequence,
			)
		}
	}
	if task.LastRunOutput != "" {
		builder.WriteString("\nPrior Run Output:\n")
		builder.WriteString(task.LastRunOutput)
		if !strings.HasSuffix(task.LastRunOutput, "\n") {
			builder.WriteByte('\n')
		}
	}
	var taskReplies []protocol.TaskMessage
	for _, message := range collectThreadMessages(state, task.ThreadID) {
		if message.Recipient.Kind == "task" && message.Recipient.TaskID == task.ID {
			taskReplies = append(taskReplies, message)
		}
	}
	if len(taskReplies) > 0 {
		if len(taskReplies) > 10 {
			taskReplies = taskReplies[len(taskReplies)-10:]
		}
		builder.WriteString("\nTask Replies & Guidance:\n")
		for _, message := range taskReplies {
			fmt.Fprintf(&builder, "- [%s] %s\n", message.Kind, message.Body)
		}
	}
	builder.WriteString("\nInstructions:\n")
	builder.WriteString(task.Instructions)
	return protocol.TruncateUTF8Head(builder.String(), protocol.PromptMaximumBytes)
}

func retainedWorkspaceLeaseForTask(state *store.State, task protocol.Task) (protocol.WorkspaceLease, bool) {
	if task.RetainedLeaseID != "" {
		lease, exists := state.WorkspaceLeases[task.RetainedLeaseID]
		if !exists {
			return protocol.WorkspaceLease{}, false
		}
		if lease.Policy != protocol.WorkspaceIsolationGitWorktree || lease.ReadOnly || lease.SourceLeaseID != "" {
			return protocol.WorkspaceLease{}, false
		}
		if lease.Status != "retained" && lease.Status != "released" {
			return protocol.WorkspaceLease{}, false
		}
		return lease, true
	}
	if task.Origin.Kind == "room-wake" &&
		task.PlacementInstanceID != "" &&
		(task.Requirements.Workspace == nil || strings.TrimSpace(task.Requirements.Workspace.SourceLeaseID) == "") {
		return latestWorktreeLeaseForInstanceInState(state, task.ThreadID, task.PlacementInstanceID, false)
	}
	return protocol.WorkspaceLease{}, false
}

func countActiveRunsOnNode(state *store.State, nodeID string) int {
	count := 0
	for _, runRecord := range state.Runs {
		if runRecord.NodeID == nodeID && protocol.IsActiveRunStatus(runRecord.Status) {
			count++
		}
	}
	return count
}

func countOccupyingAllocationsOnNode(state *store.State, nodeID string) int {
	count := 0
	for _, allocation := range state.Allocations {
		if allocation.NodeID == nodeID && protocol.IsOccupyingAllocationStatus(allocation.Status) {
			count++
		}
	}
	return count
}

func sortedNodeIDs(state *store.State) []string {
	ids := make([]string, 0, len(state.Nodes))
	for nodeID := range state.Nodes {
		ids = append(ids, nodeID)
	}
	slices.Sort(ids)
	return ids
}

func nodeHarnessProfile(node protocol.ComputeNode, harnessID string) (protocol.HarnessProfile, bool) {
	for _, profile := range node.Harnesses {
		if profile.ID == harnessID {
			return profile, true
		}
	}
	return protocol.HarnessProfile{}, false
}

func nodeHarnessApprovalPolicy(node protocol.ComputeNode, harnessID string) string {
	if profile, found := nodeHarnessProfile(node, harnessID); found {
		return protocol.NormalizeApprovalPolicy(profile.ApprovalPolicy)
	}
	return protocol.ApprovalPolicyManual
}

func nodeHarnessPermitsApprovalPolicy(node protocol.ComputeNode, harnessID, requestedPolicy string) bool {
	if requestedPolicy == "" {
		return true
	}
	profile, found := nodeHarnessProfile(node, harnessID)
	if !found {
		return false
	}
	return protocol.HarnessProfilePermitsApprovalPolicy(profile, requestedPolicy)
}

func effectiveRunRequestedApprovalPolicy(
	requirements protocol.ExecutionRequirements,
	instance protocol.AgentInstance,
) string {
	if requirements.ApprovalPolicy != "" {
		return requirements.ApprovalPolicy
	}
	if instance.Requirements.ApprovalPolicy != nil && *instance.Requirements.ApprovalPolicy != "" {
		return *instance.Requirements.ApprovalPolicy
	}
	return ""
}

func isRunReadOnlyWorkspace(
	requirements protocol.ExecutionRequirements,
	instance protocol.AgentInstance,
	leaseGrant *protocol.WorkspaceLeaseGrant,
) bool {
	if leaseGrant != nil && leaseGrant.ReadOnly {
		return true
	}
	if requirements.Workspace != nil {
		if requirements.Workspace.Writable {
			return false
		}
		if requirements.Workspace.IsExplicitlyReadOnly() {
			return true
		}
	}
	if instance.Requirements.Workspace != nil {
		if instance.Requirements.Workspace.Writable {
			return false
		}
		if instance.Requirements.Workspace.IsExplicitlyReadOnly() {
			return true
		}
	}
	return false
}
