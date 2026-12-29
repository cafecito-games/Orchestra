package protocol

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	MaximumTaskAttempts       = 3
	MaximumDelegationDepth    = 6
	ThreadEventRetentionLimit = 2000
	MaximumArtifactSizeBytes  = 10 * 1024 * 1024
	MaximumWaitMilliseconds   = 20000
	MaximumEventsPerWait      = 100
	RoomTopicMaximumBytes     = 256
	DefaultRoomReadLimit      = 100
	MaximumRoomReadLimit      = 200

	MinimumInstanceIdleTimeoutSeconds        = 60
	DefaultInstanceIdleTimeoutSeconds        = 1800
	MaximumInstanceIdleTimeoutSeconds        = 86400
	InstanceNameMaximumBytes                 = 256
	InstanceSummaryMaximumBytes              = 2000
	InstanceInstructionsMaximumBytes         = 65536
	InstanceIdempotencyKeyBytes              = 128
	InstanceWorkspaceMaximumBytes            = 4096
	InstanceCollectionEntries                = 1024
	InstanceRequirementEntries               = 64
	InstanceCountMaximum                     = 65535
	TaskBlockerKindNeedsInput                = "needs_input"
	TaskBlockerKindAwaitingDecision          = "awaiting_decision"
	TaskBlockerKindExternalDependency        = "external_dependency"
	TaskBlockerKindDependency                = "dependency"
	TaskBlockerKindWorkspaceLeaseUnavailable = "workspace_lease_unavailable"

	TaskExecutionModeDispatched = "dispatched"
	TaskExecutionModeClaimable  = "claimable"

	MinimumTaskClaimTTLSeconds = 1
	DefaultTaskClaimTTLSeconds = 60
	MaximumTaskClaimTTLSeconds = 300

	RoomMessageKindPresence = "presence"
	RoomAuthorKindSystem    = "system"
)

var (
	ThreadStatuses       = []string{"open", "resolved"}
	TaskStatuses         = []string{"pending", "ready", "running", "blocked", "completed", "failed", "cancelled"}
	TerminalTaskStatuses = []string{"completed", "failed", "cancelled"}
	TaskExecutionModes   = []string{TaskExecutionModeDispatched, TaskExecutionModeClaimable}
	TaskBlockerKinds     = []string{
		TaskBlockerKindNeedsInput,
		TaskBlockerKindAwaitingDecision,
		TaskBlockerKindExternalDependency,
		TaskBlockerKindDependency,
		TaskBlockerKindWorkspaceLeaseUnavailable,
	}
	DependencyPolicies          = []string{"require-success", "allow-failure"}
	RunStatuses                 = []string{"queued", "running", "completed", "failed", "cancelled"}
	InstanceStatuses            = []string{"requested", "provisioning", "ready", "busy", "idle", "draining", "released", "failed"}
	NonTerminalInstanceStatuses = []string{"requested", "provisioning", "ready", "busy", "idle"}
	TerminalInstanceStatuses    = []string{"released", "failed"}
	AllocationStatuses          = []string{"reserved", "provisioning", "active", "lost", "released", "failed"}
	OccupyingAllocationStatuses = []string{"reserved", "provisioning", "active"}
	InstanceReleaseModes        = []string{"drain", "cancel"}
	InstanceCreatorKinds        = []string{"operator", "run", "orchestrator-client"}
	InstanceLifecycleOperations = []string{"create", "release", "renew", "reconfigure"}
	TaskMessageKinds            = []string{"progress", "question", "guidance", "blocker", "result"}
	PostableRoomMessageKinds    = []string{"finding", "contract", "decision", "gotcha", "guidance", "question", "answer"}
	RoomMessageKinds            = []string{"finding", "contract", "decision", "gotcha", "guidance", "question", "answer", RoomMessageKindPresence}
	RoomAuthorKinds             = []string{"task", "orchestrator", "operator", RoomAuthorKindSystem}
	ArtifactKinds               = []string{"patch", "report", "test-results", "log", "image", "other"}
)

var runTransitions = map[string][]string{
	"queued":    {"running", "failed", "cancelled"},
	"running":   {"completed", "failed", "cancelled"},
	"completed": {},
	"failed":    {},
	"cancelled": {},
}

func CanTransitionRun(fromStatus, toStatus string) bool {
	return slices.Contains(runTransitions[fromStatus], toStatus)
}

func IsActiveRunStatus(status string) bool {
	return status == "queued" || status == "running"
}

func IsTerminalRunStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "cancelled"
}

var taskTransitions = map[string][]string{
	"pending":   {"ready", "blocked", "cancelled"},
	"ready":     {"running", "blocked", "cancelled"},
	"running":   {"ready", "blocked", "completed", "failed", "cancelled"},
	"blocked":   {"pending", "ready", "cancelled"},
	"completed": {},
	"failed":    {"pending", "ready"},
	"cancelled": {},
}

func CanTransitionTask(fromStatus, toStatus string) bool {
	return slices.Contains(taskTransitions[fromStatus], toStatus)
}

func IsTerminalTaskStatus(status string) bool {
	return slices.Contains(TerminalTaskStatuses, status)
}

var instanceTransitions = map[string][]string{
	"requested":    {"provisioning", "draining", "failed"},
	"provisioning": {"ready", "draining", "failed"},
	"ready":        {"busy", "idle", "provisioning", "draining", "failed"},
	"busy":         {"idle", "provisioning", "draining", "failed"},
	"idle":         {"busy", "provisioning", "draining", "failed"},
	"draining":     {"released", "failed"},
	"released":     {},
	"failed":       {},
}

func CanTransitionInstance(fromStatus, toStatus string) bool {
	return slices.Contains(instanceTransitions[fromStatus], toStatus)
}

func IsTerminalInstanceStatus(status string) bool {
	return slices.Contains(TerminalInstanceStatuses, status)
}

var allocationTransitions = map[string][]string{
	"reserved":     {"provisioning", "released", "failed"},
	"provisioning": {"active", "lost", "released", "failed"},
	"active":       {"lost", "released", "failed"},
	"lost":         {"released", "failed"},
	"released":     {},
	"failed":       {},
}

func CanTransitionAllocation(fromStatus, toStatus string) bool {
	return slices.Contains(allocationTransitions[fromStatus], toStatus)
}

func IsOccupyingAllocationStatus(status string) bool {
	return slices.Contains(OccupyingAllocationStatuses, status)
}

type ThreadOrchestrator struct {
	Kind                     string `json:"kind"`
	ClientID                 string `json:"clientId,omitempty"`
	InstanceID               string `json:"instanceId,omitempty"`
	LastHandledEventSequence int64  `json:"lastHandledEventSequence,omitempty"`
	PendingWakeEventSequence int64  `json:"pendingWakeEventSequence,omitempty"`
	PendingWakeTaskID        string `json:"pendingWakeTaskId,omitempty"`
	LastWakeSummary          string `json:"lastWakeSummary,omitempty"`
	LastWakeAt               string `json:"lastWakeAt,omitempty"`
}

type Thread struct {
	ID           string              `json:"id"`
	Title        string              `json:"title"`
	Summary      string              `json:"summary,omitempty"`
	Status       string              `json:"status"`
	Labels       map[string]string   `json:"labels,omitempty"`
	Orchestrator *ThreadOrchestrator `json:"orchestrator,omitempty"`
	CreatedAt    string              `json:"createdAt"`
	UpdatedAt    string              `json:"updatedAt"`
}

type ThreadAttachment struct {
	ID                   string `json:"id"`
	ThreadID             string `json:"threadId"`
	ClientID             string `json:"clientId"`
	SessionID            string `json:"sessionId"`
	PrincipalKind        string `json:"principalKind,omitempty"`
	PrincipalID          string `json:"principalId,omitempty"`
	GrantID              string `json:"grantId,omitempty"`
	Status               string `json:"status"`
	LastHeartbeatAt      string `json:"lastHeartbeatAt"`
	AcknowledgedSeq      int64  `json:"acknowledgedSequence"`
	LastDoorbellSeq      int64  `json:"lastDoorbellSequence"`
	LastReadRoomSequence int64  `json:"lastReadRoomSequence"`
	CreatedAt            string `json:"createdAt"`
	UpdatedAt            string `json:"updatedAt"`
	DetachedReason       string `json:"detachedReason,omitempty"`
}

type TaskDependency struct {
	TaskID string `json:"taskId"`
	Policy string `json:"policy"`
}

type ExecutionPreferences struct {
	NodeIDs    []string `json:"nodeIds,omitempty"`
	HarnessIDs []string `json:"harnessIds,omitempty"`
	Models     []string `json:"models,omitempty"`
	Labels     []string `json:"labels,omitempty"`
}

type WorkspaceRequirements struct {
	Repository       string `json:"repository,omitempty"`
	Path             string `json:"path,omitempty"`
	Writable         bool   `json:"writable,omitempty"`
	ExplicitReadOnly bool   `json:"explicitReadOnly,omitempty"`
	Isolation        string `json:"isolation,omitempty"`
	Cleanup          string `json:"cleanup,omitempty"`
	BaseBranch       string `json:"baseBranch,omitempty"`
	SourceLeaseID    string `json:"sourceLeaseId,omitempty"`
}

// IsExplicitlyReadOnly reports whether the workspace requirements explicitly
// requested a read-only workspace (writable: false), as opposed to omitting writable.
func (requirements *WorkspaceRequirements) IsExplicitlyReadOnly() bool {
	return requirements != nil && requirements.ExplicitReadOnly && !requirements.Writable
}

type ExecutionRequirements struct {
	HarnessIDs             []string               `json:"harnessIds,omitempty"`
	Models                 []string               `json:"models,omitempty"`
	Transports             []string               `json:"transports,omitempty"`
	ApprovalPolicy         string                 `json:"approvalPolicy,omitempty"`
	OperatingSystems       []string               `json:"operatingSystems,omitempty"`
	Architectures          []string               `json:"architectures,omitempty"`
	Labels                 []string               `json:"labels,omitempty"`
	Accelerators           []string               `json:"accelerators,omitempty"`
	Toolchains             map[string]string      `json:"toolchains,omitempty"`
	MinimumConcurrency     *int                   `json:"minimumConcurrency,omitempty"`
	MinimumMemoryMegabytes *int64                 `json:"minimumMemoryMegabytes,omitempty"`
	ProjectProfileID       string                 `json:"projectProfileId,omitempty"`
	Workspace              *WorkspaceRequirements `json:"workspace,omitempty"`
	Preferences            *ExecutionPreferences  `json:"preferences,omitempty"`
}

type PlacementOverride struct {
	NodeID     string `json:"nodeId,omitempty"`
	InstanceID string `json:"instanceId,omitempty"`
}

type UnsatisfiedRequirement struct {
	Kind        string `json:"kind"`
	Requirement string `json:"requirement"`
	NodeID      string `json:"nodeId,omitempty"`
	InstanceID  string `json:"instanceId,omitempty"`
	Detail      string `json:"detail"`
}

type PlacementDiagnostic struct {
	EvaluatedAt     string                   `json:"evaluatedAt"`
	EligibleNodeIDs []string                 `json:"eligibleNodeIds"`
	Unsatisfied     []UnsatisfiedRequirement `json:"unsatisfied"`
}

type TaskAssignment struct {
	RunID        string `json:"runId"`
	InstanceID   string `json:"instanceId"`
	AllocationID string `json:"allocationId"`
	NodeID       string `json:"nodeId"`
	Attempt      int    `json:"attempt"`
	AssignedAt   string `json:"assignedAt"`
}

type TaskOrigin struct {
	Kind          string  `json:"kind"`
	SubmissionID  string  `json:"submissionId,omitempty"`
	RoomThreadID  string  `json:"roomThreadId,omitempty"`
	RoomSequences []int64 `json:"roomSequences,omitempty"`
	ClientID      string  `json:"clientId,omitempty"`
	SessionID     string  `json:"sessionId,omitempty"`
	RunID         string  `json:"runId,omitempty"`
	TaskID        string  `json:"taskId,omitempty"`
	InstanceID    string  `json:"instanceId,omitempty"`
	PrincipalKind string  `json:"principalKind,omitempty"`
	PrincipalID   string  `json:"principalId,omitempty"`
	VerifiedNode  string  `json:"verifiedNode,omitempty"`
}

type TaskClaim struct {
	Epoch            int64  `json:"epoch"`
	Token            string `json:"token"`
	ClaimerKind      string `json:"claimerKind"`
	ClaimerID        string `json:"claimerId"`
	ClaimerSessionID string `json:"claimerSessionId,omitempty"`
	TTLSeconds       int    `json:"ttlSeconds"`
	ClaimedAt        string `json:"claimedAt"`
	RenewedAt        string `json:"renewedAt"`
	ExpiresAt        string `json:"expiresAt"`
}

type Task struct {
	ID                   string                `json:"id"`
	ThreadID             string                `json:"threadId"`
	ClientTaskID         string                `json:"clientTaskId,omitempty"`
	ParentTaskID         string                `json:"parentTaskId,omitempty"`
	CreatedByRunID       string                `json:"createdByRunId,omitempty"`
	Origin               TaskOrigin            `json:"origin"`
	Title                string                `json:"title"`
	Instructions         string                `json:"instructions"`
	ExecutionMode        string                `json:"executionMode,omitempty"`
	Status               string                `json:"status"`
	AttemptCount         int                   `json:"attemptCount"`
	MaxAttempts          int                   `json:"maxAttempts"`
	Dependencies         []TaskDependency      `json:"dependencies"`
	Requirements         ExecutionRequirements `json:"requirements"`
	PlacementOverride    *PlacementOverride    `json:"placementOverride,omitempty"`
	PlacementInstanceID  string                `json:"placementInstanceId,omitempty"`
	PreferredInstanceID  string                `json:"preferredInstanceId,omitempty"`
	PlacementDiagnostic  *PlacementDiagnostic  `json:"placementDiagnostic,omitempty"`
	Assignment           *TaskAssignment       `json:"assignment,omitempty"`
	ClaimEpoch           int64                 `json:"claimEpoch,omitempty"`
	Claim                *TaskClaim            `json:"claim,omitempty"`
	Summary              string                `json:"summary,omitempty"`
	Progress             string                `json:"progress,omitempty"`
	BlockerKind          string                `json:"blockerKind,omitempty"`
	BlockerReason        string                `json:"blockerReason,omitempty"`
	RetainedLeaseID      string                `json:"retainedLeaseId,omitempty"`
	ArtifactIDs          []string              `json:"artifactIds,omitempty"`
	LastRunOutput        string                `json:"lastRunOutput,omitempty"`
	LastReadRoomSequence int64                 `json:"lastReadRoomSequence"`
	RequiredRoomSequence int64                 `json:"requiredRoomSequence"`
	NudgedAtRoomSequence int64                 `json:"nudgedAtRoomSequence"`
	NudgedRoomSequences  []int64               `json:"nudgedRoomSequences,omitempty"`
	CreatedAt            string                `json:"createdAt"`
	UpdatedAt            string                `json:"updatedAt"`
	FinishedAt           string                `json:"finishedAt,omitempty"`
}

func (task Task) EffectiveExecutionMode() string {
	if task.ExecutionMode == TaskExecutionModeClaimable {
		return TaskExecutionModeClaimable
	}
	return TaskExecutionModeDispatched
}

const CurrentReceiptDigestVersion = 2

type TaskSubmissionReceipt struct {
	ID             string            `json:"id"`
	ThreadID       string            `json:"threadId"`
	SourceKey      string            `json:"sourceKey"`
	IdempotencyKey string            `json:"idempotencyKey"`
	Digest         string            `json:"digest"`
	DigestVersion  int               `json:"digestVersion,omitempty"`
	TaskIDs        []string          `json:"taskIds"`
	ClientTaskMap  map[string]string `json:"clientTaskMap,omitempty"`
	CreatedAt      string            `json:"createdAt"`
}

type TaskUpdateReceipt struct {
	ID             string `json:"id"`
	TaskID         string `json:"taskId"`
	SourceKey      string `json:"sourceKey"`
	IdempotencyKey string `json:"idempotencyKey"`
	Digest         string `json:"digest"`
	CreatedAt      string `json:"createdAt"`
}

type InstancePurpose struct {
	Name         *string `json:"name,omitempty"`
	Title        *string `json:"title,omitempty"`
	Summary      *string `json:"summary,omitempty"`
	Instructions *string `json:"instructions,omitempty"`
}

type InstanceCreator struct {
	Kind          string `json:"kind"`
	OperatorID    string `json:"operatorId,omitempty"`
	RunID         string `json:"runId,omitempty"`
	InstanceID    string `json:"instanceId,omitempty"`
	ClientID      string `json:"clientId,omitempty"`
	PrincipalKind string `json:"principalKind,omitempty"`
	PrincipalID   string `json:"principalId,omitempty"`
	VerifiedNode  string `json:"verifiedNode,omitempty"`
}

func (creator InstanceCreator) SourceKey() string {
	switch creator.Kind {
	case "operator":
		return "operator:" + creator.OperatorID
	case "run":
		return "run:" + creator.RunID
	case "orchestrator-client":
		return "orchestrator-client:" + creator.ClientID
	default:
		return creator.Kind
	}
}

type InstanceDelegationPolicy struct {
	CanDelegate bool `json:"canDelegate"`
}

type InstanceLease struct {
	IdleTimeoutSeconds int    `json:"idleTimeoutSeconds"`
	ExpiresAt          string `json:"expiresAt"`
}

type InstanceExecutionPreferences struct {
	NodeIDs    *[]string `json:"nodeIds,omitempty"`
	HarnessIDs *[]string `json:"harnessIds,omitempty"`
	Models     *[]string `json:"models,omitempty"`
	Labels     *[]string `json:"labels,omitempty"`
}

type InstanceWorkspaceRequirements struct {
	Repository       *string `json:"repository,omitempty"`
	Path             *string `json:"path,omitempty"`
	Writable         bool    `json:"writable,omitempty"`
	ExplicitReadOnly bool    `json:"explicitReadOnly,omitempty"`
}

// IsExplicitlyReadOnly reports whether the instance workspace requirements explicitly
// requested a read-only workspace (writable: false), as opposed to omitting writable.
func (requirements *InstanceWorkspaceRequirements) IsExplicitlyReadOnly() bool {
	return requirements != nil && requirements.ExplicitReadOnly && !requirements.Writable
}

type InstanceExecutionRequirements struct {
	HarnessIDs             *[]string                      `json:"harnessIds,omitempty"`
	Models                 *[]string                      `json:"models,omitempty"`
	Transports             *[]string                      `json:"transports,omitempty"`
	ApprovalPolicy         *string                        `json:"approvalPolicy,omitempty"`
	OperatingSystems       *[]string                      `json:"operatingSystems,omitempty"`
	Architectures          *[]string                      `json:"architectures,omitempty"`
	Labels                 *[]string                      `json:"labels,omitempty"`
	MinimumConcurrency     *int                           `json:"minimumConcurrency,omitempty"`
	MinimumMemoryMegabytes *int64                         `json:"minimumMemoryMegabytes,omitempty"`
	ProjectProfileID       *string                        `json:"projectProfileId,omitempty"`
	Workspace              *InstanceWorkspaceRequirements `json:"workspace,omitempty"`
	Preferences            *InstanceExecutionPreferences  `json:"preferences,omitempty"`
}

type AgentInstance struct {
	ID                   string                        `json:"id"`
	ThreadID             string                        `json:"threadId"`
	Handle               string                        `json:"handle,omitempty"`
	ForkFromInstanceID   string                        `json:"forkFromInstanceId,omitempty"`
	Creator              InstanceCreator               `json:"creator"`
	Purpose              *InstancePurpose              `json:"purpose,omitempty"`
	Delegation           InstanceDelegationPolicy      `json:"delegation"`
	Requirements         InstanceExecutionRequirements `json:"requirements"`
	RoomChannels         []string                      `json:"roomChannels,omitempty"`
	LastReadRoomSequence int64                         `json:"lastReadRoomSequence"`
	LastPostRoomSequence int64                         `json:"lastPostRoomSequence"`
	Lease                InstanceLease                 `json:"lease"`
	Status               string                        `json:"status"`
	AutoManaged          bool                          `json:"autoManaged,omitempty"`
	CreatedAt            string                        `json:"createdAt"`
	UpdatedAt            string                        `json:"updatedAt"`
}

type InstanceAllocation struct {
	ID         string        `json:"id"`
	InstanceID string        `json:"instanceId"`
	NodeID     string        `json:"nodeId"`
	HarnessID  string        `json:"harnessId"`
	Model      string        `json:"model"`
	Transport  string        `json:"transport"`
	Workspace  string        `json:"workspace"`
	Lease      InstanceLease `json:"lease"`
	Status     string        `json:"status"`
	CreatedAt  string        `json:"createdAt"`
	UpdatedAt  string        `json:"updatedAt"`
}

type InstanceInitialTask struct {
	Title        string `json:"title"`
	Instructions string `json:"instructions"`
}

type InstanceIdempotency struct {
	Caller InstanceCreator `json:"caller"`
	Key    string          `json:"key"`
}

type InstanceLifecycleRequest struct {
	Operation          string                         `json:"operation"`
	ThreadID           string                         `json:"threadId"`
	InstanceID         string                         `json:"instanceId,omitempty"`
	Idempotency        InstanceIdempotency            `json:"idempotency"`
	Purpose            *InstancePurpose               `json:"purpose,omitempty"`
	Delegation         *InstanceDelegationPolicy      `json:"delegation,omitempty"`
	Requirements       *InstanceExecutionRequirements `json:"requirements,omitempty"`
	IdleTimeoutSeconds *int                           `json:"idleTimeoutSeconds,omitempty"`
	InitialTask        *InstanceInitialTask           `json:"initialTask,omitempty"`
	Mode               string                         `json:"mode,omitempty"`
}

type InstanceLifecycleResult struct {
	Instance          AgentInstance        `json:"instance"`
	Allocation        *InstanceAllocation  `json:"allocation,omitempty"`
	InitialTaskID     *string              `json:"initialTaskId,omitempty"`
	Instances         []AgentInstance      `json:"instances,omitempty"`
	Allocations       []InstanceAllocation `json:"allocations,omitempty"`
	InitialTaskIDs    []string             `json:"initialTaskIds,omitempty"`
	BriefRoomSequence *int64               `json:"briefRoomSequence,omitempty"`
	Replayed          bool                 `json:"replayed"`
}

type InstanceLifecycleReceipt struct {
	ID                string   `json:"id"`
	ThreadID          string   `json:"threadId"`
	SourceKey         string   `json:"sourceKey"`
	IdempotencyKey    string   `json:"idempotencyKey"`
	Operation         string   `json:"operation"`
	Digest            string   `json:"digest"`
	DigestVersion     int      `json:"digestVersion,omitempty"`
	InstanceID        string   `json:"instanceId"`
	InitialTaskID     *string  `json:"initialTaskId,omitempty"`
	InstanceIDs       []string `json:"instanceIds,omitempty"`
	InitialTaskIDs    []string `json:"initialTaskIds,omitempty"`
	BriefRoomSequence *int64   `json:"briefRoomSequence,omitempty"`
	CreatedAt         string   `json:"createdAt"`
}

type InstanceReleaseIntent struct {
	InstanceID  string `json:"instanceId"`
	ThreadID    string `json:"threadId"`
	Mode        string `json:"mode"`
	RequestedAt string `json:"requestedAt"`
	UpdatedAt   string `json:"updatedAt"`
}

type Run struct {
	ID                     string                 `json:"id"`
	ThreadID               string                 `json:"threadId"`
	InstanceID             string                 `json:"instanceId"`
	AllocationID           string                 `json:"allocationId"`
	NodeID                 string                 `json:"nodeId"`
	HarnessID              string                 `json:"harnessId"`
	Model                  string                 `json:"model"`
	Workspace              string                 `json:"workspace"`
	Prompt                 string                 `json:"prompt"`
	Status                 string                 `json:"status"`
	Output                 string                 `json:"output"`
	Error                  *string                `json:"error,omitempty"`
	ErrorKind              string                 `json:"errorKind,omitempty"`
	Depth                  int                    `json:"depth"`
	ParentRunID            *string                `json:"parentRunId,omitempty"`
	DispatchedAt           *string                `json:"dispatchedAt,omitempty"`
	StartedAt              *string                `json:"startedAt,omitempty"`
	FinishedAt             *string                `json:"finishedAt,omitempty"`
	CreatedAt              string                 `json:"createdAt"`
	TaskID                 *string                `json:"taskId,omitempty"`
	Attempt                *int                   `json:"attempt,omitempty"`
	Transport              string                 `json:"transport"`
	FallbackTransport      *string                `json:"fallbackTransport,omitempty"`
	TransportSelection     *RunTransportSelection `json:"transportSelection,omitempty"`
	ApprovalPolicy         string                 `json:"approvalPolicy,omitempty"`
	ReadOnlyWorkspace      bool                   `json:"readOnlyWorkspace,omitempty"`
	SessionBindingID       *string                `json:"sessionBindingId,omitempty"`
	WorkspaceLeaseID       *string                `json:"workspaceLeaseId,omitempty"`
	WorkspaceReadOnly      bool                   `json:"workspaceReadOnly,omitempty"`
	DeliveredRoomSequences []int64                `json:"deliveredRoomSequences,omitempty"`
	ProviderSessionID      *string                `json:"providerSessionId,omitempty"`
}

type Artifact struct {
	ID           string `json:"id"`
	ThreadID     string `json:"threadId"`
	TaskID       string `json:"taskId,omitempty"`
	RunID        string `json:"runId,omitempty"`
	ClientID     string `json:"clientId,omitempty"`
	SourceKey    string `json:"sourceKey"`
	Name         string `json:"name"`
	RelativePath string `json:"relativePath,omitempty"`
	MediaType    string `json:"mediaType"`
	SizeBytes    int64  `json:"sizeBytes"`
	SHA256       string `json:"sha256"`
	Summary      string `json:"summary,omitempty"`
	Uploaded     bool   `json:"uploaded"`
	DownloadPath string `json:"downloadPath"`
	CreatedAt    string `json:"createdAt"`
	UploadedAt   string `json:"uploadedAt,omitempty"`
}

type ArtifactUploadGrant struct {
	Path      string `json:"path"`
	Token     string `json:"token"`
	ExpiresAt string `json:"expiresAt"`
}

type ArtifactUploadGrantRecord struct {
	TokenDigest string `json:"tokenDigest"`
	ArtifactID  string `json:"artifactId"`
	SourceKey   string `json:"sourceKey"`
	ThreadID    string `json:"threadId"`
	CreatedAt   string `json:"createdAt"`
	ExpiresAt   string `json:"expiresAt"`
	ConsumedAt  string `json:"consumedAt,omitempty"`
}

type MessageEndpoint struct {
	Kind     string `json:"kind"`
	TaskID   string `json:"taskId,omitempty"`
	ClientID string `json:"clientId,omitempty"`
	RunID    string `json:"runId,omitempty"`
}

type TaskMessage struct {
	ID             string          `json:"id"`
	ThreadID       string          `json:"threadId"`
	SourceKey      string          `json:"sourceKey"`
	IdempotencyKey string          `json:"idempotencyKey"`
	Digest         string          `json:"digest"`
	Sender         MessageEndpoint `json:"sender"`
	Recipient      MessageEndpoint `json:"recipient"`
	ReplyToID      string          `json:"replyToId,omitempty"`
	Kind           string          `json:"kind"`
	Body           string          `json:"body"`
	ArtifactIDs    []string        `json:"artifactIds,omitempty"`
	CreatedAt      string          `json:"createdAt"`
}

type TaskMessageAck struct {
	MessageID      string `json:"messageId"`
	ReaderKey      string `json:"readerKey"`
	AcknowledgedAt string `json:"acknowledgedAt"`
}

type RoomAuthor struct {
	Kind          string `json:"kind"`
	TaskID        string `json:"taskId,omitempty"`
	RunID         string `json:"runId,omitempty"`
	InstanceID    string `json:"instanceId,omitempty"`
	Handle        string `json:"handle,omitempty"`
	Title         string `json:"title,omitempty"`
	ClientID      string `json:"clientId,omitempty"`
	OperatorID    string `json:"operatorId,omitempty"`
	PrincipalKind string `json:"principalKind,omitempty"`
	PrincipalID   string `json:"principalId,omitempty"`
	VerifiedNode  string `json:"verifiedNode,omitempty"`
}

type RoomMessage struct {
	ConversationID         string            `json:"conversationId,omitempty"`
	Pinned                 bool              `json:"pinned,omitempty"`
	Sequence               int64             `json:"seq"`
	ID                     string            `json:"id"`
	ThreadID               string            `json:"threadId"`
	CreatedAt              string            `json:"createdAt"`
	Author                 RoomAuthor        `json:"author"`
	Kind                   string            `json:"kind"`
	Channel                string            `json:"channel,omitempty"`
	Topic                  string            `json:"topic,omitempty"`
	Body                   string            `json:"body"`
	Blocks                 []StructuredBlock `json:"blocks,omitempty"`
	Labels                 map[string]string `json:"labels,omitempty"`
	Mentions               []string          `json:"mentions,omitempty"`
	ReleasedMentionHandles []string          `json:"releasedMentionHandles,omitempty"`
	SourceLeaseID          string            `json:"sourceLeaseId,omitempty"`
	Wake                   *bool             `json:"wake,omitempty"`
	ReplyToSequence        *int64            `json:"replyToSequence,omitempty"`
	SupersedesSequence     *int64            `json:"supersedesSequence,omitempty"`
	ArtifactIDs            []string          `json:"artifactIds,omitempty"`
}

type ThreadRoomHead struct {
	ThreadID      string `json:"threadId"`
	DirectoryName string `json:"directoryName"`
	HeadSequence  int64  `json:"headSequence"`
	CreatedAt     string `json:"createdAt"`
	UpdatedAt     string `json:"updatedAt"`
}

type TaskRoomSummary struct {
	HeadSequence     int64 `json:"headSequence"`
	LastReadSequence int64 `json:"lastReadSequence"`
	RequiredSequence int64 `json:"requiredSequence"`
	UnreadNudge      bool  `json:"unreadNudge"`
}

type RoomMessageReceipt struct {
	ID               string   `json:"id"`
	ThreadID         string   `json:"threadId"`
	SourceKey        string   `json:"sourceKey"`
	IdempotencyKey   string   `json:"idempotencyKey"`
	Digest           string   `json:"digest"`
	Sequence         int64    `json:"sequence"`
	NudgedTaskIDs    []string `json:"nudgedTaskIds,omitempty"`
	WokenInstanceIDs []string `json:"wokenInstanceIds,omitempty"`
	WakeTaskIDs      []string `json:"wakeTaskIds,omitempty"`
	CreatedAt        string   `json:"createdAt"`
}

type RoomNudgeReceipt struct {
	ID               string   `json:"id"`
	ThreadID         string   `json:"threadId"`
	SourceKey        string   `json:"sourceKey"`
	IdempotencyKey   string   `json:"idempotencyKey"`
	Digest           string   `json:"digest"`
	RequiredSequence int64    `json:"requiredSequence"`
	NudgedTaskIDs    []string `json:"nudgedTaskIds,omitempty"`
	CreatedAt        string   `json:"createdAt"`
}

func RoomDirectoryName(threadID string, createdAt string) string {
	dateSegment := "19700101"
	if parsed, ok := ParseTimestamp(createdAt); ok {
		dateSegment = parsed.UTC().Format("20060102")
	}
	rawSuffix := strings.TrimPrefix(strings.TrimSpace(threadID), "thread-")
	var suffixBuilder strings.Builder
	for _, character := range rawSuffix {
		if (character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') ||
			character == '-' || character == '_' {
			suffixBuilder.WriteRune(character)
		}
	}
	suffix := suffixBuilder.String()
	if suffix == "" {
		suffix = "unknown"
	}
	return "room_" + dateSegment + "_" + suffix
}

type TaskEventEntry struct {
	Sequence   int64          `json:"sequence"`
	ThreadID   string         `json:"threadId"`
	Type       string         `json:"type"`
	TaskID     string         `json:"taskId,omitempty"`
	RunID      string         `json:"runId,omitempty"`
	InstanceID string         `json:"instanceId,omitempty"`
	MessageID  string         `json:"messageId,omitempty"`
	ApprovalID string         `json:"approvalId,omitempty"`
	ArtifactID string         `json:"artifactId,omitempty"`
	Status     string         `json:"status,omitempty"`
	Summary    string         `json:"summary,omitempty"`
	Message    *TaskMessage   `json:"message,omitempty"`
	Detail     map[string]any `json:"detail,omitempty"`
	OccurredAt string         `json:"occurredAt"`
}

type ThreadEventStream struct {
	ThreadID  string `json:"threadId"`
	Head      int64  `json:"head"`
	Floor     int64  `json:"floor"`
	UpdatedAt string `json:"updatedAt"`
}

type ProjectRepository struct {
	URL           string `json:"url"`
	DefaultBranch string `json:"defaultBranch"`
}

type ProjectWorkspacePolicy struct {
	Isolation string `json:"isolation,omitempty"`
	Cleanup   string `json:"cleanup,omitempty"`
}

type ProjectProfile struct {
	ID              string                 `json:"id"`
	Name            string                 `json:"name"`
	Repository      *ProjectRepository     `json:"repository,omitempty"`
	WorkspacePolicy ProjectWorkspacePolicy `json:"workspacePolicy"`
	Requirements    ExecutionRequirements  `json:"requirements"`
}

type EventCursorAuthority struct {
	PrincipalKind string `json:"principalKind,omitempty"`
	PrincipalID   string `json:"principalId,omitempty"`
	GrantID       string `json:"grantId,omitempty"`
}

type EventCursorPayload struct {
	Version       int    `json:"v"`
	ThreadID      string `json:"threadId"`
	ReaderKey     string `json:"readerKey"`
	PrincipalKind string `json:"principalKind,omitempty"`
	PrincipalID   string `json:"principalId,omitempty"`
	GrantID       string `json:"grantId,omitempty"`
	Sequence      int64  `json:"sequence"`
}

const (
	cursorPrefix              = "tev1."
	authenticatedCursorPrefix = "tev2."
)

func EncodeEventCursor(threadID, readerKey string, sequence int64) (string, error) {
	return EncodeScopedEventCursor(threadID, readerKey, EventCursorAuthority{}, sequence)
}

func EncodeScopedEventCursor(
	threadID string,
	readerKey string,
	authority EventCursorAuthority,
	sequence int64,
) (string, error) {
	if !IsIdentifier(threadID) || readerKey == "" || sequence < 0 {
		return "", errors.New("cursor parameters are malformed")
	}
	payload := EventCursorPayload{
		Version:       1,
		ThreadID:      threadID,
		ReaderKey:     readerKey,
		PrincipalKind: authority.PrincipalKind,
		PrincipalID:   authority.PrincipalID,
		GrantID:       authority.GrantID,
		Sequence:      sequence,
	}
	encodedBytes, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	encodedPayload := base64.RawURLEncoding.EncodeToString(encodedBytes)
	checksum := sha256.Sum256([]byte(encodedPayload))
	return fmt.Sprintf("%s%s.%s", cursorPrefix, encodedPayload, hex.EncodeToString(checksum[:8])), nil
}

func EncodeAuthenticatedEventCursor(
	threadID string,
	readerKey string,
	authority EventCursorAuthority,
	sequence int64,
	signingKey []byte,
) (string, error) {
	if !IsIdentifier(threadID) || readerKey == "" || sequence < 0 || len(signingKey) == 0 {
		return "", errors.New("cursor parameters are malformed")
	}
	payload := EventCursorPayload{
		Version:       2,
		ThreadID:      threadID,
		ReaderKey:     readerKey,
		PrincipalKind: authority.PrincipalKind,
		PrincipalID:   authority.PrincipalID,
		GrantID:       authority.GrantID,
		Sequence:      sequence,
	}
	encodedBytes, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	encodedPayload := base64.RawURLEncoding.EncodeToString(encodedBytes)
	mac := hmac.New(sha256.New, signingKey)
	mac.Write([]byte(authenticatedCursorPrefix))
	mac.Write([]byte(encodedPayload))
	signature := hex.EncodeToString(mac.Sum(nil)[:16])
	return fmt.Sprintf("%s%s.%s", authenticatedCursorPrefix, encodedPayload, signature), nil
}

func DecodeAuthenticatedEventCursorPayload(
	cursor string,
	expectedThreadID string,
	signingKey []byte,
) (EventCursorPayload, bool, error) {
	if remainder, isAuthenticated := strings.CutPrefix(cursor, authenticatedCursorPrefix); isAuthenticated {
		if len(signingKey) == 0 {
			return EventCursorPayload{}, false, errors.New("event cursor checksum mismatch")
		}
		encodedPayload, providedSignature, found := strings.Cut(remainder, ".")
		if !found || encodedPayload == "" || providedSignature == "" {
			return EventCursorPayload{}, false, errors.New("event cursor is malformed")
		}
		providedBytes, hexErr := hex.DecodeString(providedSignature)
		if hexErr != nil || len(providedBytes) != 16 {
			return EventCursorPayload{}, false, errors.New("event cursor checksum mismatch")
		}
		mac := hmac.New(sha256.New, signingKey)
		mac.Write([]byte(authenticatedCursorPrefix))
		mac.Write([]byte(encodedPayload))
		expectedTag := mac.Sum(nil)[:16]
		if !hmac.Equal(providedBytes, expectedTag) {
			return EventCursorPayload{}, false, errors.New("event cursor checksum mismatch")
		}
		decodedBytes, err := base64.RawURLEncoding.DecodeString(encodedPayload)
		if err != nil {
			return EventCursorPayload{}, false, errors.New("event cursor base64 payload is malformed")
		}
		var payload EventCursorPayload
		if err := json.Unmarshal(decodedBytes, &payload); err != nil {
			return EventCursorPayload{}, false, errors.New("event cursor JSON payload is malformed")
		}
		if payload.Version != 2 || payload.Sequence < 0 {
			return EventCursorPayload{}, false, errors.New("event cursor version or sequence is invalid")
		}
		if expectedThreadID != "" && payload.ThreadID != expectedThreadID {
			return EventCursorPayload{}, false, errors.New("event cursor belongs to another thread")
		}
		return payload, true, nil
	}

	payload, err := DecodeEventCursorPayload(cursor, expectedThreadID)
	if err != nil {
		return EventCursorPayload{}, false, err
	}
	return payload, false, nil
}

func DecodeEventCursorPayload(cursor string, expectedThreadID string) (EventCursorPayload, error) {
	remainder, ok := strings.CutPrefix(cursor, cursorPrefix)
	if !ok {
		return EventCursorPayload{}, errors.New("event cursor has an invalid prefix")
	}
	encodedPayload, providedChecksum, found := strings.Cut(remainder, ".")
	if !found || encodedPayload == "" || providedChecksum == "" {
		return EventCursorPayload{}, errors.New("event cursor is malformed")
	}
	expectedSum := sha256.Sum256([]byte(encodedPayload))
	if providedChecksum != hex.EncodeToString(expectedSum[:8]) {
		return EventCursorPayload{}, errors.New("event cursor checksum mismatch")
	}
	decodedBytes, err := base64.RawURLEncoding.DecodeString(encodedPayload)
	if err != nil {
		return EventCursorPayload{}, errors.New("event cursor base64 payload is malformed")
	}
	var payload EventCursorPayload
	if err := json.Unmarshal(decodedBytes, &payload); err != nil {
		return EventCursorPayload{}, errors.New("event cursor JSON payload is malformed")
	}
	if payload.Version != 1 || payload.Sequence < 0 {
		return EventCursorPayload{}, errors.New("event cursor version or sequence is invalid")
	}
	if expectedThreadID != "" && payload.ThreadID != expectedThreadID {
		return EventCursorPayload{}, errors.New("event cursor belongs to another thread")
	}
	return payload, nil
}

func DecodeEventCursor(cursor string, expectedThreadID, expectedReaderKey string) (int64, error) {
	payload, err := DecodeEventCursorPayload(cursor, expectedThreadID)
	if err != nil {
		return 0, err
	}
	if expectedReaderKey != "" && payload.ReaderKey != expectedReaderKey {
		return 0, errors.New("event cursor belongs to another caller")
	}
	return payload.Sequence, nil
}
