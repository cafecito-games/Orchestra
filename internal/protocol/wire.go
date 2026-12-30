package protocol

import (
	"encoding/json"
	"slices"
)

// HubToolNames are the worker MCP tools exposed on the slave's ephemeral `orchestra_hub` server.
var HubToolNames = []string{
	"get_task_context",
	"read_room",
	"post_room_message",
	"send_task_message",
	"wait_for_task_events",
	"update_task",
	"post_artifact",
	"update_thread",
	"get_mail_identity",
	"set_mail_identity",
	"set_status",
	"list_mailboxes",
	"send_mail",
	"read_mail",
	"wait_for_mail",
	"wait_for_activity",
	"schedule_message",
	"list_schedules",
	"cancel_schedule",
	"get_execution_inventory",
	"list_workspace_leases",
	"land_workspace_lease",
	"submit_tasks",
	"delegate_task",
	"unblock_task",
	"reopen_task",
	"spawn_instance",
	"get_instance",
	"reconfigure_instance",
	"renew_instance",
	"release_instance",
}

// DelegationHubToolNames are the subset of HubToolNames gated on CanDelegate == true.
var DelegationHubToolNames = []string{
	"get_execution_inventory",
	"list_workspace_leases",
	"land_workspace_lease",
	"submit_tasks",
	"delegate_task",
	"unblock_task",
	"reopen_task",
	"spawn_instance",
	"get_instance",
	"reconfigure_instance",
	"renew_instance",
	"release_instance",
}

// OrchestratorToolNames are the tools exposed on the master's orchestrator MCP surface.
var OrchestratorToolNames = []string{
	"get_execution_inventory",
	"refresh_repositories",
	"clone_repository",
	"list_workspace_leases",
	"land_workspace_lease",
	"update_nodes",
	"create_thread",
	"list_threads",
	"attach_thread",
	"detach_thread",
	"get_thread_context",
	"get_thread_events",
	"read_room",
	"post_room_message",
	"nudge_room",
	"submit_tasks",
	"resource_claims",
	"claim_task",
	"renew_task_claim",
	"release_task_claim",
	"update_task",
	"unblock_task",
	"reopen_task",
	"send_task_message",
	"update_thread",
	"post_artifact",
	"spawn_instance",
	"get_instance",
	"reconfigure_instance",
	"renew_instance",
	"release_instance",
	"list_approvals",
	"resolve_approval",
	"get_mail_identity",
	"set_mail_identity",
	"set_status",
	"list_mailboxes",
	"send_mail",
	"read_mail",
	"wait_for_mail",
	"wait_for_activity",
	"schedule_message",
	"list_schedules",
	"cancel_schedule",
}

// RelayToolNames are the communication and pull-mode coordination tools exposed by an Orchestra relay.
// Relays do not push-dispatch work to slave nodes, mutate workspaces, or manage remote agent process lifecycles.
var RelayToolNames = []string{
	"create_thread",
	"list_threads",
	"attach_thread",
	"detach_thread",
	"get_thread_context",
	"get_thread_events",
	"read_room",
	"post_room_message",
	"submit_tasks",
	"resource_claims",
	"claim_task",
	"renew_task_claim",
	"release_task_claim",
	"update_task",
	"unblock_task",
	"reopen_task",
	"send_task_message",
	"update_thread",
	"get_mail_identity",
	"set_mail_identity",
	"set_status",
	"list_mailboxes",
	"send_mail",
	"read_mail",
	"wait_for_mail",
	"wait_for_activity",
	"schedule_message",
	"list_schedules",
	"cancel_schedule",
}

func IsHubToolName(name string) bool {
	return slices.Contains(HubToolNames, name)
}

func IsDelegationHubToolName(name string) bool {
	return slices.Contains(DelegationHubToolNames, name)
}

func IsOrchestratorToolName(name string) bool {
	return slices.Contains(OrchestratorToolNames, name)
}

func IsRelayToolName(name string) bool {
	return slices.Contains(RelayToolNames, name)
}

// Control-plane messages sent from a slave node to the master `/control-agent` endpoint.
type SlaveControlMessage struct {
	Type              string                    `json:"type"`
	ProtocolVersion   string                    `json:"protocolVersion,omitempty"`
	Node              *ComputeNode              `json:"node,omitempty"`
	NodeID            string                    `json:"nodeId,omitempty"`
	RunID             string                    `json:"runId,omitempty"`
	InstanceID        string                    `json:"instanceId,omitempty"`
	AllocationID      string                    `json:"allocationId,omitempty"`
	ApprovalID        string                    `json:"approvalId,omitempty"`
	ActiveRuns        *int                      `json:"activeRuns,omitempty"`
	ActiveInstances   *int                      `json:"activeInstances,omitempty"`
	ActiveRunIDs      *[]string                 `json:"activeRunIds,omitempty"`
	ActiveInstanceIDs *[]string                 `json:"activeInstanceIds,omitempty"`
	Chunk             *string                   `json:"chunk,omitempty"`
	Output            *string                   `json:"output,omitempty"`
	Error             *string                   `json:"error,omitempty"`
	ErrorKind         string                    `json:"errorKind,omitempty"`
	Reason            string                    `json:"reason,omitempty"`
	ProviderSessionID string                    `json:"providerSessionId,omitempty"`
	Transport         *RunTransportSelection    `json:"transport,omitempty"`
	Event             *HarnessEvent             `json:"event,omitempty"`
	Binding           *SessionBindingUpdate     `json:"binding,omitempty"`
	Lease             *WorkspaceLeaseUpdate     `json:"lease,omitempty"`
	CapabilityReport  *NodeCapabilityReport     `json:"report,omitempty"`
	ComponentReport   *ComponentInventoryReport `json:"componentReport,omitempty"`
	RepositoryReport  *NodeRepositoryReport     `json:"repositoryReport,omitempty"`
	CloneResult       *RepositoryCloneResult    `json:"cloneResult,omitempty"`
	NodeUpdate        *NodeUpdateReport         `json:"nodeUpdate,omitempty"`
	RequestID         string                    `json:"requestId,omitempty"`
	Method            string                    `json:"method,omitempty"`
	Params            json.RawMessage           `json:"params,omitempty"`
	At                string                    `json:"at,omitempty"`
	LandResult        *WorkspaceLeaseLandResult `json:"landResult,omitempty"`
}

// Control-plane messages sent from the master `/control-agent` endpoint to a slave node.
type MasterControlMessage struct {
	Type           string                     `json:"type"`
	At             string                     `json:"at,omitempty"`
	RunID          string                     `json:"runId,omitempty"`
	LeaseID        string                     `json:"leaseId,omitempty"`
	Status         string                     `json:"status,omitempty"`
	Mode           string                     `json:"mode,omitempty"`
	Model          string                     `json:"model,omitempty"`
	InstanceID     string                     `json:"instanceId,omitempty"`
	AllocationID   string                     `json:"allocationId,omitempty"`
	Instance       *AgentInstance             `json:"instance,omitempty"`
	Allocation     *InstanceAllocation        `json:"allocation,omitempty"`
	Run            *Run                       `json:"run,omitempty"`
	SessionBinding *DispatchSessionBinding    `json:"sessionBinding,omitempty"`
	WorkspaceLease *WorkspaceLeaseGrant       `json:"workspaceLease,omitempty"`
	Lease          *WorkspaceLeaseGrant       `json:"lease,omitempty"`
	Decision       *ApprovalDecision          `json:"decision,omitempty"`
	NodeUpdate     *NodeUpdateDirective       `json:"nodeUpdate,omitempty"`
	Clone          *RepositoryCloneDirective  `json:"clone,omitempty"`
	RequestID      string                     `json:"requestId,omitempty"`
	Result         json.RawMessage            `json:"result,omitempty"`
	Error          *HubRPCError               `json:"error,omitempty"`
	Land           *WorkspaceLeaseLandRequest `json:"land,omitempty"`
}

type HubRPCError struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable,omitempty"`
	Detail    map[string]any `json:"detail,omitempty"`
}

type HubRPCRequest struct {
	Type      string          `json:"type"`
	RequestID string          `json:"requestId"`
	RunID     string          `json:"runId"`
	Method    string          `json:"method"`
	Params    json.RawMessage `json:"params"`
}

type HubRPCResponse struct {
	Type      string          `json:"type"`
	RequestID string          `json:"requestId"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *HubRPCError    `json:"error,omitempty"`
}

const (
	ServerCapabilityInboxCheckpoint  = "inbox.checkpoint"
	ServerCapabilitySessionStatus    = "session.status"
	ServerCapabilityStatusIssueClaim = "status.issue_claim"
	ServerCapabilityObserver         = "client.observer"
	ServerCapabilitySessionIdentity  = "mail.session_identity"

	WebSocketCloseReasonSessionSuperseded    = "mailbox reclaimed by resumed session"
	WebSocketCloseReasonSessionOwnerMismatch = "session belongs to another principal"
)

// Orchestrator-client WebSocket messages exchanged between `orchestra mcp` and `/orchestrator-client`.
type OrchestratorClientMessage struct {
	Type              string                  `json:"type"`
	ProtocolVersion   string                  `json:"protocolVersion,omitempty"`
	ClientID          string                  `json:"clientId,omitempty"`
	SessionID         string                  `json:"sessionId,omitempty"`
	Observer          bool                    `json:"observer,omitempty"`
	Mail              *ClientMailRegistration `json:"mail,omitempty"`
	RequestID         string                  `json:"requestId,omitempty"`
	Tool              string                  `json:"tool,omitempty"`
	Arguments         json.RawMessage         `json:"arguments,omitempty"`
	IncludeCheckpoint bool                    `json:"includeCheckpoint,omitempty"`
	Hint              *InboxHintReport        `json:"hint,omitempty"`
	At                string                  `json:"at,omitempty"`
	ContractWatches   *ContractWatchState     `json:"contractWatches,omitempty"`
}

type InboxHintReport struct {
	MailboxID     string `json:"mailboxId"`
	MailSequence  int64  `json:"mailSequence,omitempty"`
	LobbySequence int64  `json:"lobbySequence,omitempty"`
	Via           string `json:"via"`
}

type DoorbellNotification struct {
	ThreadID        string   `json:"threadId"`
	ThreadTitle     string   `json:"threadTitle"`
	ThroughSequence int64    `json:"throughSequence"`
	Summary         string   `json:"summary"`
	Urgent          bool     `json:"urgent"`
	ApprovalIDs     []string `json:"approvalIds,omitempty"`
	OccurredAt      string   `json:"occurredAt"`
}

// InboxCheckpoint carries only unread counts and retrieval cursors. The
// workstation can alert a model without copying untrusted bodies into its turn.
type InboxCheckpoint struct {
	MailboxID          string `json:"mailboxId"`
	MailCount          int    `json:"mailCount,omitempty"`
	MailSequence       int64  `json:"mailSequence,omitempty"`
	WakeMailSequence   int64  `json:"wakeMailSequence,omitempty"`
	LobbyCount         int    `json:"lobbyCount,omitempty"`
	FirstLobbySequence int64  `json:"firstLobbySequence,omitempty"`
	LobbySequence      int64  `json:"lobbySequence,omitempty"`
	WakeLobbySequence  int64  `json:"wakeLobbySequence,omitempty"`
}

// SessionStatus describes the calling session's own mailbox for display in a
// harness status line. Reading it never advances a cursor or records a hint.
// Lobby counts are nil when the session cannot read the lobby.
type SessionStatus struct {
	MailboxID               string `json:"mailboxId"`
	Handle                  string `json:"handle"`
	Address                 string `json:"address"`
	UnreadMailCount         int    `json:"unreadMailCount"`
	LobbyUnreadCount        *int   `json:"lobbyUnreadCount,omitempty"`
	LobbyUnreadMentionCount *int   `json:"lobbyUnreadMentionCount,omitempty"`
}

type OrchestratorServerMessage struct {
	ContractUpdate  *ContractUpdate       `json:"contractUpdate,omitempty"`
	Type            string                `json:"type"`
	ProtocolVersion string                `json:"protocolVersion,omitempty"`
	ClientID        string                `json:"clientId,omitempty"`
	SessionID       string                `json:"sessionId,omitempty"`
	Mailbox         *AgentMailbox         `json:"mailbox,omitempty"`
	Scopes          []string              `json:"scopes,omitempty"`
	Capabilities    []string              `json:"capabilities,omitempty"`
	RequestID       string                `json:"requestId,omitempty"`
	Result          json.RawMessage       `json:"result,omitempty"`
	Checkpoint      *InboxCheckpoint      `json:"checkpoint,omitempty"`
	SessionStatus   *SessionStatus        `json:"sessionStatus,omitempty"`
	Error           *HubRPCError          `json:"error,omitempty"`
	Doorbell        *DoorbellNotification `json:"doorbell,omitempty"`
	Mail            *MailNotification     `json:"mail,omitempty"`
	ThreadID        string                `json:"threadId,omitempty"`
	Reason          string                `json:"reason,omitempty"`
	At              string                `json:"at,omitempty"`
}

// Operator REST API response payloads.
type StatusResponse struct {
	Version          string        `json:"version"`
	ProtocolVersion  string        `json:"protocolVersion"`
	StartedAt        string        `json:"startedAt"`
	Now              string        `json:"now"`
	ConnectedNodes   int           `json:"connectedNodes"`
	TotalNodes       int           `json:"totalNodes"`
	OpenThreads      int           `json:"openThreads"`
	ActiveInstances  int           `json:"activeInstances"`
	ActiveRuns       int           `json:"activeRuns"`
	RunningTasks     int           `json:"runningTasks"`
	ReadyTasks       int           `json:"readyTasks"`
	PendingApprovals int           `json:"pendingApprovals"`
	Nodes            []ComputeNode `json:"nodes"`
}

type NodeDetail struct {
	Node              ComputeNode               `json:"node"`
	Connected         bool                      `json:"connected"`
	Synced            bool                      `json:"synced"`
	CapabilityReport  *NodeCapabilityReport     `json:"capabilityReport,omitempty"`
	ComponentReport   *ComponentInventoryReport `json:"componentReport,omitempty"`
	RepositoryReport  *NodeRepositoryReport     `json:"repositoryReport,omitempty"`
	UpdateStatus      *NodeUpdateState          `json:"updateStatus,omitempty"`
	ResidentInstances []string                  `json:"residentInstances,omitempty"`
	OfferingCooldowns []OfferingCooldown        `json:"offeringCooldowns,omitempty"`
}

type ThreadDetailResponse struct {
	Thread          Thread                  `json:"thread"`
	Attachment      *ThreadAttachment       `json:"attachment,omitempty"`
	Tasks           []Task                  `json:"tasks"`
	Instances       []AgentInstance         `json:"instances"`
	Allocations     []InstanceAllocation    `json:"allocations"`
	Runs            []Run                   `json:"runs"`
	Approvals       []ApprovalRequest       `json:"approvals"`
	Artifacts       []Artifact              `json:"artifacts"`
	WorkspaceLeases []WorkspaceLease        `json:"workspaceLeases"`
	SessionBindings []HarnessSessionBinding `json:"sessionBindings"`
	Messages        []TaskMessage           `json:"messages"`
	Room            ThreadRoomHead          `json:"room"`
	Stall           *ThreadStallReport      `json:"stall,omitempty"`
	Activities      []RunActivity           `json:"activities"`
	Transcripts     []RunTranscript         `json:"transcripts"`
	EventStream     ThreadEventStream       `json:"eventStream"`
}
