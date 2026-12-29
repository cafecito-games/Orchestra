package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

type MCPToolDefinition struct {
	Name         string         `json:"name"`
	Description  string         `json:"description"`
	InputSchema  map[string]any `json:"inputSchema"`
	OutputSchema map[string]any `json:"outputSchema,omitempty"`
}

func OrchestratorToolDefinitions() []MCPToolDefinition {
	return []MCPToolDefinition{
		{
			Name:        "get_execution_inventory",
			Description: "Inspect all enrolled slave machines, live connectivity, harnesses, models, transports, workspace roots, discovered Git repositories, capabilities, and project profiles.",
			InputSchema: objectSchema(nil, nil),
		},
		{
			Name:        "refresh_repositories",
			Description: "Re-scan and refresh the discovered Git repositories beneath workspace roots on connected slave nodes (or specified nodeIds).",
			InputSchema: objectSchema(map[string]any{
				"nodeIds": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, nil),
		},
		{
			Name:        "clone_repository",
			Description: "Instruct a connected slave node to git clone a missing repository safely beneath one of its configured workspace roots and refresh its advertised repository inventory.",
			InputSchema: objectSchema(map[string]any{
				"nodeId":        map[string]any{"type": "string"},
				"repositoryUrl": map[string]any{"type": "string"},
				"workspaceRoot": map[string]any{"type": "string"},
				"directory":     map[string]any{"type": "string"},
				"branch":        map[string]any{"type": "string"},
			}, []string{"nodeId", "repositoryUrl"}),
		},
		{
			Name:        "list_workspace_leases",
			Description: "List provisioned or retained git-worktree and exclusive workspace leases, optionally filtered by threadId, taskId, nodeId, or status.",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
				"taskId":   map[string]any{"type": "string"},
				"nodeId":   map[string]any{"type": "string"},
				"status":   map[string]any{"type": "string", "enum": protocol.WorkspaceLeaseStatuses},
			}, nil),
		},
		{
			Name:        "land_workspace_lease",
			Description: "Safely land a retained git-worktree lease branch onto its target branch via fast-forward, merge-ff-only, or cherry-pick, preserving the worktree on dirty/conflict diagnostics and optionally cleaning up after landing.",
			InputSchema: objectSchema(map[string]any{
				"leaseId":          map[string]any{"type": "string"},
				"mode":             map[string]any{"type": "string", "enum": protocol.WorkspaceLandingModes},
				"targetBranch":     map[string]any{"type": "string"},
				"cleanupAfterLand": map[string]any{"type": "boolean"},
			}, []string{"leaseId"}),
		},
		{
			Name:        "update_nodes",
			Description: "Instruct connected slave nodes (or specified nodeIds) to download, verify, drain active runs, and self-update in place to a GitHub release version (defaults to latest).",
			InputSchema: objectSchema(map[string]any{
				"version": map[string]any{"type": "string"},
				"nodeIds": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"force":   map[string]any{"type": "boolean"},
			}, nil),
		},
		{
			Name:        "create_thread",
			Description: "Create a durable orchestration thread for coordinating tasks, resident agent instances, messages, approvals, and artifacts.",
			InputSchema: objectSchema(map[string]any{
				"title":                 map[string]any{"type": "string"},
				"summary":               map[string]any{"type": "string"},
				"attach":                map[string]any{"type": "boolean"},
				"coordinatorInstanceId": map[string]any{"type": "string"},
				"labels":                map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
			}, []string{"title"}),
		},
		{
			Name:        "list_threads",
			Description: "List orchestration threads ordered by recent activity, optionally filtered by status or label expressions (key, key=value, key=a|b).",
			InputSchema: objectSchema(map[string]any{
				"status": map[string]any{"type": "string", "enum": protocol.ThreadStatuses},
				"labels": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"limit":  map[string]any{"type": "integer", "minimum": 1, "maximum": 200},
			}, nil),
		},
		{
			Name:        "attach_thread",
			Description: "Attach the current orchestrator session to a thread to receive doorbell notifications and acknowledge events.",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
			}, []string{"threadId"}),
		},
		{
			Name:        "detach_thread",
			Description: "Detach the current orchestrator session from a thread.",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
			}, []string{"threadId"}),
		},
		{
			Name:        "get_thread_context",
			Description: "Retrieve full thread snapshot including task DAG, resident instances, runs, pending approvals (returned in pendingApprovals and mirrored in approvals for consistency with list_approvals), artifacts, recent messages, and a fresh eventCursor for coordinator recovery.",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
			}, []string{"threadId"}),
			OutputSchema: objectSchema(map[string]any{
				"thread":           map[string]any{"type": "object"},
				"attachment":       map[string]any{"type": "object"},
				"tasks":            map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"instances":        map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"runs":             map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"pendingApprovals": map[string]any{"type": "array", "items": map[string]any{"type": "object"}, "description": "Pending approval requests for this thread."},
				"approvals":        map[string]any{"type": "array", "items": map[string]any{"type": "object"}, "description": "Alias of pendingApprovals containing the thread's pending approval requests for consistency with list_approvals."},
				"artifacts":        map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"recentMessages":   map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"room":             map[string]any{"type": "object"},
				"stall":            map[string]any{"type": "object"},
				"eventStream":      map[string]any{"type": "object"},
				"eventCursor":      map[string]any{"type": "string", "description": "Fresh opaque event cursor for coordinator recovery."},
			}, []string{"thread", "tasks", "instances", "runs", "pendingApprovals", "artifacts", "recentMessages", "room", "eventStream"}),
		},
		{
			Name:        "get_thread_events",
			Description: "Read ordered per-thread journal events after an opaque cursor.",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
				"cursor":   map[string]any{"type": "string"},
				"limit":    map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumEventsPerWait},
				"types":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"threadId"}),
		},
		{
			Name:        "read_room",
			Description: "Read ordered entries from a thread's shared blackboard room, optionally filtered after a sequence, by channel, by message kinds, or by label expressions (key, key=value, key=a|b). " + protocol.LobbyHistoryInstructions,
			InputSchema: objectSchema(map[string]any{
				"conversationId": map[string]any{"type": "string", "pattern": protocol.ConversationIDPattern, "description": "Look up a lobby conversation across retained history without advancing the cursor. Use channel * for all permitted channels."},
				"threadId":       map[string]any{"type": "string"},
				"latest":         map[string]any{"type": "boolean", "description": "Lobby only. Return the newest matches in chronological order (default 10). Omit afterSequence."},
				"beforeSequence": map[string]any{"type": "integer", "minimum": 1, "description": "Exclusive upper bound with latest."},
				"search":         map[string]any{"type": "string", "maxLength": protocol.LobbySearchMaximumBytes, "description": "Case-insensitive text or metadata substring with latest."},
				"pinned":         map[string]any{"type": "boolean", "description": "With latest, include only pinned entries."},
				"afterSequence":  map[string]any{"type": "integer", "minimum": 0},
				"channel":        map[string]any{"type": "string"},
				"kinds":          map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": protocol.RoomMessageKinds}},
				"labels":         map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"limit":          map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumRoomReadLimit},
			}, []string{"threadId"}),
		},
		{
			Name:        "post_room_message",
			Description: "Post an append-only blackboard entry to a thread's room, optionally attaching labels, guarding with expectedHeadSequence/expectedChannelSequence, mentioning @handles/@#channels/@all (set wake=false for passive cross-references that should not wake idle instances or nudge active tasks), propagating a read-only sourceLeaseId to woken verifiers, or nudging active tasks.",
			InputSchema: objectSchema(map[string]any{
				"conversationId": map[string]any{"type": "string", "pattern": protocol.ConversationIDPattern, "description": "Lobby only. Copy a conversationId from a related mail or lobby post. Publish only public text. Replies inherit the parent key."},
				"threadId":       map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"kind":           map[string]any{"type": "string", "enum": protocol.PostableRoomMessageKinds},
				"channel":        map[string]any{"type": "string"},
				"topic":          map[string]any{"type": "string"},
				"body":           map[string]any{"type": "string"},
				"blocks": map[string]any{
					"type": "array", "items": map[string]any{"type": "object"},
					"description": "For lobby kind contract, use schema contract-event, version 1, data {repository, issue, event, branch?, affects?, paths?, commit?, replaces?, breaking?, blocker?}. Events include " + strings.Join(protocol.ContractEventNames, ", ") + ". Supply full commit IDs for integration_ready, merged and superseded (also replaces). With commit, baseCommit requests publication of changed file names via the stdio bridge unless paths is explicit.",
				},
				"labels":                  map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
				"expectedHeadSequence":    map[string]any{"type": "integer", "minimum": 0},
				"expectedChannelSequence": map[string]any{"type": "integer", "minimum": 0},
				"mentions":                map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"sourceLeaseId":           map[string]any{"type": "string", "description": "Optional writable git-worktree lease ID in this thread to mount read-only when waking mentioned read-only verifier instances."},
				"wake":                    map[string]any{"type": "boolean", "description": "Whether @mentions wake resident instances (defaults to true; set false for passive cross-references that must not wake or nudge)."},
				"replyToSequence":         map[string]any{"type": "integer", "minimum": 1},
				"supersedesSequence":      map[string]any{"type": "integer", "minimum": 1},
				"artifactIds":             map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"nudge":                   map[string]any{"type": "boolean"},
				"nudgeTaskIds":            map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"threadId", "idempotencyKey", "kind", "body"}),
		},
		{
			Name:        "nudge_room",
			Description: "Require active tasks in a thread (or specified taskIds) to read through the room's current head sequence before completing.",
			InputSchema: objectSchema(map[string]any{
				"threadId":       map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"taskIds":        map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"threadId", "idempotencyKey"}),
		},
		{
			Name:        "submit_tasks",
			Description: "Atomically and idempotently submit a task or DAG of tasks into a thread (executionMode: \"dispatched\" for slave scheduling or \"claimable\" for pull-based leased claiming; defaults to \"claimable\" in relay mode). Each task may specify approvalPolicy (manual|auto-read-only|auto|bypass) at top level or inside requirements, bounded by the target worker's configured policy ceiling.",
			InputSchema: objectSchema(map[string]any{
				"threadId":       map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"tasks": map[string]any{
					"type":     "array",
					"minItems": 1,
					"items": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"approvalPolicy": map[string]any{"type": "string", "enum": protocol.ApprovalPolicies},
							"requirements": map[string]any{
								"type": "object",
								"properties": map[string]any{
									"approvalPolicy": map[string]any{"type": "string", "enum": protocol.ApprovalPolicies},
								},
							},
						},
					},
				},
			}, []string{"threadId", "idempotencyKey", "tasks"}),
		},
		resourceClaimsTool(),
		{
			Name:        "claim_task",
			Description: "Atomically claim a specific claimable task by taskId or the oldest ready claimable task matching capability/label filters, issuing a bounded TTL lease and fencing epoch/token.",
			InputSchema: objectSchema(map[string]any{
				"threadId":            map[string]any{"type": "string"},
				"taskId":              map[string]any{"type": "string"},
				"labels":              map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"harnessIds":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"models":              map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"operatingSystems":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"architectures":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"ttlSeconds":          map[string]any{"type": "integer", "minimum": protocol.MinimumTaskClaimTTLSeconds, "maximum": protocol.MaximumTaskClaimTTLSeconds},
				"timeoutMilliseconds": map[string]any{"type": "integer", "minimum": 0, "maximum": protocol.MaximumWaitMilliseconds},
				"claimerId":           map[string]any{"type": "string"},
			}, nil),
		},
		{
			Name:        "renew_task_claim",
			Description: "Extend an active pull-mode task claim lease using its fencing claimEpoch and claimToken; returns 409 claim_lost if superseded or expired.",
			InputSchema: objectSchema(map[string]any{
				"taskId":     map[string]any{"type": "string"},
				"claimEpoch": map[string]any{"type": "integer", "minimum": 1},
				"claimToken": map[string]any{"type": "string"},
				"ttlSeconds": map[string]any{"type": "integer", "minimum": protocol.MinimumTaskClaimTTLSeconds, "maximum": protocol.MaximumTaskClaimTTLSeconds},
			}, []string{"taskId", "claimEpoch", "claimToken"}),
		},
		{
			Name:        "release_task_claim",
			Description: "Cleanly release an active pull-mode task claim back to ready using its fencing claimEpoch and claimToken.",
			InputSchema: objectSchema(map[string]any{
				"taskId":     map[string]any{"type": "string"},
				"claimEpoch": map[string]any{"type": "integer", "minimum": 1},
				"claimToken": map[string]any{"type": "string"},
				"reason":     map[string]any{"type": "string"},
			}, []string{"taskId", "claimEpoch", "claimToken"}),
		},
		{
			Name:        "update_task",
			Description: "Update task status, summary, blockerKind, blockerReason, or attached artifactIds. Claimed pull-mode tasks require matching claimEpoch and claimToken.",
			InputSchema: objectSchema(map[string]any{
				"taskId":         map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"claimEpoch":     map[string]any{"type": "integer", "minimum": 1},
				"claimToken":     map[string]any{"type": "string"},
				"status":         map[string]any{"type": "string"},
				"summary":        map[string]any{"type": "string"},
				"blockerKind":    map[string]any{"type": "string", "enum": protocol.TaskBlockerKinds},
				"blockerReason":  map[string]any{"type": "string"},
				"artifactIds":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"taskId"}),
		},
		{
			Name:        "unblock_task",
			Description: "Idempotently unblock a blocked task back to ready (or pending if dependencies are unsatisfied), clearing blocker metadata and optionally recording a resolution note for the resumed run.",
			InputSchema: objectSchema(map[string]any{
				"taskId":         map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"note":           map[string]any{"type": "string"},
			}, []string{"taskId"}),
		},
		{
			Name:        "reopen_task",
			Description: "Idempotently reopen a failed task back to ready (or pending if dependencies are unsatisfied) with a fresh attempt budget, keeping downstream dependents waiting.",
			InputSchema: objectSchema(map[string]any{
				"taskId":             map[string]any{"type": "string"},
				"idempotencyKey":     map[string]any{"type": "string"},
				"note":               map[string]any{"type": "string"},
				"additionalAttempts": map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumTaskAttempts},
			}, []string{"taskId"}),
		},
		{
			Name:        "send_task_message",
			Description: "Send a durable message to a task in a thread.",
			InputSchema: objectSchema(map[string]any{
				"threadId":       map[string]any{"type": "string"},
				"toTaskId":       map[string]any{"type": "string"},
				"replyToId":      map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"kind":           map[string]any{"type": "string", "enum": protocol.TaskMessageKinds},
				"body":           map[string]any{"type": "string"},
				"artifactIds":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"toTaskId", "idempotencyKey", "kind", "body"}),
		},
		{
			Name:        "update_thread",
			Description: "Update a thread's title, summary, status, bound coordinatorInstanceId, or atomically compare-and-swap labels (setLabels, unsetLabels, ifLabels, ifUnsetLabels).",
			InputSchema: objectSchema(map[string]any{
				"threadId":              map[string]any{"type": "string"},
				"idempotencyKey":        map[string]any{"type": "string"},
				"title":                 map[string]any{"type": "string"},
				"summary":               map[string]any{"type": "string"},
				"status":                map[string]any{"type": "string"},
				"coordinatorInstanceId": map[string]any{"type": []string{"string", "null"}},
				"setLabels":             map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
				"unsetLabels":           map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"ifLabels":              map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
				"ifUnsetLabels":         map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			}, []string{"threadId"}),
		},
		{
			Name:        "post_artifact",
			Description: "Register a bounded artifact (up to 10 MiB) verified by SHA-256 and obtain an upload grant.",
			InputSchema: objectSchema(map[string]any{
				"threadId":     map[string]any{"type": "string"},
				"taskId":       map[string]any{"type": "string"},
				"name":         map[string]any{"type": "string"},
				"filePath":     map[string]any{"type": "string"},
				"relativePath": map[string]any{"type": "string"},
				"kind":         map[string]any{"type": "string", "enum": protocol.ArtifactKinds},
				"mediaType":    map[string]any{"type": "string"},
				"sizeBytes":    map[string]any{"type": "integer", "minimum": 0, "maximum": protocol.MaximumArtifactSizeBytes},
				"sha256":       map[string]any{"type": "string"},
				"summary":      map[string]any{"type": "string"},
			}, nil),
		},
		{
			Name:        "spawn_instance",
			Description: "Provision one or more resident agent instances on capability-matched slave nodes, with optional mail handle, public room brief, sharded count, warm fork context, roomChannels subscriptions, and approvalPolicy (manual|auto-read-only|auto|bypass, bounded by the worker's configured ceiling).",
			InputSchema: objectSchema(map[string]any{
				"threadId":           map[string]any{"type": "string"},
				"idempotencyKey":     map[string]any{"type": "string"},
				"handle":             map[string]any{"type": "string"},
				"publicBrief":        map[string]any{"type": "boolean"},
				"brief":              map[string]any{"type": "string"},
				"count":              map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumSpawnInstanceCount},
				"forkFromInstanceId": map[string]any{"type": "string"},
				"roomChannels":       map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"purpose":            map[string]any{"type": "object"},
				"delegation":         map[string]any{"type": "object"},
				"approvalPolicy":     map[string]any{"type": "string", "enum": protocol.ApprovalPolicies},
				"requirements": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"approvalPolicy": map[string]any{"type": "string", "enum": protocol.ApprovalPolicies},
					},
				},
				"idleTimeoutSeconds": map[string]any{"type": "integer", "minimum": protocol.MinimumInstanceIdleTimeoutSeconds, "maximum": protocol.MaximumInstanceIdleTimeoutSeconds},
				"initialTask":        map[string]any{"type": "object"},
				"coordinator":        map[string]any{"type": "boolean"},
			}, []string{"threadId", "idempotencyKey"}),
		},
		{
			Name:        "get_instance",
			Description: "Inspect a resident agent instance, its node allocation, and active runs.",
			InputSchema: objectSchema(map[string]any{
				"instanceId": map[string]any{"type": "string"},
			}, []string{"instanceId"}),
		},
		{
			Name:        "reconfigure_instance",
			Description: "Switch an idle or ready resident agent instance's model in place while preserving its warm session, workspace, and Agent Mail identity.",
			InputSchema: objectSchema(map[string]any{
				"instanceId":     map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"model":          map[string]any{"type": "string"},
			}, []string{"instanceId", "idempotencyKey", "model"}),
		},
		{
			Name:        "renew_instance",
			Description: "Extend the idle lease of a resident agent instance.",
			InputSchema: objectSchema(map[string]any{
				"instanceId":         map[string]any{"type": "string"},
				"idempotencyKey":     map[string]any{"type": "string"},
				"idleTimeoutSeconds": map[string]any{"type": "integer", "minimum": protocol.MinimumInstanceIdleTimeoutSeconds, "maximum": protocol.MaximumInstanceIdleTimeoutSeconds},
			}, []string{"instanceId", "idempotencyKey"}),
		},
		{
			Name:        "release_instance",
			Description: "Release a resident agent instance using drain or cancel mode.",
			InputSchema: objectSchema(map[string]any{
				"instanceId":     map[string]any{"type": "string"},
				"idempotencyKey": map[string]any{"type": "string"},
				"mode":           map[string]any{"type": "string", "enum": protocol.InstanceReleaseModes},
			}, []string{"instanceId", "idempotencyKey"}),
		},
		{
			Name:        "list_approvals",
			Description: "List permission approval requests across worker runs (returns {approvals: [...]}).",
			InputSchema: objectSchema(map[string]any{
				"threadId": map[string]any{"type": "string"},
				"status":   map[string]any{"type": "string", "enum": protocol.ApprovalStatuses},
			}, nil),
			OutputSchema: objectSchema(map[string]any{
				"approvals": map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
			}, []string{"approvals"}),
		},
		{
			Name:        "resolve_approval",
			Description: "Approve or reject a pending worker permission request.",
			InputSchema: objectSchema(map[string]any{
				"approvalId": map[string]any{"type": "string"},
				"status":     map[string]any{"type": "string", "enum": []string{"approved", "rejected", "cancelled"}},
				"optionId":   map[string]any{"type": "string"},
			}, []string{"approvalId"}),
		},
		{
			Name:        "get_mail_identity",
			Description: "Inspect this agent session's Orchestra mail address (<handle>@<host>), aliases, status, delivery mode, unread mail count, lobby read cursor, and lobby unread counts.",
			InputSchema: objectSchema(nil, nil),
		},
		{
			Name:        "set_mail_identity",
			Description: "Rename this agent's mail handle (for example \"auth-api\" -> \"auth-api@fabrica\") or, if address is specified, rename another mailbox while keeping the old address as an alias.",
			InputSchema: objectSchema(map[string]any{
				"name":    map[string]any{"type": "string"},
				"address": map[string]any{"type": "string"},
			}, []string{"name"}),
		},
		{
			Name:        "set_status",
			Description: "Update this agent mailbox's one-line summary (1 to 280 bytes after trimming), optional additional lobby channel subscriptions (at most 16 entries; main and the automatic repository channel are always retained), and optional implementing issue claim for contract subscribers.",
			InputSchema: objectSchema(map[string]any{
				"summary": map[string]any{
					"type":        "string",
					"description": "One-line summary of current work (1 to 280 bytes after trimming).",
				},
				"channels": map[string]any{
					"type":        "array",
					"description": "Optional additional lobby channel subscriptions (at most 16 normalized channel names); replaces prior agent-added channels while always keeping main and any automatic repository channel.",
					"items":       map[string]any{"type": "string"},
				},
				"repository": map[string]any{
					"type":        "string",
					"description": "Optional repository for an implementing issue claim (prefer owner/name, for example \"cafecito-games/orchestra\"). Defaults to the session's registered repository.",
				},
				"issue": map[string]any{
					"type":        "integer",
					"minimum":     1,
					"description": "Optional positive issue number to claim as implementing in the lobby. Omit when reviewing, researching, or not implementing an issue.",
				},
				"branch": map[string]any{
					"type":        "string",
					"description": "Optional Git branch for the claimed issue (for example \"issue-114\"). Pass explicitly when working in a separate worktree.",
				},
			}, []string{"summary"}),
		},
		{
			Name:        "list_mailboxes",
			Description: "List registered peer agent mailboxes (<handle>@<host>) across interactive MCP sessions and slave nodes. Set includeHidden to include offline agents hidden by Lobby retention.",
			InputSchema: objectSchema(map[string]any{
				"host":            map[string]any{"type": "string"},
				"onlineOnly":      map[string]any{"type": "boolean"},
				"includeReleased": map[string]any{"type": "boolean"},
				"includeHidden":   map[string]any{"type": "boolean"},
				"workspace":       map[string]any{"type": "string"},
			}, nil),
		},
		{
			Name:        "send_mail",
			Description: "Send a peer-to-peer mail prompt or reply to another agent by <handle>@<host>. Resident instances are woken; an interactive session sees it at its next tool call, and the result carries a deliveryHint when an idle recipient will not be woken.",
			InputSchema: objectSchema(map[string]any{
				"conversationId": map[string]any{"type": "string", "pattern": protocol.ConversationIDPattern, "description": "Copy a conversationId from a related lobby post or mail. Replies inherit the parent key."},
				"idempotencyKey": map[string]any{"type": "string"},
				"to":             map[string]any{"type": "string"},
				"replyToId":      map[string]any{"type": "string"},
				"subject":        map[string]any{"type": "string"},
				"body":           map[string]any{"type": "string"},
				"blocks":         map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"artifactIds":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"wake":           map[string]any{"type": "boolean"},
			}, []string{"idempotencyKey", "body"}),
		},
		{
			Name:        "read_mail",
			Description: "Read only this agent's inbox or sent folder. Inbox messages are marked read by default except when filtering by conversationId.",
			InputSchema: objectSchema(map[string]any{
				"conversationId":    map[string]any{"type": "string", "pattern": protocol.ConversationIDPattern, "description": "Filter your own inbox or sent mail by conversationId. Filtered reads default to markRead=false."},
				"address":           map[string]any{"type": "string"},
				"box":               map[string]any{"type": "string", "enum": []string{"inbox", "sent"}},
				"unreadOnly":        map[string]any{"type": "boolean"},
				"afterSequence":     map[string]any{"type": "integer", "minimum": 0, "description": "Inbox cursor: return messages after this sequence. Ignored for sent mail."},
				"afterSentSequence": map[string]any{"type": "integer", "minimum": 0, "description": "Sent folder cursor (box=sent only): pass the sentSequence of the last message returned while hasMore is true."},
				"limit":             map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumMailReadLimit},
				"markRead":          map[string]any{"type": "boolean"},
			}, nil),
		},
		{
			Name:        "wait_for_mail",
			Description: "Block up to timeoutMilliseconds waiting for unread mail to arrive in this agent's inbox.",
			InputSchema: objectSchema(map[string]any{
				"timeoutMilliseconds": map[string]any{"type": "integer", "minimum": 0, "maximum": protocol.MaximumWaitMilliseconds},
				"afterSequence":       map[string]any{"type": "integer", "minimum": 0},
				"limit":               map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumMailReadLimit},
				"markRead":            map[string]any{"type": "boolean"},
			}, nil),
		},
		{
			Name:        "wait_for_activity",
			Description: "Block up to timeoutMilliseconds waiting for either new thread/room events or incoming Agent Mail, returning whichever arrives first.",
			InputSchema: objectSchema(map[string]any{
				"threadId":            map[string]any{"type": "string"},
				"eventCursor":         map[string]any{"type": "string"},
				"cursor":              map[string]any{"type": "string"},
				"eventTypes":          map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"afterRoomSequence":   map[string]any{"type": "integer", "minimum": 0},
				"labels":              map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"afterMailSequence":   map[string]any{"type": "integer", "minimum": 0},
				"unreadMailOnly":      map[string]any{"type": "boolean"},
				"markMailRead":        map[string]any{"type": "boolean"},
				"timeoutMilliseconds": map[string]any{"type": "integer", "minimum": 0, "maximum": protocol.MaximumWaitMilliseconds},
				"limit":               map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumEventsPerWait},
			}, nil),
		},
		{
			Name:        "schedule_message",
			Description: "Schedule a durable one-shot or bounded recurring delivery into a thread room or Agent Mail inbox.",
			InputSchema: objectSchema(map[string]any{
				"idempotencyKey":      map[string]any{"type": "string"},
				"targetKind":          map[string]any{"type": "string", "enum": protocol.ScheduleTargetKinds},
				"threadId":            map[string]any{"type": "string"},
				"channel":             map[string]any{"type": "string"},
				"kind":                map[string]any{"type": "string", "enum": protocol.PostableRoomMessageKinds},
				"topic":               map[string]any{"type": "string"},
				"labels":              map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
				"mentions":            map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
				"to":                  map[string]any{"type": "string"},
				"subject":             map[string]any{"type": "string"},
				"body":                map[string]any{"type": "string"},
				"blocks":              map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
				"wake":                map[string]any{"type": "boolean"},
				"inSeconds":           map[string]any{"type": "integer", "minimum": 1},
				"deliverAt":           map[string]any{"type": "string"},
				"everySeconds":        map[string]any{"type": "integer", "minimum": protocol.MinimumRecurringIntervalSeconds},
				"maxOccurrences":      map[string]any{"type": "integer", "minimum": 1, "maximum": protocol.MaximumRecurringOccurrences},
				"untilAt":             map[string]any{"type": "string"},
				"cancelOnThreadClose": map[string]any{"type": "boolean"},
			}, []string{"idempotencyKey", "body"}),
		},
		{
			Name:        "list_schedules",
			Description: "List durable scheduled room and mail deliveries, optionally filtered by threadId, targetKind, or status.",
			InputSchema: objectSchema(map[string]any{
				"threadId":   map[string]any{"type": "string"},
				"targetKind": map[string]any{"type": "string", "enum": protocol.ScheduleTargetKinds},
				"status":     map[string]any{"type": "string", "enum": protocol.ScheduleStatuses},
			}, nil),
		},
		{
			Name:        "cancel_schedule",
			Description: "Cancel an active scheduled message (restricted to the creator or an operator).",
			InputSchema: objectSchema(map[string]any{
				"scheduleId": map[string]any{"type": "string"},
			}, []string{"scheduleId"}),
		},
	}
}

func RelayToolDefinitions() []MCPToolDefinition {
	definitions := OrchestratorToolDefinitions()
	filtered := make([]MCPToolDefinition, 0, len(protocol.RelayToolNames))
	for _, definition := range definitions {
		if !protocol.IsRelayToolName(definition.Name) {
			continue
		}
		if definition.Name == "list_mailboxes" {
			definition.Description = "List peer agent mailboxes connected to this communication relay."
		}
		if definition.Name == "send_mail" {
			definition.Description = "Send durable mail to another agent by <handle>@<host>, notifying it immediately when connected."
			if properties, ok := definition.InputSchema["properties"].(map[string]any); ok {
				delete(properties, "artifactIds")
			}
		}
		filtered = append(filtered, definition)
	}
	return filtered
}

func (service *Service) toolDefinitions() []MCPToolDefinition {
	if service.mode == ServiceModeRelay {
		return RelayToolDefinitions()
	}
	return OrchestratorToolDefinitions()
}

func (service *Service) toolNames() []string {
	if service.mode == ServiceModeRelay {
		return slices.Clone(protocol.RelayToolNames)
	}
	return slices.Clone(protocol.OrchestratorToolNames)
}

const defaultMCPSessionTimeout = 4 * time.Hour

type mcpSessionBinding struct {
	principalKind string
	principalID   string
	grantID       string
}

type mcpSessionBindingEntry struct {
	identity        mcpSessionBinding
	observer        bool
	activeRequests  int
	expired         bool
	closing         bool
	timerGeneration uint64
	idleTimer       *time.Timer
}

type mcpInitSessionRecorderKeyType struct{}

var mcpInitSessionRecorderKey = mcpInitSessionRecorderKeyType{}

type mcpInitSessionRecorder struct {
	mutex     sync.Mutex
	sessionID string
	cancelled bool
}

func (recorder *mcpInitSessionRecorder) record(sessionID string) bool {
	if recorder == nil || sessionID == "" {
		return false
	}
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	recorder.sessionID = sessionID
	return recorder.cancelled
}

func (recorder *mcpInitSessionRecorder) markCancelled() string {
	if recorder == nil {
		return ""
	}
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	recorder.cancelled = true
	return recorder.sessionID
}

func (recorder *mcpInitSessionRecorder) get() string {
	if recorder == nil {
		return ""
	}
	recorder.mutex.Lock()
	defer recorder.mutex.Unlock()
	return recorder.sessionID
}

func mcpInitSessionRecorderFromContext(operationContext context.Context) *mcpInitSessionRecorder {
	if operationContext == nil {
		return nil
	}
	recorder, _ := operationContext.Value(mcpInitSessionRecorderKey).(*mcpInitSessionRecorder)
	return recorder
}

func mcpSessionBindingFromContext(operationContext context.Context) mcpSessionBinding {
	auth, ok := authContextFromContext(operationContext)
	if !ok {
		return mcpSessionBinding{}
	}
	return mcpSessionBinding{
		principalKind: auth.PrincipalKind,
		principalID:   auth.PrincipalID,
		grantID:       auth.GrantID,
	}
}

func effectiveMCPAuthContext(auth AuthContext, header http.Header) (AuthContext, error) {
	effective := auth
	if auth.hasBaseScope {
		effective.Scope = cloneAccessGrantScope(auth.baseScope)
		effective.FullAuthority = auth.baseFullAuthority
	} else {
		effective.Scope = cloneAccessGrantScope(auth.Scope)
	}
	if header == nil {
		return effective, nil
	}
	requested, hasHeaders := parseNarrowingScopeHeaders(header)
	if !hasHeaders {
		return effective, nil
	}
	narrowed, err := protocol.NarrowAccessGrantScope(effective.Scope, *requested)
	if err != nil {
		return AuthContext{}, forbiddenError("scope narrowing rejected: " + err.Error())
	}
	effective.Scope = &narrowed
	effective.FullAuthority = false
	return effective, nil
}

type mcpSessionErrorWriter struct {
	writer            http.ResponseWriter
	interceptNotFound bool
	onSessionCreated  func(sessionID string)
	wroteHeader       bool
	writeFailed       bool
	statusCode        int
	intercepted       bool
}

func (responseWriter *mcpSessionErrorWriter) Header() http.Header {
	return responseWriter.writer.Header()
}

func (responseWriter *mcpSessionErrorWriter) WriteHeader(statusCode int) {
	if responseWriter.wroteHeader {
		return
	}
	responseWriter.wroteHeader = true
	responseWriter.statusCode = statusCode
	contentType := strings.ToLower(strings.TrimSpace(responseWriter.writer.Header().Get("Content-Type")))
	if responseWriter.interceptNotFound && statusCode == http.StatusNotFound && !strings.HasPrefix(contentType, "application/json") {
		responseWriter.intercepted = true
		return
	}
	if responseWriter.onSessionCreated != nil && statusCode >= 200 && statusCode < 300 {
		if createdSessionID := responseWriter.writer.Header().Get("Mcp-Session-Id"); createdSessionID != "" {
			responseWriter.onSessionCreated(createdSessionID)
		}
	}
	responseWriter.writer.WriteHeader(statusCode)
}

func (responseWriter *mcpSessionErrorWriter) Write(data []byte) (int, error) {
	if !responseWriter.wroteHeader {
		responseWriter.WriteHeader(http.StatusOK)
	}
	if responseWriter.intercepted {
		return len(data), nil
	}
	written, err := responseWriter.writer.Write(data)
	if err != nil {
		responseWriter.writeFailed = true
	}
	return written, err
}

func (responseWriter *mcpSessionErrorWriter) Flush() {
	if responseWriter.intercepted {
		return
	}
	if flusher, ok := responseWriter.writer.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (responseWriter *mcpSessionErrorWriter) Unwrap() http.ResponseWriter {
	return responseWriter.writer
}

func (service *Service) newMCPHTTPHandler() (http.Handler, func()) {
	protocolServer := mcp.NewServer(
		&mcp.Implementation{Name: "orchestra", Version: protocol.EffectiveBuildVersion()},
		&mcp.ServerOptions{
			Instructions: protocol.LobbyHistoryInstructions,
			Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
		},
	)
	var registerInitializedSession func(sessionID string, binding mcpSessionBinding)
	var abortInitializedSession func(sessionID string)
	var markObserverSession func(sessionID string)
	var isObserverSession func(sessionID string) bool
	protocolServer.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(operationContext context.Context, method string, request mcp.Request) (mcp.Result, error) {
			result, err := next(operationContext, method, request)
			if method == "initialize" && err == nil && request != nil {
				rawSessionID := ""
				sessionID := "http-session"
				if session := request.GetSession(); session != nil {
					rawSessionID = session.ID()
					if protocol.IsIdentifier(rawSessionID) {
						sessionID = rawSessionID
					}
				}
				if rawSessionID != "" {
					wasCancelled := false
					if recorder := mcpInitSessionRecorderFromContext(operationContext); recorder != nil {
						wasCancelled = recorder.record(rawSessionID)
					}
					if wasCancelled {
						if abortInitializedSession != nil {
							abortInitializedSession(rawSessionID)
						}
						return result, err
					}
					if registerInitializedSession != nil {
						registerInitializedSession(rawSessionID, mcpSessionBindingFromContext(operationContext))
					}
				}
				clientID := sessionID
				requestedName := ""
				requestedHost := ""
				observerMode := false
				var requestHeader http.Header
				if extra := request.GetExtra(); extra != nil && extra.Header != nil {
					requestHeader = extra.Header
					if headerClient := strings.TrimSpace(extra.Header.Get("X-Orchestra-Client-Id")); protocol.IsIdentifier(headerClient) {
						clientID = headerClient
					}
					requestedName = strings.TrimSpace(extra.Header.Get("X-Orchestra-Mail-Name"))
					requestedHost = strings.TrimSpace(extra.Header.Get("X-Orchestra-Mail-Host"))
					observerMode = parseObserverHeader(extra.Header.Get("X-Orchestra-Observer"))
				}
				if observerMode {
					if rawSessionID != "" && markObserverSession != nil {
						markObserverSession(rawSessionID)
					}
					return result, err
				}
				harnessName := ""
				if initializeParameters, ok := request.GetParams().(*mcp.InitializeParams); ok && initializeParameters != nil && initializeParameters.ClientInfo != nil {
					harnessName = initializeParameters.ClientInfo.Name
				}
				auth, hasAuth := authContextFromContext(operationContext)
				if hasAuth {
					if effectiveAuth, narrowErr := effectiveMCPAuthContext(auth, requestHeader); narrowErr == nil {
						auth = effectiveAuth
					}
				}
				_, _ = service.registerClientMailboxForAuth(auth, hasAuth, clientID, sessionID, &protocol.ClientMailRegistration{
					RequestedName: requestedName,
					Host:          requestedHost,
					Harness:       harnessName,
				})
			}
			return result, err
		}
	})
	for _, definition := range service.toolDefinitions() {
		tool := &mcp.Tool{
			Name:        definition.Name,
			Description: definition.Description,
			InputSchema: definition.InputSchema,
		}
		if len(definition.OutputSchema) > 0 {
			tool.OutputSchema = definition.OutputSchema
		}
		protocolServer.AddTool(tool, func(operationContext context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			caller, callerErr := callerFromMCPRequest(operationContext, request)
			if callerErr != nil {
				return orchestratorMCPResult(nil, callerErr), nil
			}
			rawSessionID := caller.SessionID
			if request != nil && request.Session != nil && request.Session.ID() != "" {
				rawSessionID = request.Session.ID()
			}
			if isObserverSession != nil && isObserverSession(rawSessionID) {
				caller.Observer = true
			}
			resultBytes, err := service.ExecuteOrchestratorTool(
				operationContext,
				caller,
				definition.Name,
				request.Params.Arguments,
			)
			return orchestratorMCPResult(resultBytes, err), nil
		})
	}
	sessionTimeout := service.mcpSessionTimeout
	if sessionTimeout <= 0 {
		sessionTimeout = defaultMCPSessionTimeout
	}
	streamableHandler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return protocolServer },
		&mcp.StreamableHTTPOptions{
			JSONResponse:        true,
			MaxRequestBodyBytes: 4 << 20,
			SessionTimeout:      0,
		},
	)
	liveSessionSet := func() map[string]struct{} {
		live := map[string]struct{}{}
		for session := range protocolServer.Sessions() {
			if sessionID := session.ID(); sessionID != "" {
				live[sessionID] = struct{}{}
			}
		}
		return live
	}
	closeSession := func(targetSessionID string) {
		for session := range protocolServer.Sessions() {
			if session.ID() == targetSessionID {
				_ = session.Close()
				return
			}
		}
	}

	handler, registerSession, abortSession, markObserver, checkObserver, clearBindings := wrapMCPHTTPHandlerWithObserver(streamableHandler, sessionTimeout, liveSessionSet, closeSession)
	registerInitializedSession = registerSession
	abortInitializedSession = abortSession
	markObserverSession = markObserver
	isObserverSession = checkObserver
	closeSessions := func() {
		clearBindings()
		for session := range protocolServer.Sessions() {
			_ = session.Close()
		}
	}
	return handler, closeSessions
}

func wrapMCPHTTPHandler(
	streamableHandler http.Handler,
	sessionTimeout time.Duration,
	liveSessionSet func() map[string]struct{},
	closeSession func(sessionID string),
) (http.Handler, func(sessionID string, binding mcpSessionBinding), func(sessionID string), func()) {
	handler, registerSession, abortSession, _, _, clearBindings := wrapMCPHTTPHandlerWithObserver(
		streamableHandler,
		sessionTimeout,
		liveSessionSet,
		closeSession,
	)
	return handler, registerSession, abortSession, clearBindings
}

func wrapMCPHTTPHandlerWithObserver(
	streamableHandler http.Handler,
	sessionTimeout time.Duration,
	liveSessionSet func() map[string]struct{},
	closeSession func(sessionID string),
) (http.Handler, func(sessionID string, binding mcpSessionBinding), func(sessionID string), func(sessionID string), func(sessionID string) bool, func()) {
	var bindingsMutex sync.Mutex
	sessionBindings := map[string]*mcpSessionBindingEntry{}

	startIdleTimerLocked := func(sessionID string, entry *mcpSessionBindingEntry) {
		if sessionTimeout <= 0 || entry.expired || entry.activeRequests > 0 {
			return
		}
		if entry.idleTimer != nil {
			entry.idleTimer.Stop()
		}
		entry.timerGeneration++
		expectedGeneration := entry.timerGeneration
		entry.idleTimer = time.AfterFunc(sessionTimeout, func() {
			bindingsMutex.Lock()
			current, exists := sessionBindings[sessionID]
			if !exists || current != entry || current.expired || current.activeRequests > 0 || current.timerGeneration != expectedGeneration {
				bindingsMutex.Unlock()
				return
			}
			current.expired = true
			current.idleTimer = nil
			current.timerGeneration++
			if closeSession != nil {
				current.closing = true
			}
			bindingsMutex.Unlock()
			if closeSession != nil {
				closeSession(sessionID)
				bindingsMutex.Lock()
				if existing, ok := sessionBindings[sessionID]; ok && existing == current {
					existing.closing = false
				}
				bindingsMutex.Unlock()
			}
		})
	}

	registerSession := func(createdSessionID string, binding mcpSessionBinding) {
		if createdSessionID == "" {
			return
		}
		bindingsMutex.Lock()
		defer bindingsMutex.Unlock()
		if _, alreadyRegistered := sessionBindings[createdSessionID]; alreadyRegistered {
			return
		}
		live := liveSessionSet()
		for existingSessionID, existingEntry := range sessionBindings {
			if existingSessionID == createdSessionID || existingEntry.activeRequests > 0 {
				continue
			}
			if existingEntry.closing {
				continue
			}
			if _, active := live[existingSessionID]; !active {
				if existingEntry.idleTimer != nil {
					existingEntry.idleTimer.Stop()
					existingEntry.idleTimer = nil
				}
				delete(sessionBindings, existingSessionID)
			}
		}
		sessionBindings[createdSessionID] = &mcpSessionBindingEntry{
			identity:       binding,
			activeRequests: 1,
		}
	}

	markSessionExpired := func(sessionID string) {
		bindingsMutex.Lock()
		if existing, exists := sessionBindings[sessionID]; exists {
			existing.expired = true
			if existing.idleTimer != nil {
				existing.idleTimer.Stop()
				existing.idleTimer = nil
			}
			existing.timerGeneration++
		}
		bindingsMutex.Unlock()
	}

	abortSession := func(sessionID string) {
		if sessionID == "" {
			return
		}
		var targetEntry *mcpSessionBindingEntry
		bindingsMutex.Lock()
		if entry, exists := sessionBindings[sessionID]; exists {
			if entry.activeRequests > 0 {
				entry.activeRequests--
			}
			entry.expired = true
			if entry.idleTimer != nil {
				entry.idleTimer.Stop()
				entry.idleTimer = nil
			}
			entry.timerGeneration++
			targetEntry = entry
		} else {
			targetEntry = &mcpSessionBindingEntry{
				expired: true,
			}
			sessionBindings[sessionID] = targetEntry
		}
		if closeSession != nil {
			targetEntry.closing = true
		}
		bindingsMutex.Unlock()
		if closeSession != nil {
			go func() {
				closeSession(sessionID)
				bindingsMutex.Lock()
				if existing, exists := sessionBindings[sessionID]; exists && existing == targetEntry {
					existing.closing = false
				}
				bindingsMutex.Unlock()
			}()
		}
	}

	writeSessionExpired := func(writer http.ResponseWriter, sessionID string) {
		markSessionExpired(sessionID)
		writer.Header().Del("Cache-Control")
		writer.Header().Del("Content-Type")
		writer.Header().Del("Content-Length")
		writer.Header().Del("X-Content-Type-Options")
		writeJSONError(
			writer,
			http.StatusNotFound,
			"session_expired",
			"MCP session expired or not found; re-initialize without Mcp-Session-Id",
		)
	}

	handler := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		currentBinding := mcpSessionBindingFromContext(request.Context())
		sessionID := request.Header.Get("Mcp-Session-Id")
		if sessionID == "" {
			recorder := &mcpInitSessionRecorder{}
			request = request.WithContext(context.WithValue(request.Context(), mcpInitSessionRecorderKey, recorder))
			var createdID string
			wrapped := &mcpSessionErrorWriter{
				writer: writer,
				onSessionCreated: func(createdSessionID string) {
					createdID = createdSessionID
					registerSession(createdSessionID, currentBinding)
				},
			}
			defer func() {
				if request.Context().Err() != nil || wrapped.writeFailed || !wrapped.wroteHeader {
					finalSessionID := createdID
					if recorded := recorder.markCancelled(); finalSessionID == "" {
						finalSessionID = recorded
					}
					abortSession(finalSessionID)
					return
				}
				finalSessionID := createdID
				if finalSessionID == "" {
					finalSessionID = recorder.get()
				}
				if finalSessionID == "" {
					return
				}
				bindingsMutex.Lock()
				if entry, exists := sessionBindings[finalSessionID]; exists {
					if entry.activeRequests > 0 {
						entry.activeRequests--
					}
					if entry.activeRequests == 0 && !entry.expired {
						startIdleTimerLocked(finalSessionID, entry)
					}
				}
				bindingsMutex.Unlock()
			}()
			streamableHandler.ServeHTTP(wrapped, request)
			return
		}

		var trackedEntry *mcpSessionBindingEntry
		bindingsMutex.Lock()
		boundEntry, hasBinding := sessionBindings[sessionID]
		if hasBinding && boundEntry.expired {
			bindingsMutex.Unlock()
			writeSessionExpired(writer, sessionID)
			return
		}
		if !hasBinding || boundEntry.identity != currentBinding {
			live := liveSessionSet()
			if _, active := live[sessionID]; active {
				bindingsMutex.Unlock()
				writeJSONError(
					writer,
					http.StatusForbidden,
					"forbidden",
					"MCP session belongs to another principal or grant",
				)
				return
			}
			if hasBinding {
				boundEntry.expired = true
				if boundEntry.idleTimer != nil {
					boundEntry.idleTimer.Stop()
					boundEntry.idleTimer = nil
				}
				boundEntry.timerGeneration++
			}
			bindingsMutex.Unlock()
			writeSessionExpired(writer, sessionID)
			return
		}
		if request.Method == http.MethodPost {
			boundEntry.activeRequests++
			if boundEntry.idleTimer != nil {
				boundEntry.idleTimer.Stop()
				boundEntry.idleTimer = nil
			}
			boundEntry.timerGeneration++
			trackedEntry = boundEntry
		}
		bindingsMutex.Unlock()

		if trackedEntry != nil {
			defer func() {
				bindingsMutex.Lock()
				trackedEntry.activeRequests--
				if trackedEntry.activeRequests == 0 && !trackedEntry.expired {
					startIdleTimerLocked(sessionID, trackedEntry)
				}
				bindingsMutex.Unlock()
			}()
		}

		wrapped := &mcpSessionErrorWriter{
			writer:            writer,
			interceptNotFound: true,
		}
		streamableHandler.ServeHTTP(wrapped, request)
		if wrapped.intercepted {
			writeSessionExpired(writer, sessionID)
			return
		}
		if !wrapped.wroteHeader && request.Method == http.MethodPost && request.Context().Err() == nil {
			writeSessionExpired(writer, sessionID)
			return
		}
		if request.Method == http.MethodDelete && wrapped.statusCode >= 200 && wrapped.statusCode < 300 {
			markSessionExpired(sessionID)
		}
	})
	clearBindings := func() {
		bindingsMutex.Lock()
		for _, entry := range sessionBindings {
			entry.expired = true
			if entry.idleTimer != nil {
				entry.idleTimer.Stop()
				entry.idleTimer = nil
			}
			entry.timerGeneration++
		}
		clear(sessionBindings)
		bindingsMutex.Unlock()
	}
	markObserver := func(sessionID string) {
		if sessionID == "" {
			return
		}
		bindingsMutex.Lock()
		if entry, exists := sessionBindings[sessionID]; exists && !entry.expired {
			entry.observer = true
		}
		bindingsMutex.Unlock()
	}
	checkObserver := func(sessionID string) bool {
		if sessionID == "" {
			return false
		}
		bindingsMutex.Lock()
		entry, exists := sessionBindings[sessionID]
		isObserver := exists && !entry.expired && entry.observer
		bindingsMutex.Unlock()
		return isObserver
	}
	return handler, registerSession, abortSession, markObserver, checkObserver, clearBindings
}

func callerFromMCPRequest(operationContext context.Context, request *mcp.CallToolRequest) (CallerIdentity, error) {
	sessionID := "http-session"
	if request.Session != nil && protocol.IsIdentifier(request.Session.ID()) {
		sessionID = request.Session.ID()
	}
	var requestHeader http.Header
	clientID := ""
	observerMode := false
	if request.Extra != nil {
		requestHeader = request.Extra.Header
		if requestHeader != nil {
			clientID = strings.TrimSpace(requestHeader.Get("X-Orchestra-Client-Id"))
			observerMode = parseObserverHeader(requestHeader.Get("X-Orchestra-Observer"))
		}
	}
	if !protocol.IsIdentifier(clientID) {
		clientID = sessionID
	}
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: clientID, SessionID: sessionID, Observer: observerMode}
	if auth, ok := authContextFromContext(operationContext); ok {
		effectiveAuth, err := effectiveMCPAuthContext(auth, requestHeader)
		if err != nil {
			return CallerIdentity{}, err
		}
		caller = callerWithAuthContext(caller, effectiveAuth)
	}
	return caller, nil
}

func orchestratorMCPResult(resultBytes json.RawMessage, callErr error) *mcp.CallToolResult {
	if callErr != nil {
		errorJSON, _ := json.Marshal(toHubRPCError(callErr))
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(errorJSON)}},
			IsError: true,
		}
	}
	var structured any
	if err := json.Unmarshal(resultBytes, &structured); err != nil {
		errorJSON, _ := json.Marshal(toHubRPCError(fmt.Errorf("encode MCP tool result: %w", err)))
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(errorJSON)}},
			IsError: true,
		}
	}
	return &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: string(resultBytes)}},
		StructuredContent: structured,
	}
}

func objectSchema(properties map[string]any, required []string) map[string]any {
	if properties == nil {
		properties = map[string]any{}
	}
	schema := map[string]any{
		"type":       "object",
		"properties": properties,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

func decodeToolArguments[Target any](raw json.RawMessage) (Target, error) {
	var target Target
	if len(raw) == 0 || string(raw) == "null" {
		return target, nil
	}
	if err := json.Unmarshal(raw, &target); err != nil {
		return target, invalidRequest("malformed tool arguments: " + err.Error())
	}
	return target, nil
}

func (service *Service) ExecuteOrchestratorTool(
	operationContext context.Context,
	caller CallerIdentity,
	toolName string,
	rawArguments json.RawMessage,
) (json.RawMessage, error) {
	if caller.Kind == "" {
		caller.Kind = "orchestrator-client"
	}
	if service.mode == ServiceModeRelay && !protocol.IsRelayToolName(toolName) {
		return nil, forbiddenError(fmt.Sprintf("tool %q is unavailable in relay mode", toolName))
	}
	if err := checkObserverToolAllowed(caller, toolName, rawArguments); err != nil {
		return nil, err
	}

	var responseValue any
	var err error

	switch toolName {
	case "get_execution_inventory":
		if err = requireClusterAdminAuthority(caller, toolName); err == nil {
			responseValue, err = service.GetExecutionInventory()
		}
	case "refresh_repositories":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[RefreshRepositoriesInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.RefreshRepositories(operationContext, caller, input)
	case "clone_repository":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[CloneRepositoryInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.CloneRepository(operationContext, caller, input)
	case "list_workspace_leases":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ListWorkspaceLeasesInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ListWorkspaceLeases(caller, input)
	case "land_workspace_lease":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[LandWorkspaceLeaseInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.LandWorkspaceLease(operationContext, caller, input)
	case "update_nodes":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[UpdateNodesInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.UpdateNodes(operationContext, caller, input)
	case "create_thread":
		input, decodeErr := decodeToolArguments[CreateThreadInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		thread, attachment, createErr := service.CreateThread(caller, input)
		if createErr != nil {
			return nil, createErr
		}
		responseValue = map[string]any{
			"thread":     thread,
			"attachment": attachment,
		}
	case "list_threads":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ListThreadsInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		threads, listErr := service.ListThreads(input)
		if listErr != nil {
			return nil, listErr
		}
		if caller.Scope != nil && len(caller.Scope.ThreadIDs) > 0 {
			filtered := make([]protocol.Thread, 0, len(threads))
			for _, thread := range threads {
				if protocol.ScopeAllowsThread(caller.Scope, thread.ID) {
					filtered = append(filtered, thread)
				}
			}
			threads = filtered
		}
		responseValue = map[string]any{"threads": threads}
	case "attach_thread":
		input, decodeErr := decodeToolArguments[AttachThreadInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		if err = requireScopeThread(caller, input.ThreadID); err != nil {
			return nil, err
		}
		attachment, cursor, attachErr := service.AttachThread(caller, input)
		if attachErr != nil {
			return nil, attachErr
		}
		responseValue = map[string]any{
			"attachment":  attachment,
			"cursor":      cursor,
			"eventCursor": cursor,
		}
	case "detach_thread":
		input, decodeErr := decodeToolArguments[DetachThreadInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		if err = requireScopeThread(caller, input.ThreadID); err != nil {
			return nil, err
		}
		detached, detachErr := service.DetachThread(caller, input)
		if detachErr != nil {
			return nil, detachErr
		}
		responseValue = map[string]any{
			"threadId": input.ThreadID,
			"detached": detached,
		}
	case "get_thread_context":
		input, decodeErr := decodeToolArguments[GetThreadContextInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		if err = requireScopeThread(caller, input.ThreadID); err != nil {
			return nil, err
		}
		responseValue, err = service.GetThreadContextForCaller(caller, input.ThreadID)
	case "get_thread_events":
		input, decodeErr := decodeToolArguments[GetThreadEventsInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		if err = requireScopeThread(caller, input.ThreadID); err != nil {
			return nil, err
		}
		responseValue, err = service.GetThreadEvents(caller, input)
	case "read_room":
		input, decodeErr := decodeToolArguments[ReadRoomInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReadRoom(caller, input)
	case "post_room_message":
		input, decodeErr := decodeToolArguments[PostRoomMessageInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.PostRoomMessage(caller, input)
	case "nudge_room":
		input, decodeErr := decodeToolArguments[NudgeRoomInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.NudgeRoom(caller, input)
	case "submit_tasks":
		input, decodeErr := decodeToolArguments[SubmitTasksInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.SubmitTasks(caller, input)
	case "resource_claims":
		input, decodeErr := decodeToolArguments[ResourceClaimsInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ResourceClaims(caller, input)
	case "claim_task":
		input, decodeErr := decodeToolArguments[ClaimTaskInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ClaimTask(operationContext, caller, input)
	case "renew_task_claim":
		input, decodeErr := decodeToolArguments[RenewTaskClaimInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.RenewTaskClaim(caller, input)
	case "release_task_claim":
		input, decodeErr := decodeToolArguments[ReleaseTaskClaimInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReleaseTaskClaim(caller, input)
	case "update_task":
		input, decodeErr := decodeToolArguments[UpdateTaskInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		task, updateErr := service.UpdateTask(caller, input)
		if updateErr != nil {
			return nil, updateErr
		}
		responseValue = map[string]any{"task": task}
	case "unblock_task":
		input, decodeErr := decodeToolArguments[UnblockTaskInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.UnblockTask(caller, input)
	case "reopen_task":
		input, decodeErr := decodeToolArguments[ReopenTaskInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReopenTask(caller, input)
	case "send_task_message":
		input, decodeErr := decodeToolArguments[SendTaskMessageInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.SendTaskMessage(caller, input)
	case "update_thread":
		input, decodeErr := decodeToolArguments[UpdateThreadInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		thread, updateErr := service.UpdateThread(caller, input)
		if updateErr != nil {
			return nil, updateErr
		}
		responseValue = map[string]any{"thread": thread}
	case "post_artifact":
		input, decodeErr := decodeToolArguments[PostArtifactInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.PostArtifact(caller, input)
	case "spawn_instance":
		if err = requireScopeOperation(caller, protocol.AccessOpDelegate); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[SpawnInstanceInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if err = requireScopeThread(caller, input.ThreadID); err != nil {
			return nil, err
		}
		responseValue, err = service.SpawnInstance(caller, input)
	case "get_instance":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[GetInstanceInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.GetInstance(caller, input)
	case "reconfigure_instance":
		if err = requireScopeOperation(caller, protocol.AccessOpDelegate); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ReconfigureInstanceInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReconfigureInstance(caller, input)
	case "renew_instance":
		if err = requireScopeOperation(caller, protocol.AccessOpDelegate); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[RenewInstanceInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.RenewInstance(caller, input)
	case "release_instance":
		if err = requireScopeOperation(caller, protocol.AccessOpDelegate); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ReleaseInstanceInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReleaseInstance(caller, input)
	case "list_approvals":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ListApprovalsInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		approvals, listErr := service.ListApprovals(input)
		if listErr != nil {
			return nil, listErr
		}
		responseValue = map[string]any{"approvals": approvals}
	case "resolve_approval":
		if err = requireClusterAdminAuthority(caller, toolName); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ResolveApprovalInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		approval, resolveErr := service.ResolveApproval(caller, input)
		if resolveErr != nil {
			return nil, resolveErr
		}
		responseValue = map[string]any{"approval": approval}
	case "get_mail_identity":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		mailbox, identityErr := service.GetMailIdentity(caller)
		if identityErr != nil {
			return nil, identityErr
		}
		responseValue = mailIdentityResultForMailbox(mailbox)
	case "set_mail_identity":
		if err = requireScopeOperation(caller, protocol.AccessOpPost); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[SetMailIdentityInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		mailbox, setErr := service.SetMailIdentity(caller, input)
		if setErr != nil {
			return nil, setErr
		}
		responseValue = map[string]any{"mailbox": mailbox}
	case "set_status":
		if err = requireScopeOperation(caller, protocol.AccessOpPost); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[SetStatusInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		result, setErr := service.SetStatusWithResult(caller, input)
		if setErr != nil {
			return nil, setErr
		}
		responseValue = result
	case "list_mailboxes":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ListMailboxesInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ListMailboxesForCaller(caller, input)
	case "send_mail":
		if err = requireScopeOperation(caller, protocol.AccessOpPost); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[SendMailInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.SendMail(caller, input)
	case "read_mail":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[ReadMailInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ReadMail(caller, input)
	case "wait_for_mail":
		if err = requireScopeOperation(caller, protocol.AccessOpRead); err != nil {
			return nil, err
		}
		input, decodeErr := decodeToolArguments[WaitForMailInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.WaitForMail(operationContext, caller, input)
	case "wait_for_activity":
		input, decodeErr := decodeToolArguments[WaitForActivityInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.WaitForActivity(operationContext, caller, input)
	case "schedule_message":
		input, decodeErr := decodeToolArguments[ScheduleMessageInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.ScheduleMessage(caller, input)
	case "list_schedules":
		input, decodeErr := decodeToolArguments[ListSchedulesInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		schedules, listErr := service.ListSchedules(caller, input)
		if listErr != nil {
			return nil, listErr
		}
		responseValue = map[string]any{"schedules": schedules}
	case "cancel_schedule":
		input, decodeErr := decodeToolArguments[CancelScheduleInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		cancelled, cancelErr := service.CancelSchedule(caller, input)
		if cancelErr != nil {
			return nil, cancelErr
		}
		responseValue = map[string]any{"schedule": cancelled}
	default:
		return nil, invalidRequest(fmt.Sprintf("unknown orchestrator tool %q", toolName))
	}

	if err != nil {
		return nil, err
	}
	encodedBytes, marshalErr := json.Marshal(responseValue)
	if marshalErr != nil {
		return nil, marshalErr
	}
	return encodedBytes, nil
}

func (service *Service) handleHubRPCRequest(
	sessionContext context.Context,
	session *slaveSession,
	message protocol.SlaveControlMessage,
) {
	if message.RequestID == "" {
		return
	}
	resultBytes, rpcErr := service.executeHubToolForSlave(sessionContext, session.nodeID, message.RunID, message.Method, message.Params)
	response := protocol.MasterControlMessage{
		Type:      "hub.rpc.response",
		RequestID: message.RequestID,
		At:        service.nowUTC(),
	}
	if rpcErr != nil {
		response.Error = toHubRPCError(rpcErr)
	} else {
		response.Result = resultBytes
	}
	_ = session.send(sessionContext, response)
}

func (service *Service) executeHubToolForSlave(
	operationContext context.Context,
	nodeID string,
	runID string,
	method string,
	rawArguments json.RawMessage,
) (json.RawMessage, error) {
	if !protocol.IsHubToolName(method) {
		return nil, invalidRequest(fmt.Sprintf("unknown hub tool %q", method))
	}

	var caller CallerIdentity
	err := service.store.Read(func(state *store.State) error {
		runRecord, exists := state.Runs[runID]
		if !exists || runRecord.NodeID != nodeID {
			return forbiddenError("run is not active on this slave node")
		}
		if !protocol.IsActiveRunStatus(runRecord.Status) {
			return forbiddenError("run is no longer active")
		}
		taskID := ""
		if runRecord.TaskID != nil {
			taskID = *runRecord.TaskID
		}
		canDelegate := false
		if instance, instanceExists := state.Instances[runRecord.InstanceID]; instanceExists {
			canDelegate = instance.Delegation.CanDelegate
		}
		caller = CallerIdentity{
			Kind:        "run",
			RunID:       runRecord.ID,
			TaskID:      taskID,
			ThreadID:    runRecord.ThreadID,
			InstanceID:  runRecord.InstanceID,
			CanDelegate: canDelegate,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if protocol.IsDelegationHubToolName(method) && !caller.CanDelegate {
		return nil, forbiddenError(fmt.Sprintf("tool %q requires instance delegation permission", method))
	}

	var responseValue any
	switch method {
	case "get_task_context":
		responseValue, err = service.GetTaskContext(caller)
	case "wait_for_task_events":
		input, decodeErr := decodeToolArguments[WaitForTaskEventsInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.WaitForTaskEvents(operationContext, caller, input)
	case "delegate_task":
		input, decodeErr := decodeToolArguments[DelegateTaskInput](rawArguments)
		if decodeErr != nil {
			return nil, decodeErr
		}
		responseValue, err = service.DelegateTask(caller, input)
	default:
		return service.ExecuteOrchestratorTool(operationContext, caller, method, rawArguments)
	}

	if err != nil {
		return nil, err
	}
	return json.Marshal(responseValue)
}
