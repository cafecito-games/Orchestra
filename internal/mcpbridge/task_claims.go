package mcpbridge

import (
	"bytes"
	"encoding/json"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const (
	claimTaskToolName        = "claim_task"
	renewTaskClaimToolName   = "renew_task_claim"
	releaseTaskClaimToolName = "release_task_claim"
	updateTaskToolName       = "update_task"
)

type heldTaskClaim struct {
	hub       string
	epoch     int64
	token     string
	renewedAt string
	expiresAt string
	// persisted marks a claim known to be in the records file. Once such a
	// claim is gone from the file, another bridge has released or settled it.
	persisted bool
}

func (claim heldTaskClaim) record() localstate.TaskClaimRecord {
	return localstate.TaskClaimRecord{Hub: claim.hub, Epoch: claim.epoch, Token: claim.token, RenewedAt: claim.renewedAt, ExpiresAt: claim.expiresAt}
}

func heldTaskClaimFromRecord(record localstate.TaskClaimRecord) heldTaskClaim {
	return heldTaskClaim{hub: record.Hub, epoch: record.Epoch, token: record.Token, renewedAt: record.RenewedAt, expiresAt: record.ExpiresAt, persisted: true}
}

// supersedes reports whether claim is a later state of the same hub's task
// than incoming: a higher epoch, or the same epoch renewed more recently.
// Responses can arrive out of order when bridges share a worktree.
func (claim heldTaskClaim) supersedes(incoming heldTaskClaim) bool {
	if !localstate.EndpointsMatch(claim.hub, incoming.hub) {
		return false
	}
	if claim.epoch != incoming.epoch {
		return claim.epoch > incoming.epoch
	}
	existingRenewal, existingErr := time.Parse(time.RFC3339Nano, claim.renewedAt)
	incomingRenewal, incomingErr := time.Parse(time.RFC3339Nano, incoming.renewedAt)
	return existingErr == nil && incomingErr == nil && existingRenewal.After(incomingRenewal)
}

// taskClaimVault keeps pull-task fencing tokens out of the agent's
// conversation. The bridge removes the token from every tool result and
// supplies it again on the calls that need it. Held claims are also written to
// a private per-worktree file so a restarted bridge can keep renewing and
// settling the work its agent already claimed. Each claim is bound to the hub
// that issued it and is never sent to another one.
type taskClaimVault struct {
	mutex             sync.Mutex
	claims            map[string]heldTaskClaim
	recordsPath       string
	worktreeDirectory string
}

type taskClaimArguments struct {
	taskID string
	epoch  int64
	token  string
}

func usesTaskClaimFencing(toolName string) bool {
	switch toolName {
	case renewTaskClaimToolName, releaseTaskClaimToolName, updateTaskToolName:
		return true
	}
	return false
}

// withHeldClaim adds the fencing pair held for hub to a call that omits the
// token. An explicit token, an unknown task, a claim issued by another hub or
// a different epoch leaves the arguments untouched so the hub decides the
// outcome. The second result reports whether the vault supplied the token.
func (vault *taskClaimVault) withHeldClaim(toolName string, rawArguments json.RawMessage, hub string) (json.RawMessage, bool) {
	if !usesTaskClaimFencing(toolName) {
		return rawArguments, false
	}
	var arguments map[string]json.RawMessage
	if json.Unmarshal(rawArguments, &arguments) != nil {
		return rawArguments, false
	}
	var suppliedToken string
	if rawToken, present := arguments["claimToken"]; present {
		if json.Unmarshal(rawToken, &suppliedToken) != nil || strings.TrimSpace(suppliedToken) != "" {
			return rawArguments, false
		}
	}
	held, found := vault.lookup(taskIDFromArguments(arguments), hub)
	if !found {
		return rawArguments, false
	}
	if rawEpoch, present := arguments["claimEpoch"]; present && string(rawEpoch) != "null" {
		var suppliedEpoch int64
		if json.Unmarshal(rawEpoch, &suppliedEpoch) != nil || suppliedEpoch != held.epoch {
			return rawArguments, false
		}
	}
	epochBytes, epochErr := json.Marshal(held.epoch)
	tokenBytes, tokenErr := json.Marshal(held.token)
	if epochErr != nil || tokenErr != nil {
		return rawArguments, false
	}
	arguments["claimEpoch"] = epochBytes
	arguments["claimToken"] = tokenBytes
	completed, err := json.Marshal(arguments)
	if err != nil {
		return rawArguments, false
	}
	return completed, true
}

// observeResult records or drops the claim a successful call to hub reported
// and returns the result without any fencing token. sentArguments are the
// arguments as sent, including any fencing the vault supplied.
func (vault *taskClaimVault) observeResult(toolName string, sentArguments json.RawMessage, resultBytes json.RawMessage, hub string) json.RawMessage {
	switch toolName {
	case claimTaskToolName, renewTaskClaimToolName:
		var parsed struct {
			Task  *protocol.Task      `json:"task"`
			Claim *protocol.TaskClaim `json:"claim"`
		}
		if json.Unmarshal(resultBytes, &parsed) == nil && parsed.Task != nil && parsed.Claim != nil && parsed.Claim.Token != "" {
			vault.remember(parsed.Task.ID, heldTaskClaim{hub: hub, epoch: parsed.Claim.Epoch, token: parsed.Claim.Token, renewedAt: parsed.Claim.RenewedAt, expiresAt: parsed.Claim.ExpiresAt})
		}
	case releaseTaskClaimToolName:
		vault.forgetSent(sentArguments)
	case updateTaskToolName:
		var parsed struct {
			Task *protocol.Task `json:"task"`
		}
		if json.Unmarshal(resultBytes, &parsed) == nil && parsed.Task != nil && parsed.Task.Claim == nil {
			vault.forgetSent(sentArguments)
		}
	}
	return withoutClaimTokens(resultBytes)
}

// observeError drops the fencing pair the hub rejected, so a later call for
// the same task is not sent with stale fencing.
func (vault *taskClaimVault) observeError(sentArguments json.RawMessage, rpcError *protocol.HubRPCError) {
	if rpcError == nil || rpcError.Code != "claim_lost" {
		return
	}
	vault.forgetSent(sentArguments)
}

// lookup prefers the persisted record over this process's memory, because
// another bridge in the same worktree may have recorded a later claim.
func (vault *taskClaimVault) lookup(taskID string, hub string) (heldTaskClaim, bool) {
	if taskID == "" {
		return heldTaskClaim{}, false
	}
	vault.mutex.Lock()
	defer vault.mutex.Unlock()
	if records, err := localstate.ReadTaskClaimRecords(vault.recordsPath); err == nil {
		if record, found := records[taskID]; found && record.Token != "" && localstate.EndpointsMatch(record.Hub, hub) {
			held := heldTaskClaimFromRecord(record)
			// A claim whose write failed exists only in memory and must not
			// be replaced by the older record still on disk.
			if inMemory, kept := vault.claims[taskID]; kept && inMemory.supersedes(held) {
				return inMemory, true
			}
			vault.keep(taskID, held)
			return held, true
		}
		if inMemory, kept := vault.claims[taskID]; kept && inMemory.persisted {
			delete(vault.claims, taskID)
			return heldTaskClaim{}, false
		}
	}
	if held, found := vault.claims[taskID]; found && localstate.EndpointsMatch(held.hub, hub) {
		return held, true
	}
	return heldTaskClaim{}, false
}

func (vault *taskClaimVault) remember(taskID string, claim heldTaskClaim) {
	if taskID == "" {
		return
	}
	vault.mutex.Lock()
	defer vault.mutex.Unlock()
	current := claim
	if held, found := vault.claims[taskID]; found && held.supersedes(claim) {
		current = held
	}
	// Persistence is best effort: without it the claim still works for the
	// lifetime of this process.
	persistErr := localstate.UpdateTaskClaimRecords(vault.recordsPath, vault.worktreeDirectory, func(records map[string]localstate.TaskClaimRecord) {
		if record, found := records[taskID]; found && heldTaskClaimFromRecord(record).supersedes(current) {
			current = heldTaskClaimFromRecord(record)
			return
		}
		records[taskID] = current.record()
	})
	current.persisted = vault.recordsPath != "" && persistErr == nil
	vault.keep(taskID, current)
}

func (vault *taskClaimVault) keep(taskID string, claim heldTaskClaim) {
	if vault.claims == nil {
		vault.claims = map[string]heldTaskClaim{}
	}
	vault.claims[taskID] = claim
}

// forgetSent drops the claim whose fencing pair was sent in a call. Only an
// exact epoch and token match is removed, so a newer claim that another bridge
// in the same worktree took for the task stays recoverable.
func (vault *taskClaimVault) forgetSent(sentArguments json.RawMessage) {
	sent := taskClaimArgumentsFrom(sentArguments)
	if sent.taskID == "" || sent.token == "" {
		return
	}
	vault.mutex.Lock()
	defer vault.mutex.Unlock()
	if held, found := vault.claims[sent.taskID]; found && held.epoch == sent.epoch && held.token == sent.token {
		delete(vault.claims, sent.taskID)
	}
	_ = localstate.UpdateTaskClaimRecords(vault.recordsPath, vault.worktreeDirectory, func(records map[string]localstate.TaskClaimRecord) {
		if record, found := records[sent.taskID]; found && record.Epoch == sent.epoch && record.Token == sent.token {
			delete(records, sent.taskID)
		}
	})
}

func taskClaimArgumentsFrom(rawArguments json.RawMessage) taskClaimArguments {
	var arguments map[string]json.RawMessage
	if json.Unmarshal(rawArguments, &arguments) != nil {
		return taskClaimArguments{}
	}
	parsed := taskClaimArguments{taskID: taskIDFromArguments(arguments)}
	_ = json.Unmarshal(arguments["claimEpoch"], &parsed.epoch)
	_ = json.Unmarshal(arguments["claimToken"], &parsed.token)
	return parsed
}

func taskIDFromArguments(arguments map[string]json.RawMessage) string {
	var taskID string
	if json.Unmarshal(arguments["taskId"], &taskID) != nil {
		return ""
	}
	return strings.TrimSpace(taskID)
}

// withoutClaimTokens removes the token from every task claim in a tool result.
// Tasks embed their active claim, so a token can appear in any result that
// lists tasks, not only in the claim tools' own results.
func withoutClaimTokens(resultBytes json.RawMessage) json.RawMessage {
	if !bytes.Contains(resultBytes, []byte(`"token"`)) {
		return resultBytes
	}
	decoder := json.NewDecoder(bytes.NewReader(resultBytes))
	decoder.UseNumber()
	var document any
	if decoder.Decode(&document) != nil {
		return resultBytes
	}
	if !removeClaimTokens(document) {
		return resultBytes
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if encoder.Encode(document) != nil {
		return resultBytes
	}
	return bytes.TrimRight(buffer.Bytes(), "\n")
}

func removeClaimTokens(node any) bool {
	removed := false
	switch typed := node.(type) {
	case map[string]any:
		if claim, isObject := typed["claim"].(map[string]any); isObject {
			_, hasEpoch := claim["epoch"]
			_, hasToken := claim["token"]
			if hasEpoch && hasToken {
				delete(claim, "token")
				removed = true
			}
		}
		for _, child := range typed {
			if removeClaimTokens(child) {
				removed = true
			}
		}
	case []any:
		for _, child := range typed {
			if removeClaimTokens(child) {
				removed = true
			}
		}
	}
	return removed
}

// bridgeTaskClaimToolDefinition describes the claim tools as the bridge serves
// them: the fencing token is not an input because the bridge supplies it.
func bridgeTaskClaimToolDefinition(definition orchestrator.MCPToolDefinition) orchestrator.MCPToolDefinition {
	switch definition.Name {
	case claimTaskToolName:
		definition.Description = "Atomically claim a specific claimable task by taskId or the oldest ready claimable task matching capability/label filters, issuing a bounded TTL lease and fencing epoch. This bridge keeps the fencing token and supplies it on renew_task_claim, release_task_claim and update_task for the claimed taskId."
		return definition
	case renewTaskClaimToolName:
		definition.Description = "Extend an active pull-mode task claim lease that this bridge session holds, identified by taskId; returns 409 claim_lost if superseded or expired."
	case releaseTaskClaimToolName:
		definition.Description = "Cleanly release an active pull-mode task claim that this bridge session holds back to ready, identified by taskId."
	case updateTaskToolName:
		definition.Description = "Update task status, summary, blockerKind, blockerReason, or attached artifactIds. For a pull-mode task claimed through this bridge session the fencing is supplied automatically."
	default:
		return definition
	}
	schema := maps.Clone(definition.InputSchema)
	if properties, isObject := schema["properties"].(map[string]any); isObject {
		properties = maps.Clone(properties)
		delete(properties, "claimToken")
		schema["properties"] = properties
	}
	schema["required"] = []string{"taskId"}
	definition.InputSchema = schema
	return definition
}
