package mcpbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

// watchIssueBranch runs once per connected WebSocket, independently of client
// tool calls. Refreshing the registration preserves the agent's explicit status.
func (bridge *Bridge) watchIssueBranch(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	var last protocol.ClientMailRegistration
	for {
		last = bridge.announceIssueBranch(ctx, last)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			bridge.refreshGitRegistration(ctx)
		}
	}
}

func (bridge *Bridge) announceIssueBranch(ctx context.Context, last protocol.ClientMailRegistration) protocol.ClientMailRegistration {
	registration, _ := bridge.snapshotMailRegistration()
	// Compare local observations. A hub may omit a field for privacy, which
	// must not cause repeated re-identification on every tick.
	if registration.Branch == last.Branch && registration.Repository == last.Repository {
		return last
	}
	mailbox := bridge.Mailbox()
	if mailbox == nil {
		return registration
	}
	if registration.Repository != mailbox.Repository || registration.Branch != mailbox.Branch {
		bridge.identifyMailbox(ctx)
		mailbox = bridge.Mailbox()
		if mailbox == nil || registration.Repository != mailbox.Repository || registration.Branch != mailbox.Branch {
			return registration
		}
	}
	branch := registration.Branch
	number, ok := strings.CutPrefix(branch, "issue-")
	issue, err := strconv.ParseInt(number, 10, 32)
	if !ok || err != nil || issue <= 0 || strconv.FormatInt(issue, 10) != number {
		return registration
	}
	channel, err := protocol.NormalizeRoomChannel(registration.Repository)
	if err != nil {
		// Some repository names (e.g. foo.js) are not room channel names.
		channel = protocol.DefaultRoomChannel
	}
	repository := contractRepository(ctx, registration.Workspace, registration.Repository)
	if !protocol.IsContractRepository(repository) {
		return registration
	}

	// One passive announcement per session and issue branch. The hub supplies
	// the actor and replays the original receipt if the connection drops.
	wake := false
	key := sha256.Sum256([]byte(bridge.sessionID + "\x00" + repository + "\x00" + branch))
	post := orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		Channel:        channel,
		Kind:           "contract",
		IdempotencyKey: fmt.Sprintf("implementing-%x", key),
		Body:           fmt.Sprintf("Implementing %s#%d on %s", repository, issue, branch),
		Wake:           &wake,
		Blocks: []protocol.StructuredBlock{{
			Schema: protocol.BlockSchemaContractEvent, Version: 1,
			Data: map[string]any{"event": "implementing", "repository": repository, "branch": branch, "issue": issue},
		}},
	}
	payload, _ := json.Marshal(post)
	response, rpcErr := bridge.callOverWebSocket(ctx, "post_room_message", payload, nil)
	if rpcErr != nil && rpcErr.Retryable {
		return protocol.ClientMailRegistration{}
	}
	var result orchestrator.PostRoomMessageResult
	if rpcErr == nil && json.Unmarshal(response, &result) == nil && len(result.InterestedConsumers) > 0 {
		bridge.contracts.mu.Lock()
		bridge.contracts.enqueue(fmt.Sprintf("Repository subscribers for %s#%d: %s", repository, issue, strings.Join(result.InterestedConsumers, ", ")))
		bridge.contracts.mu.Unlock()
	}
	return registration
}

// Only the owner and repository name of an ordinary, validated network remote
// may leave the bridge. Local remotes and unsafe URLs fall back to the checkout.
func contractRepository(ctx context.Context, directory, fallback string) string {
	git, err := workspace.FindGit()
	if err != nil || directory == "" {
		return fallback
	}
	raw, err := git.RunWithTimeout(ctx, gitInspectionTimeout, directory, "config", "--get", "remote.origin.url")
	if err != nil {
		return fallback
	}
	_, identity, err := protocol.ValidateCloneRepositoryURL(string(raw))
	if err != nil {
		return fallback
	}
	key, ok := protocol.CanonicalRepositoryKey(identity)
	_, repository, _ := strings.Cut(key, "/")
	if !ok || !strings.Contains(repository, "/") || !protocol.IsContractRepository(repository) {
		return fallback
	}
	return repository
}

// withContractPaths enriches only explicit, local lobby comparisons. Leave
// paths absent on any failure, including an incomplete or oversized list.
func (bridge *Bridge) withContractPaths(ctx context.Context, raw json.RawMessage) json.RawMessage {
	var post struct {
		ThreadID string                     `json:"threadId"`
		Kind     string                     `json:"kind"`
		Blocks   []protocol.StructuredBlock `json:"blocks"`
	}
	if json.Unmarshal(raw, &post) != nil || post.ThreadID != protocol.LobbyThreadID || post.Kind != "contract" || len(post.Blocks) > protocol.MaximumBlocksPerMessage {
		return raw
	}
	registration, _ := bridge.snapshotMailRegistration()
	ctx, cancel := context.WithTimeout(ctx, gitInspectionTimeout)
	defer cancel()
	changed := false
	for _, block := range post.Blocks {
		event, err := protocol.ParseContractEvent(block)
		if err != nil || event.Paths != nil || event.BaseCommit == "" {
			continue
		}
		if !strings.EqualFold(event.Repository, contractRepository(ctx, registration.Workspace, registration.Repository)) {
			continue
		}
		paths := contractPaths(ctx, registration.Workspace, event)
		if paths == nil {
			continue
		}
		block.Data["paths"] = paths
		if _, err := protocol.ParseContractEvent(block); err != nil {
			delete(block.Data, "paths")
			continue
		}
		changed = true
	}
	if !changed {
		return raw
	}
	var arguments map[string]json.RawMessage
	if json.Unmarshal(raw, &arguments) != nil {
		return raw
	}
	arguments["blocks"], _ = json.Marshal(post.Blocks)
	payload, _ := json.Marshal(arguments)
	return payload
}

func contractPaths(ctx context.Context, directory string, event protocol.ContractEvent) []string {
	git, err := workspace.FindGit()
	if err != nil || directory == "" {
		return nil
	}
	git.MaximumOutputBytes = protocol.MaximumBlockDataBytes
	// ParseContractEvent already checked both IDs. Include both sides of
	// renames and use NULs to avoid quoting or splitting unusual path names.
	raw, err := git.RunWithTimeout(ctx, gitInspectionTimeout, directory,
		"-c", "protocol.allow=never", "--no-replace-objects", "diff", "--no-ext-diff",
		"--no-textconv", "--no-relative", "--no-renames", "--name-only", "-z",
		event.BaseCommit+"^{commit}", event.Commit+"^{commit}", "--")
	if err != nil || !utf8.Valid(raw) {
		return nil
	}
	if len(raw) == 0 {
		return []string{}
	}
	return strings.Split(string(bytes.TrimSuffix(raw, []byte{0})), "\x00")
}
