package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

// watchIssueBranch runs once per connected WebSocket, independently of client
// tool calls. Refreshing the registration updates repository and branch metadata
// without publishing contract claims or overwriting the agent's explicit status.
func (bridge *Bridge) watchIssueBranch(operationContext context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	var last protocol.ClientMailRegistration
	for {
		last = bridge.syncGitRegistration(operationContext, last)
		select {
		case <-operationContext.Done():
			return
		case <-ticker.C:
			bridge.refreshGitRegistration(operationContext)
		}
	}
}

func (bridge *Bridge) syncGitRegistration(
	operationContext context.Context,
	last protocol.ClientMailRegistration,
) protocol.ClientMailRegistration {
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
		bridge.identifyMailbox(operationContext)
	}
	return registration
}

// withIssueClaimDefaults enriches an explicit set_status issue claim with the
// validated owner/name remote repository (when repository is omitted) and local
// feature branch (when branch is omitted for the local checkout), keeping origin
// URLs, credentials, and filesystem paths local.
func (bridge *Bridge) withIssueClaimDefaults(
	operationContext context.Context,
	rawArguments json.RawMessage,
) (json.RawMessage, string, int) {
	var claim struct {
		Repository string `json:"repository"`
		Issue      *int   `json:"issue"`
		Branch     string `json:"branch"`
	}
	if json.Unmarshal(rawArguments, &claim) != nil || claim.Issue == nil || *claim.Issue <= 0 {
		return rawArguments, "", 0
	}
	var arguments map[string]json.RawMessage
	if json.Unmarshal(rawArguments, &arguments) != nil {
		return rawArguments, "", 0
	}

	issue := *claim.Issue
	bridge.refreshGitRegistration(operationContext)
	registration, _ := bridge.snapshotMailRegistration()

	inspectContext, cancel := context.WithTimeout(operationContext, gitInspectionTimeout)
	defer cancel()
	localRepository := contractRepository(inspectContext, registration.Workspace, registration.Repository)

	explicitRepository := strings.TrimSpace(claim.Repository)
	effectiveRepository := explicitRepository
	changed := false
	if effectiveRepository == "" && protocol.IsContractRepository(localRepository) {
		effectiveRepository = localRepository
		arguments["repository"], _ = json.Marshal(effectiveRepository)
		changed = true
	}

	explicitBranch := strings.TrimSpace(claim.Branch)
	if explicitBranch == "" && registration.Branch != "" &&
		registration.Branch != "main" && registration.Branch != "master" &&
		(explicitRepository == "" ||
			strings.EqualFold(explicitRepository, localRepository) ||
			strings.EqualFold(explicitRepository, registration.Repository)) &&
		canUseDetectedClaimBranch(effectiveRepository, issue, registration.Branch) {
		arguments["branch"], _ = json.Marshal(registration.Branch)
		changed = true
	}

	displayRepository := effectiveRepository
	if strings.Contains(displayRepository, "/") {
		displayRepository = strings.ToLower(displayRepository)
	}
	if !changed {
		return rawArguments, displayRepository, issue
	}
	payload, err := json.Marshal(arguments)
	if err != nil {
		return rawArguments, displayRepository, issue
	}
	return payload, displayRepository, issue
}

func canUseDetectedClaimBranch(repository string, issue int, branch string) bool {
	if branch == "" || strings.IndexFunc(branch, unicode.IsSpace) != -1 {
		return false
	}
	validationRepository := repository
	if !protocol.IsContractRepository(validationRepository) {
		validationRepository = "repository"
	}
	block := protocol.StructuredBlock{
		Schema:  protocol.BlockSchemaContractEvent,
		Version: 1,
		Data: map[string]any{
			"event":      "implementing",
			"repository": validationRepository,
			"issue":      issue,
			"branch":     branch,
		},
	}
	if _, err := protocol.ParseContractEvent(block); err != nil {
		return false
	}
	mentions, err := protocol.ParseRoomMentions(fmt.Sprintf("Implementing %s#%d on %s", validationRepository, issue, branch), nil)
	return err == nil && !mentions.All && len(mentions.Tokens) == 0
}

func (bridge *Bridge) recordIssueClaimSubscribers(
	claimedRepository string,
	claimedIssue int,
	resultBytes json.RawMessage,
) {
	if claimedIssue <= 0 {
		return
	}
	var result struct {
		Mailbox             protocol.AgentMailbox `json:"mailbox"`
		InterestedConsumers []string              `json:"interestedConsumers"`
	}
	if json.Unmarshal(resultBytes, &result) != nil || len(result.InterestedConsumers) == 0 {
		return
	}
	repository := strings.TrimSpace(claimedRepository)
	if repository == "" {
		repository = strings.TrimSpace(result.Mailbox.Repository)
	}
	if repository == "" {
		return
	}
	bridge.contracts.mu.Lock()
	bridge.contracts.enqueue(fmt.Sprintf(
		"Repository subscribers for %s#%d: %s",
		repository,
		claimedIssue,
		strings.Join(result.InterestedConsumers, ", "),
	))
	bridge.contracts.mu.Unlock()
}

// Only the owner and repository name of an ordinary, validated network remote
// may leave the bridge. Local remotes and unsafe URLs fall back to the checkout.
func contractRepository(operationContext context.Context, directory, fallback string) string {
	git, err := workspace.FindGit()
	if err != nil || directory == "" {
		return fallback
	}
	raw, err := git.RunWithTimeout(operationContext, gitInspectionTimeout, directory, "config", "--get", "remote.origin.url")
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
func (bridge *Bridge) withContractPaths(operationContext context.Context, raw json.RawMessage) json.RawMessage {
	var post struct {
		ThreadID string                     `json:"threadId"`
		Kind     string                     `json:"kind"`
		Blocks   []protocol.StructuredBlock `json:"blocks"`
	}
	if json.Unmarshal(raw, &post) != nil || post.ThreadID != protocol.LobbyThreadID || post.Kind != "contract" || len(post.Blocks) > protocol.MaximumBlocksPerMessage {
		return raw
	}
	registration, _ := bridge.snapshotMailRegistration()
	inspectContext, cancel := context.WithTimeout(operationContext, gitInspectionTimeout)
	defer cancel()
	changed := false
	for _, block := range post.Blocks {
		event, err := protocol.ParseContractEvent(block)
		if err != nil || event.Paths != nil || event.BaseCommit == "" {
			continue
		}
		if !strings.EqualFold(event.Repository, contractRepository(inspectContext, registration.Workspace, registration.Repository)) {
			continue
		}
		paths := contractPaths(inspectContext, registration.Workspace, event)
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

func contractPaths(operationContext context.Context, directory string, event protocol.ContractEvent) []string {
	git, err := workspace.FindGit()
	if err != nil || directory == "" {
		return nil
	}
	git.MaximumOutputBytes = protocol.MaximumBlockDataBytes
	// ParseContractEvent already checked both IDs. Include both sides of
	// renames and use NULs to avoid quoting or splitting unusual path names.
	raw, err := git.RunWithTimeout(operationContext, gitInspectionTimeout, directory,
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
