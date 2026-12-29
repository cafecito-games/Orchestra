package mcpbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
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

func (bridge *Bridge) supportsStatusIssueClaim() bool {
	bridge.mailMutex.RLock()
	defer bridge.mailMutex.RUnlock()
	return bridge.hubSupportsStatusIssueClaim
}

func (bridge *Bridge) invokeSetStatus(
	operationContext context.Context,
	rawArguments json.RawMessage,
	checkpoint *protocol.InboxCheckpoint,
) (json.RawMessage, *protocol.HubRPCError) {
	waitConnectContext, cancelWait := context.WithTimeout(operationContext, 10*time.Second)
	_, _, waitErr := bridge.awaitConnectionWithTarget(waitConnectContext)
	cancelWait()
	if waitErr != nil {
		return nil, &protocol.HubRPCError{
			Code:      "master_unavailable",
			Message:   "not connected to Orchestra master daemon",
			Retryable: true,
		}
	}

	if bridge.supportsStatusIssueClaim() {
		enrichedArguments, claimedRepository, claimedIssue := bridge.withIssueClaimDefaults(operationContext, rawArguments)
		resultBytes, rpcErr := bridge.callOverWebSocket(operationContext, "set_status", enrichedArguments, checkpoint)
		if rpcErr != nil {
			return nil, rpcErr
		}
		bridge.storeUpdatedMailboxFromStatus(resultBytes)
		bridge.recordIssueClaimSubscribers(claimedRepository, claimedIssue, resultBytes)
		return resultBytes, nil
	}

	strippedArguments, legacyClaim, claimErr := bridge.prepareLegacyIssueClaim(operationContext, rawArguments)
	if claimErr != nil {
		return nil, claimErr
	}
	resultBytes, rpcErr := bridge.callOverWebSocket(operationContext, "set_status", strippedArguments, checkpoint)
	if rpcErr != nil {
		return nil, rpcErr
	}
	bridge.storeUpdatedMailboxFromStatus(resultBytes)
	if legacyClaim == nil {
		return resultBytes, nil
	}

	consumers, postErr := bridge.publishLegacyIssueClaim(operationContext, *legacyClaim)
	if postErr != nil {
		return nil, postErr
	}
	if len(consumers) > 0 {
		resultBytes = mergeInterestedConsumers(resultBytes, consumers)
		bridge.recordIssueClaimSubscribers(legacyClaim.repository, legacyClaim.issue, resultBytes)
	}
	return resultBytes, nil
}

func (bridge *Bridge) storeUpdatedMailboxFromStatus(resultBytes json.RawMessage) {
	var updated struct {
		Mailbox protocol.AgentMailbox `json:"mailbox"`
	}
	if json.Unmarshal(resultBytes, &updated) == nil && updated.Mailbox.ID != "" {
		bridge.storeMailbox(updated.Mailbox)
	}
}

type legacyIssueClaim struct {
	repository string
	issue      int
	branch     string
}

func (bridge *Bridge) prepareLegacyIssueClaim(
	operationContext context.Context,
	rawArguments json.RawMessage,
) (json.RawMessage, *legacyIssueClaim, *protocol.HubRPCError) {
	if len(bytes.TrimSpace(rawArguments)) == 0 {
		return rawArguments, nil, nil
	}
	var arguments map[string]json.RawMessage
	if json.Unmarshal(rawArguments, &arguments) != nil {
		return rawArguments, nil, &protocol.HubRPCError{Code: "invalid_request", Message: "malformed set_status arguments"}
	}

	rawRepositoryField, hasRepositoryField := arguments["repository"]
	rawIssueField, hasIssueField := arguments["issue"]
	rawBranchField, hasBranchField := arguments["branch"]
	if !hasRepositoryField && !hasIssueField && !hasBranchField {
		return rawArguments, nil, nil
	}

	var repositoryPointer *string
	if hasRepositoryField {
		if json.Unmarshal(rawRepositoryField, &repositoryPointer) != nil {
			return nil, nil, &protocol.HubRPCError{Code: "invalid_request", Message: "repository must be a string"}
		}
	}
	var issuePointer *int
	if hasIssueField {
		if json.Unmarshal(rawIssueField, &issuePointer) != nil {
			return nil, nil, &protocol.HubRPCError{Code: "invalid_request", Message: "issue must be an integer"}
		}
	}
	var branchPointer *string
	if hasBranchField {
		if json.Unmarshal(rawBranchField, &branchPointer) != nil {
			return nil, nil, &protocol.HubRPCError{Code: "invalid_request", Message: "branch must be a string"}
		}
	}

	delete(arguments, "repository")
	delete(arguments, "issue")
	delete(arguments, "branch")
	strippedArguments, marshalErr := json.Marshal(arguments)
	if marshalErr != nil {
		return nil, nil, &protocol.HubRPCError{Code: "internal_error", Message: marshalErr.Error()}
	}

	rawRepository := ""
	if repositoryPointer != nil {
		rawRepository = strings.TrimSpace(*repositoryPointer)
	}
	rawBranch := ""
	if branchPointer != nil {
		rawBranch = strings.TrimSpace(*branchPointer)
	}

	if issuePointer == nil {
		if rawRepository != "" || rawBranch != "" {
			return nil, nil, &protocol.HubRPCError{
				Code:    "invalid_request",
				Message: "issue is required when repository or branch is specified",
			}
		}
		return strippedArguments, nil, nil
	}

	issue := *issuePointer
	if issue <= 0 || issue > 1<<31-1 {
		return nil, nil, &protocol.HubRPCError{
			Code:    "invalid_request",
			Message: "issue must be a positive 32-bit integer",
		}
	}
	if rawRepository != "" && !protocol.IsContractRepository(rawRepository) {
		return nil, nil, &protocol.HubRPCError{
			Code:    "invalid_request",
			Message: "repository must be a repository name or owner/name without secrets",
		}
	}

	bridge.refreshGitRegistration(operationContext)
	registration, _ := bridge.snapshotMailRegistration()
	inspectContext, cancel := context.WithTimeout(operationContext, gitInspectionTimeout)
	defer cancel()
	localRepository := contractRepository(inspectContext, registration.Workspace, registration.Repository)

	explicitRepository := rawRepository != ""
	effectiveRepository := rawRepository
	if !explicitRepository {
		if protocol.IsContractRepository(localRepository) {
			effectiveRepository = localRepository
		} else if mailbox := bridge.Mailbox(); mailbox != nil && protocol.IsContractRepository(strings.TrimSpace(mailbox.Repository)) {
			effectiveRepository = strings.TrimSpace(mailbox.Repository)
		}
	}
	if effectiveRepository == "" || !protocol.IsContractRepository(effectiveRepository) {
		return nil, nil, &protocol.HubRPCError{
			Code:    "invalid_request",
			Message: "repository is required when claiming an issue outside a registered repository",
		}
	}
	if strings.Contains(effectiveRepository, "/") {
		effectiveRepository = strings.ToLower(effectiveRepository)
	}

	effectiveBranch := ""
	if rawBranch != "" {
		if branchErr := validateBridgeClaimBranch(effectiveRepository, issue, rawBranch); branchErr != nil {
			return nil, nil, &protocol.HubRPCError{
				Code:    "invalid_request",
				Message: branchErr.Error(),
			}
		}
		effectiveBranch = rawBranch
	} else if registration.Branch != "" &&
		registration.Branch != "main" && registration.Branch != "master" &&
		(!explicitRepository ||
			strings.EqualFold(rawRepository, localRepository) ||
			strings.EqualFold(rawRepository, registration.Repository)) &&
		canUseDetectedClaimBranch(effectiveRepository, issue, registration.Branch) {
		effectiveBranch = registration.Branch
	}

	return strippedArguments, &legacyIssueClaim{
		repository: effectiveRepository,
		issue:      issue,
		branch:     effectiveBranch,
	}, nil
}

func (bridge *Bridge) publishLegacyIssueClaim(
	operationContext context.Context,
	claim legacyIssueClaim,
) ([]string, *protocol.HubRPCError) {
	wake := false
	keyDigest := sha256.Sum256([]byte(
		bridge.sessionID + "\x00" + strings.ToLower(claim.repository) + "\x00" + strconv.Itoa(claim.issue),
	))
	blockData := map[string]any{
		"event":      "implementing",
		"repository": claim.repository,
		"issue":      claim.issue,
	}
	body := fmt.Sprintf("Implementing %s#%d", claim.repository, claim.issue)
	if claim.branch != "" {
		blockData["branch"] = claim.branch
		body = fmt.Sprintf("Implementing %s#%d on %s", claim.repository, claim.issue, claim.branch)
	}
	post := orchestrator.PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		Channel:        legacyContractRepositoryChannel(claim.repository),
		Kind:           "contract",
		IdempotencyKey: fmt.Sprintf("implementing-%x", keyDigest),
		Body:           body,
		Wake:           &wake,
		Blocks: []protocol.StructuredBlock{{
			Schema:  protocol.BlockSchemaContractEvent,
			Version: 1,
			Data:    blockData,
		}},
	}
	payload, marshalErr := json.Marshal(post)
	if marshalErr != nil {
		return nil, &protocol.HubRPCError{Code: "internal_error", Message: marshalErr.Error()}
	}
	response, rpcErr := bridge.callOverWebSocket(operationContext, "post_room_message", payload, nil)
	if rpcErr != nil {
		if rpcErr.Code == "idempotency_conflict" {
			return nil, nil
		}
		return nil, rpcErr
	}
	var result orchestrator.PostRoomMessageResult
	if json.Unmarshal(response, &result) != nil || result.Replayed {
		return nil, nil
	}
	return result.InterestedConsumers, nil
}

func legacyContractRepositoryChannel(repository string) string {
	shortName := repository
	if _, afterSlash, hasSlash := strings.Cut(repository, "/"); hasSlash {
		shortName = afterSlash
	}
	if channel, err := protocol.NormalizeRoomChannel(shortName); err == nil {
		return channel
	}
	return protocol.DefaultRoomChannel
}

func mergeInterestedConsumers(resultBytes json.RawMessage, consumers []string) json.RawMessage {
	if len(consumers) == 0 {
		return resultBytes
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(resultBytes, &fields) != nil {
		return resultBytes
	}
	encodedConsumers, err := json.Marshal(consumers)
	if err != nil {
		return resultBytes
	}
	fields["interestedConsumers"] = encodedConsumers
	merged, err := json.Marshal(fields)
	if err != nil {
		return resultBytes
	}
	return merged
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

func validateBridgeClaimBranch(repository string, issue int, branch string) error {
	if branch == "" {
		return nil
	}
	if strings.IndexFunc(branch, unicode.IsSpace) != -1 {
		return errors.New("branch must not contain whitespace")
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
		return err
	}
	mentions, err := protocol.ParseRoomMentions(fmt.Sprintf("Implementing %s#%d on %s", validationRepository, issue, branch), nil)
	if err != nil {
		return err
	}
	if mentions.All || len(mentions.Tokens) > 0 {
		return errors.New("branch must not contain room mentions")
	}
	return nil
}

func canUseDetectedClaimBranch(repository string, issue int, branch string) bool {
	return branch != "" && validateBridgeClaimBranch(repository, issue, branch) == nil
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
