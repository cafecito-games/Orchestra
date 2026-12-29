package orchestrator

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

type SetStatusResult struct {
	Mailbox             protocol.AgentMailbox `json:"mailbox"`
	InterestedConsumers []string              `json:"interestedConsumers,omitempty"`
}

type resolvedIssueClaim struct {
	caller         CallerIdentity
	idempotencyKey string
	channel        string
	repository     string
	issue          int
	branch         string
	alreadyClaimed bool
}

func (service *Service) SetStatusWithResult(
	caller CallerIdentity,
	input SetStatusInput,
) (SetStatusResult, error) {
	updated, claim, err := service.setStatusAndPrepareClaim(caller, input)
	if err != nil {
		return SetStatusResult{}, err
	}
	result := SetStatusResult{Mailbox: updated}
	if claim == nil || claim.alreadyClaimed {
		return result, nil
	}
	posted, postErr := service.PostRoomMessage(claim.caller, claim.postInput())
	if postErr != nil {
		if operationError, ok := errors.AsType[*OperationError](postErr); ok && operationError.Code == "idempotency_conflict" {
			return result, nil
		}
		return SetStatusResult{}, postErr
	}
	result.InterestedConsumers = posted.InterestedConsumers
	return result, nil
}

func (service *Service) validateIssueClaimInput(input SetStatusInput) error {
	rawRepository := strings.TrimSpace(input.Repository)
	rawBranch := strings.TrimSpace(input.Branch)
	if input.Issue == nil {
		if rawRepository != "" || rawBranch != "" {
			return invalidRequest("issue is required when repository or branch is specified")
		}
		return nil
	}
	issue := *input.Issue
	if issue <= 0 || issue > 1<<31-1 {
		return invalidRequest("issue must be a positive 32-bit integer")
	}
	if rawRepository != "" {
		if !protocol.IsContractRepository(rawRepository) || service.redactor.ContainsSecret(rawRepository) {
			return invalidRequest("repository must be a repository name or owner/name without secrets")
		}
	}
	if rawBranch != "" {
		if service.redactor.ContainsSecret(rawBranch) {
			return invalidRequest("branch must not contain secrets or credentials")
		}
		validationRepository := rawRepository
		if validationRepository == "" {
			validationRepository = "repository"
		}
		if err := service.validateIssueClaimEvent(validationRepository, issue, rawBranch); err != nil {
			return err
		}
	}
	return nil
}

func (service *Service) resolveIssueClaimInState(
	state *store.State,
	caller CallerIdentity,
	target protocol.AgentMailbox,
	input SetStatusInput,
) (*resolvedIssueClaim, error) {
	if input.Issue == nil {
		return nil, nil
	}
	if _, exists := state.Threads[protocol.LobbyThreadID]; !exists {
		return nil, notFound(fmt.Sprintf("thread %s does not exist", protocol.LobbyThreadID))
	}

	effectiveCaller := caller
	if effectiveCaller.Kind == "run" {
		if effectiveCaller.RunID != "" && effectiveCaller.ThreadID == "" {
			if runRecord, exists := state.Runs[effectiveCaller.RunID]; exists {
				effectiveCaller.ThreadID = runRecord.ThreadID
			}
		}
		if effectiveCaller.RunID == "" || effectiveCaller.ThreadID == "" {
			return nil, forbiddenError("claiming an issue from a worker run requires an active worker run")
		}
	}

	issue := *input.Issue
	rawRepository := strings.TrimSpace(input.Repository)
	explicitRepository := rawRepository != ""
	repository := rawRepository
	if !explicitRepository {
		repository = strings.TrimSpace(target.Repository)
	}
	if repository == "" || !protocol.IsContractRepository(repository) || service.redactor.ContainsSecret(repository) {
		return nil, invalidRequest("repository is required when claiming an issue outside a registered repository")
	}
	if strings.Contains(repository, "/") {
		repository = strings.ToLower(repository)
	}

	branch := strings.TrimSpace(input.Branch)
	if branch == "" && (!explicitRepository || repositoryMatchesMailbox(repository, target.Repository)) {
		candidateBranch := strings.TrimSpace(target.Branch)
		if candidateBranch != "" && !isDefaultTrunkBranch(candidateBranch) &&
			!service.redactor.ContainsSecret(candidateBranch) &&
			service.validateIssueClaimEvent(repository, issue, candidateBranch) == nil {
			branch = candidateBranch
		}
	}
	if err := service.validateIssueClaimEvent(repository, issue, branch); err != nil {
		return nil, err
	}

	channel := contractRepositoryChannel(repository)
	if err := requireScopeThread(effectiveCaller, protocol.LobbyThreadID); err != nil {
		return nil, err
	}
	if err := requireScopeRoomChannel(effectiveCaller, channel); err != nil {
		return nil, err
	}
	if service.redactor.ContainsSecret(channel) {
		return nil, invalidRequest("room channel must not contain secret material")
	}

	sessionScope := issueClaimSessionScope(effectiveCaller, target)
	keyDigest := sha256.Sum256([]byte(
		sessionScope + "\x00" + strings.ToLower(repository) + "\x00" + strconv.Itoa(issue),
	))
	idempotencyKey := fmt.Sprintf("implementing-%x", keyDigest)

	claim := &resolvedIssueClaim{
		caller:         effectiveCaller,
		idempotencyKey: idempotencyKey,
		channel:        channel,
		repository:     repository,
		issue:          issue,
		branch:         branch,
	}
	claim.alreadyClaimed = issueClaimExistsInState(state, effectiveCaller, idempotencyKey)
	return claim, nil
}

func (service *Service) validateIssueClaimEvent(repository string, issue int, branch string) error {
	if branch != "" && strings.IndexFunc(branch, unicode.IsSpace) != -1 {
		return invalidRequest("branch must not contain whitespace")
	}
	block := buildImplementingContractBlock(repository, issue, branch)
	normalizedBlocks, blockErr := protocol.NormalizeStructuredBlocks([]protocol.StructuredBlock{block}, service.redactor)
	if blockErr != nil {
		return invalidRequest(blockErr.Error())
	}
	if len(normalizedBlocks) != 1 {
		return invalidRequest("invalid issue claim contract block")
	}
	if _, parseErr := protocol.ParseContractEvent(normalizedBlocks[0]); parseErr != nil {
		return invalidRequest(parseErr.Error())
	}
	body := formatImplementingClaimBody(repository, issue, branch)
	redactedBody := service.redactor.Redact(body)
	parsedMentions, mentionErr := protocol.ParseRoomMentions(redactedBody, nil)
	if mentionErr != nil {
		return invalidRequest(mentionErr.Error())
	}
	if parsedMentions.All || len(parsedMentions.Tokens) > 0 {
		return invalidRequest("branch must not contain room mentions")
	}
	return nil
}

func (claim resolvedIssueClaim) postInput() PostRoomMessageInput {
	wake := false
	return PostRoomMessageInput{
		ThreadID:       protocol.LobbyThreadID,
		Channel:        claim.channel,
		Kind:           "contract",
		IdempotencyKey: claim.idempotencyKey,
		Body:           formatImplementingClaimBody(claim.repository, claim.issue, claim.branch),
		Wake:           &wake,
		Blocks:         []protocol.StructuredBlock{buildImplementingContractBlock(claim.repository, claim.issue, claim.branch)},
	}
}

func buildImplementingContractBlock(repository string, issue int, branch string) protocol.StructuredBlock {
	data := map[string]any{
		"event":      "implementing",
		"repository": repository,
		"issue":      issue,
	}
	if branch != "" {
		data["branch"] = branch
	}
	return protocol.StructuredBlock{
		Schema:  protocol.BlockSchemaContractEvent,
		Version: 1,
		Data:    data,
	}
}

func formatImplementingClaimBody(repository string, issue int, branch string) string {
	if branch != "" {
		return fmt.Sprintf("Implementing %s#%d on %s", repository, issue, branch)
	}
	return fmt.Sprintf("Implementing %s#%d", repository, issue)
}

func contractRepositoryChannel(repository string) string {
	shortName := repository
	if _, afterSlash, hasSlash := strings.Cut(repository, "/"); hasSlash {
		shortName = afterSlash
	}
	if channel, err := protocol.NormalizeRoomChannel(shortName); err == nil {
		return channel
	}
	return protocol.DefaultRoomChannel
}

func repositoryMatchesMailbox(claimedRepository string, mailboxRepository string) bool {
	trimmedMailbox := strings.TrimSpace(mailboxRepository)
	if trimmedMailbox == "" {
		return false
	}
	if strings.EqualFold(claimedRepository, trimmedMailbox) {
		return true
	}
	if _, shortName, hasSlash := strings.Cut(claimedRepository, "/"); hasSlash {
		return strings.EqualFold(shortName, trimmedMailbox)
	}
	return false
}

func isDefaultTrunkBranch(branch string) bool {
	return branch == "main" || branch == "master"
}

func issueClaimSessionScope(caller CallerIdentity, target protocol.AgentMailbox) string {
	if caller.Kind == "run" && target.InstanceID != "" {
		return "instance:" + target.ID + "\x00" + target.InstanceID
	}
	if caller.SessionID != "" {
		return "session:" + target.ID + "\x00" + caller.SessionID
	}
	return "mailbox:" + target.ID + "\x00" + caller.SourceKey()
}

func issueClaimExistsInState(state *store.State, caller CallerIdentity, idempotencyKey string) bool {
	directKey := caller.SourceKey() + "\x00" + protocol.LobbyThreadID + "\x00" + idempotencyKey
	if _, found := state.RoomMessageReceipts[directKey]; found {
		return true
	}
	if caller.Kind == "run" {
		for _, receipt := range state.RoomMessageReceipts {
			if protocol.IsLobbyThreadID(receipt.ThreadID) && receipt.IdempotencyKey == idempotencyKey {
				return true
			}
		}
	}
	return false
}
