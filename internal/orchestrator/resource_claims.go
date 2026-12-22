package orchestrator

import (
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

var resourceIdentifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type ResourceClaimsInput struct {
	Action         string `json:"action"`
	Repository     string `json:"repository"`
	Resource       string `json:"resource,omitempty"`
	ExpiresAt      string `json:"expiresAt,omitempty"`
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	ClaimID        string `json:"claimId,omitempty"`
	AfterResource  string `json:"afterResource,omitempty"`
}

type ResourceClaimSummary struct {
	ClaimID   string `json:"claimId"`
	Resource  string `json:"resource"`
	Owner     string `json:"owner"`
	ClaimedAt string `json:"claimedAt"`
	ExpiresAt string `json:"expiresAt"`
}

type ResourceClaimsResult struct {
	Repository string                 `json:"repository"`
	ServerTime string                 `json:"serverTime"`
	Claims     []ResourceClaimSummary `json:"claims"`
	NextAfter  string                 `json:"nextAfter,omitempty"`
	Released   bool                   `json:"released,omitempty"`
}

func resourceClaimsTool() MCPToolDefinition {
	return MCPToolDefinition{
		Name:        "resource_claims",
		Description: "Coordinate cooperative reservations on master or relay. List by repository (optionally resource or afterResource). Claim a resource with a unique idempotencyKey and absolute expiresAt up to one hour ahead. Renew with claimId and later expiresAt, release with claimId. Use the same arguments on retry. Conflicts identify the current owner and expiry.",
		InputSchema: objectSchema(map[string]any{
			"action":         map[string]any{"type": "string", "enum": []string{"list", "claim", "renew", "release"}},
			"repository":     map[string]any{"type": "string", "description": "Case-insensitive repository name or owner/name."},
			"resource":       map[string]any{"type": "string", "pattern": resourceIdentifier.String(), "description": "Case-insensitive name such as server-pack-format:105."},
			"claimId":        map[string]any{"type": "string"},
			"expiresAt":      map[string]any{"type": "string", "format": "date-time"},
			"idempotencyKey": map[string]any{"type": "string", "pattern": resourceIdentifier.String()},
			"afterResource":  map[string]any{"type": "string", "description": "The nextAfter value from the previous page."},
		}, []string{"action", "repository"}),
	}
}

func (service *Service) validateResourceClaims(caller CallerIdentity, input ResourceClaimsInput) error {
	if caller.Kind != "orchestrator-client" || !protocol.IsIdentifier(caller.ClientID) || !protocol.IsIdentifier(caller.SessionID) {
		return forbiddenError("resource claims require an MCP session")
	}
	if !protocol.IsContractRepository(input.Repository) || service.redactor.ContainsSecret(input.Repository) {
		return invalidRequest("invalid repository name")
	}
	if err := requireScopeThread(caller, protocol.LobbyThreadID); err != nil {
		return err
	}
	channel, err := protocol.NormalizeRoomChannel(path.Base(input.Repository))
	if err != nil {
		channel = protocol.DefaultRoomChannel
	}
	if err := requireScopeRoomChannel(caller, channel); err != nil {
		return err
	}
	for _, value := range []string{input.Resource, input.AfterResource, input.ClaimID, input.IdempotencyKey} {
		if value != "" && (!resourceIdentifier.MatchString(value) || service.redactor.ContainsSecret(value)) {
			return invalidRequest("invalid resource claim identifier")
		}
	}
	switch input.Action {
	case "list":
		if input.ClaimID != "" || input.ExpiresAt != "" || input.IdempotencyKey != "" || (input.AfterResource != "" && input.Resource != "") {
			return invalidRequest("list accepts only repository and optional resource or afterResource")
		}
		return requireScopeOperation(caller, protocol.AccessOpRead)
	case "claim":
		if input.ClaimID != "" || input.IdempotencyKey == "" {
			return invalidRequest("claim requires idempotencyKey and no claimId")
		}
	case "renew", "release":
		if input.ClaimID == "" || input.IdempotencyKey != "" || (input.Action == "release" && input.ExpiresAt != "") {
			return invalidRequest("renew and release require claimId and no idempotencyKey, only renew takes expiresAt")
		}
	default:
		return invalidRequest("unsupported resource claim action")
	}
	if input.Resource == "" || input.AfterResource != "" {
		return invalidRequest("resource is required and afterResource is for list only")
	}
	return requireScopeOperation(caller, protocol.AccessOpClaim)
}

func resourceClaimExpired(claim protocol.ResourceClaim, now time.Time) bool {
	expiry, ok := protocol.ParseTimestamp(claim.ExpiresAt)
	return !ok || !now.Before(expiry)
}

func expireResourceClaims(state *store.State, now time.Time) {
	maps.DeleteFunc(state.ResourceClaims, func(_ string, claim protocol.ResourceClaim) bool {
		return resourceClaimExpired(claim, now)
	})
}

func (service *Service) claimSummary(state *store.State, claim protocol.ResourceClaim) ResourceClaimSummary {
	return ResourceClaimSummary{
		ClaimID: claim.ID, Resource: claim.Resource, ClaimedAt: claim.ClaimedAt, ExpiresAt: claim.ExpiresAt,
		Owner: service.redactor.Redact(state.Mailboxes[claim.MailboxID].Address),
	}
}

func (service *Service) ResourceClaims(caller CallerIdentity, input ResourceClaimsInput) (ResourceClaimsResult, error) {
	if err := service.validateResourceClaims(caller, input); err != nil {
		return ResourceClaimsResult{}, err
	}
	input.Repository = strings.ToLower(input.Repository)
	input.Resource = strings.ToLower(input.Resource)
	input.AfterResource = strings.ToLower(input.AfterResource)
	result := ResourceClaimsResult{Repository: input.Repository, Claims: []ResourceClaimSummary{}}
	run := func(state *store.State) error {
		now := service.now().UTC()
		if caller.GrantID != "" && !isAccessGrantActiveInState(state, caller.GrantID, now) {
			return forbiddenError("access grant is no longer active")
		}
		result.ServerTime = now.Format(time.RFC3339Nano)
		if input.Action == "list" {
			const pageSize = 100
			for _, claim := range state.ResourceClaims {
				if claim.Repository != input.Repository || claim.Released || resourceClaimExpired(claim, now) ||
					claim.Resource <= input.AfterResource || (input.Resource != "" && input.Resource != claim.Resource) {
					continue
				}
				result.Claims = append(result.Claims, service.claimSummary(state, claim))
			}
			slices.SortFunc(result.Claims, func(a, b ResourceClaimSummary) int { return strings.Compare(a.Resource, b.Resource) })
			if len(result.Claims) > pageSize {
				result.NextAfter = result.Claims[pageSize-1].Resource
				result.Claims = result.Claims[:pageSize]
			}
			return nil
		}
		claim, err := service.mutateResourceClaim(state, caller, input, now)
		if err != nil {
			return err
		}
		result.Released = claim.Released
		if !claim.Released {
			result.Claims = append(result.Claims, service.claimSummary(state, claim))
		}
		return nil
	}
	if input.Action == "list" {
		err := service.store.Read(run)
		return result, err
	}
	_, err := service.store.Mutate(func(state *store.State, _ *store.Mutation) error { return run(state) })
	return result, err
}

func (service *Service) mutateResourceClaim(state *store.State, caller CallerIdentity, input ResourceClaimsInput, now time.Time) (protocol.ResourceClaim, error) {
	var empty protocol.ResourceClaim
	deadline, valid := protocol.ParseTimestamp(input.ExpiresAt)
	if input.Action != "release" {
		if !valid || !deadline.After(now) || deadline.After(now.Add(time.Hour)) {
			return empty, invalidRequest("expiresAt must be an RFC3339 time in the next hour")
		}
		input.ExpiresAt = deadline.UTC().Format(time.RFC3339Nano)
	}
	nowText := now.Format(time.RFC3339Nano)
	mailbox, err := service.ensureCallerMailboxInState(state, caller, "", nowText)
	if err != nil {
		return empty, err
	}
	// An address alone can be reclaimed by another principal after disconnect.
	owner := canonicalDigest([]string{mailbox.ID, caller.ClientID, caller.PrincipalKind, caller.PrincipalID, caller.VerifiedNode, caller.GrantID})
	key := canonicalDigest([]string{owner, input.IdempotencyKey})
	expireResourceClaims(state, now)
	if receipt, ok := state.ResourceClaims[key]; input.Action == "claim" && ok {
		if receipt.Repository != input.Repository || receipt.Resource != input.Resource || receipt.InitialExpiry != input.ExpiresAt {
			return empty, conflictError("idempotency_conflict", "idempotencyKey already used for a different claim")
		}
		if receipt.Released {
			return empty, conflictError("claim_lost", "this claim was already released")
		}
		return receipt, nil
	}
	for id, claim := range state.ResourceClaims {
		if claim.Repository != input.Repository || claim.Resource != input.Resource || claim.Released {
			continue
		}
		if input.Action == "claim" {
			if !protocol.ScopeAllowsOperation(caller.Scope, protocol.AccessOpRead) {
				return empty, conflictError("resource_claimed", "resource already claimed")
			}
			summary := service.claimSummary(state, claim)
			return empty, conflictErrorWithDetail("resource_claimed", fmt.Sprintf("reserved by %s until %s", summary.Owner, claim.ExpiresAt), map[string]any{"owner": summary.Owner, "expiresAt": claim.ExpiresAt})
		}
		if claim.ID != input.ClaimID || claim.OwnerKey != owner {
			break
		}
		if input.Action == "release" {
			claim.Released = true
		} else {
			previous, _ := protocol.ParseTimestamp(claim.ExpiresAt)
			if deadline.Before(previous) {
				return empty, conflictError("stale_renewal", "renewal cannot shorten a reservation")
			}
			claim.ExpiresAt = input.ExpiresAt
		}
		state.ResourceClaims[id] = claim
		return claim, nil
	}
	if input.Action != "claim" {
		return empty, conflictError("claim_lost", "claim is expired, released or owned by another session")
	}
	claim := protocol.ResourceClaim{
		ID: protocol.NewIdentifier("rclaim"), Repository: input.Repository, Resource: input.Resource,
		MailboxID: mailbox.ID, OwnerKey: owner, ClaimedAt: nowText, InitialExpiry: input.ExpiresAt, ExpiresAt: input.ExpiresAt,
	}
	state.ResourceClaims[key] = claim
	return claim, nil
}
