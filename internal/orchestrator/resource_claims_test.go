package orchestrator

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestResourceClaims_MCP(t *testing.T) {
	for _, mode := range []ServiceMode{ServiceModeOrchestrator, ServiceModeRelay} {
		t.Run(string(mode), func(t *testing.T) {
			clock := newClaimTestClock(time.Now())
			service := newTaskClaimTestService(t, mode, clock)
			server := httptest.NewServer(service.Handler())
			defer server.Close()
			endpoint := server.URL + "/mcp"
			session := initializeMCPHTTPSession(t, endpoint, "claim-secret")
			peer := initializeMCPHTTPSession(t, endpoint, "claim-secret")
			call := func(id string, number int, args map[string]any) ResourceClaimsResult {
				t.Helper()
				resp, rpc, body := callMCPHTTPTool(t, endpoint, id, "claim-secret", number, "resource_claims", args)
				require.Equal(t, http.StatusOK, resp.StatusCode)
				require.Nil(t, rpc.Error, string(body))
				require.False(t, rpc.Result.IsError, string(body))
				assert.NotContains(t, string(body), "ownerKey")
				var result ResourceClaimsResult
				require.NoError(t, json.Unmarshal(rpc.Result.StructuredContent, &result))
				return result
			}
			result := call(session, 2, map[string]any{
				"action": "claim", "repository": "Cafecito-Games/Uzir", "resource": "SERVER-pack-format:105",
				"expiresAt": clock.Now().Add(10 * time.Minute).Format(time.RFC3339Nano), "idempotencyKey": "first",
			})
			require.Len(t, result.Claims, 1)
			claim := result.Claims[0]
			assert.Equal(t, "cafecito-games/uzir", result.Repository)
			assert.Equal(t, "server-pack-format:105", claim.Resource)
			assert.NotEmpty(t, claim.Owner)
			assert.NotEmpty(t, claim.ClaimID)
			list := call(peer, 2, map[string]any{"action": "list", "repository": result.Repository})
			assert.Equal(t, result.Claims, list.Claims)
			assert.Equal(t, result.ServerTime, list.ServerTime)
			action := map[string]any{
				"action": "release", "repository": result.Repository, "resource": claim.Resource, "claimId": claim.ClaimID,
			}
			_, rpc, body := callMCPHTTPTool(t, endpoint, peer, "claim-secret", 3, "resource_claims", action)
			require.True(t, rpc.Result.IsError)
			assert.Contains(t, string(body), "claim_lost")
			assert.True(t, call(session, 3, action).Released)
			assert.Empty(t, call(peer, 4, map[string]any{"action": "list", "repository": result.Repository}).Claims)
		})
	}
}

func TestResourceClaims_Contention(t *testing.T) {
	clock := newClaimTestClock(time.Now())
	service := newTaskClaimTestService(t, ServiceModeRelay, clock)
	const clients = 8
	start := make(chan struct{})
	var group sync.WaitGroup
	input := ResourceClaimsInput{Action: "claim", Repository: "example/project", Resource: "migration:23", IdempotencyKey: "same-key", ExpiresAt: clock.Now().Add(time.Minute).Format(time.RFC3339Nano)}
	var results [clients]ResourceClaimsResult
	var errs [clients]error
	for index := range clients {
		id := fmt.Sprintf("agent-%d", index)
		caller := CallerIdentity{Kind: "orchestrator-client", ClientID: id, SessionID: id}
		group.Go(func() {
			<-start
			results[index], errs[index] = service.ResourceClaims(caller, input)
		})
	}
	close(start)
	group.Wait()
	var winners []ResourceClaimSummary
	for i, err := range errs {
		if err == nil {
			winners = append(winners, results[i].Claims...)
		}
	}
	require.Len(t, winners, 1)
	for _, err := range errs {
		if err == nil {
			continue
		}
		var op *OperationError
		require.ErrorAs(t, err, &op)
		assert.Equal(t, "resource_claimed", op.Code)
		assert.Equal(t, winners[0].Owner, op.Detail["owner"])
		assert.Equal(t, input.ExpiresAt, op.Detail["expiresAt"])
	}
	require.NoError(t, service.store.Read(func(state *store.State) error {
		assert.Len(t, state.ResourceClaims, 1)
		assert.Empty(t, state.RoomMessages[protocol.LobbyThreadID])
		assert.Empty(t, state.MailMessages)
		return nil
	}))
}

func TestResourceClaims_RestartReplayAndReuse(t *testing.T) {
	dir := t.TempDir()
	clock := newClaimTestClock(time.Now())
	open := func() (*Service, func()) {
		t.Helper()
		db, err := store.Open(dir)
		require.NoError(t, err)
		service, err := NewService(ServiceOptions{Store: db, Now: clock.Now, SweepInterval: time.Hour})
		require.NoError(t, err)
		return service, func() { service.Close(); require.NoError(t, db.Close()) }
	}
	service, closeHub := open()
	alice := CallerIdentity{Kind: "orchestrator-client", ClientID: "alice", SessionID: "session", PrincipalID: "alice@example.com"}
	original := ResourceClaimsInput{Action: "claim", Repository: "example/project", Resource: "migration:23", IdempotencyKey: "first", ExpiresAt: clock.Now().Add(10 * time.Minute).Format(time.RFC3339Nano)}
	first, err := service.ResourceClaims(alice, original)
	require.NoError(t, err)
	require.Len(t, first.Claims, 1)
	id := first.Claims[0].ClaimID
	service.DisconnectClientMailbox(alice.SessionID)
	closeHub()
	service, closeHub = open()
	defer closeHub()
	alice.SessionID = "reconnected"
	clock.Advance(time.Minute)
	replay, err := service.ResourceClaims(alice, original)
	require.NoError(t, err)
	assert.Equal(t, first.Claims, replay.Claims)
	other := original
	other.Repository = "other/project"
	_, err = service.ResourceClaims(alice, other)
	require.ErrorContains(t, err, "idempotency_conflict")
	other.IdempotencyKey = "separate"
	_, err = service.ResourceClaims(alice, other)
	require.NoError(t, err)
	release := ResourceClaimsInput{Action: "release", Repository: original.Repository, Resource: original.Resource, ClaimID: id}
	impostor := alice
	impostor.PrincipalID = "other@example.com"
	_, err = service.ResourceClaims(impostor, release)
	require.ErrorContains(t, err, "claim_lost")
	renew := release
	renew.Action = "renew"
	renew.ExpiresAt = clock.Now().Add(20 * time.Minute).Format(time.RFC3339Nano)
	renewed, err := service.ResourceClaims(alice, renew)
	require.NoError(t, err)
	clock.Advance(time.Minute)
	replayed, err := service.ResourceClaims(alice, renew)
	require.NoError(t, err)
	require.Len(t, replayed.Claims, 1)
	assert.Equal(t, renew.ExpiresAt, replayed.Claims[0].ExpiresAt)
	assert.Equal(t, renewed.Claims, replayed.Claims)
	stale := renew
	stale.ExpiresAt = original.ExpiresAt
	_, err = service.ResourceClaims(alice, stale)
	require.ErrorContains(t, err, "stale_renewal")
	_, err = service.ResourceClaims(alice, release)
	require.NoError(t, err)
	_, err = service.ResourceClaims(alice, release)
	require.ErrorContains(t, err, "claim_lost")
	_, err = service.ResourceClaims(alice, original)
	require.ErrorContains(t, err, "claim_lost")
	second := original
	second.IdempotencyKey = "second"
	fresh, err := service.ResourceClaims(alice, second)
	require.NoError(t, err)
	require.Len(t, fresh.Claims, 1)
	assert.NotEqual(t, id, fresh.Claims[0].ClaimID)
	for _, request := range []ResourceClaimsInput{release, renew} {
		_, err = service.ResourceClaims(alice, request)
		require.ErrorContains(t, err, "claim_lost")
	}

	clock.Advance(8 * time.Minute)
	list, err := service.ResourceClaims(alice, ResourceClaimsInput{Action: "list", Repository: original.Repository})
	require.NoError(t, err)
	assert.Empty(t, list.Claims)
	renew.ClaimID = fresh.Claims[0].ClaimID
	_, err = service.ResourceClaims(alice, renew)
	require.ErrorContains(t, err, "claim_lost")
	_, err = service.ResourceClaims(alice, second)
	require.ErrorContains(t, err, "expiresAt")
	bob := CallerIdentity{Kind: "orchestrator-client", ClientID: "bob", SessionID: "session-bob"}
	second.ExpiresAt = clock.Now().Add(time.Hour).Format(time.RFC3339Nano)
	reclaimed, err := service.ResourceClaims(bob, second)
	require.NoError(t, err)
	require.Len(t, reclaimed.Claims, 1)
	assert.NotEqual(t, first.Claims[0].Owner, reclaimed.Claims[0].Owner)
	clock.Advance(time.Hour)
	service.expireClaims()
	require.NoError(t, service.store.Read(func(state *store.State) error {
		assert.Empty(t, state.ResourceClaims)
		return nil
	}))
}

func TestResourceClaims_ValidationAndAccess(t *testing.T) {
	clock := newClaimTestClock(time.Now())
	service := newTaskClaimTestService(t, ServiceModeRelay, clock)
	valid := ResourceClaimsInput{Action: "claim", Repository: "example/project", Resource: "migration:23", IdempotencyKey: "first", ExpiresAt: clock.Now().Add(time.Minute).Format(time.RFC3339Nano)}
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "one", SessionID: "first"}
	for _, tc := range []struct {
		name   string
		change func(*ResourceClaimsInput)
	}{
		{"path", func(in *ResourceClaimsInput) { in.Repository = "../outside" }},
		{"resource", func(in *ResourceClaimsInput) { in.Resource = "nested/path" }},
		{"missing", func(in *ResourceClaimsInput) { in.Resource = "" }},
		{"length", func(in *ResourceClaimsInput) { in.Resource = strings.Repeat("a", 129) }},
		{"secret", func(in *ResourceClaimsInput) { in.Repository = "example/claim-secret" }},
		{"token", func(in *ResourceClaimsInput) { in.Resource = "ghp_abcdefghijklmnopqrstuvwxyz" }},
		{"key", func(in *ResourceClaimsInput) { in.IdempotencyKey = "" }},
		{"claimId", func(in *ResourceClaimsInput) { in.ClaimID = "forged" }},
		{"expiry", func(in *ResourceClaimsInput) { in.ExpiresAt = clock.Now().Format(time.RFC3339Nano) }},
		{"limit", func(in *ResourceClaimsInput) {
			in.ExpiresAt = clock.Now().Add(time.Hour + time.Second).Format(time.RFC3339Nano)
		}},
		{"missing expiry", func(in *ResourceClaimsInput) { in.ExpiresAt = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := valid
			tc.change(&input)
			_, err := service.ResourceClaims(caller, input)
			require.ErrorContains(t, err, "invalid_request")
			assert.NotContains(t, err.Error(), "claim-secret")
			assert.NotContains(t, err.Error(), "ghp_")
		})
	}
	for _, scope := range []protocol.AccessGrantScope{
		{Operations: []string{"read"}},
		{Operations: []string{"claim"}, ThreadIDs: []string{"other"}},
		{Operations: []string{"claim"}, RoomChannels: []string{"other"}},
	} {
		restricted := caller
		restricted.Scope = &scope
		_, err := service.ResourceClaims(restricted, valid)
		require.ErrorContains(t, err, "forbidden")
	}
	_, err := service.ResourceClaims(CallerIdentity{Kind: "operator"}, valid)
	require.ErrorContains(t, err, "forbidden")
	_, err = service.ResourceClaims(caller, valid)
	require.NoError(t, err)
	restricted := CallerIdentity{Kind: "orchestrator-client", ClientID: "two", SessionID: "second", Scope: &protocol.AccessGrantScope{Operations: []string{"claim"}}}
	_, err = service.ResourceClaims(restricted, ResourceClaimsInput{Action: "list", Repository: valid.Repository})
	require.ErrorContains(t, err, "forbidden")
	_, err = service.ResourceClaims(restricted, valid)
	require.ErrorContains(t, err, "resource_claimed")
	assert.NotContains(t, err.Error(), "@")
	restricted.GrantID = "no-longer-active"
	_, err = service.ResourceClaims(restricted, valid)
	require.ErrorContains(t, err, "forbidden")
}

func TestResourceClaims_ListPages(t *testing.T) {
	clock := newClaimTestClock(time.Now())
	service := newTaskClaimTestService(t, ServiceModeOrchestrator, clock)
	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "one", SessionID: "first", Scope: &protocol.AccessGrantScope{
		Operations: []string{"read"}, ThreadIDs: []string{"lobby"}, RoomChannels: []string{"project"},
	}}
	box, err := service.RegisterClientMailbox(caller.ClientID, caller.SessionID, nil)
	require.NoError(t, err)
	_, err = service.store.Mutate(func(state *store.State, _ *store.Mutation) error {
		for index := range 103 {
			name := fmt.Sprintf("item-%03d", index)
			claim := protocol.ResourceClaim{
				ID: name, Repository: "example/project", Resource: name, MailboxID: box.ID,
				ClaimedAt: clock.Now().Format(time.RFC3339Nano), ExpiresAt: clock.Now().Add(time.Minute).Format(time.RFC3339Nano),
			}
			if index == 0 {
				claim.Released = true
			}
			if index == 1 {
				claim.Repository = "other/project"
			}
			state.ResourceClaims[name] = claim
		}
		return nil
	})
	require.NoError(t, err)
	input := ResourceClaimsInput{Action: "list", Repository: "example/project"}
	page, err := service.ResourceClaims(caller, input)
	require.NoError(t, err)
	require.Len(t, page.Claims, 100)
	assert.Equal(t, "item-002", page.Claims[0].Resource)
	assert.Equal(t, "item-101", page.NextAfter)
	input.AfterResource = page.NextAfter
	last, err := service.ResourceClaims(caller, input)
	require.NoError(t, err)
	require.Len(t, last.Claims, 1)
	assert.Equal(t, "item-102", last.Claims[0].Resource)
	assert.Empty(t, last.NextAfter)
	input.AfterResource = ""
	input.Resource = "ITEM-024"
	single, err := service.ResourceClaims(caller, input)
	require.NoError(t, err)
	require.Len(t, single.Claims, 1)
	assert.Equal(t, "item-024", single.Claims[0].Resource)
}
