package orchestrator

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func newHandleTestState(mailboxes ...protocol.AgentMailbox) *store.State {
	state := &store.State{Mailboxes: map[string]protocol.AgentMailbox{}}
	for index, mailbox := range mailboxes {
		if mailbox.ID == "" {
			mailbox.ID = fmt.Sprintf("mbox-%d", index)
		}
		state.Mailboxes[mailbox.ID] = mailbox
	}
	return state
}

func TestAllocateFriendlyHandleIsStableForTheSameSeed(t *testing.T) {
	first := allocateFriendlyHandle(newHandleTestState(), "sess-a:claude-code", "mbox-new")
	second := allocateFriendlyHandle(newHandleTestState(), "sess-a:claude-code", "mbox-other")

	require.NotEmpty(t, first)
	assert.Equal(t, first, second, "a reconnecting session must prefer the name it had before")
	assert.True(t, protocol.IsAgentPoolName(first), "handle %q must come from the pool", first)
}

func TestAllocateFriendlyHandleDiffersAcrossSeeds(t *testing.T) {
	distinct := map[string]bool{}
	for index := range 16 {
		seed := fmt.Sprintf("sess-%d:claude-code", index)
		distinct[allocateFriendlyHandle(newHandleTestState(), seed, "mbox-new")] = true
	}
	assert.Greater(t, len(distinct), 8, "different sessions should spread across the pool")
}

func TestAllocateFriendlyHandleReservesNamesAcrossHosts(t *testing.T) {
	taken := allocateFriendlyHandle(newHandleTestState(), "sess-a:claude-code", "mbox-new")

	state := newHandleTestState(protocol.AgentMailbox{
		ID:      "mbox-existing",
		Handle:  taken,
		Host:    "bunker",
		Address: taken + "@bunker",
		Status:  "online",
	})
	// The new mailbox lands on a different host, where the per-host address
	// check would have allowed the duplicate.
	assigned := allocateFriendlyHandle(state, "sess-a:claude-code", "mbox-new")

	assert.NotEqual(t, taken, assigned, "a name held on another host must not be handed out again")
	assert.True(t, protocol.IsAgentPoolName(assigned))
}

func TestAllocateFriendlyHandleReservationByMailboxStatus(t *testing.T) {
	preferred := allocateFriendlyHandle(newHandleTestState(), "sess-a:claude-code", "mbox-new")

	testCases := []struct {
		name     string
		existing protocol.AgentMailbox
		reserved bool
	}{
		{name: "online reserves", existing: protocol.AgentMailbox{Status: "online"}, reserved: true},
		{name: "busy reserves", existing: protocol.AgentMailbox{Status: "busy"}, reserved: true},
		{name: "idle reserves", existing: protocol.AgentMailbox{Status: "idle"}, reserved: true},
		{name: "recently offline reserves", existing: protocol.AgentMailbox{Status: "offline"}, reserved: true},
		{name: "long offline is reclaimed", existing: protocol.AgentMailbox{Status: "offline", LobbyHidden: true}, reserved: false},
		{name: "released is reclaimed", existing: protocol.AgentMailbox{Status: "released"}, reserved: false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			existing := testCase.existing
			existing.ID = "mbox-existing"
			existing.Handle = preferred
			existing.Host = "fabrica"
			existing.Address = preferred + "@fabrica"

			assigned := allocateFriendlyHandle(newHandleTestState(existing), "sess-a:claude-code", "mbox-new")
			if testCase.reserved {
				assert.NotEqual(t, preferred, assigned)
			} else {
				assert.Equal(t, preferred, assigned)
			}
		})
	}
}

func TestAllocateFriendlyHandleFallsBackWhenPoolExhausted(t *testing.T) {
	state := newHandleTestState()
	for index, name := range protocol.AgentNames() {
		id := fmt.Sprintf("mbox-%d", index)
		state.Mailboxes[id] = protocol.AgentMailbox{
			ID:      id,
			Handle:  name,
			Host:    "fabrica",
			Address: name + "@fabrica",
			Status:  "online",
		}
	}

	assigned := allocateFriendlyHandle(state, "sess-a:claude-code", "mbox-new")

	assert.Empty(t, assigned, "an exhausted pool must report no name so the caller can fall back")
}

func TestAllocateFriendlyHandleReservesAliasesOfLiveMailboxes(t *testing.T) {
	preferred := allocateFriendlyHandle(newHandleTestState(), "sess-a:claude-code", "mbox-new")

	// A renamed mailbox keeps its old address as an alias, and mail sent to
	// that alias still lands there, so the name is not free.
	renamed := protocol.AgentMailbox{
		ID:      "mbox-renamed",
		Handle:  "auth-api",
		Host:    "fabrica",
		Address: "auth-api@fabrica",
		Aliases: []string{preferred + "@fabrica"},
		Status:  "online",
	}

	assigned := allocateFriendlyHandle(newHandleTestState(renamed), "sess-a:claude-code", "mbox-new")

	assert.NotEqual(t, preferred, assigned, "a name still reachable as an alias must not be reassigned")
}

func newHandleTestService(t *testing.T) (*Service, *store.Store) {
	t.Helper()
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = openedStore.Close() })

	service, err := NewService(ServiceOptions{Store: openedStore, Token: "master-secret-token"})
	require.NoError(t, err)
	t.Cleanup(service.Close)
	return service, openedStore
}

func TestRegisterClientMailboxAssignsPoolNameInsteadOfHarnessDigits(t *testing.T) {
	service, _ := newHandleTestService(t)

	mailbox, err := service.RegisterClientMailbox("claude-desktop", "sess-claude-1", &protocol.ClientMailRegistration{
		Host:      "fabrica",
		Harness:   "claude-code",
		ProcessID: 1234,
	})
	require.NoError(t, err)

	assert.True(t, protocol.IsAgentPoolName(mailbox.Handle), "handle %q must come from the pool", mailbox.Handle)
	assert.Equal(t, mailbox.Handle+"@fabrica", mailbox.Address)
	assert.False(t, mailbox.CustomHandle, "a pool name is still replaceable by an explicit name")
	assert.Equal(t, "claude", mailbox.Harness, "the roster still reports the harness")
}

func TestRegisterClientMailboxPrefersExplicitNameOverPoolName(t *testing.T) {
	service, _ := newHandleTestService(t)

	mailbox, err := service.RegisterClientMailbox("claude-desktop", "sess-claude-1", &protocol.ClientMailRegistration{
		RequestedName: "auth-api",
		Host:          "fabrica",
		Harness:       "claude-code",
		ProcessID:     1234,
	})
	require.NoError(t, err)

	assert.Equal(t, "auth-api@fabrica", mailbox.Address)
	assert.True(t, mailbox.CustomHandle)
}

func TestRegisterClientMailboxKeepsPoolNameWhenHarnessChanges(t *testing.T) {
	service, _ := newHandleTestService(t)

	first, err := service.RegisterClientMailbox("agent-client", "sess-switch", &protocol.ClientMailRegistration{
		Host:    "fabrica",
		Harness: "claude-code",
	})
	require.NoError(t, err)
	require.True(t, protocol.IsAgentPoolName(first.Handle))

	second, err := service.RegisterClientMailbox("agent-client", "sess-switch", &protocol.ClientMailRegistration{
		Host:    "fabrica",
		Harness: "codex-mcp-client",
	})
	require.NoError(t, err)

	assert.Equal(t, first.Handle, second.Handle, "a readable name must survive a harness change")
	assert.Equal(t, "codex", second.Harness)
}

func TestRegisterClientMailboxLeavesLegacyHarnessHandleAlone(t *testing.T) {
	service, openedStore := newHandleTestService(t)
	nowText := service.nowUTC()

	_, err := openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Mailboxes["mbox-legacy"] = protocol.AgentMailbox{
			ID:         "mbox-legacy",
			Address:    "codex345@fabrica",
			Handle:     "codex345",
			Host:       "fabrica",
			Kind:       "mcp-session",
			Status:     "offline",
			Harness:    "codex",
			ClientID:   "codex-client",
			SessionID:  "sess-legacy",
			CreatedAt:  nowText,
			UpdatedAt:  nowText,
			LastSeenAt: nowText,
		}
		return nil
	})
	require.NoError(t, err)

	reconnected, err := service.RegisterClientMailbox("codex-client", "sess-legacy", &protocol.ClientMailRegistration{
		Host:    "fabrica",
		Harness: "codex-mcp-client",
	})
	require.NoError(t, err)

	assert.Equal(t, "mbox-legacy", reconnected.ID)
	assert.Equal(t, "codex345@fabrica", reconnected.Address, "existing mailboxes are not migrated to pool names")
}

func TestEnsureInstanceMailboxAssignsPoolNameWithoutPurposeName(t *testing.T) {
	service, _ := newHandleTestService(t)
	nowText := service.nowUTC()
	state := &store.State{
		Mailboxes: map[string]protocol.AgentMailbox{},
		Nodes:     map[string]protocol.ComputeNode{"node-bunker": {ID: "node-bunker", Name: "bunker"}},
	}

	mailbox := service.ensureInstanceMailboxInState(
		state,
		protocol.AgentInstance{ID: "inst-backend", Status: "idle", CreatedAt: nowText, UpdatedAt: nowText},
		protocol.InstanceAllocation{ID: "alloc-backend", InstanceID: "inst-backend", NodeID: "node-bunker", HarnessID: "codex-cli"},
		nowText,
	)

	assert.True(t, protocol.IsAgentPoolName(mailbox.Handle), "handle %q must come from the pool", mailbox.Handle)
	assert.Equal(t, mailbox.Handle+"@bunker", mailbox.Address)
	assert.False(t, mailbox.CustomHandle)
}
