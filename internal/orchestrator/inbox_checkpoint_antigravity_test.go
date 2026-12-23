package orchestrator

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestGetMailIdentity_AntigravityDeliveryModesAndGuidance(t *testing.T) {
	dataStore, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataStore.Close() })

	service, err := NewService(ServiceOptions{Store: dataStore, Token: "test-token"})
	require.NoError(t, err)

	caller := CallerIdentity{Kind: "orchestrator-client", ClientID: "agy-client-1", SessionID: "sess-agy-1"}
	_, err = service.RegisterClientMailbox(caller.ClientID, caller.SessionID, &protocol.ClientMailRegistration{
		Host:    "workstation",
		Harness: "antigravity-client",
	})
	require.NoError(t, err)

	// 1. Default orchestra_call reports Antigravity install hint.
	mailbox, err := service.GetMailIdentity(caller)
	require.NoError(t, err)
	identity := mailIdentityResultForMailbox(mailbox)
	assert.Equal(t, "antigravity", identity.Mailbox.Harness)
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, identity.DeliveryMode)
	assert.Contains(t, identity.DeliveryHint, "orchestra mcp install --harness antigravity --checkpoint-hook")

	// 2. Declared channel without hook observed marks channel unconfirmed and includes install hint.
	_, err = service.RegisterClientMailbox(caller.ClientID, caller.SessionID, &protocol.ClientMailRegistration{
		Host:        "workstation",
		Harness:     "antigravity-client",
		PushCapable: true,
	})
	require.NoError(t, err)
	mailbox, err = service.GetMailIdentity(caller)
	require.NoError(t, err)
	identity = mailIdentityResultForMailbox(mailbox)
	assert.Equal(t, protocol.DeliveryModeChannel, identity.DeliveryMode)
	assert.Contains(t, identity.DeliveryHint, "unconfirmed")
	assert.Contains(t, identity.DeliveryHint, "orchestra mcp install --harness antigravity --checkpoint-hook")

	// 3. Observed hook reports tool_hook with no setup hint.
	_, err = service.RegisterClientMailbox(caller.ClientID, caller.SessionID, &protocol.ClientMailRegistration{
		Host:           "workstation",
		Harness:        "antigravity-client",
		PushCapable:    true,
		CheckpointHook: true,
	})
	require.NoError(t, err)
	mailbox, err = service.GetMailIdentity(caller)
	require.NoError(t, err)
	identity = mailIdentityResultForMailbox(mailbox)
	assert.Equal(t, protocol.DeliveryModeToolHook, identity.DeliveryMode)
	assert.Empty(t, identity.DeliveryHint)
}
