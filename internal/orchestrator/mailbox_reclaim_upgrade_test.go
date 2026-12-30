package orchestrator

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/activitylog"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

// TestMailboxReclaim_OwnerlessMailboxAfterHubUpgrade covers a bridge that stays
// running while its hub is upgraded from a release that recorded no owners.
func TestMailboxReclaim_OwnerlessMailboxAfterHubUpgrade(t *testing.T) {
	const (
		legacyClientID  = "mcp-client-legacy"
		legacySessionID = "mcp-session-legacy"
	)
	tailscaleUser := func(node string) AuthContext {
		return AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			VerifiedNode:  node,
			FullAuthority: true,
		}
	}
	scoped := tailscaleUser("laptop.tail.ts.net")
	scoped.FullAuthority = false
	scoped.Scope = &protocol.AccessGrantScope{Operations: []string{protocol.AccessOpRead}}
	granted := scoped
	granted.GrantID = "grant-1"

	testCases := []struct {
		name     string
		auth     AuthContext
		clientID string
		accepted bool
	}{
		{name: "same machine and client", auth: tailscaleUser("laptop.tail.ts.net"), clientID: legacyClientID, accepted: true},
		{name: "tagged machine", auth: AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleTag, PrincipalID: "tag:agents", VerifiedNode: "laptop.tail.ts.net", FullAuthority: true,
		}, clientID: legacyClientID, accepted: true},
		{name: "another machine with copied identifiers", auth: tailscaleUser("intruder.tail.ts.net"), clientID: legacyClientID},
		{name: "unknown machine", auth: tailscaleUser(""), clientID: legacyClientID},
		{name: "different client", auth: tailscaleUser("laptop.tail.ts.net"), clientID: "mcp-client-other"},
		{name: "scoped caller", auth: scoped, clientID: legacyClientID},
		{name: "access grant", auth: granted, clientID: legacyClientID},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				openedStore, err := store.Open(t.TempDir())
				require.NoError(t, err)
				defer openedStore.Close()
				var logBuffer bytes.Buffer
				service, err := NewService(ServiceOptions{
					Store: openedStore,
					Token: "upgrade-secret",
					Logger: activitylog.New(activitylog.Options{
						Writer: &logBuffer, Level: activitylog.LevelWarn, Format: activitylog.FormatText,
					}),
				})
				require.NoError(t, err)
				defer service.Close()

				registration := &protocol.ClientMailRegistration{Host: "laptop", Harness: "codex"}
				legacyMailbox, err := service.RegisterClientMailbox(legacyClientID, legacySessionID, registration)
				require.NoError(t, err)
				require.False(t, mailboxHasRecordedOwner(legacyMailbox))
				service.DisconnectClientMailbox(legacySessionID)
				_, err = service.SendMail(CallerIdentity{Kind: "operator", OperatorID: "cli"}, SendMailInput{
					IdempotencyKey: "while-offline", To: legacyMailbox.Address, Body: "Sent during the upgrade",
				})
				require.NoError(t, err)

				server := newInMemoryServer(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					connection, acceptErr := websocket.Accept(writer, request, nil)
					if acceptErr != nil {
						return
					}
					service.serveOrchestratorClientConnection(withAuthContext(request.Context(), testCase.auth), connection)
				}))

				if testCase.accepted {
					// The second connection finds the owner recorded by the first.
					for range 2 {
						connection, welcome, dialErr := dialOrchestratorClientWithHeaders(t, server, nil, testCase.clientID, legacySessionID, registration)
						require.NoError(t, dialErr)
						require.NotNil(t, welcome.Mailbox)
						assert.Equal(t, legacyMailbox.ID, welcome.Mailbox.ID)
						assert.Equal(t, legacyMailbox.Address, welcome.Mailbox.Address)
						assert.Equal(t, 1, welcome.Mailbox.UnreadCount)
						_ = connection.Close(websocket.StatusNormalClosure, "done")
						synctest.Wait()
					}
					require.NoError(t, openedStore.Read(func(state *store.State) error {
						assert.Equal(t, testCase.auth.PrincipalID, state.Mailboxes[legacyMailbox.ID].PrincipalID)
						return nil
					}))
					assert.NotContains(t, logBuffer.String(), "registration refused")
					return
				}

				for range 3 {
					_, _, dialErr := dialOrchestratorClientWithHeaders(t, server, nil, testCase.clientID, legacySessionID, registration)
					require.Error(t, dialErr)
					assert.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(dialErr))
					assert.Contains(t, dialErr.Error(), protocol.WebSocketCloseReasonSessionOwnerMismatch)
				}
				synctest.Wait()
				require.NoError(t, openedStore.Read(func(state *store.State) error {
					assert.False(t, mailboxHasRecordedOwner(state.Mailboxes[legacyMailbox.ID]))
					assert.Equal(t, "offline", state.Mailboxes[legacyMailbox.ID].Status)
					return nil
				}))
				assert.Equal(t, 1, strings.Count(logBuffer.String(), "registration refused"), "a retrying bridge must not flood the log")
				assert.Contains(t, logBuffer.String(), protocol.WebSocketCloseReasonSessionOwnerMismatch)
			})
		})
	}
}
