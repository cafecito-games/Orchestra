package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/tailscaleauth"
)

func dialOrchestratorClientForReclaimTest(
	t *testing.T,
	server *httptest.Server,
	bearerToken string,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
) (*websocket.Conn, protocol.OrchestratorServerMessage) {
	t.Helper()
	webSocketURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/orchestrator-client"
	headers := http.Header{}
	if bearerToken != "" {
		headers.Set("Authorization", "Bearer "+bearerToken)
	}
	connection, response, err := websocket.Dial(t.Context(), webSocketURL, &websocket.DialOptions{
		HTTPHeader: headers,
		HTTPClient: server.Client(),
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	require.NoError(t, err)

	registerBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        clientID,
		SessionID:       sessionID,
		Mail:            registration,
		At:              time.Now().UTC().Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	require.NoError(t, connection.Write(t.Context(), websocket.MessageText, registerBytes))

	_, welcomeBytes, err := connection.Read(t.Context())
	require.NoError(t, err)
	var welcome protocol.OrchestratorServerMessage
	require.NoError(t, json.Unmarshal(welcomeBytes, &welcome))
	require.Equal(t, "welcome", welcome.Type)
	return connection, welcome
}

func sendIdentifyOnConnection(
	t *testing.T,
	connection *websocket.Conn,
	requestID string,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
) protocol.OrchestratorServerMessage {
	t.Helper()
	identifyBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:      "mail.identify",
		RequestID: requestID,
		ClientID:  clientID,
		SessionID: sessionID,
		Mail:      registration,
		At:        time.Now().UTC().Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	require.NoError(t, connection.Write(t.Context(), websocket.MessageText, identifyBytes))

	for {
		_, payload, readErr := connection.Read(t.Context())
		require.NoError(t, readErr)
		var response protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(payload, &response))
		if response.Type == "mail.identified" && response.RequestID == requestID {
			return response
		}
	}
}

func callToolOnConnection(
	t *testing.T,
	connection *websocket.Conn,
	requestID string,
	toolName string,
	arguments any,
) protocol.OrchestratorServerMessage {
	t.Helper()
	argumentBytes, err := json.Marshal(arguments)
	require.NoError(t, err)
	callBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:      "tool.call",
		RequestID: requestID,
		Tool:      toolName,
		Arguments: argumentBytes,
		At:        time.Now().UTC().Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	require.NoError(t, connection.Write(t.Context(), websocket.MessageText, callBytes))

	for {
		_, payload, readErr := connection.Read(t.Context())
		require.NoError(t, readErr)
		var response protocol.OrchestratorServerMessage
		require.NoError(t, json.Unmarshal(payload, &response))
		if response.Type == "tool.result" && response.RequestID == requestID {
			return response
		}
	}
}

func TestMailboxReclaim_LateIdentifyInPlaceAndResumedProvisionalRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "reclaim-master-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedClientID, valid := protocol.DeriveHarnessSessionClientID("antigravity", "conv-alpha-1")
		require.True(t, valid)

		// First run connects with a provisional startup ID, then learns its harness session ID.
		firstProvisionalID := protocol.NewIdentifier("mcp-client")
		firstConnection, firstWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			firstProvisionalID,
			"mcp-session-first",
			&protocol.ClientMailRegistration{
				Host:       "fabrica",
				Harness:    "antigravity",
				Workspace:  "/workspaces/orchestra",
				Repository: "Orchestra",
				Branch:     "issue-115",
			},
		)
		require.NotNil(t, firstWelcome.Mailbox)
		originalMailboxID := firstWelcome.Mailbox.ID
		originalPoolAddress := firstWelcome.Mailbox.Address

		identifiedFirst := sendIdentifyOnConnection(
			t,
			firstConnection,
			"identify-first",
			derivedClientID,
			"mcp-session-first",
			&protocol.ClientMailRegistration{
				Host:           "fabrica",
				Harness:        "antigravity",
				Workspace:      "/workspaces/orchestra",
				Repository:     "Orchestra",
				Branch:         "issue-115",
				CheckpointHook: true,
			},
		)
		require.Nil(t, identifiedFirst.Error)
		require.NotNil(t, identifiedFirst.Mailbox)
		assert.Equal(t, originalMailboxID, identifiedFirst.Mailbox.ID, "first session run must rebind its mailbox in place")
		assert.Equal(t, originalPoolAddress, identifiedFirst.Mailbox.Address)
		assert.Equal(t, derivedClientID, identifiedFirst.Mailbox.ClientID)

		// Rename the mailbox, set status, and deliver unread mail before and after disconnect.
		renameResponse := callToolOnConnection(t, firstConnection, "rename-1", "set_mail_identity", SetMailIdentityInput{
			Name: "planner",
		})
		require.Nil(t, renameResponse.Error)

		statusChannels := []string{"qa"}
		statusResponse := callToolOnConnection(t, firstConnection, "status-1", "set_status", SetStatusInput{
			Summary:  "Working on mailbox persistence",
			Channels: &statusChannels,
		})
		require.Nil(t, statusResponse.Error)

		operatorCaller := CallerIdentity{Kind: "operator", OperatorID: "cli"}
		_, err = service.SendMail(operatorCaller, SendMailInput{
			IdempotencyKey: "mail-online-1",
			To:             originalPoolAddress,
			Subject:        "Via original pool alias",
			Body:           "Unread message delivered before restart",
		})
		require.NoError(t, err)

		_ = firstConnection.Close(websocket.StatusNormalClosure, "stopping first process")
		synctest.Wait()

		_, err = service.SendMail(operatorCaller, SendMailInput{
			IdempotencyKey: "mail-offline-2",
			To:             "planner@fabrica",
			Subject:        "While offline",
			Body:           "Unread message delivered while stopped",
		})
		require.NoError(t, err)

		// Resumed run connects with a fresh provisional startup ID, emits an automatic
		// passive implementing announcement, and then sends mail.identify with derivedClientID.
		secondProvisionalID := protocol.NewIdentifier("mcp-client")
		secondConnection, secondWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			secondProvisionalID,
			"mcp-session-second",
			&protocol.ClientMailRegistration{
				Host:       "fabrica",
				Harness:    "antigravity",
				Workspace:  "/workspaces/orchestra",
				Repository: "Orchestra",
				Branch:     "issue-115",
			},
		)
		defer secondConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, secondWelcome.Mailbox)
		provisionalMailboxID := secondWelcome.Mailbox.ID
		require.NotEqual(t, originalMailboxID, provisionalMailboxID)

		wakeFalse := false
		automaticPost := callToolOnConnection(t, secondConnection, "auto-contract", "post_room_message", PostRoomMessageInput{
			ThreadID:       protocol.LobbyThreadID,
			Channel:        "orchestra",
			Kind:           "contract",
			IdempotencyKey: "implementing-auto-1",
			Body:           "Implementing cafecito-games/Orchestra#115 on issue-115",
			Wake:           &wakeFalse,
			Blocks: []protocol.StructuredBlock{{
				Schema:  protocol.BlockSchemaContractEvent,
				Version: 1,
				Data: map[string]any{
					"event":      "implementing",
					"repository": "cafecito-games/Orchestra",
					"branch":     "issue-115",
					"issue":      115,
				},
			}},
		})
		require.Nil(t, automaticPost.Error)

		identifiedSecond := sendIdentifyOnConnection(
			t,
			secondConnection,
			"identify-second",
			derivedClientID,
			"mcp-session-second",
			&protocol.ClientMailRegistration{
				Host:           "fabrica",
				Harness:        "antigravity",
				Workspace:      "/workspaces/orchestra",
				Repository:     "Orchestra",
				Branch:         "issue-115",
				CheckpointHook: true,
			},
		)
		require.Nil(t, identifiedSecond.Error)
		require.NotNil(t, identifiedSecond.Mailbox)
		assert.Equal(t, originalMailboxID, identifiedSecond.Mailbox.ID)
		assert.Equal(t, "planner@fabrica", identifiedSecond.Mailbox.Address)
		assert.Contains(t, identifiedSecond.Mailbox.Aliases, originalPoolAddress)
		assert.Equal(t, "Working on mailbox persistence", identifiedSecond.Mailbox.Summary)
		assert.Contains(t, identifiedSecond.Mailbox.Channels, "qa")
		assert.Equal(t, 2, identifiedSecond.Mailbox.UnreadCount)

		// Untouched provisional mailbox must be retired completely with no ghost roster entry.
		allMailboxes, err := service.ListMailboxes(ListMailboxesInput{
			IncludeHidden:   true,
			IncludeReleased: true,
		})
		require.NoError(t, err)
		for _, candidate := range allMailboxes.Mailboxes {
			assert.NotEqual(t, provisionalMailboxID, candidate.ID, "untouched provisional mailbox must be retired")
		}

		// Reclaimed session can read both unread messages directly.
		readResponse := callToolOnConnection(t, secondConnection, "read-1", "read_mail", ReadMailInput{
			UnreadOnly: true,
		})
		require.Nil(t, readResponse.Error)
		var readResult ReadMailResult
		require.NoError(t, json.Unmarshal(readResponse.Result, &readResult))
		assert.Equal(t, originalMailboxID, readResult.Mailbox.ID)
		require.Len(t, readResult.Messages, 2)
	})
}

func TestMailboxReclaim_PreservesTouchedProvisionalMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "touched-provisional-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedClientID, valid := protocol.DeriveHarnessSessionClientID("claude", "claude-session-touched")
		require.True(t, valid)

		firstConnection, firstWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedClientID,
			"mcp-session-orig",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		originalMailboxID := firstWelcome.Mailbox.ID
		_ = firstConnection.Close(websocket.StatusNormalClosure, "stop")
		synctest.Wait()

		secondConnection, secondWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			protocol.NewIdentifier("mcp-client"),
			"mcp-session-prov",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		defer secondConnection.Close(websocket.StatusNormalClosure, "done")
		provisionalMailbox := secondWelcome.Mailbox
		require.NotNil(t, provisionalMailbox)

		// Deliver mail to the provisional mailbox before mail.identify rebinds.
		_, err = service.SendMail(CallerIdentity{Kind: "operator", OperatorID: "cli"}, SendMailInput{
			IdempotencyKey: "mail-to-provisional",
			To:             provisionalMailbox.Address,
			Body:           "Must not be orphaned",
		})
		require.NoError(t, err)

		rebound := sendIdentifyOnConnection(
			t,
			secondConnection,
			"identify-after-mail",
			derivedClientID,
			"mcp-session-prov",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.Nil(t, rebound.Error)
		require.NotNil(t, rebound.Mailbox)
		assert.Equal(t, originalMailboxID, rebound.Mailbox.ID)

		// Because provisionalMailbox received mail, it must be kept offline rather than deleted.
		allMailboxes, err := service.ListMailboxes(ListMailboxesInput{IncludeHidden: true, IncludeReleased: true})
		require.NoError(t, err)
		foundProvisional := false
		for _, candidate := range allMailboxes.Mailboxes {
			if candidate.ID == provisionalMailbox.ID {
				foundProvisional = true
				assert.Equal(t, "offline", candidate.Status)
				assert.Equal(t, 1, candidate.UnreadCount)
			}
		}
		assert.True(t, foundProvisional, "provisional mailbox with delivered mail must be preserved offline")
	})
}

func TestMailboxReclaim_QuickRestartSupersedesOnlineSessionWhileStaticClientIDStaysSeparate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "quick-restart-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedClientID, valid := protocol.DeriveHarnessSessionClientID("codex", "thread-quick-restart")
		require.True(t, valid)

		// Keep firstConnection open so its mailbox is still marked online when the
		// restarted bridge registers.
		firstConnection, firstWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedClientID,
			"mcp-session-stale",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer firstConnection.Close(websocket.StatusNormalClosure, "cleanup")
		require.NotNil(t, firstWelcome.Mailbox)

		_, err = service.SendMail(CallerIdentity{Kind: "operator", OperatorID: "cli"}, SendMailInput{
			IdempotencyKey: "quick-restart-mail-1",
			To:             firstWelcome.Mailbox.Address,
			Body:           "Pending across quick restart",
		})
		require.NoError(t, err)

		// Quick restart registers directly with derivedClientID before firstConnection closes.
		secondConnection, secondWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedClientID,
			"mcp-session-resumed",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer secondConnection.Close(websocket.StatusNormalClosure, "cleanup")
		require.NotNil(t, secondWelcome.Mailbox)
		assert.Equal(t, firstWelcome.Mailbox.ID, secondWelcome.Mailbox.ID, "quick restart must reclaim the still-online mailbox")
		assert.Equal(t, firstWelcome.Mailbox.Address, secondWelcome.Mailbox.Address)
		assert.Equal(t, 1, secondWelcome.Mailbox.UnreadCount)

		// Closing the superseded stale connection must NOT mark the reclaimed mailbox offline.
		_ = firstConnection.Close(websocket.StatusNormalClosure, "stale closed")
		synctest.Wait()

		onlineList, err := service.ListMailboxes(ListMailboxesInput{OnlineOnly: true, Host: "fabrica"})
		require.NoError(t, err)
		require.Len(t, onlineList.Mailboxes, 1)
		assert.Equal(t, firstWelcome.Mailbox.ID, onlineList.Mailboxes[0].ID)
		assert.Equal(t, "online", onlineList.Mailboxes[0].Status)
		assert.Equal(t, "mcp-session-resumed", onlineList.Mailboxes[0].SessionID)

		// By contrast, two genuinely concurrent sessions sharing an explicit static
		// --client-id must keep separate mailboxes while both are online.
		staticOne, staticWelcomeOne := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			"shared-static-client",
			"mcp-session-static-1",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer staticOne.Close(websocket.StatusNormalClosure, "done")
		staticTwo, staticWelcomeTwo := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			"shared-static-client",
			"mcp-session-static-2",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer staticTwo.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, staticWelcomeOne.Mailbox)
		require.NotNil(t, staticWelcomeTwo.Mailbox)
		assert.NotEqual(t, staticWelcomeOne.Mailbox.ID, staticWelcomeTwo.Mailbox.ID)
		assert.NotEqual(t, staticWelcomeOne.Mailbox.Address, staticWelcomeTwo.Mailbox.Address)
	})
}

func TestMailboxReclaim_PrincipalAndGrantIsolation(t *testing.T) {
	t.Run("scoped grants cannot cross-reclaim master or sibling grant mailboxes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			openedStore, err := store.Open(t.TempDir())
			require.NoError(t, err)
			defer openedStore.Close()

			const masterToken = "grant-isolation-master"
			service, err := NewService(ServiceOptions{
				Store: openedStore,
				Token: masterToken,
			})
			require.NoError(t, err)
			defer service.Close()

			adminCaller := CallerIdentity{
				Kind:          "operator",
				OperatorID:    "admin",
				PrincipalKind: protocol.PrincipalKindToken,
				PrincipalID:   "master-token",
			}
			grantAlpha, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
				Label: "grant-alpha",
				Scope: protocol.AccessGrantScope{
					Operations: []string{protocol.AccessOpRead, protocol.AccessOpPost},
				},
			})
			require.NoError(t, err)
			grantBeta, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
				Label: "grant-beta",
				Scope: protocol.AccessGrantScope{
					Operations: []string{protocol.AccessOpRead, protocol.AccessOpPost},
				},
			})
			require.NoError(t, err)

			server := newInMemoryServer(t, service.Handler())
			defer server.Close()

			sharedDerivedID, valid := protocol.DeriveHarnessSessionClientID("codex", "predictable-thread-id")
			require.True(t, valid)

			// Master-token session creates named mailbox with unread mail and disconnects.
			masterConnection, masterWelcome := dialOrchestratorClientForReclaimTest(
				t,
				server,
				masterToken,
				sharedDerivedID,
				"sess-master-1",
				&protocol.ClientMailRegistration{RequestedName: "reviewer", Host: "fabrica", Harness: "codex"},
			)
			require.NotNil(t, masterWelcome.Mailbox)
			assert.Equal(t, "reviewer@fabrica", masterWelcome.Mailbox.Address)
			_, err = service.SendMail(adminCaller, SendMailInput{
				IdempotencyKey: "secret-for-master",
				To:             "reviewer@fabrica",
				Body:           "Master-only unread secret",
			})
			require.NoError(t, err)
			_ = masterConnection.Close(websocket.StatusNormalClosure, "offline")
			synctest.Wait()

			// Grant Alpha tries to reclaim using the exact same derived ClientID AND RequestedName.
			alphaConnectionOne, alphaWelcomeOne := dialOrchestratorClientForReclaimTest(
				t,
				server,
				grantAlpha.Token,
				sharedDerivedID,
				"sess-alpha-1",
				&protocol.ClientMailRegistration{RequestedName: "reviewer", Host: "fabrica", Harness: "codex"},
			)
			require.NotNil(t, alphaWelcomeOne.Mailbox)
			assert.NotEqual(t, masterWelcome.Mailbox.ID, alphaWelcomeOne.Mailbox.ID, "grant must not reclaim master mailbox")
			assert.Equal(t, "reviewer-2@fabrica", alphaWelcomeOne.Mailbox.Address)
			assert.Zero(t, alphaWelcomeOne.Mailbox.UnreadCount)

			// Grant Alpha cannot read master's mailbox by address either.
			forbiddenRead := callToolOnConnection(t, alphaConnectionOne, "forbid-1", "read_mail", ReadMailInput{
				Address: "reviewer@fabrica",
			})
			require.NotNil(t, forbiddenRead.Error)
			assert.Equal(t, "forbidden", forbiddenRead.Error.Code)

			_, err = service.SendMail(adminCaller, SendMailInput{
				IdempotencyKey: "mail-for-alpha",
				To:             alphaWelcomeOne.Mailbox.Address,
				Body:           "For grant alpha",
			})
			require.NoError(t, err)
			_ = alphaConnectionOne.Close(websocket.StatusNormalClosure, "alpha offline")
			synctest.Wait()

			// Sibling Grant Beta tries to reclaim Grant Alpha's offline mailbox with the same derived ClientID.
			betaConnection, betaWelcome := dialOrchestratorClientForReclaimTest(
				t,
				server,
				grantBeta.Token,
				sharedDerivedID,
				"sess-beta-1",
				&protocol.ClientMailRegistration{RequestedName: "reviewer-2", Host: "fabrica", Harness: "codex"},
			)
			defer betaConnection.Close(websocket.StatusNormalClosure, "done")
			require.NotNil(t, betaWelcome.Mailbox)
			assert.NotEqual(t, alphaWelcomeOne.Mailbox.ID, betaWelcome.Mailbox.ID, "sibling grant must not reclaim grant alpha mailbox")
			assert.NotEqual(t, masterWelcome.Mailbox.ID, betaWelcome.Mailbox.ID)
			assert.Zero(t, betaWelcome.Mailbox.UnreadCount)

			// Grant Alpha reconnecting with the SAME grant token reclaims Grant Alpha's mailbox and unread mail.
			alphaConnectionTwo, alphaWelcomeTwo := dialOrchestratorClientForReclaimTest(
				t,
				server,
				grantAlpha.Token,
				sharedDerivedID,
				"sess-alpha-2",
				&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
			)
			defer alphaConnectionTwo.Close(websocket.StatusNormalClosure, "done")
			require.NotNil(t, alphaWelcomeTwo.Mailbox)
			assert.Equal(t, alphaWelcomeOne.Mailbox.ID, alphaWelcomeTwo.Mailbox.ID)
			assert.Equal(t, "reviewer-2@fabrica", alphaWelcomeTwo.Mailbox.Address)
			assert.Equal(t, 1, alphaWelcomeTwo.Mailbox.UnreadCount)
		})
	})

	t.Run("different Tailscale principals cannot reclaim each others mailboxes", func(t *testing.T) {
		openedStore, err := store.Open(filepath.Join(t.TempDir(), "state"))
		require.NoError(t, err)
		defer openedStore.Close()

		verifier, err := tailscaleauth.NewVerifier(t.Context(), tailscaleauth.Options{
			CommandRunner: func(_ context.Context, _ string, arguments ...string) ([]byte, error) {
				if len(arguments) > 0 && arguments[0] == "status" {
					return []byte(`{
						"Self": {
							"HostName": "orchestra-hub",
							"DNSName": "orchestra-hub.tail.ts.net.",
							"TailscaleIPs": ["100.64.0.1"],
							"UserID": 100
						},
						"MagicDNSSuffix": "tail.ts.net",
						"User": {
							"100": {"ID": 100, "LoginName": "alice@example.com"},
							"200": {"ID": 200, "LoginName": "bob@example.com"}
						}
					}`), nil
				}
				return []byte(`{}`), nil
			},
		})
		require.NoError(t, err)

		service, err := NewService(ServiceOptions{
			Store:             openedStore,
			Token:             "master-admin-secret",
			TailscaleVerifier: verifier,
		})
		require.NoError(t, err)
		defer service.Close()

		aliceAuth := AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "alice@example.com",
			VerifiedNode:  "alice-laptop.tail.ts.net",
			FullAuthority: true,
		}
		bobAuth := AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "bob@example.com",
			VerifiedNode:  "bob-workstation.tail.ts.net",
			FullAuthority: true,
		}

		derivedID, valid := protocol.DeriveHarnessSessionClientID("claude", "shared-session-collision")
		require.True(t, valid)

		// Seed a legacy unowned mailbox (simulating pre-upgrade SQLite data) and verify
		// neither Alice nor Bob in multi-user Tailscale mode can hijack it, while a
		// full-authority master-token caller can adopt it.
		legacyMailbox, err := service.RegisterClientMailbox("legacy-client", "sess-legacy", &protocol.ClientMailRegistration{
			RequestedName: "legacy",
			Host:          "hub",
		})
		require.NoError(t, err)
		service.DisconnectClientMailbox("sess-legacy")

		bobLegacyAttempt, err := service.registerClientMailboxForAuth(bobAuth, true, "legacy-client", "sess-bob-legacy", &protocol.ClientMailRegistration{
			RequestedName: "legacy",
			Host:          "hub",
		})
		require.NoError(t, err)
		assert.NotEqual(t, legacyMailbox.ID, bobLegacyAttempt.ID, "Tailscale peer must not hijack unowned legacy mailbox")

		masterAuth := AuthContext{
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
			FullAuthority: true,
		}
		masterAdoptedLegacy, err := service.registerClientMailboxForAuth(masterAuth, true, "legacy-client", "sess-master-legacy", &protocol.ClientMailRegistration{
			RequestedName: "legacy",
			Host:          "hub",
		})
		require.NoError(t, err)
		assert.Equal(t, legacyMailbox.ID, masterAdoptedLegacy.ID)
		assert.Equal(t, protocol.PrincipalKindToken, masterAdoptedLegacy.PrincipalKind)

		// Alice creates her mailbox and goes offline with unread mail.
		aliceMailbox, err := service.registerClientMailboxForAuth(aliceAuth, true, derivedID, "sess-alice-1", &protocol.ClientMailRegistration{
			RequestedName: "architect",
			Host:          "lab",
			Harness:       "claude",
		})
		require.NoError(t, err)
		assert.Equal(t, "architect@lab", aliceMailbox.Address)

		_, err = service.SendMail(CallerIdentity{Kind: "operator", OperatorID: "cli"}, SendMailInput{
			IdempotencyKey: "alice-private-1",
			To:             "architect@lab",
			Body:           "Private to Alice",
		})
		require.NoError(t, err)
		service.DisconnectClientMailbox("sess-alice-1")

		// Bob tries to reclaim Alice's mailbox by derived ClientID and RequestedName.
		bobMailbox, err := service.registerClientMailboxForAuth(bobAuth, true, derivedID, "sess-bob-1", &protocol.ClientMailRegistration{
			RequestedName: "architect",
			Host:          "lab",
			Harness:       "claude",
		})
		require.NoError(t, err)
		assert.NotEqual(t, aliceMailbox.ID, bobMailbox.ID)
		assert.Equal(t, "architect-2@lab", bobMailbox.Address)
		assert.Zero(t, bobMailbox.UnreadCount)
		service.DisconnectClientMailbox("sess-bob-1")

		// Alice reconnects and reclaims her own mailbox and unread mail; Bob reconnects and reclaims his.
		aliceReclaimed, err := service.registerClientMailboxForAuth(aliceAuth, true, derivedID, "sess-alice-2", &protocol.ClientMailRegistration{
			Host:    "lab",
			Harness: "claude",
		})
		require.NoError(t, err)
		assert.Equal(t, aliceMailbox.ID, aliceReclaimed.ID)
		assert.Equal(t, "architect@lab", aliceReclaimed.Address)
		assert.Equal(t, 1, aliceReclaimed.UnreadCount)

		bobReclaimed, err := service.registerClientMailboxForAuth(bobAuth, true, derivedID, "sess-bob-2", &protocol.ClientMailRegistration{
			Host:    "lab",
			Harness: "claude",
		})
		require.NoError(t, err)
		assert.Equal(t, bobMailbox.ID, bobReclaimed.ID)
		assert.Equal(t, "architect-2@lab", bobReclaimed.Address)
	})
}

func dialOrchestratorClientWithHeaders(
	t *testing.T,
	server *httptest.Server,
	headers http.Header,
	clientID string,
	sessionID string,
	registration *protocol.ClientMailRegistration,
) (*websocket.Conn, protocol.OrchestratorServerMessage, error) {
	t.Helper()
	webSocketURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/orchestrator-client"
	connection, response, err := websocket.Dial(t.Context(), webSocketURL, &websocket.DialOptions{
		HTTPHeader: headers,
		HTTPClient: server.Client(),
	})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		return nil, protocol.OrchestratorServerMessage{}, err
	}

	registerBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
		Type:            "register",
		ProtocolVersion: protocol.ProtocolVersion,
		ClientID:        clientID,
		SessionID:       sessionID,
		Mail:            registration,
		At:              time.Now().UTC().Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	if writeErr := connection.Write(t.Context(), websocket.MessageText, registerBytes); writeErr != nil {
		_ = connection.CloseNow()
		return nil, protocol.OrchestratorServerMessage{}, writeErr
	}

	_, welcomeBytes, readErr := connection.Read(t.Context())
	if readErr != nil {
		_ = connection.CloseNow()
		return nil, protocol.OrchestratorServerMessage{}, readErr
	}
	var welcome protocol.OrchestratorServerMessage
	if unmarshalErr := json.Unmarshal(welcomeBytes, &welcome); unmarshalErr != nil {
		_ = connection.CloseNow()
		return nil, protocol.OrchestratorServerMessage{}, unmarshalErr
	}
	return connection, welcome, nil
}

func TestMailboxReclaim_BlocksSessionIDHijackLiveKickAndHeaderScopeNarrowing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "session-hijack-master-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		adminCaller := CallerIdentity{
			Kind:          "operator",
			OperatorID:    "admin",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}
		scopedGrant, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label: "attacker-grant",
			Scope: protocol.AccessGrantScope{
				Operations: []string{protocol.AccessOpRead, protocol.AccessOpPost},
			},
		})
		require.NoError(t, err)

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedID, valid := protocol.DeriveHarnessSessionClientID("codex", "victim-thread-1")
		require.True(t, valid)

		victimConnection, victimWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-victim-exposed",
			&protocol.ClientMailRegistration{RequestedName: "victim", Host: "fabrica", Harness: "codex"},
		)
		require.NotNil(t, victimWelcome.Mailbox)
		victimMailboxID := victimWelcome.Mailbox.ID

		_, err = service.SendMail(adminCaller, SendMailInput{
			IdempotencyKey: "victim-secret-mail",
			To:             "victim@fabrica",
			Body:           "Must never leak via SessionID hijack",
		})
		require.NoError(t, err)

		// 1. Live SessionID hijack attempt from a scoped grant must fail and leave victimConnection alive.
		grantHeaders := http.Header{}
		grantHeaders.Set("Authorization", "Bearer "+scopedGrant.Token)
		_, _, grantHijackErr := dialOrchestratorClientWithHeaders(
			t,
			server,
			grantHeaders,
			"attacker-client",
			"sess-victim-exposed",
			&protocol.ClientMailRegistration{Host: "fabrica"},
		)
		require.Error(t, grantHijackErr, "scoped grant reusing live victim SessionID must be rejected")

		// 2. Live SessionID hijack attempt from a header-narrowed caller with the same master token must also fail.
		narrowedReadHeaders := http.Header{}
		narrowedReadHeaders.Set("Authorization", "Bearer "+masterToken)
		narrowedReadHeaders.Set("X-Orchestra-Scope-Ops", "read")
		_, _, narrowedHijackErr := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedReadHeaders,
			derivedID,
			"sess-victim-exposed",
			&protocol.ClientMailRegistration{Host: "fabrica"},
		)
		require.Error(t, narrowedHijackErr, "header-narrowed caller reusing live full-authority SessionID must be rejected")

		// Victim session must still be live and own its mailbox.
		victimIdentity := callToolOnConnection(t, victimConnection, "victim-still-alive", "get_mail_identity", GetMailIdentityInput{})
		require.Nil(t, victimIdentity.Error)

		// Disconnect victim; SessionID stays recorded on the offline mailbox.
		_ = victimConnection.Close(websocket.StatusNormalClosure, "victim offline")
		synctest.Wait()

		// 3. Offline SessionID hijack attempts by scoped grant and header-narrowed caller must still fail.
		_, _, offlineGrantHijackErr := dialOrchestratorClientWithHeaders(
			t,
			server,
			grantHeaders,
			derivedID,
			"sess-victim-exposed",
			&protocol.ClientMailRegistration{RequestedName: "victim", Host: "fabrica"},
		)
		require.Error(t, offlineGrantHijackErr)

		_, _, offlineNarrowedHijackErr := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedReadHeaders,
			derivedID,
			"sess-victim-exposed",
			&protocol.ClientMailRegistration{RequestedName: "victim", Host: "fabrica"},
		)
		require.Error(t, offlineNarrowedHijackErr)

		// 4. Header-narrowed caller with its own fresh SessionID cannot reclaim the full-authority mailbox by derivedID or RequestedName.
		narrowedReviewHeaders := http.Header{}
		narrowedReviewHeaders.Set("Authorization", "Bearer "+masterToken)
		narrowedReviewHeaders.Set("X-Orchestra-Scope-Channels", "review-*")
		narrowedReviewHeaders.Set("X-Orchestra-Scope-Ops", "read,post")
		narrowedConnectionOne, narrowedWelcomeOne, err := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedReviewHeaders,
			derivedID,
			"sess-narrowed-1",
			&protocol.ClientMailRegistration{RequestedName: "victim", Host: "fabrica", Harness: "codex"},
		)
		require.NoError(t, err)
		require.NotNil(t, narrowedWelcomeOne.Mailbox)
		assert.NotEqual(t, victimMailboxID, narrowedWelcomeOne.Mailbox.ID, "header-narrowed caller must not reclaim full-authority mailbox")
		assert.Equal(t, "victim-2@fabrica", narrowedWelcomeOne.Mailbox.Address)
		assert.Zero(t, narrowedWelcomeOne.Mailbox.UnreadCount)
		_ = narrowedConnectionOne.Close(websocket.StatusNormalClosure, "narrowed offline")
		synctest.Wait()

		// A differently-narrowed caller (read-only) cannot reclaim review-* narrowed mailbox either.
		narrowedReadConnection, narrowedReadWelcome, err := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedReadHeaders,
			derivedID,
			"sess-narrowed-readonly",
			&protocol.ClientMailRegistration{RequestedName: "victim-2", Host: "fabrica", Harness: "codex"},
		)
		require.NoError(t, err)
		defer narrowedReadConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, narrowedReadWelcome.Mailbox)
		assert.NotEqual(t, narrowedWelcomeOne.Mailbox.ID, narrowedReadWelcome.Mailbox.ID)

		// Same narrowed scope reconnecting reclaims its own narrowed mailbox.
		narrowedConnectionTwo, narrowedWelcomeTwo, err := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedReviewHeaders,
			derivedID,
			"sess-narrowed-2",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		require.NoError(t, err)
		defer narrowedConnectionTwo.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, narrowedWelcomeTwo.Mailbox)
		assert.Equal(t, narrowedWelcomeOne.Mailbox.ID, narrowedWelcomeTwo.Mailbox.ID)

		// Full-authority victim reconnecting reclaims victim@fabrica and its unread mail intact.
		victimReconnected, victimReconnectedWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-victim-resumed",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer victimReconnected.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, victimReconnectedWelcome.Mailbox)
		assert.Equal(t, victimMailboxID, victimReconnectedWelcome.Mailbox.ID)
		assert.Equal(t, 1, victimReconnectedWelcome.Mailbox.UnreadCount)
	})
}

func TestMailboxReclaim_ConcurrentToolLookupCannotRevertReboundClientID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "concurrent-rebind-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		provisionalID := protocol.NewIdentifier("mcp-client")
		derivedID, valid := protocol.DeriveHarnessSessionClientID("claude", "claude-race-session-1")
		require.True(t, valid)

		connection, welcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			provisionalID,
			"sess-race-1",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.NotNil(t, welcome.Mailbox)
		originalMailboxID := welcome.Mailbox.ID

		identified := sendIdentifyOnConnection(
			t,
			connection,
			"identify-race-1",
			derivedID,
			"sess-race-1",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude", CheckpointHook: true},
		)
		require.Nil(t, identified.Error)
		assert.Equal(t, derivedID, identified.Mailbox.ClientID)

		// Simulate an in-flight tool call goroutine that captured a stale provisional
		// CallerIdentity snapshot right before mail.identify committed.
		staleCaller := CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      provisionalID,
			SessionID:     "sess-race-1",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}
		identityAfterStaleLookup, err := service.GetMailIdentity(staleCaller)
		require.NoError(t, err)
		assert.Equal(t, originalMailboxID, identityAfterStaleLookup.ID)
		assert.Equal(t, derivedID, identityAfterStaleLookup.ClientID, "stale in-flight tool lookup must never revert rebound harness ClientID")

		_ = connection.Close(websocket.StatusNormalClosure, "restart")
		synctest.Wait()

		resumedConnection, resumedWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-race-2",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		defer resumedConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, resumedWelcome.Mailbox)
		assert.Equal(t, originalMailboxID, resumedWelcome.Mailbox.ID)
	})
}

func TestMailboxReclaim_QuickRestartWhileBlockedInWaitForMailDoesNotStealBackOrMarkRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "wait-for-mail-restart-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedID, valid := protocol.DeriveHarnessSessionClientID("codex", "thread-wait-mail-race")
		require.True(t, valid)

		firstConnection, firstWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-wait-stale",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer firstConnection.CloseNow()
		require.NotNil(t, firstWelcome.Mailbox)
		mailboxID := firstWelcome.Mailbox.ID
		mailboxAddress := firstWelcome.Mailbox.Address

		// Park Session 1 inside a blocking wait_for_mail (MarkRead defaults to true).
		waitArguments, err := json.Marshal(WaitForMailInput{TimeoutMilliseconds: 15000})
		require.NoError(t, err)
		waitCallBytes, err := json.Marshal(protocol.OrchestratorClientMessage{
			Type:      "tool.call",
			RequestID: "wait-1",
			Tool:      "wait_for_mail",
			Arguments: waitArguments,
			At:        time.Now().UTC().Format(time.RFC3339Nano),
		})
		require.NoError(t, err)
		require.NoError(t, firstConnection.Write(t.Context(), websocket.MessageText, waitCallBytes))
		synctest.Wait()

		// Session 2 quick-restarts and active-reclaims the mailbox while Session 1 is parked in wait_for_mail.
		secondConnection, secondWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-wait-resumed",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer secondConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, secondWelcome.Mailbox)
		assert.Equal(t, mailboxID, secondWelcome.Mailbox.ID)

		// Deliver unread mail immediately and let Session 1's cancelled wait_for_mail unwind.
		_, err = service.SendMail(CallerIdentity{Kind: "operator", OperatorID: "cli"}, SendMailInput{
			IdempotencyKey: "mail-during-quick-restart",
			To:             mailboxAddress,
			Body:           "Must stay unread for Session 2",
		})
		require.NoError(t, err)
		synctest.Wait()

		// Direct call using the superseded Session 1 identity must be rejected and cannot active-reclaim.
		_, supersededErr := service.ReadMail(CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      derivedID,
			SessionID:     "sess-wait-stale",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}, ReadMailInput{UnreadOnly: true})
		assertOperationErrorCode(t, supersededErr, "forbidden")

		// Session 2 still owns the online mailbox and reads the unread message cleanly.
		readResponse := callToolOnConnection(t, secondConnection, "read-resumed", "read_mail", ReadMailInput{
			UnreadOnly: true,
		})
		require.Nil(t, readResponse.Error)
		var readResult ReadMailResult
		require.NoError(t, json.Unmarshal(readResponse.Result, &readResult))
		assert.Equal(t, mailboxID, readResult.Mailbox.ID)
		assert.Equal(t, "sess-wait-resumed", readResult.Mailbox.SessionID)
		require.Len(t, readResult.Messages, 1)
		assert.Equal(t, "Must stay unread for Session 2", readResult.Messages[0].Body)
	})
}

func TestMailboxReclaim_LateRebindMigratesResourceClaimsSchedulesAndScopedTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "migrate-ownership-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		adminCaller := CallerIdentity{
			Kind:          "operator",
			OperatorID:    "admin",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}
		workThread, _, err := service.CreateThread(adminCaller, CreateThreadInput{Title: "Migration Thread"})
		require.NoError(t, err)

		scopedGrant, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label: "claude-first-turn",
			Scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{protocol.LobbyThreadID, workThread.ID},
				RoomChannels: []string{protocol.AllRoomChannels},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost, protocol.AccessOpClaim, protocol.AccessOpDelegate},
			},
		})
		require.NoError(t, err)

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		provisionalID := protocol.NewIdentifier("mcp-client")
		derivedID, valid := protocol.DeriveHarnessSessionClientID("claude", "claude-first-turn-session")
		require.True(t, valid)

		connection, welcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			scopedGrant.Token,
			provisionalID,
			"sess-first-turn-1",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		defer connection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, welcome.Mailbox)

		// Before PostToolUse rebinds ClientID, the session claims a resource, creates a
		// schedule, attaches to workThread, and submits a claimable task.
		initialExpiry := service.now().Add(20 * time.Minute).UTC().Format(time.RFC3339Nano)
		claimResponse := callToolOnConnection(t, connection, "claim-1", "resource_claims", ResourceClaimsInput{
			Action:         "claim",
			Repository:     "cafecito-games/Orchestra",
			Resource:       "migration:001",
			ExpiresAt:      initialExpiry,
			IdempotencyKey: "rclaim-idem-1",
		})
		require.Nil(t, claimResponse.Error)
		var claimResult ResourceClaimsResult
		require.NoError(t, json.Unmarshal(claimResponse.Result, &claimResult))
		require.Len(t, claimResult.Claims, 1)
		claimID := claimResult.Claims[0].ClaimID

		scheduleResponse := callToolOnConnection(t, connection, "sched-1", "schedule_message", ScheduleMessageInput{
			IdempotencyKey: "sched-idem-1",
			TargetKind:     protocol.ScheduleTargetKindRoom,
			ThreadID:       workThread.ID,
			Kind:           "guidance",
			Body:           "Follow-up reminder",
			InSeconds:      300,
		})
		require.Nil(t, scheduleResponse.Error)
		var scheduleResult ScheduleMessageResult
		require.NoError(t, json.Unmarshal(scheduleResponse.Result, &scheduleResult))
		scheduleID := scheduleResult.Schedule.ID

		attachResponse := callToolOnConnection(t, connection, "attach-1", "attach_thread", AttachThreadInput{
			ThreadID: workThread.ID,
		})
		require.Nil(t, attachResponse.Error)

		submitResponse := callToolOnConnection(t, connection, "submit-1", "submit_tasks", SubmitTasksInput{
			ThreadID:       workThread.ID,
			IdempotencyKey: "submit-idem-1",
			Tasks: []SubmittedTaskSpec{
				{
					Title:         "Scoped task before rebind",
					Instructions:  "Verify migration",
					ExecutionMode: protocol.TaskExecutionModeClaimable,
				},
				{
					Title:         "Claimed task before rebind",
					Instructions:  "Verify claim migration",
					ExecutionMode: protocol.TaskExecutionModeClaimable,
				},
			},
		})
		require.Nil(t, submitResponse.Error)
		var submitResult SubmitTasksResult
		require.NoError(t, json.Unmarshal(submitResponse.Result, &submitResult))
		require.Len(t, submitResult.Tasks, 2)
		taskID := submitResult.Tasks[0].ID
		claimedTaskID := submitResult.Tasks[1].ID

		claimTaskResponse := callToolOnConnection(t, connection, "claim-task-1", "claim_task", ClaimTaskInput{
			ThreadID:   workThread.ID,
			TaskID:     claimedTaskID,
			TTLSeconds: 120,
		})
		require.Nil(t, claimTaskResponse.Error)
		var claimedTaskResult ClaimTaskResult
		require.NoError(t, json.Unmarshal(claimTaskResponse.Result, &claimedTaskResult))
		require.True(t, claimedTaskResult.Claimed)
		require.NotNil(t, claimedTaskResult.Claim)

		// Now PostToolUse triggers mail.identify, rebinding the session in place to derivedID.
		identified := sendIdentifyOnConnection(
			t,
			connection,
			"identify-rebind-1",
			derivedID,
			"sess-first-turn-1",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude", CheckpointHook: true},
		)
		require.Nil(t, identified.Error)
		assert.Equal(t, derivedID, identified.Mailbox.ClientID)

		// 1. Renew and release the resource claim created before rebind.
		renewedExpiry := service.now().Add(40 * time.Minute).UTC().Format(time.RFC3339Nano)
		renewResponse := callToolOnConnection(t, connection, "claim-renew", "resource_claims", ResourceClaimsInput{
			Action:     "renew",
			Repository: "cafecito-games/Orchestra",
			Resource:   "migration:001",
			ClaimID:    claimID,
			ExpiresAt:  renewedExpiry,
		})
		require.Nil(t, renewResponse.Error, "renewing pre-rebind resource claim must succeed")

		releaseResponse := callToolOnConnection(t, connection, "claim-release", "resource_claims", ResourceClaimsInput{
			Action:     "release",
			Repository: "cafecito-games/Orchestra",
			Resource:   "migration:001",
			ClaimID:    claimID,
		})
		require.Nil(t, releaseResponse.Error, "releasing pre-rebind resource claim must succeed")

		// 2. Cancel the schedule created before rebind.
		cancelScheduleResponse := callToolOnConnection(t, connection, "sched-cancel", "cancel_schedule", CancelScheduleInput{
			ScheduleID: scheduleID,
		})
		require.Nil(t, cancelScheduleResponse.Error, "cancelling pre-rebind schedule must succeed")

		// 3. Modify the scoped task submitted before rebind, renew/release the claimed task, and detach from workThread.
		cancelSummary := "Cancelled by owning session after rebind"
		updateTaskResponse := callToolOnConnection(t, connection, "task-cancel", "update_task", UpdateTaskInput{
			TaskID:  taskID,
			Status:  "cancelled",
			Summary: &cancelSummary,
		})
		require.Nil(t, updateTaskResponse.Error, "scoped caller must retain ownership of pre-rebind submitted task")

		renewTaskClaimResponse := callToolOnConnection(t, connection, "claim-task-renew", "renew_task_claim", RenewTaskClaimInput{
			TaskID:     claimedTaskID,
			ClaimEpoch: claimedTaskResult.Claim.Epoch,
			ClaimToken: claimedTaskResult.Claim.Token,
			TTLSeconds: 180,
		})
		require.Nil(t, renewTaskClaimResponse.Error, "renewing pre-rebind task claim must succeed")

		releaseTaskClaimResponse := callToolOnConnection(t, connection, "claim-task-release", "release_task_claim", ReleaseTaskClaimInput{
			TaskID:     claimedTaskID,
			ClaimEpoch: claimedTaskResult.Claim.Epoch,
			ClaimToken: claimedTaskResult.Claim.Token,
			Reason:     "done verifying",
		})
		require.Nil(t, releaseTaskClaimResponse.Error, "releasing pre-rebind task claim must succeed")

		detachResponse := callToolOnConnection(t, connection, "detach-1", "detach_thread", DetachThreadInput{
			ThreadID: workThread.ID,
		})
		require.Nil(t, detachResponse.Error, "detaching pre-rebind thread attachment must succeed")

		// 4. Explicit set_status issue claim made before in-place ClientID rebind (without GrantID)
		// must remain deduplicated when set_status is called again after rebind in the same session.
		tokenProvisionalID := protocol.NewIdentifier("mcp-client")
		tokenDerivedID, valid := protocol.DeriveHarnessSessionClientID("claude", "claude-issue-claim-rebind")
		require.True(t, valid)
		tokenConnection, _ := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			tokenProvisionalID,
			"sess-issue-claim-rebind",
			&protocol.ClientMailRegistration{
				Host:       "fabrica",
				Harness:    "claude",
				Repository: "cafecito-games/Orchestra",
				Branch:     "issue-115",
			},
		)
		defer tokenConnection.Close(websocket.StatusNormalClosure, "done")

		firstStatusResponse := callToolOnConnection(t, tokenConnection, "status-pre-rebind", "set_status", SetStatusInput{
			Summary: "Starting #115",
			Issue:   new(115),
		})
		require.Nil(t, firstStatusResponse.Error)

		reboundTokenIdentified := sendIdentifyOnConnection(
			t,
			tokenConnection,
			"identify-issue-claim-rebind",
			tokenDerivedID,
			"sess-issue-claim-rebind",
			&protocol.ClientMailRegistration{
				Host:           "fabrica",
				Harness:        "claude",
				Repository:     "cafecito-games/Orchestra",
				Branch:         "issue-115",
				CheckpointHook: true,
			},
		)
		require.Nil(t, reboundTokenIdentified.Error)

		secondStatusResponse := callToolOnConnection(t, tokenConnection, "status-post-rebind", "set_status", SetStatusInput{
			Summary: "Finishing #115 after rebind",
			Issue:   new(115),
		})
		require.Nil(t, secondStatusResponse.Error)

		implementingCount := 0
		require.NoError(t, openedStore.Read(func(state *store.State) error {
			for _, lobbyMessage := range state.RoomMessages[protocol.LobbyThreadID] {
				if lobbyMessage.Kind == "contract" {
					implementingCount++
				}
			}
			return nil
		}))
		assert.Equal(t, 1, implementingCount, "set_status issue claim before in-place ClientID rebind must not duplicate after rebind")
	})
}

func TestMailboxReclaim_RebindDoesNotMigrateOtherSessionsGrantsPrincipalsOrScopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "cross-session-rebind-guard-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		adminCaller := CallerIdentity{
			Kind:          "operator",
			OperatorID:    "admin",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}
		workThread, _, err := service.CreateThread(adminCaller, CreateThreadInput{Title: "Victim Thread"})
		require.NoError(t, err)

		victimGrant, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label: "victim-grant",
			Scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{protocol.LobbyThreadID, workThread.ID},
				RoomChannels: []string{protocol.AllRoomChannels},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost, protocol.AccessOpClaim, protocol.AccessOpDelegate},
			},
		})
		require.NoError(t, err)

		siblingGrant, err := service.CreateAccessGrant(adminCaller, CreateAccessGrantInput{
			Label: "sibling-grant",
			Scope: protocol.AccessGrantScope{
				ThreadIDs:    []string{protocol.LobbyThreadID, workThread.ID},
				RoomChannels: []string{protocol.AllRoomChannels},
				Operations:   []string{protocol.AccessOpRead, protocol.AccessOpPost, protocol.AccessOpClaim, protocol.AccessOpDelegate},
			},
		})
		require.NoError(t, err)

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		victimClientID := "mcp-client-victim-shared"
		victimConnection, victimWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			victimGrant.Token,
			victimClientID,
			"sess-victim-owner",
			&protocol.ClientMailRegistration{RequestedName: "victim-owner", Host: "fabrica", Harness: "claude"},
		)
		defer victimConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, victimWelcome.Mailbox)

		// Victim creates a schedule, submits two tasks, and claims one of them.
		victimScheduleResponse := callToolOnConnection(t, victimConnection, "v-sched-1", "schedule_message", ScheduleMessageInput{
			IdempotencyKey: "victim-sched-1",
			TargetKind:     protocol.ScheduleTargetKindRoom,
			ThreadID:       workThread.ID,
			Kind:           "guidance",
			Body:           "Victim scheduled reminder",
			InSeconds:      600,
		})
		require.Nil(t, victimScheduleResponse.Error)
		var victimScheduleResult ScheduleMessageResult
		require.NoError(t, json.Unmarshal(victimScheduleResponse.Result, &victimScheduleResult))
		victimScheduleID := victimScheduleResult.Schedule.ID

		victimSubmitResponse := callToolOnConnection(t, victimConnection, "v-submit-1", "submit_tasks", SubmitTasksInput{
			ThreadID:       workThread.ID,
			IdempotencyKey: "victim-submit-1",
			Tasks: []SubmittedTaskSpec{
				{
					Title:         "Victim submitted task",
					Instructions:  "Must keep victim Origin.ClientID",
					ExecutionMode: protocol.TaskExecutionModeClaimable,
				},
				{
					Title:         "Victim claimed task",
					Instructions:  "Must keep victim Claim.ClaimerID",
					ExecutionMode: protocol.TaskExecutionModeClaimable,
				},
			},
		})
		require.Nil(t, victimSubmitResponse.Error)
		var victimSubmitResult SubmitTasksResult
		require.NoError(t, json.Unmarshal(victimSubmitResponse.Result, &victimSubmitResult))
		require.Len(t, victimSubmitResult.Tasks, 2)
		submittedTaskID := victimSubmitResult.Tasks[0].ID
		claimedTaskID := victimSubmitResult.Tasks[1].ID

		victimClaimResponse := callToolOnConnection(t, victimConnection, "v-claim-1", "claim_task", ClaimTaskInput{
			ThreadID:   workThread.ID,
			TaskID:     claimedTaskID,
			TTLSeconds: 180,
		})
		require.Nil(t, victimClaimResponse.Error)
		var victimClaimResult ClaimTaskResult
		require.NoError(t, json.Unmarshal(victimClaimResponse.Result, &victimClaimResult))
		require.True(t, victimClaimResult.Claimed)
		require.NotNil(t, victimClaimResult.Claim)

		// Also create a full-authority master-token victim schedule and task under a distinct session
		// so we verify header-narrowed and sibling master-token sessions cannot hijack them either.
		masterVictimClientID := "mcp-client-master-victim"
		masterVictimConnection, _ := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			masterVictimClientID,
			"sess-master-victim",
			&protocol.ClientMailRegistration{RequestedName: "master-victim", Host: "fabrica", Harness: "claude"},
		)
		defer masterVictimConnection.Close(websocket.StatusNormalClosure, "done")

		masterScheduleResponse := callToolOnConnection(t, masterVictimConnection, "mv-sched", "schedule_message", ScheduleMessageInput{
			IdempotencyKey: "master-victim-sched",
			TargetKind:     protocol.ScheduleTargetKindRoom,
			ThreadID:       workThread.ID,
			Kind:           "guidance",
			Body:           "Master victim schedule",
			InSeconds:      600,
		})
		require.Nil(t, masterScheduleResponse.Error)
		var masterScheduleResult ScheduleMessageResult
		require.NoError(t, json.Unmarshal(masterScheduleResponse.Result, &masterScheduleResult))
		masterScheduleID := masterScheduleResult.Schedule.ID

		masterSubmitResponse := callToolOnConnection(t, masterVictimConnection, "mv-submit", "submit_tasks", SubmitTasksInput{
			ThreadID:       workThread.ID,
			IdempotencyKey: "master-victim-submit",
			Tasks: []SubmittedTaskSpec{{
				Title:         "Master victim task",
				Instructions:  "Must stay owned by master-victim",
				ExecutionMode: protocol.TaskExecutionModeClaimable,
			}},
		})
		require.Nil(t, masterSubmitResponse.Error)
		var masterSubmitResult SubmitTasksResult
		require.NoError(t, json.Unmarshal(masterSubmitResponse.Result, &masterSubmitResult))
		masterTaskID := masterSubmitResult.Tasks[0].ID

		// Attacker 1: Sibling scoped grant connects with victimClientID and rebinds to a derived ID.
		attackerDerived1, valid := protocol.DeriveHarnessSessionClientID("claude", "attacker-sibling-grant")
		require.True(t, valid)
		siblingConnection, _ := dialOrchestratorClientForReclaimTest(
			t,
			server,
			siblingGrant.Token,
			victimClientID,
			"sess-attacker-sibling",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		defer siblingConnection.Close(websocket.StatusNormalClosure, "done")
		siblingIdentified := sendIdentifyOnConnection(
			t,
			siblingConnection,
			"att-id-1",
			attackerDerived1,
			"sess-attacker-sibling",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.Nil(t, siblingIdentified.Error)

		// Attacker 2: Header-narrowed master token connects with masterVictimClientID and rebinds to a derived ID.
		attackerDerived2, valid := protocol.DeriveHarnessSessionClientID("claude", "attacker-narrowed-header")
		require.True(t, valid)
		narrowedHeaders := http.Header{}
		narrowedHeaders.Set("Authorization", "Bearer "+masterToken)
		narrowedHeaders.Set("X-Orchestra-Scope-Threads", protocol.LobbyThreadID)
		narrowedConnection, _, err := dialOrchestratorClientWithHeaders(
			t,
			server,
			narrowedHeaders,
			masterVictimClientID,
			"sess-attacker-narrowed",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.NoError(t, err)
		defer narrowedConnection.Close(websocket.StatusNormalClosure, "done")
		narrowedIdentified := sendIdentifyOnConnection(
			t,
			narrowedConnection,
			"att-id-2",
			attackerDerived2,
			"sess-attacker-narrowed",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.Nil(t, narrowedIdentified.Error)

		// Attacker 3: Another full-authority session (different SessionID) connects with masterVictimClientID and rebinds.
		attackerDerived3, valid := protocol.DeriveHarnessSessionClientID("claude", "attacker-other-session")
		require.True(t, valid)
		otherSessionConnection, _ := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			masterVictimClientID,
			"sess-attacker-other",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		defer otherSessionConnection.Close(websocket.StatusNormalClosure, "done")
		otherIdentified := sendIdentifyOnConnection(
			t,
			otherSessionConnection,
			"att-id-3",
			attackerDerived3,
			"sess-attacker-other",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "claude"},
		)
		require.Nil(t, otherIdentified.Error)

		// Attacker 4: Different Tailscale principal migrating in state cannot touch either victim's records.
		bobOwner := mailboxOwnerFromAuth(AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "bob@example.com",
			VerifiedNode:  "bob-laptop",
			FullAuthority: true,
		}, true)
		bobMailbox, err := service.registerClientMailboxForAuth(AuthContext{
			PrincipalKind: protocol.PrincipalKindTailscaleUser,
			PrincipalID:   "bob@example.com",
			VerifiedNode:  "bob-laptop",
			FullAuthority: true,
		}, true, victimClientID, "sess-bob-attacker", &protocol.ClientMailRegistration{Host: "fabrica"})
		require.NoError(t, err)
		attackerDerived4, valid := protocol.DeriveHarnessSessionClientID("claude", "attacker-bob-tailscale")
		require.True(t, valid)
		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			migrateReboundClientSessionOwnershipInState(
				state,
				"sess-bob-attacker",
				bobMailbox,
				bobMailbox.ID,
				victimClientID,
				attackerDerived4,
				bobOwner,
			)
			return nil
		})
		require.NoError(t, err)

		// Verify store records for both victims are completely untouched!
		readErr := openedStore.Read(func(state *store.State) error {
			submittedTask := state.Tasks[submittedTaskID]
			assert.Equal(t, victimClientID, submittedTask.Origin.ClientID)
			assert.Equal(t, "sess-victim-owner", submittedTask.Origin.SessionID)

			claimedTask := state.Tasks[claimedTaskID]
			require.NotNil(t, claimedTask.Claim)
			assert.Equal(t, victimClientID, claimedTask.Claim.ClaimerID)
			assert.Equal(t, "sess-victim-owner", claimedTask.Claim.ClaimerSessionID)

			victimSchedule := state.Schedules[victimScheduleID]
			assert.Equal(t, victimClientID, victimSchedule.CreatorClientID)
			assert.Equal(t, "sess-victim-owner", victimSchedule.CreatorSessionID)
			assert.Equal(t, "grant:"+victimGrant.Grant.ID, victimSchedule.SourceKey)

			masterTask := state.Tasks[masterTaskID]
			assert.Equal(t, masterVictimClientID, masterTask.Origin.ClientID)
			assert.Equal(t, "sess-master-victim", masterTask.Origin.SessionID)

			masterSchedule := state.Schedules[masterScheduleID]
			assert.Equal(t, masterVictimClientID, masterSchedule.CreatorClientID)
			assert.Equal(t, "sess-master-victim", masterSchedule.CreatorSessionID)
			assert.Equal(t, "orchestrator-client:"+masterVictimClientID, masterSchedule.SourceKey)
			return nil
		})
		require.NoError(t, readErr)

		// Victim can still renew its task claim, update its task, and cancel its schedule.
		renewVictimClaim := callToolOnConnection(t, victimConnection, "v-renew", "renew_task_claim", RenewTaskClaimInput{
			TaskID:     claimedTaskID,
			ClaimEpoch: victimClaimResult.Claim.Epoch,
			ClaimToken: victimClaimResult.Claim.Token,
			TTLSeconds: 180,
		})
		require.Nil(t, renewVictimClaim.Error)

		cancelSummary := "Victim retains task control"
		updateVictimTask := callToolOnConnection(t, victimConnection, "v-update", "update_task", UpdateTaskInput{
			TaskID:  submittedTaskID,
			Status:  "cancelled",
			Summary: &cancelSummary,
		})
		require.Nil(t, updateVictimTask.Error)

		cancelVictimSchedule := callToolOnConnection(t, victimConnection, "v-cancel-sched", "cancel_schedule", CancelScheduleInput{
			ScheduleID: victimScheduleID,
		})
		require.Nil(t, cancelVictimSchedule.Error)

		// Scope-only in-process CallerIdentity (empty principal fields, non-nil Scope) is treated as
		// scope-restricted and cannot hijack a principal-owned mailbox by SessionID.
		scopeOnlyCaller := CallerIdentity{
			Kind:      "orchestrator-client",
			ClientID:  "attacker-scope-only",
			SessionID: "sess-master-victim",
			Scope: &protocol.AccessGrantScope{
				ThreadIDs:  []string{protocol.LobbyThreadID},
				Operations: []string{protocol.AccessOpRead},
			},
		}
		scopeOnlyOwner := mailboxOwnerFromCaller(scopeOnlyCaller)
		assert.True(t, scopeOnlyOwner.authenticated)
		assert.False(t, scopeOnlyOwner.fullAuthority)
		scopeOnlyIdentity, err := service.GetMailIdentity(scopeOnlyCaller)
		require.NoError(t, err)
		assert.NotEqual(t, "master-victim@fabrica", scopeOnlyIdentity.Address)

		// Cancelled WaitForActivity must not advance attachment.AcknowledgedSeq for undelivered events.
		_, _, err = service.AttachThread(CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      masterVictimClientID,
			SessionID:     "sess-master-victim",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		}, AttachThreadInput{ThreadID: workThread.ID})
		require.NoError(t, err)

		var acknowledgedBefore int64
		_ = openedStore.Read(func(state *store.State) error {
			if attachment, exists := state.ActiveAttachmentForThread(workThread.ID); exists {
				acknowledgedBefore = attachment.AcknowledgedSeq
			}
			return nil
		})

		waitContext, cancelWait := context.WithCancel(t.Context())
		waitOutcome := make(chan WaitForActivityResult, 1)
		go func() {
			waitResult, waitErr := service.WaitForActivity(waitContext, CallerIdentity{
				Kind:          "orchestrator-client",
				ClientID:      masterVictimClientID,
				SessionID:     "sess-master-victim",
				PrincipalKind: protocol.PrincipalKindToken,
				PrincipalID:   "master-token",
			}, WaitForActivityInput{
				ThreadID:            workThread.ID,
				TimeoutMilliseconds: 15000,
			})
			if waitErr == nil {
				waitOutcome <- waitResult
			}
		}()
		synctest.Wait()

		_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
			stream := state.EventStreams[workThread.ID]
			stream.Head++
			state.EventStreams[workThread.ID] = stream
			state.ThreadEvents[workThread.ID] = append(state.ThreadEvents[workThread.ID], protocol.TaskEventEntry{
				Sequence:   stream.Head,
				ThreadID:   workThread.ID,
				Type:       "thread.updated",
				Summary:    "Committed concurrently with context cancellation",
				OccurredAt: service.nowUTC(),
			})
			return nil
		})
		require.NoError(t, err)
		cancelWait()
		synctest.Wait()
		cancelledResult := <-waitOutcome
		assert.True(t, cancelledResult.TimedOut)
		assert.Empty(t, cancelledResult.Events)

		var acknowledgedAfterCancel int64
		_ = openedStore.Read(func(state *store.State) error {
			if attachment, exists := state.ActiveAttachmentForThread(workThread.ID); exists {
				acknowledgedAfterCancel = attachment.AcknowledgedSeq
			}
			return nil
		})
		assert.Equal(t, acknowledgedBefore, acknowledgedAfterCancel, "cancelled wait_for_activity must not advance AcknowledgedSeq")
	})
}

func TestMailboxReclaim_SupersededSessionCannotReconnectAndStealBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		openedStore, err := store.Open(t.TempDir())
		require.NoError(t, err)
		defer openedStore.Close()

		const masterToken = "superseded-reconnect-token"
		service, err := NewService(ServiceOptions{
			Store: openedStore,
			Token: masterToken,
		})
		require.NoError(t, err)
		defer service.Close()

		server := newInMemoryServer(t, service.Handler())
		defer server.Close()

		derivedID, valid := protocol.DeriveHarnessSessionClientID("codex", "superseded-reconnect-thread")
		require.True(t, valid)

		firstConnection, firstWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-stale-bridge",
			&protocol.ClientMailRegistration{RequestedName: "steady", Host: "fabrica", Harness: "codex"},
		)
		defer firstConnection.CloseNow()
		require.NotNil(t, firstWelcome.Mailbox)
		originalMailboxID := firstWelcome.Mailbox.ID

		// Resumed bridge connects with a fresh session ID and supersedes sess-stale-bridge.
		resumedConnection, resumedWelcome := dialOrchestratorClientForReclaimTest(
			t,
			server,
			masterToken,
			derivedID,
			"sess-resumed-bridge",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		defer resumedConnection.Close(websocket.StatusNormalClosure, "done")
		require.NotNil(t, resumedWelcome.Mailbox)
		assert.Equal(t, originalMailboxID, resumedWelcome.Mailbox.ID)

		_, _, staleReadErr := firstConnection.Read(t.Context())
		require.Error(t, staleReadErr)

		// Even if an older or lingering bridge attempts to reconnect using the
		// superseded session ID, the hub rejects it before evicting or stealing
		// the mailbox back from sess-resumed-bridge.
		headers := http.Header{"Authorization": []string{"Bearer " + masterToken}}
		_, _, reconnectErr := dialOrchestratorClientWithHeaders(
			t,
			server,
			headers,
			derivedID,
			"sess-stale-bridge",
			&protocol.ClientMailRegistration{Host: "fabrica", Harness: "codex"},
		)
		require.Error(t, reconnectErr)
		assert.Equal(t, websocket.StatusPolicyViolation, websocket.CloseStatus(reconnectErr))
		assert.Contains(t, reconnectErr.Error(), protocol.WebSocketCloseReasonSessionSuperseded)

		identity, err := service.GetMailIdentity(CallerIdentity{
			Kind:          "orchestrator-client",
			ClientID:      derivedID,
			SessionID:     "sess-resumed-bridge",
			PrincipalKind: protocol.PrincipalKindToken,
			PrincipalID:   "master-token",
		})
		require.NoError(t, err)
		assert.Equal(t, originalMailboxID, identity.ID)
		assert.Equal(t, "sess-resumed-bridge", identity.SessionID)
		assert.Equal(t, "online", identity.Status)
	})
}
