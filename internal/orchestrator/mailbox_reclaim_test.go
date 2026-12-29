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
