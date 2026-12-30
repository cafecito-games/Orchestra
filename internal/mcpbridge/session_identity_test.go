package mcpbridge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func startSessionIdentityTestHub(t *testing.T) (*orchestrator.Service, *httptest.Server) {
	t.Helper()
	openedStore, err := store.Open(filepath.Join(t.TempDir(), "state"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = openedStore.Close() })

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: "identity-secret",
	})
	require.NoError(t, err)
	t.Cleanup(service.Close)

	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)
	return service, server
}

func parseProvisionalTestConfiguration(t *testing.T, serverURL string, workspaceDirectory string, extraArguments ...string) Configuration {
	t.Helper()
	arguments := append([]string{
		"--config", "none",
		"--connection-file", "none",
		"--endpoint", serverURL,
		"--token", "identity-secret",
	}, extraArguments...)
	configuration, err := ParseConfiguration(arguments, func(string) (string, bool) { return "", false })
	require.NoError(t, err)
	configuration.Workspace = workspaceDirectory
	configuration.AntigravityHookDir = "none"
	configuration.ClaudeBridgeDir = filepath.Join(t.TempDir(), "claude-bridges")
	return configuration
}

func callMailIdentityWithMeta(t *testing.T, harness *bridgeHarness, meta map[string]any) protocol.AgentMailbox {
	t.Helper()
	parameters := map[string]any{
		"name":      "get_mail_identity",
		"arguments": map[string]any{},
	}
	if meta != nil {
		parameters["_meta"] = meta
	}
	response := harness.callRPC(t, "tools/call", parameters)
	require.Nil(t, response["error"])
	result := response["result"].(map[string]any)
	require.NotEqual(t, true, result["isError"], "get_mail_identity returned tool error: %v", result["content"])
	structured := result["structuredContent"].(map[string]any)
	mailboxBytes, err := json.Marshal(structured["mailbox"])
	require.NoError(t, err)
	var mailbox protocol.AgentMailbox
	require.NoError(t, json.Unmarshal(mailboxBytes, &mailbox))
	return mailbox
}

func TestSessionIdentity_ExplicitClientIDPrecedence(t *testing.T) {
	defaultConfiguration, err := ParseConfiguration(
		[]string{"--config", "none", "--connection-file", "none"},
		func(string) (string, bool) { return "", false },
	)
	require.NoError(t, err)
	assert.True(t, defaultConfiguration.ClientIDProvisional)

	flagConfiguration, err := ParseConfiguration(
		[]string{"--config", "none", "--connection-file", "none", "--client-id", "explicit-from-flag"},
		func(string) (string, bool) { return "", false },
	)
	require.NoError(t, err)
	assert.False(t, flagConfiguration.ClientIDProvisional)
	assert.Equal(t, "explicit-from-flag", flagConfiguration.ClientID)

	environmentConfiguration, err := ParseConfiguration(
		[]string{"--config", "none", "--connection-file", "none"},
		func(key string) (string, bool) {
			if key == "ORCHESTRA_CLIENT_ID" {
				return "explicit-from-env", true
			}
			return "", false
		},
	)
	require.NoError(t, err)
	assert.False(t, environmentConfiguration.ClientIDProvisional)
	assert.Equal(t, "explicit-from-env", environmentConfiguration.ClientID)

	configurationPath := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configurationPath, []byte("[profiles.default.mcp]\nclient_id = \"explicit-from-profile\"\n"), 0o600))
	profileConfiguration, err := ParseConfiguration(
		[]string{"--config", configurationPath, "--connection-file", "none"},
		func(string) (string, bool) { return "", false },
	)
	require.NoError(t, err)
	assert.False(t, profileConfiguration.ClientIDProvisional)
	assert.Equal(t, "explicit-from-profile", profileConfiguration.ClientID)

	_, server := startSessionIdentityTestHub(t)
	explicitBridge := startBridgeHarness(t, Configuration{
		Endpoint:            server.URL,
		Token:               "identity-secret",
		ClientID:            flagConfiguration.ClientID,
		ClientIDProvisional: flagConfiguration.ClientIDProvisional,
		Workspace:           t.TempDir(),
		AntigravityHookDir:  "none",
	}, nil)
	explicitBridge.initialize(t, codexClientName)
	mailbox := callMailIdentityWithMeta(t, explicitBridge, map[string]any{"threadId": "codex-thread-should-not-override"})
	assert.Equal(t, "explicit-from-flag", mailbox.ClientID)
}

func TestSessionIdentity_CodexResumeQuickRestartSubagentForkAndConcurrency(t *testing.T) {
	service, server := startSessionIdentityTestHub(t)
	sharedWorkspace := t.TempDir()

	// Session A starts in sharedWorkspace with no explicit client ID.
	configurationA1 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	sessionA1 := startBridgeHarness(t, configurationA1, nil)
	sessionA1.initialize(t, codexClientName)

	mailboxA1 := callMailIdentityWithMeta(t, sessionA1, map[string]any{"threadId": "thread-codex-alpha"})
	originalPoolAddress := mailboxA1.Address
	assert.True(t, protocol.IsHarnessSessionClientID(mailboxA1.ClientID))
	assert.NotContains(t, mailboxA1.ClientID, "thread-codex-alpha")

	renameResponse := sessionA1.callRPC(t, "tools/call", map[string]any{
		"name":      "set_mail_identity",
		"arguments": map[string]any{"name": "codex-lead"},
		"_meta":     map[string]any{"threadId": "thread-codex-alpha"},
	})
	require.Nil(t, renameResponse["error"])

	// Concurrent Session B in the exact same workspace keeps a separate mailbox.
	configurationB := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	sessionB := startBridgeHarness(t, configurationB, nil)
	sessionB.initialize(t, codexClientName)
	mailboxB := callMailIdentityWithMeta(t, sessionB, map[string]any{"threadId": "thread-codex-beta"})
	assert.NotEqual(t, mailboxA1.ID, mailboxB.ID)
	assert.NotEqual(t, "codex-lead", mailboxB.Handle)

	// Subagent of Session A (sessionId == parent, _meta.threadId == child) must stay
	// off the hub on checkpoint and must not take over Session A even if it calls a tool.
	configurationSubagent := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	subagent := startBridgeHarness(t, configurationSubagent, nil)
	subagent.initialize(t, codexClientName)
	subagentHint := subagent.callCheckpoint(
		t,
		map[string]any{"client": "codex", "event": "PostToolUse", "sessionId": "thread-codex-alpha"},
		map[string]any{"threadId": "thread-codex-subagent"},
	)
	assert.Empty(t, subagentHint)
	assert.False(t, subagent.bridge.isConnected())
	subagentMailbox := callMailIdentityWithMeta(t, subagent, map[string]any{"threadId": "thread-codex-subagent"})
	assert.NotEqual(t, mailboxA1.ID, subagentMailbox.ID)

	// Forked session gets a distinct threadId and therefore a separate mailbox.
	configurationFork := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	forkSession := startBridgeHarness(t, configurationFork, nil)
	forkSession.initialize(t, codexClientName)
	forkMailbox := callMailIdentityWithMeta(t, forkSession, map[string]any{"threadId": "thread-codex-fork"})
	assert.NotEqual(t, mailboxA1.ID, forkMailbox.ID)

	// Deliver unread mail to Session A's original pool alias, then perform a QUICK
	// restart of Session A while sessionA1 is still connected and online.
	_, err := service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "cli"}, orchestrator.SendMailInput{
		IdempotencyKey: "codex-resume-mail-1",
		To:             originalPoolAddress,
		Body:           "Survives quick restart and offline resume",
	})
	require.NoError(t, err)

	configurationA2 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	sessionA2 := startBridgeHarness(t, configurationA2, nil)
	sessionA2.initialize(t, codexClientName)
	mailboxA2 := callMailIdentityWithMeta(t, sessionA2, map[string]any{"threadId": "thread-codex-alpha"})
	assert.Equal(t, mailboxA1.ID, mailboxA2.ID, "quick restart must reclaim Session A's mailbox while old bridge is still closing")
	assert.Equal(t, "codex-lead", mailboxA2.Handle)
	assert.Contains(t, mailboxA2.Aliases, originalPoolAddress)
	assert.Equal(t, 1, mailboxA2.UnreadCount)

	// Old bridge sessionA1 is still open: it must detect it was superseded, stay
	// permanently disconnected past the 100ms reconnect delay, and never steal
	// mailboxA1 back from sessionA2.
	require.Eventually(t, func() bool {
		return sessionA1.bridge.sessionSuperseded.Load() && !sessionA1.bridge.isConnected()
	}, 5*time.Second, 10*time.Millisecond)
	supersededResponse := sessionA1.callRPC(t, "tools/call", map[string]any{
		"name":      "get_mail_identity",
		"arguments": map[string]any{},
		"_meta":     map[string]any{"threadId": "thread-codex-alpha"},
	})
	require.Nil(t, supersededResponse["error"])
	assert.Equal(t, true, supersededResponse["result"].(map[string]any)["isError"])
	mailboxA2Followup := callMailIdentityWithMeta(t, sessionA2, map[string]any{"threadId": "thread-codex-alpha"})
	assert.Equal(t, mailboxA1.ID, mailboxA2Followup.ID)

	_ = sessionA1.stdinWriter.Close()
	_ = sessionA2.stdinWriter.Close()
	require.Eventually(t, func() bool {
		listed, listErr := service.ListMailboxes(orchestrator.ListMailboxesInput{})
		if listErr != nil {
			return false
		}
		for _, candidate := range listed.Mailboxes {
			if candidate.ID == mailboxA1.ID {
				return candidate.Status == "offline"
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	// Offline resume via PostToolUse checkpoint hook (after initial provisional connect!)
	// reclaims the mailbox, retires the provisional mailbox, and surfaces the unread mail hint.
	configurationA3 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	sessionA3 := startBridgeHarness(t, configurationA3, func(bridge *Bridge) {
		bridge.codexConnectDelay = 10 * time.Millisecond
	})
	sessionA3.initialize(t, codexClientName)
	require.Eventually(t, func() bool {
		return sessionA3.bridge.isConnected() && sessionA3.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	resumedHint := sessionA3.callCheckpoint(
		t,
		map[string]any{"client": "codex", "event": "PostToolUse", "sessionId": "thread-codex-alpha"},
		map[string]any{"threadId": "thread-codex-alpha"},
	)
	assert.Contains(t, resumedHint, "Unread mail: 1.")
	reclaimedA3 := sessionA3.bridge.Mailbox()
	require.NotNil(t, reclaimedA3)
	assert.Equal(t, mailboxA1.ID, reclaimedA3.ID)
	assert.Equal(t, "codex-lead", reclaimedA3.Handle)
}

func TestSessionIdentity_AntigravityResumeViaHookAndToolMetaAndSubagentIsolation(t *testing.T) {
	service, server := startSessionIdentityTestHub(t)
	sharedWorkspace := t.TempDir()
	hookRegistry := filepath.Join(t.TempDir(), "agy-hooks")

	// Session 1 connects immediately on initialize, then learns root conversation ID via PreInvocation hook.
	hostPID1 := 41001
	configuration1 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	configuration1.AntigravityHookDir = hookRegistry
	configuration1.ProcessID = hostPID1
	configuration1.BridgePID = 81001
	antigravity1 := startBridgeHarness(t, configuration1, nil)
	antigravity1.initialize(t, "antigravity-client")

	require.Eventually(t, func() bool {
		return antigravity1.bridge.isConnected() && antigravity1.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	originalMailbox := antigravity1.bridge.Mailbox()
	record1, hasRecord1 := antigravity1.bridge.AntigravityHookRecord()
	require.True(t, hasRecord1)

	statusCode, hookResponse := postAntigravityCheckpoint(t, record1, AntigravityHookRequest{
		HostPID:            hostPID1,
		ConversationID:     "conv-agy-root-1",
		RootConversationID: "conv-agy-root-1",
		Event:              "PreInvocation",
		InvocationNum:      0,
	})
	require.Equal(t, http.StatusOK, statusCode)
	assert.Empty(t, hookResponse.Hint)
	require.Eventually(t, func() bool {
		current := antigravity1.bridge.Mailbox()
		return current != nil && protocol.IsHarnessSessionClientID(current.ClientID)
	}, 5*time.Second, 20*time.Millisecond)

	// Send unread mail and stop Session 1.
	_, err := service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "cli"}, orchestrator.SendMailInput{
		IdempotencyKey: "agy-resume-mail-1",
		To:             originalMailbox.Address,
		Body:           "Waiting for Antigravity resume",
	})
	require.NoError(t, err)
	_ = antigravity1.stdinWriter.Close()

	// Resumed Session 2 starts a fresh bridge (new provisional mailbox), rejects subagent
	// hook and subagent tool _meta, then reclaims via PreInvocation hook and surfaces unread hint.
	hostPID2 := 41002
	configuration2 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	configuration2.AntigravityHookDir = hookRegistry
	configuration2.ProcessID = hostPID2
	configuration2.BridgePID = 81002
	antigravity2 := startBridgeHarness(t, configuration2, nil)
	antigravity2.initialize(t, "antigravity-client")
	require.Eventually(t, func() bool {
		return antigravity2.bridge.isConnected() && antigravity2.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	provisionalID2 := antigravity2.bridge.Mailbox().ID
	require.NotEqual(t, originalMailbox.ID, provisionalID2)
	record2, hasRecord2 := antigravity2.bridge.AntigravityHookRecord()
	require.True(t, hasRecord2)

	// Subagent tool call on its own separate bridge must NOT claim parent's root conversation mailbox.
	configurationSubagent := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	antigravitySubagent := startBridgeHarness(t, configurationSubagent, nil)
	antigravitySubagent.initialize(t, "antigravity-client")
	subagentMailbox := callMailIdentityWithMeta(t, antigravitySubagent, map[string]any{
		"antigravity.google/conversation_id":        "conv-agy-sub-1",
		"antigravity.google/parent_conversation_id": "conv-agy-root-1",
		"antigravity.google/root_conversation_id":   "conv-agy-root-1",
	})
	assert.NotEqual(t, originalMailbox.ID, subagentMailbox.ID)
	assert.False(t, protocol.IsHarnessSessionClientID(subagentMailbox.ClientID))

	// Main agent PreInvocation on resumed antigravity2 reclaims originalMailbox and surfaces unread hint!
	statusCode, resumedHookResponse := postAntigravityCheckpoint(t, record2, AntigravityHookRequest{
		HostPID:            hostPID2,
		ConversationID:     "conv-agy-root-1",
		RootConversationID: "conv-agy-root-1",
		Event:              "PreInvocation",
		InvocationNum:      1,
	})
	require.Equal(t, http.StatusOK, statusCode)
	assert.Contains(t, resumedHookResponse.Hint, "Unread mail: 1.")
	assert.Equal(t, originalMailbox.ID, antigravity2.bridge.Mailbox().ID)
	assert.Equal(t, originalMailbox.Address, antigravity2.bridge.Mailbox().Address)
	_ = antigravity2.stdinWriter.Close()

	// Also verify Antigravity resume WITHOUT checkpoint hooks, via ordinary tool call _meta.
	configuration3 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	antigravity3 := startBridgeHarness(t, configuration3, nil)
	antigravity3.initialize(t, "antigravity-client")
	require.Eventually(t, func() bool {
		return antigravity3.bridge.isConnected() && antigravity3.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	reclaimedViaToolMeta := callMailIdentityWithMeta(t, antigravity3, map[string]any{
		"antigravity.google/conversation_id":      "conv-agy-root-1",
		"antigravity.google/root_conversation_id": "conv-agy-root-1",
	})
	assert.Equal(t, originalMailbox.ID, reclaimedViaToolMeta.ID)
	assert.Equal(t, originalMailbox.Address, reclaimedViaToolMeta.Address)
	assert.Equal(t, 1, reclaimedViaToolMeta.UnreadCount)
}

func TestSessionIdentity_ClaudeResumeViaCheckpointHookAndStatusLine(t *testing.T) {
	service, server := startSessionIdentityTestHub(t)
	sharedWorkspace := t.TempDir()

	// Session 1 learns Claude session_id via PostToolUse checkpoint hook.
	configuration1 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	configuration1.ProcessID = 51001
	configuration1.BridgePID = 91001
	claude1 := startBridgeHarness(t, configuration1, nil)
	claude1.initialize(t, "claude-code")
	require.Eventually(t, func() bool {
		return claude1.bridge.isConnected() && claude1.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	originalMailbox := claude1.bridge.Mailbox()

	// Subagent checkpoint (non-empty agentId) must NOT bind the session ID.
	assert.Empty(t, claude1.callCheckpoint(t, map[string]any{
		"client":    "claude",
		"event":     "PostToolUse",
		"sessionId": "claude-wrong-from-subagent",
		"agentId":   "subagent-7",
	}, nil))
	assert.False(t, protocol.IsHarnessSessionClientID(claude1.bridge.currentClientID()))

	// Unexpanded placeholder "${session_id}" must be ignored safely.
	assert.Empty(t, claude1.callCheckpoint(t, map[string]any{
		"client":    "claude",
		"event":     "PostToolUse",
		"sessionId": "${session_id}",
		"agentId":   "",
	}, nil))
	assert.False(t, protocol.IsHarnessSessionClientID(claude1.bridge.currentClientID()))

	// Real main-agent checkpoint binds the Claude session ID.
	assert.Empty(t, claude1.callCheckpoint(t, map[string]any{
		"client":    "claude",
		"event":     "PostToolUse",
		"sessionId": "claude-session-main-1",
		"agentId":   "",
	}, nil))
	require.True(t, protocol.IsHarnessSessionClientID(claude1.bridge.currentClientID()))
	assert.Equal(t, originalMailbox.ID, claude1.bridge.Mailbox().ID)

	_, err := service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "cli"}, orchestrator.SendMailInput{
		IdempotencyKey: "claude-resume-mail-1",
		To:             originalMailbox.Address,
		Body:           "Unread across claude --resume",
	})
	require.NoError(t, err)
	_ = claude1.stdinWriter.Close()

	// Forked session (claude --resume --fork-session -> new session_id) gets a separate mailbox.
	configurationFork := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	claudeFork := startBridgeHarness(t, configurationFork, nil)
	claudeFork.initialize(t, "claude-code")
	require.Eventually(t, func() bool {
		return claudeFork.bridge.isConnected() && claudeFork.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)
	_ = claudeFork.callCheckpoint(t, map[string]any{
		"client":    "claude",
		"event":     "PostToolUse",
		"sessionId": "claude-session-forked-2",
		"agentId":   "",
	}, nil)
	assert.NotEqual(t, originalMailbox.ID, claudeFork.bridge.Mailbox().ID)

	// Resumed Session 2 with --status-line learns sessionId at session.start (before any tool call!)
	// and immediately displays the reclaimed handle and unread count.
	configuration2 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	configuration2.ProcessID = 51002
	configuration2.BridgePID = 91002
	claude2 := startBridgeHarness(t, configuration2, nil)
	claude2.initialize(t, "claude-code")
	require.Eventually(t, func() bool {
		return claude2.bridge.isConnected() && claude2.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	statusRecord, hasStatusRecord := claude2.bridge.claudeStatus.record()
	require.True(t, hasStatusRecord)
	statusBody, err := json.Marshal(StatusRequest{
		HostPID:        51002,
		ConversationID: "claude-session-main-1",
	})
	require.NoError(t, err)
	httpRequest, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"http://"+statusRecord.Address+StatusEndpointPath,
		bytes.NewReader(statusBody),
	)
	require.NoError(t, err)
	httpRequest.Header.Set("Authorization", "Bearer "+statusRecord.Token)
	httpResponse, err := http.DefaultClient.Do(httpRequest)
	require.NoError(t, err)
	defer httpResponse.Body.Close()
	require.Equal(t, http.StatusOK, httpResponse.StatusCode)
	var parsedStatus StatusResponse
	require.NoError(t, json.NewDecoder(httpResponse.Body).Decode(&parsedStatus))
	assert.Contains(t, parsedStatus.Text, "♪ "+originalMailbox.Handle+" · online · ✉ 1")
	assert.Equal(t, originalMailbox.ID, claude2.bridge.Mailbox().ID)
}

func TestSessionIdentity_OpenCodeResumeAndSubagentIsolation(t *testing.T) {
	service, server := startSessionIdentityTestHub(t)
	sharedWorkspace := t.TempDir()

	configuration1 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	openCode1 := startBridgeHarness(t, configuration1, nil)
	openCode1.initialize(t, "opencode")
	require.Eventually(t, func() bool {
		return openCode1.bridge.isConnected() && openCode1.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	// Subagent reports itself before calling Orchestra tools -> never claims session identity.
	assert.Empty(t, openCode1.callCheckpoint(
		t,
		map[string]any{
			"client":          "opencode",
			"event":           "session.context",
			"sessionId":       "ses_opencode_sub_1",
			"parentSessionId": "ses_opencode_main_1",
		},
		map[string]any{openCodeMetaSessionIDKey: "ses_opencode_sub_1"},
	))
	_ = callMailIdentityWithMeta(t, openCode1, map[string]any{openCodeMetaSessionIDKey: "ses_opencode_sub_1"})
	assert.False(t, protocol.IsHarnessSessionClientID(openCode1.bridge.currentClientID()))

	// Top-level OpenCode session claims the bridge and binds its derived client ID.
	originalMailbox := callMailIdentityWithMeta(t, openCode1, map[string]any{openCodeMetaSessionIDKey: "ses_opencode_main_1"})
	assert.True(t, protocol.IsHarnessSessionClientID(originalMailbox.ClientID))

	_, err := service.SendMail(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "cli"}, orchestrator.SendMailInput{
		IdempotencyKey: "opencode-resume-mail-1",
		To:             originalMailbox.Address,
		Body:           "Survives opencode service restart",
	})
	require.NoError(t, err)
	_ = openCode1.stdinWriter.Close()

	// Bridge restarts and top-level session ses_opencode_main_1 resumes -> reclaims originalMailbox.
	configuration2 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	openCode2 := startBridgeHarness(t, configuration2, nil)
	openCode2.initialize(t, "opencode")
	require.Eventually(t, func() bool {
		return openCode2.bridge.isConnected() && openCode2.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	resumedHint := callOpenCodeCheckpoint(t, openCode2, "ses_opencode_main_1")
	assert.Contains(t, resumedHint, "Unread mail: 1.")
	assert.Equal(t, originalMailbox.ID, openCode2.bridge.Mailbox().ID)
	assert.Equal(t, originalMailbox.Address, openCode2.bridge.Mailbox().Address)
	_ = openCode2.stdinWriter.Close()

	// Starting a brand-new OpenCode session ses_opencode_main_2 in the same directory gets a separate mailbox.
	configuration3 := parseProvisionalTestConfiguration(t, server.URL, sharedWorkspace)
	openCode3 := startBridgeHarness(t, configuration3, nil)
	openCode3.initialize(t, "opencode")
	newSessionMailbox := callMailIdentityWithMeta(t, openCode3, map[string]any{openCodeMetaSessionIDKey: "ses_opencode_main_2"})
	assert.NotEqual(t, originalMailbox.ID, newSessionMailbox.ID)
	assert.NotEqual(t, originalMailbox.Address, newSessionMailbox.Address)
}

func TestSessionIdentity_OlderHubWithoutCapabilityDoesNotSpinMailIdentify(t *testing.T) {
	var identifyCount atomic.Int32
	registeredClientIDs := make(chan string, 4)
	connections := make(chan *websocket.Conn, 4)

	olderHub := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		connection, err := websocket.Accept(writer, request, nil)
		if err != nil {
			return
		}
		_, registrationPayload, err := connection.Read(request.Context())
		if err != nil {
			return
		}
		var registration protocol.OrchestratorClientMessage
		if json.Unmarshal(registrationPayload, &registration) != nil {
			return
		}
		registeredClientIDs <- registration.ClientID
		initialClientID := registration.ClientID

		// Older hub advertises inbox.checkpoint and session.status, NOT mail.session_identity.
		welcome := protocol.OrchestratorServerMessage{
			Type:            "welcome",
			ProtocolVersion: protocol.ProtocolVersion,
			ClientID:        initialClientID,
			SessionID:       registration.SessionID,
			Capabilities: []string{
				protocol.ServerCapabilityInboxCheckpoint,
				protocol.ServerCapabilitySessionStatus,
			},
			Mailbox: &protocol.AgentMailbox{
				ID:       "mbox-older-hub",
				Handle:   "valentin",
				Host:     "fabrica",
				Address:  "valentin@fabrica",
				Kind:     "mcp-session",
				Status:   "online",
				ClientID: initialClientID,
			},
		}
		welcomeBytes, _ := json.Marshal(welcome)
		_ = connection.Write(request.Context(), websocket.MessageText, welcomeBytes)
		connections <- connection

		for {
			_, payload, readErr := connection.Read(request.Context())
			if readErr != nil {
				return
			}
			var incoming protocol.OrchestratorClientMessage
			if json.Unmarshal(payload, &incoming) != nil {
				continue
			}
			switch incoming.Type {
			case "mail.identify":
				identifyCount.Add(1)
				checkpointHook := incoming.Mail != nil && incoming.Mail.CheckpointHook
				// Simulate v0.12.0 hub ignoring incoming.ClientID and keeping initialClientID.
				reply := protocol.OrchestratorServerMessage{
					Type:      "mail.identified",
					RequestID: incoming.RequestID,
					Mailbox: &protocol.AgentMailbox{
						ID:             "mbox-older-hub",
						Handle:         "valentin",
						Host:           "fabrica",
						Address:        "valentin@fabrica",
						Kind:           "mcp-session",
						Status:         "online",
						ClientID:       initialClientID,
						CheckpointHook: checkpointHook,
					},
				}
				replyBytes, _ := json.Marshal(reply)
				_ = connection.Write(request.Context(), websocket.MessageText, replyBytes)
			case "inbox.checkpoint":
				reply := protocol.OrchestratorServerMessage{
					Type:      "inbox.checkpoint",
					RequestID: incoming.RequestID,
				}
				replyBytes, _ := json.Marshal(reply)
				_ = connection.Write(request.Context(), websocket.MessageText, replyBytes)
			case "tool.call":
				resultPayload, _ := json.Marshal(map[string]any{
					"mailbox": map[string]any{
						"id":       "mbox-older-hub",
						"handle":   "valentin",
						"host":     "fabrica",
						"address":  "valentin@fabrica",
						"kind":     "mcp-session",
						"status":   "online",
						"clientId": initialClientID,
					},
				})
				reply := protocol.OrchestratorServerMessage{
					Type:      "tool.result",
					RequestID: incoming.RequestID,
					Result:    resultPayload,
				}
				replyBytes, _ := json.Marshal(reply)
				_ = connection.Write(request.Context(), websocket.MessageText, replyBytes)
			case "session.status":
				reply := protocol.OrchestratorServerMessage{
					Type:      "session.status",
					RequestID: incoming.RequestID,
					SessionStatus: &protocol.SessionStatus{
						MailboxID: "mbox-older-hub",
						Handle:    "valentin",
						Address:   "valentin@fabrica",
					},
				}
				replyBytes, _ := json.Marshal(reply)
				_ = connection.Write(request.Context(), websocket.MessageText, replyBytes)
			}
		}
	}))
	t.Cleanup(olderHub.Close)

	configuration := parseProvisionalTestConfiguration(t, olderHub.URL, t.TempDir())
	configuration.ClaudeBridgeDir = "none"
	bridgeHarnessInstance := startBridgeHarness(t, configuration, nil)
	bridgeHarnessInstance.initialize(t, "claude-code")

	firstRegisteredClientID := <-registeredClientIDs
	firstConnection := <-connections
	assert.False(t, protocol.IsHarnessSessionClientID(firstRegisteredClientID))
	require.Eventually(t, func() bool {
		return bridgeHarnessInstance.bridge.isConnected() && bridgeHarnessInstance.bridge.Mailbox() != nil
	}, 5*time.Second, 20*time.Millisecond)

	baselineIdentifies := identifyCount.Load()

	// Repeated Claude statusline observations on an older hub must NOT send mail.identify.
	for range 5 {
		bridgeHarnessInstance.bridge.observeClaudeStatusSessionIdentity(t.Context(), "claude-old-hub-session")
	}
	assert.Equal(t, baselineIdentifies, identifyCount.Load(), "statusline observations must not send mail.identify to an older hub")

	// First checkpoint sends 1 mail.identify solely to set CheckpointHook=true;
	// subsequent checkpoints, tool calls, and statusline observations send 0 additional mail.identify messages.
	_ = bridgeHarnessInstance.callCheckpoint(t, map[string]any{
		"client":    "claude",
		"event":     "PostToolUse",
		"sessionId": "claude-old-hub-session",
		"agentId":   "",
	}, nil)
	afterFirstCheckpointIdentifies := identifyCount.Load()
	assert.Equal(t, baselineIdentifies+1, afterFirstCheckpointIdentifies)

	for range 5 {
		_ = bridgeHarnessInstance.callCheckpoint(t, map[string]any{
			"client":    "claude",
			"event":     "PostToolUse",
			"sessionId": "claude-old-hub-session",
			"agentId":   "",
		}, nil)
		_ = callMailIdentityWithMeta(t, bridgeHarnessInstance, nil)
		bridgeHarnessInstance.bridge.observeClaudeStatusSessionIdentity(t.Context(), "claude-old-hub-session")
	}
	assert.Equal(t, afterFirstCheckpointIdentifies, identifyCount.Load(), "bridge must never spin sending mail.identify to an older hub")

	// On a subsequent WebSocket reconnect, register directly carries the latched derived client ID.
	_ = firstConnection.Close(websocket.StatusNormalClosure, "reconnect")
	select {
	case secondRegisteredClientID := <-registeredClientIDs:
		assert.True(t, protocol.IsHarnessSessionClientID(secondRegisteredClientID))
	case <-time.After(5 * time.Second):
		require.FailNow(t, "bridge did not reconnect after connection close")
	}
}

func TestSessionIdentity_CheckpointDuringWelcomeDoesNotClobberCheckpointHook(t *testing.T) {
	service, upstreamServer := startSessionIdentityTestHub(t)

	registerReceived := make(chan struct{}, 1)
	releaseWelcome := make(chan struct{})
	proxyServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/orchestrator-client" {
			service.Handler().ServeHTTP(writer, request)
			return
		}
		downstream, acceptErr := websocket.Accept(writer, request, nil)
		if acceptErr != nil {
			return
		}
		defer downstream.CloseNow()

		upstreamURL := "ws" + upstreamServer.URL[len("http"):] + "/orchestrator-client"
		upstream, upstreamResponse, dialErr := websocket.Dial(request.Context(), upstreamURL, &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": []string{request.Header.Get("Authorization")}},
		})
		if upstreamResponse != nil && upstreamResponse.Body != nil {
			_ = upstreamResponse.Body.Close()
		}
		if dialErr != nil {
			return
		}
		defer upstream.CloseNow()

		messageType, registerPayload, readErr := downstream.Read(request.Context())
		if readErr != nil {
			return
		}
		if upstream.Write(request.Context(), messageType, registerPayload) != nil {
			return
		}
		select {
		case registerReceived <- struct{}{}:
		default:
		}

		welcomeType, welcomePayload, welcomeErr := upstream.Read(request.Context())
		if welcomeErr != nil {
			return
		}
		select {
		case <-releaseWelcome:
		case <-request.Context().Done():
			return
		}
		if downstream.Write(request.Context(), welcomeType, welcomePayload) != nil {
			return
		}

		done := make(chan struct{}, 2)
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				kind, frame, err := downstream.Read(request.Context())
				if err != nil || upstream.Write(request.Context(), kind, frame) != nil {
					return
				}
			}
		}()
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				kind, frame, err := upstream.Read(request.Context())
				if err != nil || downstream.Write(request.Context(), kind, frame) != nil {
					return
				}
			}
		}()
		<-done
	}))
	t.Cleanup(proxyServer.Close)

	configuration := parseProvisionalTestConfiguration(t, proxyServer.URL, t.TempDir())
	bridgeHarnessInstance := startBridgeHarness(t, configuration, nil)
	bridgeHarnessInstance.initialize(t, "opencode")

	select {
	case <-registerReceived:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "bridge did not send initial register")
	}

	type checkpointCallOutcome struct {
		response map[string]any
		err      error
	}
	checkpointDone := make(chan checkpointCallOutcome, 1)
	go func() {
		response, callErr := bridgeHarnessInstance.callRPCNoAssert("tools/call", map[string]any{
			"name":      "inbox_checkpoint",
			"arguments": map[string]any{"client": "opencode", "event": "session.context", "sessionId": "ses_opencode_welcome_race"},
			"_meta":     map[string]any{"ai.opencode/sessionID": "ses_opencode_welcome_race"},
		})
		checkpointDone <- checkpointCallOutcome{response: response, err: callErr}
	}()

	// Wait until inbox_checkpoint has latched the OpenCode session ID while welcome is still held.
	require.Eventually(t, func() bool {
		return protocol.IsHarnessSessionClientID(bridgeHarnessInstance.bridge.currentClientID())
	}, 2*time.Second, 5*time.Millisecond)
	close(releaseWelcome)

	select {
	case outcome := <-checkpointDone:
		require.NoError(t, outcome.err)
		require.Nil(t, outcome.response["error"])
	case <-time.After(5 * time.Second):
		require.FailNow(t, "inbox_checkpoint did not finish")
	}

	// Verify both CheckpointHook=true and the rebound harness client ID persist on the hub
	// and are never overwritten back to CheckpointHook=false by post-welcome identifyMailbox.
	require.Eventually(t, func() bool {
		listed, err := service.ListMailboxes(orchestrator.ListMailboxesInput{OnlineOnly: true})
		return err == nil &&
			len(listed.Mailboxes) == 1 &&
			listed.Mailboxes[0].CheckpointHook &&
			protocol.IsHarnessSessionClientID(listed.Mailboxes[0].ClientID)
	}, 2*time.Second, 10*time.Millisecond)

	require.Never(t, func() bool {
		listed, err := service.ListMailboxes(orchestrator.ListMailboxesInput{OnlineOnly: true})
		return err != nil || len(listed.Mailboxes) != 1 || !listed.Mailboxes[0].CheckpointHook
	}, 150*time.Millisecond, 15*time.Millisecond)
}
