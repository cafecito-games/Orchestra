package mcpbridge

import (
	"encoding/json"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/store"
)

func TestValidateInboxCheckpointCall_OpenCode(t *testing.T) {
	testCases := []struct {
		name          string
		args          string
		meta          mcp.Meta
		expectedValid bool
	}{
		{
			name:          "valid opencode session context",
			args:          `{"client":"opencode","event":"session.context","sessionId":"ses_main_1"}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: "ses_main_1"},
			expectedValid: true,
		},
		{
			name:          "rejects mismatched sessionId and meta",
			args:          `{"client":"opencode","event":"session.context","sessionId":"ses_main_1"}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: "ses_other_2"},
			expectedValid: false,
		},
		{
			name:          "rejects missing meta sessionID",
			args:          `{"client":"opencode","event":"session.context","sessionId":"ses_main_1"}`,
			meta:          nil,
			expectedValid: false,
		},
		{
			name:          "rejects empty meta sessionID",
			args:          `{"client":"opencode","event":"session.context","sessionId":"ses_main_1"}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: "   "},
			expectedValid: false,
		},
		{
			name:          "rejects missing sessionId argument",
			args:          `{"client":"opencode","event":"session.context"}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: "ses_main_1"},
			expectedValid: false,
		},
		{
			name:          "rejects padded sessionId argument",
			args:          `{"client":"opencode","event":"session.context","sessionId":" ses_main_1 "}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: " ses_main_1 "},
			expectedValid: false,
		},
		{
			name:          "rejects unsupported event name",
			args:          `{"client":"opencode","event":"PostToolUse","sessionId":"ses_main_1"}`,
			meta:          mcp.Meta{openCodeMetaSessionIDKey: "ses_main_1"},
			expectedValid: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			client, event, isSubagent, valid := validateInboxCheckpointCall(json.RawMessage(testCase.args), testCase.meta)
			assert.Equal(t, testCase.expectedValid, valid)
			assert.False(t, isSubagent)
			if testCase.expectedValid {
				assert.Equal(t, checkpointClientOpenCode, client)
				assert.Equal(t, checkpointEventSessionContext, event)
			} else {
				assert.Empty(t, client)
				assert.Empty(t, event)
			}
		})
	}
}

func startOpenCodeTestHub(t *testing.T) (*orchestrator.Service, *httptest.Server, protocol.AgentMailbox, orchestrator.CallerIdentity) {
	t.Helper()
	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = openedStore.Close() })

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{Store: openedStore})
	require.NoError(t, err)
	t.Cleanup(func() { service.Close() })

	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)

	sender, err := service.RegisterClientMailbox("sender-client", "sender-sess", &protocol.ClientMailRegistration{
		RequestedName: "sender",
		Host:          "work",
	})
	require.NoError(t, err)
	senderCaller := orchestrator.CallerIdentity{Kind: "orchestrator-client", ClientID: "sender-client", SessionID: "sender-sess"}
	return service, server, sender, senderCaller
}

func findMailboxByAddress(service *orchestrator.Service, address string) (protocol.AgentMailbox, bool) {
	listed, err := service.ListMailboxes(orchestrator.ListMailboxesInput{})
	if err != nil {
		return protocol.AgentMailbox{}, false
	}
	for _, mailbox := range listed.Mailboxes {
		if mailbox.Address == address {
			return mailbox, true
		}
	}
	return protocol.AgentMailbox{}, false
}

func callOpenCodeCheckpoint(t *testing.T, harness *bridgeHarness, sessionID string) string {
	t.Helper()
	return harness.callCheckpoint(
		t,
		map[string]any{
			"client":    checkpointClientOpenCode,
			"event":     checkpointEventSessionContext,
			"sessionId": sessionID,
		},
		map[string]any{
			openCodeMetaSessionIDKey: sessionID,
		},
	)
}

func callOpenCodeTool(t *testing.T, harness *bridgeHarness, toolName string, arguments map[string]any, sessionID string) map[string]any {
	t.Helper()
	params := map[string]any{
		"name":      toolName,
		"arguments": arguments,
	}
	if sessionID != "" {
		params["_meta"] = map[string]any{openCodeMetaSessionIDKey: sessionID}
	}
	response := harness.callRPC(t, "tools/call", params)
	require.Nil(t, response["error"])
	return response
}

func TestInboxCheckpoint_OpenCodeSingleSessionEndToEnd(t *testing.T) {
	service, server, _, senderCaller := startOpenCodeTestHub(t)

	harness := startBridgeHarness(t, Configuration{
		Endpoint:  server.URL,
		ClientID:  "opencode-single",
		MailName:  "oc1",
		MailHost:  "work",
		Workspace: t.TempDir(),
	}, nil)
	harness.initialize(t, "opencode")

	// Before any checkpoint, CheckpointHook is false (orchestra_call mode).
	require.Eventually(t, func() bool {
		mailbox, ok := findMailboxByAddress(service, "oc1@work")
		return ok && mailbox.Status == "online" && !mailbox.CheckpointHook && mailbox.Harness == "opencode"
	}, 3*time.Second, 20*time.Millisecond)

	// Invalid / mismatched session metadata must fail closed and leave CheckpointHook false.
	assert.Empty(t, harness.callCheckpoint(t, map[string]any{
		"client":    checkpointClientOpenCode,
		"event":     checkpointEventSessionContext,
		"sessionId": "ses_a",
	}, map[string]any{openCodeMetaSessionIDKey: "ses_other"}))
	mailbox, ok := findMailboxByAddress(service, "oc1@work")
	require.True(t, ok)
	assert.False(t, mailbox.CheckpointHook)

	// First valid OpenCode checkpoint sets CheckpointHook=true on the hub and returns empty when idle.
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_main"))
	require.Eventually(t, func() bool {
		mb, found := findMailboxByAddress(service, "oc1@work")
		return found && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Direct mail (wake: true) -> deliveryMode=tool_hook -> surfaces hook JSON once without subject/body.
	const secretSubject = "OPENCODE_SECRET_SUBJ"
	const secretBody = "OPENCODE_SECRET_BODY"
	sent, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-mail-1",
		To:             "oc1@work",
		Subject:        secretSubject,
		Body:           secretBody,
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeToolHook, sent.DeliveryMode)

	var hookText string
	require.Eventually(t, func() bool {
		hookText = callOpenCodeCheckpoint(t, harness, "ses_main")
		return hookText != ""
	}, 3*time.Second, 25*time.Millisecond)

	var decoded checkpointHookResponse
	require.NoError(t, json.Unmarshal([]byte(hookText), &decoded))
	assert.Equal(t, checkpointEventSessionContext, decoded.HookSpecificOutput.HookEventName)
	assert.Contains(t, decoded.HookSpecificOutput.AdditionalContext, "Unread mail: 1.")
	assert.NotContains(t, hookText, secretSubject)
	assert.NotContains(t, hookText, secretBody)

	// Repeated checkpoint without new arrivals returns empty text.
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_main"))

	// HintedAt/HintedVia=tool_hook is recorded without marking mail read.
	require.Eventually(t, func() bool {
		inbox, readErr := service.ReadMail(senderCaller, orchestrator.ReadMailInput{Box: "sent"})
		if readErr != nil {
			return false
		}
		for _, message := range inbox.Messages {
			if message.ID == sent.Message.ID {
				return message.HintedAt != "" && message.HintedVia == protocol.HintViaToolHook && !message.Read
			}
		}
		return false
	}, 3*time.Second, 25*time.Millisecond)

	// wake: false mail produces no hook hint.
	passive, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-mail-passive",
		To:             "oc1@work",
		Body:           "passive",
		Wake:           new(false),
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeNotRequested, passive.DeliveryMode)
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_main"))
}

func TestInboxCheckpoint_OpenCodeMultiSessionAmbiguityFailsClosed(t *testing.T) {
	service, server, _, senderCaller := startOpenCodeTestHub(t)

	harness := startBridgeHarness(t, Configuration{
		Endpoint:  server.URL,
		ClientID:  "opencode-multi",
		MailName:  "ocmulti",
		MailHost:  "work",
		Workspace: t.TempDir(),
	}, nil)
	harness.initialize(t, "opencode")

	// Session 1 binds uncommitted checkpoints and observes tool_hook.
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "ocmulti@work")
		return ok && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Send mail, then Session 2 (another top-level session sharing the same directory bridge) checkpoints.
	_, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-multi-1",
		To:             "ocmulti@work",
		Body:           "hello tab 1",
	})
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)

	// Session 2 triggers uncommitted multi-session ambiguity: neither session receives the hint,
	// pending state is preserved, and hub CheckpointHook reverts to false.
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_2"))
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "ocmulti@work")
		return ok && !mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Session 2 now explicitly calls an ordinary Orchestra tool (sole Orchestra user on this bridge):
	// ordinary call gets the pending hint and binds toolOwner=ses_tab_2.
	toolResp := callOpenCodeTool(t, harness, "get_mail_identity", map[string]any{}, "ses_tab_2")
	resultMap, _ := toolResp["result"].(map[string]any)
	content, _ := resultMap["content"].([]any)
	require.GreaterOrEqual(t, len(content), 2, "ordinary Orchestra tool call surfaces pending hint")

	// New mail arrives: Session 1 STILL gets empty text and cannot steal Session 2's hint;
	// Session 2 receives the hint and re-enables tool_hook!
	_, err = service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-multi-2",
		To:             "ocmulti@work",
		Body:           "for tab 2",
	})
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)

	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))

	var tab2Hint string
	require.Eventually(t, func() bool {
		tab2Hint = callOpenCodeCheckpoint(t, harness, "ses_tab_2")
		return tab2Hint != ""
	}, 3*time.Second, 25*time.Millisecond)
	assert.Contains(t, tab2Hint, "Unread mail: 2.")
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "ocmulti@work")
		return ok && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Now Session 1 ALSO calls an ordinary Orchestra tool on the same bridge:
	// two sessions actively sharing one mailbox permanently latches ambiguity and clears CheckpointHook.
	callOpenCodeTool(t, harness, "get_mail_identity", map[string]any{}, "ses_tab_1")
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "ocmulti@work")
		return ok && !mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	_, err = service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-multi-3",
		To:             "ocmulti@work",
		Body:           "after permanent ambiguity",
	})
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_2"))
}

func TestInboxCheckpoint_OpenCodeTransferFromUncommittedToToolOwnerClearsHook(t *testing.T) {
	service, server, _, senderCaller := startOpenCodeTestHub(t)

	harness := startBridgeHarness(t, Configuration{
		Endpoint:  server.URL,
		ClientID:  "opencode-transfer",
		MailName:  "octransfer",
		MailHost:  "work",
		Workspace: t.TempDir(),
	}, nil)
	harness.initialize(t, "opencode")

	// Tab 1 only runs non-Orchestra checkpoints (uncommitted owner).
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "octransfer@work")
		return ok && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Tab 2 calls get_mail_identity: Tab 2 becomes sole toolOwner, retracting Tab 1's CheckpointHook
	// until Tab 2 itself checkpoints.
	callOpenCodeTool(t, harness, "get_mail_identity", map[string]any{}, "ses_tab_2")
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "octransfer@work")
		return ok && !mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)

	// Mail sent to octransfer@work must report orchestra_call (not tool_hook) and Tab 1 must never see it.
	sent, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-transfer-mail",
		To:             "octransfer@work",
		Body:           "reply for tab 2",
	})
	require.NoError(t, err)
	assert.Equal(t, protocol.DeliveryModeOrchestraCall, sent.DeliveryMode)
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, callOpenCodeCheckpoint(t, harness, "ses_tab_1"))

	// Tab 2 checkpoints -> receives the pending hint and promotes deliveryMode to tool_hook.
	var tab2Hint string
	require.Eventually(t, func() bool {
		tab2Hint = callOpenCodeCheckpoint(t, harness, "ses_tab_2")
		return tab2Hint != ""
	}, 3*time.Second, 25*time.Millisecond)
	assert.Contains(t, tab2Hint, "Unread mail: 1.")
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "octransfer@work")
		return ok && mb.CheckpointHook
	}, 3*time.Second, 20*time.Millisecond)
}

func TestInboxCheckpoint_OpenCodeMidFlightAmbiguityDiscardsBeforeCommit(t *testing.T) {
	service, server, _, senderCaller := startOpenCodeTestHub(t)

	inCommitHook := make(chan struct{})
	releaseCommit := make(chan struct{})
	var once sync.Once

	harness := startBridgeHarness(t, Configuration{
		Endpoint:  server.URL,
		ClientID:  "opencode-midflight",
		MailName:  "ocmid",
		MailHost:  "work",
		Workspace: t.TempDir(),
	}, func(bridge *Bridge) {
		bridge.beforeCommitCheckpoint = func() {
			once.Do(func() {
				close(inCommitHook)
				<-releaseCommit
			})
		}
	})
	harness.initialize(t, "opencode")

	// Establish ses_1 as checkpoint owner before mail arrives (no beforeCommit hit since pending==cleared on first call after mail? Wait: first welcome sets pending=1, so clear first).
	// Wait for welcome, then run a warmup checkpoint without blocking.
	require.Eventually(t, func() bool {
		mb, ok := findMailboxByAddress(service, "ocmid@work")
		return ok && mb.Status == "online"
	}, 3*time.Second, 20*time.Millisecond)

	// Allow warmup commit immediately by temporarily gating only on real mail:
	// Instead, send mail first so the very first checkpoint fetches mail and hits beforeCommitCheckpoint!
	_, err := service.SendMail(senderCaller, orchestrator.SendMailInput{
		IdempotencyKey: "oc-mid-1",
		To:             "ocmid@work",
		Body:           "midflight mail",
	})
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)

	var firstResult string
	var wg sync.WaitGroup
	wg.Go(func() {
		firstResult = callOpenCodeCheckpoint(t, harness, "ses_1")
	})

	select {
	case <-inCommitHook:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for mid-flight checkpoint commit hook")
	}

	// While ses_1 is paused before commit, ses_2 invokes an ordinary Orchestra tool,
	// taking ownership away from ses_1.
	harness.bridge.observeOpenCodeToolSession(mcp.Meta{openCodeMetaSessionIDKey: "ses_2"})
	close(releaseCommit)
	wg.Wait()

	// ses_1's checkpoint must discard the response and leave the hint pending for ses_2!
	assert.Empty(t, firstResult)

	var ses2Hint string
	require.Eventually(t, func() bool {
		ses2Hint = callOpenCodeCheckpoint(t, harness, "ses_2")
		return ses2Hint != ""
	}, 3*time.Second, 25*time.Millisecond)
	assert.Contains(t, ses2Hint, "Unread mail: 1.")
}
