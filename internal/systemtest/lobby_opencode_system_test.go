//go:build system

package systemtest

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func TestSystemOpenCodeCheckpointEndToEnd(t *testing.T) {
	binaries := ensureCompiledBinaries(t)
	for _, hubSubcommand := range []string{"master", "relay"} {
		t.Run(hubSubcommand, func(t *testing.T) {
			isolatedHome := t.TempDir()
			hubDataDir := filepath.Join(t.TempDir(), hubSubcommand+"-opencode-data")
			senderRepo := filepath.Join(t.TempDir(), "sender-repo")
			openCodeRepo := filepath.Join(t.TempDir(), "opencode-repo")
			initializeGitRepositoryOnBranch(t, senderRepo, "main")
			initializeGitRepositoryOnBranch(t, openCodeRepo, "main")

			env := buildIsolatedBaseEnvironment(t, "HOME="+isolatedHome, "ORCHESTRA_CONFIG=none")
			listenAddress := allocateFreeLoopbackAddress(t)
			hubBaseURL := "http://" + listenAddress
			hubProcess := startManagedProcess(t, "opencode-"+hubSubcommand, binaries.orchestraPath, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, env)
			waitForMasterReady(t, hubBaseURL, hubProcess)

			sender, _ := startBareLobbyMCPSession(t, binaries.orchestraPath, senderRepo, env, "peer-sender")
			hooked, _ := startBareLobbyMCPSession(t, binaries.orchestraPath, openCodeRepo, env, "opencode")

			var senderIdentity struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			sender.callTool(t, "get_mail_identity", map[string]any{}, &senderIdentity)

			const mainSessionID = "ses_opencode_main_1"
			const secondSessionID = "ses_opencode_tab_2"

			checkpoint := func(sessionID string) string {
				t.Helper()
				return callInboxCheckpointSystem(t, hooked, map[string]any{
					"client":    "opencode",
					"event":     "session.context",
					"sessionId": sessionID,
				}, map[string]any{
					"ai.opencode/sessionID": sessionID,
				})
			}

			// Mismatched metadata must fail closed and not mark checkpointHook.
			assert.Empty(t, callInboxCheckpointSystem(t, hooked, map[string]any{
				"client":    "opencode",
				"event":     "session.context",
				"sessionId": mainSessionID,
			}, map[string]any{
				"ai.opencode/sessionID": "ses_other",
			}))

			// First valid OpenCode checkpoint sets checkpointHook on the hub.
			assert.Empty(t, checkpoint(mainSessionID))

			var hookedMailbox protocol.AgentMailbox
			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID != senderIdentity.Mailbox.ID && mailbox.Status == "online" && mailbox.CheckpointHook {
						hookedMailbox = mailbox
						return true
					}
				}
				return false
			}, 10*time.Second, 100*time.Millisecond)
			assert.Equal(t, "opencode", hookedMailbox.Harness)

			// 1. Direct mail (wake: true) surfaces once without subject or body and records hintedVia=tool_hook.
			const privateSubject = "OPENCODE_PRIVATE_SUBJECT_771"
			const privateBody = "OPENCODE_PRIVATE_BODY_882"
			var sentMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "oc-sys-mail-1",
				"to":             hookedMailbox.Address,
				"subject":        privateSubject,
				"body":           privateBody,
			}, &sentMail)
			assert.Equal(t, protocol.DeliveryModeToolHook, sentMail.DeliveryMode)

			var mailHookJSON string
			require.Eventually(t, func() bool {
				mailHookJSON = checkpoint(mainSessionID)
				return mailHookJSON != ""
			}, 5*time.Second, 50*time.Millisecond)

			var parsedHook struct {
				HookSpecificOutput struct {
					HookEventName     string `json:"hookEventName"`
					AdditionalContext string `json:"additionalContext"`
				} `json:"hookSpecificOutput"`
			}
			require.NoError(t, json.Unmarshal([]byte(mailHookJSON), &parsedHook))
			assert.Equal(t, "session.context", parsedHook.HookSpecificOutput.HookEventName)
			assert.Contains(t, parsedHook.HookSpecificOutput.AdditionalContext, "Unread mail: 1.")
			assert.NotContains(t, mailHookJSON, privateSubject)
			assert.NotContains(t, mailHookJSON, privateBody)

			// Repeat without new arrivals returns empty text.
			assert.Empty(t, checkpoint(mainSessionID))

			require.Eventually(t, func() bool {
				var sentBox orchestrator.ReadMailResult
				sender.callTool(t, "read_mail", map[string]any{"box": "sent"}, &sentBox)
				for _, message := range sentBox.Messages {
					if message.ID == sentMail.Message.ID {
						return message.HintedAt != "" && message.HintedVia == protocol.HintViaToolHook && !message.Read
					}
				}
				return false
			}, 5*time.Second, 50*time.Millisecond)

			// 2. Ordinary lobby chatter produces no hint; targeted mention surfaces once.
			var chatter orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "oc-sys-chatter",
				"channel":        "main",
				"kind":           "decision",
				"body":           "Unrelated routine update",
			}, &chatter)
			assert.Empty(t, chatter.NotifiedMailboxes)
			time.Sleep(150 * time.Millisecond)
			assert.Empty(t, checkpoint(mainSessionID))

			var mention orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "oc-sys-mention",
				"channel":        "main",
				"kind":           "decision",
				"body":           fmt.Sprintf("@%s review the schema update", hookedMailbox.Handle),
			}, &mention)
			require.Equal(t, 1, mention.NotifiedMailboxesTotal)
			assert.Equal(t, protocol.DeliveryModeToolHook, mention.NotifiedMailboxes[0].DeliveryMode)

			var mentionHookJSON string
			require.Eventually(t, func() bool {
				mentionHookJSON = checkpoint(mainSessionID)
				return mentionHookJSON != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, mentionHookJSON, "Lobby mentions/questions: 1.")
			assert.Empty(t, checkpoint(mainSessionID))

			// 3. wake: false mail produces no hook hint.
			var passiveMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "oc-sys-passive",
				"to":             hookedMailbox.Address,
				"body":           "Passive update",
				"wake":           false,
			}, &passiveMail)
			assert.Equal(t, protocol.DeliveryModeNotRequested, passiveMail.DeliveryMode)
			time.Sleep(150 * time.Millisecond)
			assert.Empty(t, checkpoint(mainSessionID))

			// 4. Reconnect: restart hub and verify missed mail surfaces once via inbox_checkpoint.
			terminateManagedProcess(hubProcess.command, hubProcess.exited)
			restartedHub := startManagedProcess(t, "opencode-restart-"+hubSubcommand, binaries.orchestraPath, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, env)
			waitForMasterReady(t, hubBaseURL, restartedHub)

			_, _ = invokeOrchestraCLI(
				t,
				binaries.orchestraPath,
				env,
				"mail", "send",
				hookedMailbox.Address,
				"After hub restart",
				"--idempotency-key", "oc-sys-after-restart",
			)

			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID == hookedMailbox.ID && mailbox.Status == "online" {
						return true
					}
				}
				return false
			}, 10*time.Second, 100*time.Millisecond)

			var reconnectJSON string
			require.Eventually(t, func() bool {
				reconnectJSON = checkpoint(mainSessionID)
				return reconnectJSON != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, reconnectJSON, "Unread mail: 3.")
			assert.Empty(t, checkpoint(mainSessionID))

			// 5. Multi-session isolation: a second top-level OpenCode session sharing this directory
			// bridge latches ambiguity, returns empty text for both sessions, and retracts tool_hook.
			var fourthMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "oc-sys-multi",
				"to":             hookedMailbox.Address,
				"body":           "Before ambiguity",
			}, &fourthMail)
			time.Sleep(150 * time.Millisecond)

			assert.Empty(t, checkpoint(secondSessionID))
			assert.Empty(t, checkpoint(mainSessionID))

			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID == hookedMailbox.ID {
						return !mailbox.CheckpointHook
					}
				}
				return false
			}, 5*time.Second, 50*time.Millisecond)

			assert.NotContains(t, hubProcess.logs(), privateSubject)
			assert.NotContains(t, hubProcess.logs(), privateBody)
		})
	}
}
