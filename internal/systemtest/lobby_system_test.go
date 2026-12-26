//go:build system

package systemtest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

func initializeGitRepositoryOnBranch(t *testing.T, repositoryPath string, branchName string) func(...string) string {
	t.Helper()
	require.NoError(t, os.MkdirAll(repositoryPath, 0o755))
	runGit := func(arguments ...string) string {
		t.Helper()
		command := exec.CommandContext(t.Context(), "git", arguments...)
		command.Dir = repositoryPath
		output, err := command.CombinedOutput()
		require.NoError(t, err, "git %s failed: %s", strings.Join(arguments, " "), string(output))
		return strings.TrimSpace(string(output))
	}
	runGit("init", "-b", branchName)
	runGit("config", "user.email", "orchestra-test@example.com")
	runGit("config", "user.name", "Orchestra System Test")
	runGit("config", "commit.gpgsign", "false")
	require.NoError(t, os.WriteFile(filepath.Join(repositoryPath, "README.md"), []byte("# "+filepath.Base(repositoryPath)+"\n"), 0o644))
	runGit("add", "README.md")
	runGit("commit", "-m", "Initial commit")
	return runGit
}

func startBareLobbyMCPSession(
	t *testing.T,
	orchestraBinary string,
	workingDirectory string,
	environment []string,
	clientName string,
) (*mcpStdioSession, string) {
	t.Helper()
	require.NotEmpty(t, environment, "bare lobby MCP session must use an isolated environment")

	sessionContext, cancelSession := context.WithCancel(context.Background())
	command := exec.CommandContext(sessionContext, orchestraBinary, "mcp")
	command.Dir = workingDirectory
	command.Env = environment
	configureManagedProcess(command)
	command.WaitDelay = 2 * time.Second

	stdinPipe, err := command.StdinPipe()
	require.NoError(t, err)
	stdoutPipe, err := command.StdoutPipe()
	require.NoError(t, err)

	session := &mcpStdioSession{
		command: command,
		stdin:   stdinPipe,
		pending: map[int64]chan map[string]any{},
		closed:  make(chan error, 1),
	}
	command.Stderr = writerFunc(func(chunk []byte) (int, error) {
		session.stderrMutex.Lock()
		defer session.stderrMutex.Unlock()
		return session.stderrBuffer.Write(chunk)
	})

	require.NoError(t, command.Start())

	go func() {
		scanner := bufio.NewScanner(stdoutPipe)
		scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			var frame map[string]any
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				continue
			}
			if methodName, isNotification := frame["method"].(string); isNotification && methodName != "" {
				session.notificationMutex.Lock()
				session.notifications = append(session.notifications, frame)
				session.notificationMutex.Unlock()
				continue
			}
			idFloat, hasID := frame["id"].(float64)
			if !hasID {
				continue
			}
			requestID := int64(idFloat)
			session.pendingMutex.Lock()
			waiter := session.pending[requestID]
			delete(session.pending, requestID)
			session.pendingMutex.Unlock()
			if waiter != nil {
				waiter <- frame
			}
		}
	}()

	go func() {
		session.closed <- command.Wait()
	}()

	t.Cleanup(func() {
		_ = session.stdin.Close()
		terminateManagedProcess(session.command, session.closed)
		cancelSession()
	})

	initResponse := session.callRPC(t, "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": clientName, "version": "1.0.0"},
	})
	require.Nil(t, initResponse["error"])
	resultObject, _ := initResponse["result"].(map[string]any)
	instructionsText, _ := resultObject["instructions"].(string)

	return session, instructionsText
}

func waitForLobbyDoorbell(t *testing.T, session *mcpStdioSession, minimumSequence int64, hubProcess *managedProcess) map[string]any {
	t.Helper()
	var matched map[string]any
	ok := assert.Eventually(t, func() bool {
		for _, notification := range session.notificationsSnapshot() {
			if notification["method"] != "notifications/claude/channel" {
				continue
			}
			params, _ := notification["params"].(map[string]any)
			meta, _ := params["meta"].(map[string]any)
			if meta["thread_id"] != protocol.LobbyThreadID {
				continue
			}
			throughRaw, _ := meta["through_sequence"].(string)
			throughSequence, parseErr := strconv.ParseInt(throughRaw, 10, 64)
			if parseErr != nil || throughSequence < minimumSequence {
				continue
			}
			matched = notification
			return true
		}
		return false
	}, 10*time.Second, 50*time.Millisecond)
	require.True(t, ok, "expected lobby doorbell through sequence >= %d; notifications=%v\nhub logs:\n%s", minimumSequence, session.notificationsSnapshot(), hubProcess.logs())
	return matched
}

// Simulate a host that only shows tool results to the agent and ignores
// channel notifications. The first content item is the ordinary JSON result.
func checkpointHints(t *testing.T, session *mcpStdioSession) string {
	t.Helper()
	response := session.callRPC(t, "tools/call", map[string]any{
		"name": "get_mail_identity", "arguments": map[string]any{},
	})
	require.Nil(t, response["error"])
	result, _ := response["result"].(map[string]any)
	require.NotNil(t, result["structuredContent"])
	content, _ := result["content"].([]any)
	require.NotEmpty(t, content)
	var hints []string
	for _, item := range content[1:] {
		part, _ := item.(map[string]any)
		if text, ok := part["text"].(string); ok {
			hints = append(hints, text)
		}
	}
	return strings.Join(hints, "\n")
}

func TestSystemLobbyEndToEnd(t *testing.T) {
	binaries := ensureCompiledBinaries(t)

	hubModes := []struct {
		name       string
		subcommand string
	}{
		{name: "master", subcommand: "master"},
		{name: "relay", subcommand: "relay"},
	}

	for _, hubMode := range hubModes {
		t.Run(hubMode.name, func(t *testing.T) {
			isolatedHome := t.TempDir()
			hubDataDir := filepath.Join(t.TempDir(), hubMode.name+"-data")
			expectedConnectionPath := filepath.Join(isolatedHome, ".local", "share", "orchestra", "connection.json")

			repoADir := filepath.Join(t.TempDir(), "alpha-repo")
			repoBDir := filepath.Join(t.TempDir(), "beta-repo")
			initializeGitRepositoryOnBranch(t, repoADir, "feat-alpha")
			initializeGitRepositoryOnBranch(t, repoBDir, "feat-beta")

			hubEnvironment := buildIsolatedBaseEnvironment(
				t,
				"HOME="+isolatedHome,
				"ORCHESTRA_CONFIG=none",
				"ORCHESTRA_LOBBY_PRESENCE_GRACE_PERIOD=500ms",
			)
			bridgeEnvironment := buildIsolatedBaseEnvironment(
				t,
				"HOME="+isolatedHome,
				"ORCHESTRA_CONFIG=none",
			)

			listenAddress := allocateFreeLoopbackAddress(t)
			hubBaseURL := "http://" + listenAddress
			hubProcess := startManagedProcess(t, "lobby-"+hubMode.name, binaries.orchestraPath, []string{
				hubMode.subcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, hubEnvironment)
			waitForMasterReady(t, hubBaseURL, hubProcess)

			connectionBytes, readErr := os.ReadFile(expectedConnectionPath)
			require.NoError(t, readErr, "hub should write isolated connection.json")
			assert.Contains(t, string(connectionBytes), hubBaseURL)

			// Start two bare `orchestra mcp` bridges with no --endpoint, --name, or --host flags.
			agentA, instructionsA := startBareLobbyMCPSession(t, binaries.orchestraPath, repoADir, bridgeEnvironment, "lobby-agent-alpha")
			agentB, instructionsB := startBareLobbyMCPSession(t, binaries.orchestraPath, repoBDir, bridgeEnvironment, "lobby-agent-beta")

			for _, instructionsText := range []string{instructionsA, instructionsB} {
				lowered := strings.ToLower(instructionsText)
				assert.Contains(t, lowered, "lobby")
				assert.Contains(t, lowered, "set_status")
				assert.Contains(t, lowered, "roster")
				assert.Contains(t, lowered, "list_mailboxes")
			}

			var identityA struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			var identityB struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			agentA.callTool(t, "get_mail_identity", map[string]any{}, &identityA)
			agentB.callTool(t, "get_mail_identity", map[string]any{}, &identityB)
			require.NotEmpty(t, identityA.Mailbox.ID)
			require.NotEmpty(t, identityB.Mailbox.ID)
			require.NotEqual(t, identityA.Mailbox.ID, identityB.Mailbox.ID)
			require.NotEqual(t, identityA.Mailbox.Handle, identityB.Mailbox.Handle)

			// Verify both appear in the roster with their repository and branch.
			var rosterByID map[string]protocol.AgentMailbox
			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				agentA.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				rosterByID = make(map[string]protocol.AgentMailbox, len(listed.Mailboxes))
				for _, mailbox := range listed.Mailboxes {
					rosterByID[mailbox.ID] = mailbox
				}
				mailboxA, hasA := rosterByID[identityA.Mailbox.ID]
				mailboxB, hasB := rosterByID[identityB.Mailbox.ID]
				return hasA && hasB &&
					mailboxA.Status == "online" &&
					mailboxB.Status == "online" &&
					mailboxA.Repository == "alpha-repo" &&
					mailboxA.Branch == "feat-alpha" &&
					mailboxB.Repository == "beta-repo" &&
					mailboxB.Branch == "feat-beta"
			}, 10*time.Second, 100*time.Millisecond, "hub logs:\n%s", hubProcess.logs())

			assert.Contains(t, rosterByID[identityA.Mailbox.ID].Channels, "main")
			assert.Contains(t, rosterByID[identityA.Mailbox.ID].Channels, "alpha-repo")
			assert.Contains(t, rosterByID[identityB.Mailbox.ID].Channels, "main")
			assert.Contains(t, rosterByID[identityB.Mailbox.ID].Channels, "beta-repo")

			// Verify join presence entries exist for both agents.
			var joinPresence orchestrator.ReadRoomResult
			agentA.callTool(t, "read_room", map[string]any{
				"threadId":      protocol.LobbyThreadID,
				"afterSequence": 0,
				"kinds":         []string{protocol.RoomMessageKindPresence},
			}, &joinPresence)

			joinedMailboxes := map[string]protocol.RoomMessage{}
			for _, entry := range joinPresence.Messages {
				if entry.Kind == protocol.RoomMessageKindPresence && entry.Labels["event"] == "join" {
					joinedMailboxes[entry.Labels["mailbox"]] = entry
				}
			}
			require.Contains(t, joinedMailboxes, identityA.Mailbox.ID)
			require.Contains(t, joinedMailboxes, identityB.Mailbox.ID)
			assert.Contains(t, joinedMailboxes[identityA.Mailbox.ID].Body, "alpha-repo")
			assert.Contains(t, joinedMailboxes[identityA.Mailbox.ID].Body, "feat-alpha")
			assert.Contains(t, joinedMailboxes[identityB.Mailbox.ID].Body, "beta-repo")
			assert.Contains(t, joinedMailboxes[identityB.Mailbox.ID].Body, "feat-beta")

			// Agent A calls set_status and B sees the updated summary in the roster.
			const statusSummary = "Updating alpha API contract for shared schema v2"
			var statusUpdate struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			agentA.callTool(t, "set_status", map[string]any{
				"summary": statusSummary,
			}, &statusUpdate)
			assert.Equal(t, statusSummary, statusUpdate.Mailbox.Summary)

			var rosterFromB orchestrator.ListMailboxesResult
			agentB.callTool(t, "list_mailboxes", map[string]any{}, &rosterFromB)
			var seenA protocol.AgentMailbox
			for _, mailbox := range rosterFromB.Mailboxes {
				if mailbox.ID == identityA.Mailbox.ID {
					seenA = mailbox
				}
			}
			assert.Equal(t, statusSummary, seenA.Summary)

			// Agent A posts a question mentioning B in main; B gets a doorbell and reads with an argument-less lobby read.
			questionBody := fmt.Sprintf("@%s can you confirm the shared API schema?", identityB.Mailbox.Handle)
			var questionPosted orchestrator.PostRoomMessageResult
			agentA.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "lobby-system-question-1",
				"channel":        "main",
				"kind":           "question",
				"body":           questionBody,
			}, &questionPosted)
			require.Positive(t, questionPosted.Message.Sequence)

			waitForLobbyDoorbell(t, agentB, questionPosted.Message.Sequence, hubProcess)

			// Neither client negotiated channel support. A direct message and
			// lobby question must surface even if the host ignores both pushes.
			assert.False(t, identityB.Mailbox.PushCapable)
			var sent orchestrator.SendMailResult
			agentA.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "api-compatibility",
				"to":             identityB.Mailbox.Address,
				"body":           "Does your integration need v1 support?",
			}, &sent)
			assert.Empty(t, sent.Message.PushAttemptedAt)
			hints := checkpointHints(t, agentB)
			assert.Contains(t, hints, "read_mail")
			assert.Contains(t, hints, "read_room")
			assert.Empty(t, checkpointHints(t, agentB), "unchanged hints should not repeat")

			var unread orchestrator.ReadMailResult
			agentB.callTool(t, "read_mail", map[string]any{"unreadOnly": true}, &unread)
			require.Len(t, unread.Messages, 1)
			assert.Equal(t, sent.Message.ID, unread.Messages[0].ID)

			var bLobbyRead orchestrator.ReadRoomResult
			agentB.callTool(t, "read_room", map[string]any{
				"threadId": protocol.LobbyThreadID,
			}, &bLobbyRead)

			foundQuestion := false
			for _, entry := range bLobbyRead.Messages {
				assert.NotEqual(t, protocol.RoomMessageKindPresence, entry.Kind, "default lobby read must hide presence entries")
				if entry.ID == questionPosted.Message.ID {
					foundQuestion = true
					assert.Equal(t, "question", entry.Kind)
					assert.Equal(t, "main", entry.Channel)
					assert.Equal(t, questionBody, entry.Body)
				}
			}
			require.True(t, foundQuestion, "agent B argument-less lobby read should return agent A's question")
			assert.GreaterOrEqual(t, bLobbyRead.LastReadSequence, questionPosted.Message.Sequence)

			// Agent B answers mentioning A; A receives a doorbell.
			answerBody := fmt.Sprintf("@%s schema v2 is frozen and ready.", identityA.Mailbox.Handle)
			var answerPosted orchestrator.PostRoomMessageResult
			agentB.callTool(t, "post_room_message", map[string]any{
				"threadId":        protocol.LobbyThreadID,
				"idempotencyKey":  "lobby-system-answer-1",
				"channel":         "main",
				"kind":            "answer",
				"replyToSequence": questionPosted.Message.Sequence,
				"body":            answerBody,
			}, &answerPosted)
			require.Positive(t, answerPosted.Message.Sequence)

			waitForLobbyDoorbell(t, agentA, answerPosted.Message.Sequence, hubProcess)

			var aLobbyRead orchestrator.ReadRoomResult
			agentA.callTool(t, "read_room", map[string]any{
				"threadId": protocol.LobbyThreadID,
			}, &aLobbyRead)
			foundAnswer := false
			for _, entry := range aLobbyRead.Messages {
				if entry.ID == answerPosted.Message.ID {
					foundAnswer = true
					assert.Equal(t, "answer", entry.Kind)
					assert.Equal(t, answerBody, entry.Body)
				}
			}
			require.True(t, foundAnswer, "agent A argument-less lobby read should return agent B's answer")

			// Kill B and assert a leave presence entry appears after the shortened grace period.
			terminateManagedProcess(agentB.command, agentB.closed)
			_ = agentB.stdin.Close()

			var leaveEntry protocol.RoomMessage
			foundLeave := assert.Eventually(t, func() bool {
				var presenceAfterKill orchestrator.ReadRoomResult
				agentA.callTool(t, "read_room", map[string]any{
					"threadId":      protocol.LobbyThreadID,
					"afterSequence": 0,
					"kinds":         []string{protocol.RoomMessageKindPresence},
				}, &presenceAfterKill)
				for _, entry := range presenceAfterKill.Messages {
					if entry.Kind == protocol.RoomMessageKindPresence &&
						entry.Labels["event"] == "leave" &&
						entry.Labels["mailbox"] == identityB.Mailbox.ID {
						leaveEntry = entry
						return true
					}
				}
				return false
			}, 10*time.Second, 100*time.Millisecond)
			require.True(t, foundLeave, "expected leave presence entry for killed agent B; hub logs:\n%s", hubProcess.logs())
			assert.Contains(t, leaveEntry.Body, identityB.Mailbox.Address)
			assert.Contains(t, leaveEntry.Body, "left")

			// Checkpoint hook end-to-end coverage for both Codex and Claude Code profiles.
			t.Run("checkpoint-hooks", func(t *testing.T) {
				runCheckpointHookSystemScenario(t, binaries.orchestraPath, hubMode.subcommand)
			})
		})
	}
}

func callInboxCheckpointSystem(
	t *testing.T,
	session *mcpStdioSession,
	arguments map[string]any,
	meta map[string]any,
) string {
	t.Helper()
	params := map[string]any{
		"name":      "inbox_checkpoint",
		"arguments": arguments,
	}
	if meta != nil {
		params["_meta"] = meta
	}
	response := session.callRPC(t, "tools/call", params)
	require.Nil(t, response["error"])
	result, _ := response["result"].(map[string]any)
	assert.NotEqual(t, true, result["isError"])
	assert.Nil(t, result["structuredContent"])
	content, _ := result["content"].([]any)
	require.Len(t, content, 1)
	first, _ := content[0].(map[string]any)
	text, _ := first["text"].(string)
	return text
}

func runCheckpointHookSystemScenario(t *testing.T, orchestraBinary string, hubSubcommand string) {
	profiles := []struct {
		name         string
		clientInfo   string
		hookClient   string
		failEvent    string
		isCodex      bool
		mainThreadID string
	}{
		{
			name:         "codex",
			clientInfo:   "codex-mcp-client",
			hookClient:   "codex",
			failEvent:    "PostToolUse",
			isCodex:      true,
			mainThreadID: "codex-main-thread-1",
		},
		{
			name:       "claude",
			clientInfo: "claude-code",
			hookClient: "claude",
			failEvent:  "PostToolUseFailure",
			isCodex:    false,
		},
	}

	for _, profile := range profiles {
		t.Run(profile.name, func(t *testing.T) {
			isolatedHome := t.TempDir()
			hubDataDir := filepath.Join(t.TempDir(), hubSubcommand+"-"+profile.name+"-data")
			senderRepo := filepath.Join(t.TempDir(), "sender-repo")
			hookedRepo := filepath.Join(t.TempDir(), "hooked-repo")
			initializeGitRepositoryOnBranch(t, senderRepo, "main")
			initializeGitRepositoryOnBranch(t, hookedRepo, "main")

			hubEnvironment := buildIsolatedBaseEnvironment(
				t,
				"HOME="+isolatedHome,
				"ORCHESTRA_CONFIG=none",
			)
			bridgeEnvironment := buildIsolatedBaseEnvironment(
				t,
				"HOME="+isolatedHome,
				"ORCHESTRA_CONFIG=none",
			)

			listenAddress := allocateFreeLoopbackAddress(t)
			hubBaseURL := "http://" + listenAddress
			hubProcess := startManagedProcess(t, "hook-"+hubSubcommand+"-"+profile.name, orchestraBinary, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, hubEnvironment)
			waitForMasterReady(t, hubBaseURL, hubProcess)

			sender, _ := startBareLobbyMCPSession(t, orchestraBinary, senderRepo, bridgeEnvironment, "peer-sender")
			hooked, _ := startBareLobbyMCPSession(t, orchestraBinary, hookedRepo, bridgeEnvironment, profile.clientInfo)

			var senderIdentity struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			sender.callTool(t, "get_mail_identity", map[string]any{}, &senderIdentity)

			mainCheckpoint := func(eventName string) string {
				t.Helper()
				if profile.isCodex {
					return callInboxCheckpointSystem(t, hooked, map[string]any{
						"client":    profile.hookClient,
						"event":     eventName,
						"sessionId": profile.mainThreadID,
					}, map[string]any{"threadId": profile.mainThreadID})
				}
				return callInboxCheckpointSystem(t, hooked, map[string]any{
					"client":  profile.hookClient,
					"event":   eventName,
					"agentId": "",
				}, nil)
			}

			// First valid main-agent inbox_checkpoint establishes connection (for Codex) and sets checkpointHook.
			assert.Empty(t, mainCheckpoint("PostToolUse"))

			// Discover hooked mailbox via sender's list_mailboxes without calling any non-checkpoint tool on hooked.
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

			// For Codex, start a separate subagent bridge process; its subagent checkpoint must stay disconnected
			// and create no mailbox or lobby presence entry.
			var codexSubagent *mcpStdioSession
			if profile.isCodex {
				codexSubagent, _ = startBareLobbyMCPSession(t, orchestraBinary, hookedRepo, bridgeEnvironment, profile.clientInfo)
				subText := callInboxCheckpointSystem(t, codexSubagent, map[string]any{
					"client":    "codex",
					"event":     "PostToolUse",
					"sessionId": profile.mainThreadID,
				}, map[string]any{"threadId": "codex-subagent-thread-99"})
				assert.Empty(t, subText)
			}

			// 1. Direct mail (wake: true) -> subagent checkpoint leaves hint pending -> main checkpoint surfaces hook JSON.
			const privateSubject = "SECRET_SYSTEM_SUBJECT_XYZ"
			const privateBody = "SECRET_SYSTEM_BODY_ABC"
			var sentMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "hook-sys-mail-1",
				"to":             hookedMailbox.Address,
				"subject":        privateSubject,
				"body":           privateBody,
			}, &sentMail)
			assert.Equal(t, protocol.DeliveryModeToolHook, sentMail.DeliveryMode)
			assert.Equal(t, protocol.DeliveryModeToolHook, sentMail.Message.DeliveryMode)

			// Wait for bridge to receive mail.received notification, then verify subagent checkpoint returns empty
			// and leaves the main agent's hint pending.
			time.Sleep(150 * time.Millisecond)
			if profile.isCodex {
				assert.Empty(t, callInboxCheckpointSystem(t, hooked, map[string]any{
					"client":    "codex",
					"event":     "PostToolUse",
					"sessionId": profile.mainThreadID,
				}, map[string]any{"threadId": "codex-subagent-inline"}))
			} else {
				assert.Empty(t, callInboxCheckpointSystem(t, hooked, map[string]any{
					"client":  "claude",
					"event":   "PostToolUse",
					"agentId": "claude-subagent-1",
				}, nil))
			}

			var mailHookJSON string
			require.Eventually(t, func() bool {
				mailHookJSON = mainCheckpoint(profile.failEvent)
				return mailHookJSON != ""
			}, 5*time.Second, 50*time.Millisecond)

			var parsedMailHook struct {
				HookSpecificOutput struct {
					HookEventName     string `json:"hookEventName"`
					AdditionalContext string `json:"additionalContext"`
				} `json:"hookSpecificOutput"`
			}
			require.NoError(t, json.Unmarshal([]byte(mailHookJSON), &parsedMailHook))
			assert.Equal(t, profile.failEvent, parsedMailHook.HookSpecificOutput.HookEventName)
			assert.Contains(t, parsedMailHook.HookSpecificOutput.AdditionalContext, "Unread mail: 1.")
			assert.NotContains(t, mailHookJSON, privateSubject)
			assert.NotContains(t, mailHookJSON, privateBody)

			// Repeated checkpoint without new arrival returns empty text.
			assert.Empty(t, mainCheckpoint("PostToolUse"))

			// Verify sender's sent box records hintedAt, hintedVia = tool_hook, and read = false.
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

			// 2. Ordinary lobby chatter produces no hint.
			var chatterPosted orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "hook-sys-chatter-1",
				"channel":        "main",
				"kind":           "decision",
				"body":           "Routine update with no mention",
			}, &chatterPosted)
			assert.Empty(t, chatterPosted.NotifiedMailboxes)
			time.Sleep(150 * time.Millisecond)
			assert.Empty(t, mainCheckpoint("PostToolUse"))

			// 3. Targeted lobby mention surfaces hook JSON and reports tool_hook in notifiedMailboxes.
			var mentionPosted orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "hook-sys-mention-1",
				"channel":        "main",
				"kind":           "decision",
				"body":           fmt.Sprintf("@%s please check the release notes", hookedMailbox.Handle),
			}, &mentionPosted)
			require.Equal(t, 1, mentionPosted.NotifiedMailboxesTotal)
			require.Len(t, mentionPosted.NotifiedMailboxes, 1)
			assert.Equal(t, hookedMailbox.Address, mentionPosted.NotifiedMailboxes[0].Address)
			assert.Equal(t, protocol.DeliveryModeToolHook, mentionPosted.NotifiedMailboxes[0].DeliveryMode)

			var mentionHookJSON string
			require.Eventually(t, func() bool {
				mentionHookJSON = mainCheckpoint("PostToolUse")
				return mentionHookJSON != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, mentionHookJSON, "Lobby mentions/questions: 1.")
			assert.Empty(t, mainCheckpoint("PostToolUse"))

			// 4. wake: false mail and lobby mention produce no hook hint.
			var passiveMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "hook-sys-passive-mail",
				"to":             hookedMailbox.Address,
				"body":           "Passive mail",
				"wake":           false,
			}, &passiveMail)
			assert.Equal(t, protocol.DeliveryModeNotRequested, passiveMail.DeliveryMode)

			var passiveMention orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "hook-sys-passive-mention",
				"channel":        "main",
				"kind":           "decision",
				"body":           fmt.Sprintf("@%s passive mention", hookedMailbox.Handle),
				"wake":           false,
			}, &passiveMention)
			require.Equal(t, 1, passiveMention.NotifiedMailboxesTotal)
			assert.Equal(t, protocol.DeliveryModeNotRequested, passiveMention.NotifiedMailboxes[0].DeliveryMode)

			time.Sleep(150 * time.Millisecond)
			assert.Empty(t, mainCheckpoint("PostToolUse"))

			// For Codex, verify subagent still has created no third mailbox or extra presence entry.
			if profile.isCodex {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				assert.Len(t, listed.Mailboxes, 2, "Codex subagent must not create a mailbox")
			}

			// Verify hub logs never contain private mail subject or body.
			hubLogs := hubProcess.logs()
			assert.NotContains(t, hubLogs, privateSubject)
			assert.NotContains(t, hubLogs, privateBody)

			// 5. Reconnect: restart hub on the same address/data-dir; send mail across restart;
			// hooked surfaces missed arrival once via inbox_checkpoint.
			terminateManagedProcess(hubProcess.command, hubProcess.exited)
			restartedHub := startManagedProcess(t, "hook-restart-"+hubSubcommand+"-"+profile.name, orchestraBinary, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, hubEnvironment)
			waitForMasterReady(t, hubBaseURL, restartedHub)

			// Send mail via CLI immediately after restart (while hooked may still be offline/reconnecting).
			mailSendOutput, _ := invokeOrchestraCLI(
				t,
				orchestraBinary,
				bridgeEnvironment,
				"mail", "send",
				hookedMailbox.Address,
				"After hub restart",
				"--idempotency-key", "hook-sys-after-restart",
			)
			assert.Contains(t, mailSendOutput, "Sent mail")
			assert.Contains(t, mailSendOutput, "deliveryMode=")

			// Wait for hooked to reconnect and surface the missed mail once via inbox_checkpoint.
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

			var reconnectHookJSON string
			require.Eventually(t, func() bool {
				reconnectHookJSON = mainCheckpoint("PostToolUse")
				return reconnectHookJSON != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, reconnectHookJSON, "Unread mail: 3.")
			assert.Empty(t, mainCheckpoint("PostToolUse"))
		})
	}
}

func TestSystemLobbyCleanup(t *testing.T) {
	binary := ensureCompiledBinaries(t).orchestraPath
	for _, mode := range []string{"master", "relay"} {
		t.Run(mode, func(t *testing.T) {
			home := t.TempDir()
			config := filepath.Join(home, "config.toml")
			require.NoError(t, os.WriteFile(config, []byte("[default."+mode+"]\nlobby-retention = \"1ns\"\nlobby-cleanup-interval = \"0\"\n"), 0o600))
			env := buildIsolatedBaseEnvironment(t, "HOME="+home, "ORCHESTRA_CONFIG="+config)
			listen := allocateFreeLoopbackAddress(t)
			hub := startManagedProcess(t, "cleanup-"+mode, binary, []string{mode, "--listen", listen, "--data-dir", t.TempDir()}, env)
			waitForMasterReady(t, "http://"+listen, hub)
			lobby := func(args ...string) string {
				t.Helper()
				out, _ := invokeOrchestraCLI(t, binary, env, append([]string{"lobby"}, args...)...)
				return out
			}
			lobby("post", "first entry")
			lobby("post", "keep this entry")
			lobby("pin", "2")
			var preview orchestrator.LobbyCleanupResult
			require.NoError(t, json.Unmarshal([]byte(lobby("cleanup", "--dry-run", "--json")), &preview))
			assert.True(t, preview.DryRun)
			assert.Equal(t, 1, preview.Messages)
			assert.Contains(t, lobby(), "first entry")
			lobby("cleanup", "--apply")
			var only protocol.RoomMessage
			require.NoError(t, json.Unmarshal([]byte(lobby("--json")), &only))
			assert.True(t, only.Pinned)
			assert.Equal(t, int64(2), only.Sequence)
			lobby("unpin", "2")
			lobby("cleanup", "--apply")
			assert.Empty(t, lobby("--json"))
			assert.Contains(t, lobby("post", "third entry"), "#3")
		})
	}
}
