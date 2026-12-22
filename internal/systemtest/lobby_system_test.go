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
			assert.Empty(t, sent.Message.DeliveredPushAt)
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
