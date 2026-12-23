//go:build system

package systemtest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
)

const antigravityHostHelperEnv = "ORCHESTRA_ANTIGRAVITY_HOST_HELPER"

type agyHostHelperCommand struct {
	Op        string         `json:"op"`
	ViaShell  bool           `json:"viaShell,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
	ToolName  string         `json:"toolName,omitempty"`
	Arguments map[string]any `json:"arguments,omitempty"`
	Meta      map[string]any `json:"meta,omitempty"`
}

type agyHostHelperReply struct {
	OK      bool            `json:"ok"`
	Error   string          `json:"error,omitempty"`
	HostPID int             `json:"hostPid,omitempty"`
	Stdout  string          `json:"stdout,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
}

// TestAntigravityHostHelperProcess acts as a real Antigravity host process so
// `orchestra mcp` and `orchestra mcp hook antigravity` share a genuine OS parent
// PID (both 1-hop direct and 2-hop `sh -c`) without test-only production flags.
func TestAntigravityHostHelperProcess(t *testing.T) {
	if os.Getenv(antigravityHostHelperEnv) != "1" {
		return
	}
	orchestraBinary := os.Getenv("ORCHESTRA_HELPER_BINARY")
	workspaceDir := os.Getenv("ORCHESTRA_HELPER_WORKSPACE")
	mailName := os.Getenv("ORCHESTRA_HELPER_MAIL_NAME")

	args := []string{"mcp"}
	if mailName != "" {
		args = append(args, "--name", mailName)
	}
	bridgeCmd := exec.CommandContext(context.Background(), orchestraBinary, args...)
	bridgeCmd.Dir = workspaceDir
	bridgeCmd.Env = os.Environ()
	bridgeStdin, err := bridgeCmd.StdinPipe()
	if err != nil {
		fmt.Fprintf(os.Stderr, "stdin pipe: %v\n", err)
		os.Exit(2)
	}
	bridgeStdout, err := bridgeCmd.StdoutPipe()
	if err != nil {
		fmt.Fprintf(os.Stderr, "stdout pipe: %v\n", err)
		os.Exit(2)
	}
	bridgeCmd.Stderr = io.Discard
	if err := bridgeCmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "start bridge: %v\n", err)
		os.Exit(2)
	}
	defer func() {
		_ = bridgeStdin.Close()
		_ = bridgeCmd.Wait()
	}()

	bridgeReader := bufio.NewScanner(bridgeStdout)
	bridgeReader.Buffer(make([]byte, 64*1024), 4*1024*1024)
	nextRPCID := int64(0)
	sendBridgeRPC := func(method string, params map[string]any, expectReply bool) (map[string]any, error) {
		msg := map[string]any{
			"jsonrpc": "2.0",
			"method":  method,
			"params":  params,
		}
		var targetID int64
		if expectReply {
			nextRPCID++
			targetID = nextRPCID
			msg["id"] = targetID
		}
		encoded, marshalErr := json.Marshal(msg)
		if marshalErr != nil {
			return nil, marshalErr
		}
		if _, writeErr := bridgeStdin.Write(append(encoded, '\n')); writeErr != nil {
			return nil, writeErr
		}
		if !expectReply {
			return nil, nil
		}
		for bridgeReader.Scan() {
			var parsed map[string]any
			if json.Unmarshal(bridgeReader.Bytes(), &parsed) != nil {
				continue
			}
			if idFloat, ok := parsed["id"].(float64); ok && int64(idFloat) == targetID {
				return parsed, nil
			}
		}
		if scanErr := bridgeReader.Err(); scanErr != nil {
			return nil, scanErr
		}
		return nil, io.EOF
	}

	if _, initErr := sendBridgeRPC("initialize", map[string]any{
		"protocolVersion": "2025-11-25",
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "antigravity-client", "version": "v1.0.0"},
	}, true); initErr != nil {
		t.Fatalf("initialize: %v", initErr)
	}
	if _, notifErr := sendBridgeRPC("notifications/initialized", map[string]any{}, false); notifErr != nil {
		t.Fatalf("initialized: %v", notifErr)
	}

	writeReply := func(reply agyHostHelperReply) {
		reply.HostPID = os.Getpid()
		encoded, _ := json.Marshal(reply)
		_, _ = fmt.Fprintf(os.Stdout, "%s\n", encoded)
	}
	writeReply(agyHostHelperReply{OK: true})

	commandScanner := bufio.NewScanner(os.Stdin)
	commandScanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for commandScanner.Scan() {
		var cmd agyHostHelperCommand
		if err := json.Unmarshal(commandScanner.Bytes(), &cmd); err != nil {
			writeReply(agyHostHelperReply{OK: false, Error: err.Error()})
			continue
		}
		switch cmd.Op {
		case "shutdown":
			writeReply(agyHostHelperReply{OK: true})
			return
		case "hook":
			payloadBytes, _ := json.Marshal(cmd.Payload)
			hookCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var hookCmd *exec.Cmd
			if cmd.ViaShell && runtime.GOOS != "windows" {
				// Compound command keeps `/bin/sh` as an intermediate process (2 hops).
				shellLine := fmt.Sprintf("true && '%s' mcp hook antigravity", strings.ReplaceAll(orchestraBinary, "'", `'\''`))
				hookCmd = exec.CommandContext(hookCtx, "/bin/sh", "-c", shellLine)
			} else {
				hookCmd = exec.CommandContext(hookCtx, orchestraBinary, "mcp", "hook", "antigravity")
			}
			hookCmd.Dir = workspaceDir
			hookCmd.Env = os.Environ()
			hookCmd.Stdin = bytes.NewReader(payloadBytes)
			var stdoutBuf, stderrBuf bytes.Buffer
			hookCmd.Stdout = &stdoutBuf
			hookCmd.Stderr = &stderrBuf
			runErr := hookCmd.Run()
			cancel()
			if runErr != nil {
				writeReply(agyHostHelperReply{OK: false, Error: fmt.Sprintf("%v: %s", runErr, stderrBuf.String())})
				continue
			}
			writeReply(agyHostHelperReply{OK: true, Stdout: strings.TrimSpace(stdoutBuf.String())})
		case "tool":
			params := map[string]any{
				"name":      cmd.ToolName,
				"arguments": cmd.Arguments,
			}
			if len(cmd.Meta) > 0 {
				params["_meta"] = cmd.Meta
			}
			rpcReply, rpcErr := sendBridgeRPC("tools/call", params, true)
			if rpcErr != nil {
				writeReply(agyHostHelperReply{OK: false, Error: rpcErr.Error()})
				continue
			}
			rawResult, _ := json.Marshal(rpcReply)
			writeReply(agyHostHelperReply{OK: true, Result: rawResult})
		default:
			writeReply(agyHostHelperReply{OK: false, Error: "unknown op " + cmd.Op})
		}
	}
}

type managedAgyHost struct {
	t       *testing.T
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	scanner *bufio.Scanner
	hostPID int
}

func startManagedAgyHost(
	t *testing.T,
	orchestraBinary string,
	workspaceDir string,
	baseEnv []string,
	mailName string,
) *managedAgyHost {
	t.Helper()
	testBinary, err := os.Executable()
	require.NoError(t, err)

	cmd := exec.CommandContext(context.Background(), testBinary, "-test.run=^TestAntigravityHostHelperProcess$")
	cmd.Dir = workspaceDir
	cmd.Env = append(append([]string(nil), baseEnv...),
		antigravityHostHelperEnv+"=1",
		"ORCHESTRA_HELPER_BINARY="+orchestraBinary,
		"ORCHESTRA_HELPER_WORKSPACE="+workspaceDir,
		"ORCHESTRA_HELPER_MAIL_NAME="+mailName,
	)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	require.NoError(t, cmd.Start())

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	if !scanner.Scan() {
		_ = cmd.Wait()
		require.Failf(t, "host helper startup failed", "stderr: %s", stderrBuf.String())
	}
	var ready agyHostHelperReply
	require.NoError(t, json.Unmarshal(scanner.Bytes(), &ready))
	require.True(t, ready.OK, "host helper not ready: %s", ready.Error)

	host := &managedAgyHost{
		t:       t,
		cmd:     cmd,
		stdin:   stdin,
		scanner: scanner,
		hostPID: ready.HostPID,
	}
	t.Cleanup(func() {
		_, _ = host.sendNoAssert(agyHostHelperCommand{Op: "shutdown"})
		_ = stdin.Close()
		_ = cmd.Wait()
	})
	return host
}

func (host *managedAgyHost) sendNoAssert(command agyHostHelperCommand) (agyHostHelperReply, error) {
	encoded, err := json.Marshal(command)
	if err != nil {
		return agyHostHelperReply{}, err
	}
	if _, err := host.stdin.Write(append(encoded, '\n')); err != nil {
		return agyHostHelperReply{}, err
	}
	if !host.scanner.Scan() {
		if scanErr := host.scanner.Err(); scanErr != nil {
			return agyHostHelperReply{}, scanErr
		}
		return agyHostHelperReply{}, io.EOF
	}
	var reply agyHostHelperReply
	if err := json.Unmarshal(host.scanner.Bytes(), &reply); err != nil {
		return agyHostHelperReply{}, err
	}
	return reply, nil
}

func (host *managedAgyHost) runHook(viaShell bool, conversationID string, rootConversationID string, invocationNum int) string {
	host.t.Helper()
	reply, err := host.sendNoAssert(agyHostHelperCommand{
		Op:       "hook",
		ViaShell: viaShell,
		Payload: map[string]any{
			"hookEventName":      "PreInvocation",
			"conversationId":     conversationID,
			"rootConversationId": rootConversationID,
			"invocationNum":      invocationNum,
		},
	})
	require.NoError(host.t, err)
	require.True(host.t, reply.OK, "hook failed: %s", reply.Error)
	return reply.Stdout
}

func (host *managedAgyHost) callTool(name string, args map[string]any, meta map[string]any) map[string]any {
	host.t.Helper()
	reply, err := host.sendNoAssert(agyHostHelperCommand{
		Op:        "tool",
		ToolName:  name,
		Arguments: args,
		Meta:      meta,
	})
	require.NoError(host.t, err)
	require.True(host.t, reply.OK, "tool call %s failed: %s", name, reply.Error)
	var parsed map[string]any
	require.NoError(host.t, json.Unmarshal(reply.Result, &parsed))
	return parsed
}

func extractAntigravityInjectedHint(t *testing.T, hookOutput string) string {
	t.Helper()
	var parsed struct {
		InjectSteps []struct {
			SystemMessage *struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
		TerminationBehavior string `json:"terminationBehavior"`
	}
	require.NoError(t, json.Unmarshal([]byte(hookOutput), &parsed))
	if len(parsed.InjectSteps) == 0 {
		return ""
	}
	require.Len(t, parsed.InjectSteps, 1)
	require.NotNil(t, parsed.InjectSteps[0].SystemMessage)
	assert.Empty(t, parsed.TerminationBehavior)
	return parsed.InjectSteps[0].SystemMessage.SystemMessage
}

func TestSystemAntigravityCheckpointEndToEnd(t *testing.T) {
	orchestraBinary := ensureCompiledBinaries(t).orchestraPath
	for _, hubSubcommand := range []string{"master", "relay"} {
		t.Run(hubSubcommand, func(t *testing.T) {
			isolatedHome := t.TempDir()
			hubDataDir := filepath.Join(t.TempDir(), "agy-"+hubSubcommand+"-data")
			sharedWorkspace := filepath.Join(t.TempDir(), "shared-workspace")
			senderRepo := filepath.Join(t.TempDir(), "sender-repo")
			initializeGitRepositoryOnBranch(t, sharedWorkspace, "main")
			initializeGitRepositoryOnBranch(t, senderRepo, "main")

			env := buildIsolatedBaseEnvironment(
				t,
				"HOME="+isolatedHome,
				"ORCHESTRA_CONFIG=none",
			)

			listenAddress := allocateFreeLoopbackAddress(t)
			hubBaseURL := "http://" + listenAddress
			hubProcess := startManagedProcess(t, "agy-hook-"+hubSubcommand, orchestraBinary, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, env)
			waitForMasterReady(t, hubBaseURL, hubProcess)

			sender, _ := startBareLobbyMCPSession(t, orchestraBinary, senderRepo, env, "peer-sender")
			var senderIdentity struct {
				Mailbox protocol.AgentMailbox `json:"mailbox"`
			}
			sender.callTool(t, "get_mail_identity", map[string]any{}, &senderIdentity)

			// Start TWO concurrent Antigravity host processes in the SAME workspace.
			hostA := startManagedAgyHost(t, orchestraBinary, sharedWorkspace, env, "agy-alpha")
			hostB := startManagedAgyHost(t, orchestraBinary, sharedWorkspace, env, "agy-beta")
			require.NotEqual(t, hostA.hostPID, hostB.hostPID)

			// Wait for both Antigravity mailboxes to register online on the hub.
			var mailboxA, mailboxB protocol.AgentMailbox
			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				foundA, foundB := false, false
				for _, mailbox := range listed.Mailboxes {
					if mailbox.Status != "online" {
						continue
					}
					switch mailbox.Handle {
					case "agy-alpha":
						mailboxA = mailbox
						foundA = true
					case "agy-beta":
						mailboxB = mailbox
						foundB = true
					}
				}
				return foundA && foundB
			}, 10*time.Second, 100*time.Millisecond)
			assert.False(t, mailboxA.CheckpointHook, "tool_hook must not be reported before hook is observed")
			assert.False(t, mailboxB.CheckpointHook)

			// Before hook is observed, get_mail_identity reports orchestra_call with Antigravity setup guidance.
			identityBefore := hostA.callTool("get_mail_identity", map[string]any{}, map[string]any{
				"antigravity.google/conversation_id":      "conv-a-root",
				"antigravity.google/root_conversation_id": "conv-a-root",
			})
			require.Nil(t, identityBefore["error"])
			identityResultBefore := identityBefore["result"].(map[string]any)
			structuredBefore := identityResultBefore["structuredContent"].(map[string]any)
			assert.Equal(t, string(protocol.DeliveryModeOrchestraCall), structuredBefore["deliveryMode"])
			assert.Contains(t, structuredBefore["deliveryHint"], "orchestra mcp install --harness antigravity --checkpoint-hook")

			// Subagent PreInvocation (conversationId != rootConversationId) returns {} and does not observe hook.
			assert.Equal(t, "{}", hostA.runHook(false, "conv-a-subagent", "conv-a-root", 0))

			// Main-agent PreInvocation on Session A (via 2-hop sh -c) and Session B (direct 1-hop) observe hooks.
			assert.Equal(t, "{}", hostA.runHook(true, "conv-a-root", "conv-a-root", 0))
			assert.Equal(t, "{}", hostB.runHook(false, "conv-b-root", "conv-b-root", 0))

			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				aHook, bHook := false, false
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID == mailboxA.ID && mailbox.CheckpointHook {
						aHook = true
					}
					if mailbox.ID == mailboxB.ID && mailbox.CheckpointHook {
						bHook = true
					}
				}
				return aHook && bHook
			}, 5*time.Second, 50*time.Millisecond)

			// 1. Send private direct mail ONLY to Session A.
			const privateSubject = "AGY_SYS_PRIVATE_SUBJECT"
			const privateBody = "AGY_SYS_PRIVATE_BODY"
			var sentToA orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "agy-sys-mail-a-1",
				"to":             mailboxA.Address,
				"subject":        privateSubject,
				"body":           privateBody,
			}, &sentToA)
			assert.Equal(t, protocol.DeliveryModeToolHook, sentToA.DeliveryMode)

			// Session A's subagent and Session B (same workspace!) must both see {}.
			time.Sleep(150 * time.Millisecond)
			assert.Equal(t, "{}", hostA.runHook(true, "conv-a-subagent-2", "conv-a-root", 0))
			assert.Equal(t, "{}", hostB.runHook(false, "conv-b-root", "conv-b-root", 1))

			// Session A sees exactly one hint via 2-hop sh -c PreInvocation, with no subject/body/sender.
			var hintA string
			require.Eventually(t, func() bool {
				out := hostA.runHook(true, "conv-a-root", "conv-a-root", 1)
				hintA = extractAntigravityInjectedHint(t, out)
				return hintA != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, hintA, "[Orchestra] Unread mail: 1.")
			assert.NotContains(t, hintA, privateSubject)
			assert.NotContains(t, hintA, privateBody)

			// Repeat PreInvocation returns {}.
			assert.Equal(t, "{}", hostA.runHook(true, "conv-a-root", "conv-a-root", 2))

			// Verify hintedAt/hintedVia = tool_hook and read = false in sender's sent box.
			require.Eventually(t, func() bool {
				var sentBox orchestrator.ReadMailResult
				sender.callTool(t, "read_mail", map[string]any{"box": "sent"}, &sentBox)
				for _, message := range sentBox.Messages {
					if message.ID == sentToA.Message.ID {
						return message.HintedAt != "" && message.HintedVia == protocol.HintViaToolHook && !message.Read
					}
				}
				return false
			}, 5*time.Second, 50*time.Millisecond)

			// 2. Targeted lobby mention for Session B surfaces ONLY to Session B, never Session A.
			var mentionB orchestrator.PostRoomMessageResult
			sender.callTool(t, "post_room_message", map[string]any{
				"threadId":       protocol.LobbyThreadID,
				"idempotencyKey": "agy-sys-mention-b-1",
				"channel":        "main",
				"kind":           "decision",
				"body":           "@agy-beta please verify the rollout",
			}, &mentionB)
			require.Equal(t, 1, mentionB.NotifiedMailboxesTotal)
			assert.Equal(t, protocol.DeliveryModeToolHook, mentionB.NotifiedMailboxes[0].DeliveryMode)

			time.Sleep(150 * time.Millisecond)
			assert.Equal(t, "{}", hostA.runHook(false, "conv-a-root", "conv-a-root", 3))
			var hintB string
			require.Eventually(t, func() bool {
				out := hostB.runHook(false, "conv-b-root", "conv-b-root", 2)
				hintB = extractAntigravityInjectedHint(t, out)
				return hintB != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, hintB, "Lobby mentions/questions: 1.")
			assert.Equal(t, "{}", hostB.runHook(false, "conv-b-root", "conv-b-root", 3))

			// 3. wake: false mail produces no hook hint.
			var passiveMail orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "agy-sys-passive-b",
				"to":             mailboxB.Address,
				"body":           "passive update",
				"wake":           false,
			}, &passiveMail)
			assert.Equal(t, protocol.DeliveryModeNotRequested, passiveMail.DeliveryMode)
			time.Sleep(150 * time.Millisecond)
			assert.Equal(t, "{}", hostB.runHook(false, "conv-b-root", "conv-b-root", 4))

			// 4. Multi-root ambiguity on Session A fails closed and reverts Session A to orchestra_call.
			var secondMailA orchestrator.SendMailResult
			sender.callTool(t, "send_mail", map[string]any{
				"idempotencyKey": "agy-sys-mail-a-2",
				"to":             mailboxA.Address,
				"body":           "second mail for A",
			}, &secondMailA)
			time.Sleep(150 * time.Millisecond)
			assert.Equal(t, "{}", hostA.runHook(false, "conv-a-other-root", "conv-a-other-root", 0))
			assert.Equal(t, "{}", hostA.runHook(false, "conv-a-root", "conv-a-root", 4))
			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID == mailboxA.ID {
						return !mailbox.CheckpointHook
					}
				}
				return false
			}, 5*time.Second, 50*time.Millisecond)

			// Verify hub logs never contain private mail subject or body.
			hubLogs := hubProcess.logs()
			assert.NotContains(t, hubLogs, privateSubject)
			assert.NotContains(t, hubLogs, privateBody)

			// 5. Hub restart + reconnect surfaces missed mail on Session B once.
			terminateManagedProcess(hubProcess.command, hubProcess.exited)
			restartedHub := startManagedProcess(t, "agy-hook-restart-"+hubSubcommand, orchestraBinary, []string{
				hubSubcommand,
				"--listen", listenAddress,
				"--data-dir", hubDataDir,
			}, env)
			waitForMasterReady(t, hubBaseURL, restartedHub)

			_, _ = invokeOrchestraCLI(
				t,
				orchestraBinary,
				env,
				"mail", "send",
				mailboxB.Address,
				"After restart for B",
				"--idempotency-key", "agy-sys-after-restart-b",
			)
			require.Eventually(t, func() bool {
				var listed orchestrator.ListMailboxesResult
				sender.callTool(t, "list_mailboxes", map[string]any{}, &listed)
				for _, mailbox := range listed.Mailboxes {
					if mailbox.ID == mailboxB.ID && mailbox.Status == "online" {
						return true
					}
				}
				return false
			}, 10*time.Second, 100*time.Millisecond)

			var reconnectHintB string
			require.Eventually(t, func() bool {
				out := hostB.runHook(false, "conv-b-root", "conv-b-root", 5)
				reconnectHintB = extractAntigravityInjectedHint(t, out)
				return reconnectHintB != ""
			}, 5*time.Second, 50*time.Millisecond)
			assert.Contains(t, reconnectHintB, "Unread mail: 2.")
			assert.Equal(t, "{}", hostB.runHook(false, "conv-b-root", "conv-b-root", 6))
		})
	}
}
