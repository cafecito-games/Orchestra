package cli_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/cli"
	"github.com/cafecito-games/Orchestra/internal/harness"
	"github.com/cafecito-games/Orchestra/internal/localstate"
	"github.com/cafecito-games/Orchestra/internal/mcpbridge"
	"github.com/cafecito-games/Orchestra/internal/orchestrator"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/cafecito-games/Orchestra/internal/selfupdate"
	"github.com/cafecito-games/Orchestra/internal/slave"
	"github.com/cafecito-games/Orchestra/internal/store"
	"github.com/cafecito-games/Orchestra/internal/workspace"
)

func TestCLIVersionAndHelp(t *testing.T) {
	noEnvironment := func(string) (string, bool) { return "", false }
	var stdout, stderr bytes.Buffer
	exitCode := cli.Run(t.Context(), []string{"version"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "orchestra ")
	assert.Contains(t, stdout.String(), "protocol v1")

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"version", "--json"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 0, exitCode)
	var versionPayload map[string]string
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &versionPayload))
	assert.Equal(t, protocol.EffectiveBuildVersion(), versionPayload["version"])
	assert.Equal(t, protocol.ProtocolVersion, versionPayload["protocolVersion"])
	assert.NotEmpty(t, versionPayload["goVersion"])

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"--help"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "Runtime Modes:")

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"slave", "--help"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "--require-acp")

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"relay", "--help"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 0, exitCode)
	assert.Contains(t, stdout.String(), "communication-only Agent Mail relay")
	assert.NotContains(t, stdout.String(), "--workspace-root")

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"slave", "--workspace-root", t.TempDir(), "--require-acp", "--acp-native-fallback", "claude-cli"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 2, exitCode)
	assert.Contains(t, stderr.String(), "--require-acp cannot be combined with --acp-native-fallback")

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"nonexistent"}, nil, &stdout, &stderr, noEnvironment)
	assert.Equal(t, 2, exitCode)
	assert.Contains(t, stderr.String(), "unknown subcommand")
}

func TestCLIOperatorCommandsAndSetupDoctor(t *testing.T) {
	const bearerToken = "cli-operator-secret"

	openedStore, err := store.Open(filepath.Join(t.TempDir(), "master-state"))
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: bearerToken,
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	canonicalRoots, err := slave.CanonicalizeWorkspaceRoots([]string{t.TempDir()})
	require.NoError(t, err)
	instanceCapacity := 4
	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		state.Nodes["worker-alpha"] = protocol.ComputeNode{
			ID:               "worker-alpha",
			Name:             "Worker Alpha",
			Kind:             "home-server",
			Platform:         "linux-amd64",
			Status:           "offline",
			LastSeen:         protocol.NowTimestamp(),
			Concurrency:      2,
			InstanceCapacity: &instanceCapacity,
			WorkspaceRoots:   canonicalRoots,
			Version:          "0.1.0",
			Harnesses: []protocol.HarnessProfile{{
				ID:         "claude-cli",
				Label:      "Claude Code",
				Available:  true,
				AuthMode:   "local-subscription",
				Models:     []string{"sonnet"},
				Transports: []string{protocol.TransportNativeCLI, protocol.TransportACP},
			}},
		}
		return nil
	})
	require.NoError(t, err)

	caller := orchestrator.CallerIdentity{Kind: "orchestrator-client", ClientID: "test-agent", SessionID: "sess-1"}
	createdThread, _, err := service.CreateThread(caller, orchestrator.CreateThreadInput{
		Title:   "CLI Inspection Thread",
		Summary: "Testing operator CLI subcommands",
		Attach:  true,
	})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(caller, orchestrator.SubmitTasksInput{
		ThreadID:       createdThread.ID,
		IdempotencyKey: "submit-cli-1",
		Tasks: []orchestrator.SubmittedTaskSpec{
			{
				ClientTaskID: "first",
				Title:        "Build module",
				Instructions: "Compile packages",
				Requirements: protocol.ExecutionRequirements{HarnessIDs: []string{"claude-cli"}},
			},
			{
				ClientTaskID: "second",
				Title:        "Verify tests",
				Instructions: "Execute test suite",
				Dependencies: []orchestrator.SubmittedDependency{{ClientTaskID: "first"}},
				Requirements: protocol.ExecutionRequirements{HarnessIDs: []string{"claude-cli"}},
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, submitted.Tasks, 2)

	_, err = openedStore.Mutate(func(state *store.State, mutation *store.Mutation) error {
		nowText := protocol.NowTimestamp()
		expiresAt := time.Now().UTC().Add(15 * time.Minute).Format(time.RFC3339Nano)
		state.Approvals["approval-test-1"] = protocol.ApprovalRequest{
			ID:            "approval-test-1",
			ThreadID:      createdThread.ID,
			TaskID:        submitted.Tasks[0].ID,
			RunID:         "run-test-1",
			InstanceID:    "instance-test-1",
			AllocationID:  "allocation-test-1",
			NodeID:        "worker-alpha",
			Status:        "pending",
			Title:         "Execute integration check",
			Options:       []protocol.ApprovalOption{{ID: "allow_once", Label: "Allow once", Kind: "allow-once"}, {ID: "reject_once", Label: "Reject", Kind: "reject-once"}},
			DeliveryState: "queued",
			RequestedAt:   nowText,
			ExpiresAt:     expiresAt,
			UpdatedAt:     nowText,
		}
		state.Approvals["approval-test-2"] = protocol.ApprovalRequest{
			ID:            "approval-test-2",
			ThreadID:      createdThread.ID,
			TaskID:        submitted.Tasks[0].ID,
			RunID:         "run-test-1",
			InstanceID:    "instance-test-1",
			AllocationID:  "allocation-test-1",
			NodeID:        "worker-alpha",
			Status:        "pending",
			Title:         "Modify configuration file",
			Options:       []protocol.ApprovalOption{{ID: "allow_once", Label: "Allow once", Kind: "allow-once"}, {ID: "reject_once", Label: "Reject", Kind: "reject-once"}},
			DeliveryState: "queued",
			RequestedAt:   nowText,
			ExpiresAt:     expiresAt,
			UpdatedAt:     nowText,
		}
		return nil
	})
	require.NoError(t, err)

	environment := map[string]string{
		"ORCHESTRA_ENDPOINT":  server.URL,
		"ORCHESTRA_TOKEN":     bearerToken,
		"ORCHESTRA_DATA_ROOT": filepath.Join(t.TempDir(), "setup-data"),
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, found := environment[name]
		return value, found
	}

	runCLI := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, lookupEnvironment)
		return code, stdout.String(), stderr.String()
	}

	code, stdout, stderr := runCLI("status")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Orchestra Master")
	assert.Contains(t, stdout, "worker-alpha")

	code, stdout, stderr = runCLI("nodes")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "worker-alpha (Worker Alpha)")
	assert.Contains(t, stdout, "Harness claude-cli")

	code, stdout, stderr = runCLI("threads")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, createdThread.ID)
	assert.Contains(t, stdout, "CLI Inspection Thread")

	code, stdout, stderr = runCLI("thread", createdThread.ID)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Build module")
	assert.Contains(t, stdout, "Verify tests")
	assert.Contains(t, stdout, "approval-test-1")

	code, stdout, stderr = runCLI("thread", createdThread.ID, "--json")
	assert.Equal(t, 0, code, stderr)
	var detail protocol.ThreadDetailResponse
	require.NoError(t, json.Unmarshal([]byte(stdout), &detail))
	assert.Equal(t, createdThread.ID, detail.Thread.ID)
	assert.Len(t, detail.Tasks, 2)

	code, stdout, stderr = runCLI("approvals")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "approval-test-1")
	assert.Contains(t, stdout, "approval-test-2")

	code, stdout, stderr = runCLI("approve", "approval-test-1", "--option", "allow_once")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Approval approval-test-1 approved")

	code, stdout, stderr = runCLI("reject", "--option", "reject_once", "approval-test-2")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Approval approval-test-2 rejected")

	code, stdout, stderr = runCLI("cancel", submitted.Tasks[0].ID)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Cancelled task "+submitted.Tasks[0].ID)

	code, stdout, stderr = runCLI(
		"room", "post", createdThread.ID, "Switch integration target to staging",
		"--kind", "guidance",
		"--topic", "staging-target",
		"--nudge",
		"--idempotency-key", "cli-room-post-1",
	)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Posted room message #1")

	code, stdout, stderr = runCLI("room", "read", createdThread.ID, "--kind", "guidance")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "staging-target")
	assert.Contains(t, stdout, "Switch integration target to staging")

	code, stdout, stderr = runCLI("room", "nudge", createdThread.ID, "--task", submitted.Tasks[1].ID, "--idempotency-key", "cli-room-nudge-1")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Nudged 1 task(s)")

	code, stdout, stderr = runCLI("room", "path", createdThread.ID)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, strings.TrimSpace(stdout), "messages.jsonl")

	_, err = service.RegisterClientMailbox("claude-cli-agent", "sess-cli-mail", &protocol.ClientMailRegistration{
		RequestedName: "claude1234",
		Host:          "fabrica",
		Harness:       "claude-code",
		Workspace:     canonicalRoots[0],
		PushCapable:   true,
	})
	require.NoError(t, err)

	code, stdout, stderr = runCLI("mail", "--help")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "orchestra mail")

	code, stdout, stderr = runCLI("mail", "agents")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "claude1234@fabrica")

	code, stdout, stderr = runCLI(
		"mail", "send", "claude1234@fabrica", "Run full integration suite on main",
		"--subject", "Nightly verification",
		"--from", "operator@fabrica",
		"--idempotency-key", "cli-mail-send-1",
	)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Sent mail")
	assert.Contains(t, stdout, "claude1234@fabrica")
	assert.Contains(t, stdout, "deliveryMode=channel (unconfirmed)")

	code, stdout, stderr = runCLI(
		"mail", "send", "claude1234@fabrica", "Passive FYI",
		"--from", "operator@fabrica",
		"--no-wake",
		"--idempotency-key", "cli-mail-send-nowake",
	)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "deliveryMode=not_requested")

	code, stdout, stderr = runCLI("mail", "inbox", "claude1234@fabrica", "--unread")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "Nightly verification")
	assert.Contains(t, stdout, "Run full integration suite on main")

	code, stdout, stderr = runCLI("mail", "inbox", "claude1234@fabrica", "--unread", "--mark-read", "--json")
	assert.Equal(t, 0, code, stderr)
	var inboxPayload orchestrator.ReadMailResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &inboxPayload))
	require.Len(t, inboxPayload.Messages, 2)
	assert.True(t, inboxPayload.Messages[0].Read)
	assert.Equal(t, 0, inboxPayload.Mailbox.UnreadCount)

	code, stdout, stderr = runCLI("mail", "rename", "claude1234@fabrica", "release-captain")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "release-captain@fabrica")

	code, stdout, stderr = runCLI("mail", "agents", "--json")
	assert.Equal(t, 0, code, stderr)
	var agentsPayload orchestrator.ListMailboxesResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &agentsPayload))
	foundRenamed := slices.ContainsFunc(agentsPayload.Mailboxes, func(candidate protocol.AgentMailbox) bool {
		return candidate.Address == "release-captain@fabrica" && slices.Contains(candidate.Aliases, "claude1234@fabrica")
	})
	assert.True(t, foundRenamed)

	code, stdout, stderr = runCLI("setup", "plan")
	assert.Equal(t, 0, code, stderr)
	var planPayload map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &planPayload))
	assert.Equal(t, environment["ORCHESTRA_DATA_ROOT"], planPayload["dataRoot"])

	code, stdout, stderr = runCLI("doctor")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "activation ledger:")
	assert.Contains(t, stdout, "reachable")

	code, stdout, stderr = runCLI("doctor", "--json")
	assert.Equal(t, 0, code, stderr)
	var doctorPayload map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &doctorPayload))
	connectivity, _ := doctorPayload["hubConnectivity"].(map[string]any)
	assert.Equal(t, true, connectivity["reachable"])
}

func TestCLISetupApplyAndRollback(t *testing.T) {
	dataRoot := filepath.Join(t.TempDir(), "setup-root")
	lookupEnvironment := func(name string) (string, bool) {
		if name == "ORCHESTRA_DATA_ROOT" {
			return dataRoot, true
		}
		return "", false
	}

	runCLI := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, lookupEnvironment)
		return code, stdout.String(), stderr.String()
	}

	// Setup apply --help
	code, _, stderr := runCLI("setup", "apply", "--help")
	assert.Equal(t, 0, code)
	assert.Contains(t, stderr, "orchestra setup apply")

	// Setup apply without --plan
	code, _, stderr = runCLI("setup", "apply")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "--plan is required")

	// Setup apply with non-existent --plan
	code, _, stderr = runCLI("setup", "apply", "--plan", filepath.Join(t.TempDir(), "nonexistent.json"))
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "read plan")

	// Setup apply with valid custom manifest and artifact
	sourceBinary := filepath.Join(t.TempDir(), "claude-agent-acp")
	binaryContent := []byte("#!/bin/sh\necho 0.79.0\n")
	require.NoError(t, os.WriteFile(sourceBinary, binaryContent, 0o755))
	checksum := hex.EncodeToString(func() []byte {
		h := sha256.Sum256(binaryContent)
		return h[:]
	}())

	platformKey := runtime.GOOS + "-" + runtime.GOARCH
	manifestJSON := fmt.Sprintf(`{
		"manifestVersion": "2",
		"components": [{
			"id": "claude-acp",
			"kind": "acp-adapter",
			"harnessId": "claude-cli",
			"provider": "anthropic",
			"label": "Claude ACP adapter",
			"version": "0.79.0",
			"platforms": {
				"%s": { "kind": "manual", "executablePath": "bin/claude-agent-acp" }
			},
			"launch": {},
			"authDocsUrl": "https://example.com"
		}]
	}`, platformKey)

	manifestFile := filepath.Join(t.TempDir(), "manifest.json")
	require.NoError(t, os.WriteFile(manifestFile, []byte(manifestJSON), 0o644))

	planFile := filepath.Join(t.TempDir(), "plan.json")
	code, _, stderr = runCLI("setup", "plan", "--manifest", manifestFile, "--out", planFile)
	assert.Equal(t, 0, code, stderr)

	code, stdout, stderr := runCLI(
		"setup", "apply",
		"--manifest", manifestFile,
		"--plan", planFile,
		"--manual-artifact", "claude-acp="+sourceBinary,
		"--manual-checksum", "claude-acp="+checksum,
	)
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "installed: acp-adapter/claude-acp")

	// Setup rollback --help
	code, _, stderr = runCLI("setup", "rollback", "--help")
	assert.Equal(t, 0, code)
	assert.Contains(t, stderr, "orchestra setup rollback")

	// Setup rollback with applied component having no previous version
	code, _, stderr = runCLI("setup", "rollback", "--manifest", manifestFile, "--component", "claude-acp")
	assert.NotEqual(t, 0, code)
	assert.Contains(t, stderr, "orchestra setup rollback")

	// Setup rollback with unknown component
	code, _, stderr = runCLI("setup", "rollback", "--component", "unknown-component")
	assert.NotEqual(t, 0, code)
	assert.Contains(t, stderr, "orchestra setup rollback")
}

func TestCLISlaveValidation(t *testing.T) {
	noEnvironment := func(string) (string, bool) { return "", false }
	runCLI := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, noEnvironment)
		return code, stdout.String(), stderr.String()
	}

	// Invalid node kind
	code, _, stderr := runCLI("slave", "--kind", "unsupported-kind")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "invalid node kind")

	// Invalid concurrency
	code, _, stderr = runCLI("slave", "--concurrency", "0")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "concurrency must be between 1 and 65535")

	// Invalid instance capacity
	code, _, stderr = runCLI("slave", "--instance-capacity", "-1")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "instance-capacity must be between 0 and 65535")

	// Invalid toolchain format (missing =)
	code, _, stderr = runCLI("slave", "--toolchain", "invalid-format")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "toolchain")

	// Conflicting require-acp and fallback
	code, _, stderr = runCLI("slave", "--require-acp", "--acp-native-fallback", "claude-cli")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "--require-acp cannot be combined with --acp-native-fallback")

	// Unexpected positional arguments
	code, _, stderr = runCLI("slave", "extra-arg")
	assert.Equal(t, 2, code)
	assert.Contains(t, stderr, "unexpected positional arguments")
}

func TestCLIOperatorErrors_UnauthorizedAndUnreachable(t *testing.T) {
	const validToken = "valid-token-secret"

	openedStore, err := store.Open(filepath.Join(t.TempDir(), "operator-error-state"))
	require.NoError(t, err)
	defer openedStore.Close()

	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: validToken,
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	// 1. Unauthorized: wrong token
	unauthorizedEnv := func(name string) (string, bool) {
		switch name {
		case "ORCHESTRA_ENDPOINT":
			return server.URL, true
		case "ORCHESTRA_TOKEN":
			return "wrong-token", true
		default:
			return "", false
		}
	}

	runUnauthorized := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, unauthorizedEnv)
		return code, stdout.String(), stderr.String()
	}

	for _, command := range [][]string{
		{"threads"},
		{"mail", "agents"},
		{"room", "read", "thread-123"},
		{"approvals"},
	} {
		code, _, stderr := runUnauthorized(command...)
		assert.Equal(t, 1, code, "command %v should fail with 1", command)
		assert.Contains(t, stderr, "unauthorized", "command %v should indicate unauthorized", command)
	}

	// 2. Unreachable master: no listener
	unreachableEnv := func(name string) (string, bool) {
		switch name {
		case "ORCHESTRA_ENDPOINT":
			return "http://127.0.0.1:59999", true
		case "ORCHESTRA_TOKEN":
			return validToken, true
		default:
			return "", false
		}
	}

	runUnreachable := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, unreachableEnv)
		return code, stdout.String(), stderr.String()
	}

	for _, command := range [][]string{
		{"threads"},
		{"mail", "agents"},
		{"room", "read", "thread-123"},
		{"approvals"},
	} {
		code, _, stderr := runUnreachable(command...)
		assert.Equal(t, 1, code, "command %v should fail with 1", command)
		assert.NotEmpty(t, stderr, "command %v should output error message", command)
	}
}

func TestCLIMasterStartAndShutdown(t *testing.T) {
	masterContext, cancelMaster := context.WithCancel(t.Context())
	defer cancelMaster()
	var stdout, stderr bytes.Buffer

	doneChannel := make(chan int, 1)
	go func() {
		doneChannel <- cli.Run(
			masterContext,
			[]string{
				"master",
				"--listen", "127.0.0.1:0",
				"--token", "master-test-token",
				"--data-dir", filepath.Join(t.TempDir(), "master"),
			},
			nil,
			&stdout,
			&stderr,
			func(string) (string, bool) { return "", false },
		)
	}()

	time.Sleep(150 * time.Millisecond)
	cancelMaster()

	select {
	case exitCode := <-doneChannel:
		assert.Equal(t, 0, exitCode, stderr.String())
		assert.Contains(t, stderr.String(), "orchestra master")
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for orchestra master to shut down")
	}
}

func TestCLIUpdateAndNodesUpdate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}

	platform := runtime.GOOS + "-" + runtime.GOARCH
	archiveName := fmt.Sprintf("orchestra_9.9.9_%s_%s.tar.gz", runtime.GOOS, runtime.GOARCH)
	newScript := fmt.Appendf(nil, "#!/bin/sh\nif [ \"$1\" = \"version\" ]; then\n  echo '{\"version\":\"9.9.9\",\"protocolVersion\":%q}'\n  exit 0\nfi\nexit 0\n", protocol.ProtocolVersion)

	var tarBuffer bytes.Buffer
	gzipWriter := gzip.NewWriter(&tarBuffer)
	tarWriter := tar.NewWriter(gzipWriter)
	require.NoError(t, tarWriter.WriteHeader(&tar.Header{
		Name:     "orchestra",
		Mode:     0o755,
		Size:     int64(len(newScript)),
		Typeflag: tar.TypeReg,
	}))
	_, err := tarWriter.Write(newScript)
	require.NoError(t, err)
	require.NoError(t, tarWriter.Close())
	require.NoError(t, gzipWriter.Close())

	archiveBytes := tarBuffer.Bytes()
	archiveDigest := sha256.Sum256(archiveBytes)
	checksumContent := fmt.Sprintf("%s  %s\n", hex.EncodeToString(archiveDigest[:]), archiveName)

	var releaseServer *httptest.Server
	releaseMux := http.NewServeMux()
	writeRelease := func(writer http.ResponseWriter) {
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"tag_name":     "v9.9.9",
			"published_at": "2026-10-31T12:00:00Z",
			"assets": []map[string]any{
				{
					"name":                 "checksums.txt",
					"url":                  releaseServer.URL + "/assets/checksums.txt",
					"browser_download_url": releaseServer.URL + "/assets/checksums.txt",
					"size":                 len(checksumContent),
				},
				{
					"name":                 archiveName,
					"url":                  releaseServer.URL + "/assets/" + archiveName,
					"browser_download_url": releaseServer.URL + "/assets/" + archiveName,
					"size":                 len(archiveBytes),
				},
			},
		})
	}
	releaseMux.HandleFunc("/repos/cafecito-games/Orchestra/releases/latest", func(writer http.ResponseWriter, request *http.Request) {
		writeRelease(writer)
	})
	releaseMux.HandleFunc("/repos/cafecito-games/Orchestra/releases/tags/v9.9.9", func(writer http.ResponseWriter, request *http.Request) {
		writeRelease(writer)
	})
	releaseMux.HandleFunc("/assets/checksums.txt", func(writer http.ResponseWriter, request *http.Request) {
		_, _ = writer.Write([]byte(checksumContent))
	})
	releaseMux.HandleFunc("/assets/"+archiveName, func(writer http.ResponseWriter, request *http.Request) {
		_, _ = writer.Write(archiveBytes)
	})
	releaseServer = httptest.NewServer(releaseMux)
	defer releaseServer.Close()

	releaseClient, err := selfupdate.NewReleaseClient(selfupdate.ReleaseClientOptions{
		APIBaseURL:        releaseServer.URL,
		Repository:        "cafecito-games/Orchestra",
		DisableGHFallback: true,
	})
	require.NoError(t, err)

	openedStore, err := store.Open(filepath.Join(t.TempDir(), "master-state"))
	require.NoError(t, err)
	defer openedStore.Close()

	const bearerToken = "cli-update-token"
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store:         openedStore,
		Token:         bearerToken,
		ReleaseClient: releaseClient,
	})
	require.NoError(t, err)
	defer service.Close()

	masterServer := httptest.NewServer(service.Handler())
	defer masterServer.Close()

	canonicalRoots, err := slave.CanonicalizeWorkspaceRoots([]string{t.TempDir()})
	require.NoError(t, err)
	workerBinaryPath := filepath.Join(t.TempDir(), "worker-orchestra")
	require.NoError(t, os.WriteFile(workerBinaryPath, []byte("#!/bin/sh\nexit 0\n"), 0o755))

	var reconnectOnce sync.Once
	replacementContext, cancelReplacement := context.WithCancel(t.Context())
	defer cancelReplacement()

	newWorker := func(version string, onExec func(string, []string, []string) error) *slave.Client {
		return slave.NewClient(slave.ClientOptions{
			Endpoint:       masterServer.URL,
			Token:          bearerToken,
			ExecutablePath: workerBinaryPath,
			Node: protocol.ComputeNode{
				ID:             "worker-cli-upd",
				Name:           "Worker CLI Update",
				Kind:           "local",
				Platform:       platform,
				Status:         "online",
				LastSeen:       protocol.NowTimestamp(),
				Concurrency:    1,
				WorkspaceRoots: canonicalRoots,
				Version:        version,
			},
			Runner:           harness.NewRunner(nil),
			WorkspaceManager: workspace.NewManager(canonicalRoots, nil),
			ExecReplacement:  onExec,
		})
	}

	workerV1 := newWorker("0.1.0", func(string, []string, []string) error {
		reconnectOnce.Do(func() {
			workerV2 := newWorker("9.9.9", nil)
			go func() {
				_ = workerV2.Run(replacementContext)
			}()
		})
		return nil
	})
	go func() {
		_ = workerV1.Run(t.Context())
	}()

	require.Eventually(t, func() bool {
		details, listErr := service.ListNodeDetails()
		return listErr == nil && len(details) == 1 && details[0].Synced
	}, 5*time.Second, 25*time.Millisecond)

	environment := map[string]string{
		"ORCHESTRA_ENDPOINT":        masterServer.URL,
		"ORCHESTRA_TOKEN":           bearerToken,
		"ORCHESTRA_RELEASE_API_URL": releaseServer.URL,
		"ORCHESTRA_RELEASE_REPO":    "cafecito-games/Orchestra",
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}
	runCLI := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		exitCode := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, lookupEnvironment)
		return exitCode, stdout.String(), stderr.String()
	}

	code, stdout, stderr := runCLI("update", "--help")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "orchestra update")

	code, stdout, stderr = runCLI("nodes", "update", "--help")
	assert.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "orchestra nodes update")

	localExecutable := filepath.Join(t.TempDir(), "local-orchestra")
	require.NoError(t, os.WriteFile(localExecutable, []byte("#!/bin/sh\nexit 0\n"), 0o755))

	code, stdout, stderr = runCLI("update", "--check", "--executable", localExecutable, "--json")
	assert.Equal(t, 0, code, stderr)
	var checkResult selfupdate.LocalUpdateResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &checkResult))
	assert.Equal(t, "9.9.9", checkResult.TargetVersion)
	assert.True(t, checkResult.UpdateAvailable)
	assert.False(t, checkResult.Updated)

	code, stdout, stderr = runCLI("update", "--version", "9.9.9", "--executable", localExecutable, "--json")
	assert.Equal(t, 0, code, stderr)
	var updateResult selfupdate.LocalUpdateResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &updateResult))
	assert.True(t, updateResult.Updated)
	assert.Equal(t, "9.9.9", updateResult.TargetVersion)

	installedBytes, err := os.ReadFile(localExecutable)
	require.NoError(t, err)
	assert.Equal(t, newScript, installedBytes)

	code, stdout, stderr = runCLI("nodes", "update", "worker-cli-upd", "--version", "9.9.9", "--wait", "--json")
	assert.Equal(t, 0, code, stderr)
	var nodesResponse orchestrator.UpdateNodesResponse
	require.NoError(t, json.Unmarshal([]byte(stdout), &nodesResponse))
	require.Len(t, nodesResponse.Nodes, 1)
	assert.Equal(t, "succeeded", nodesResponse.Nodes[0].Status)
	assert.Equal(t, "0.1.0", nodesResponse.Nodes[0].PreviousVersion)
	assert.Equal(t, "9.9.9", nodesResponse.Nodes[0].CurrentVersion)
}

func TestCLIZeroConfigMasterDiscoveryAndMCPSetup(t *testing.T) {
	homeDirectory := t.TempDir()
	dataRoot := filepath.Join(homeDirectory, ".local", "share", "orchestra")
	masterDataDirectory := filepath.Join(dataRoot, "master")
	connectionFilePath := filepath.Join(dataRoot, "connection.json")

	environment := map[string]string{
		"HOME":                homeDirectory,
		"ORCHESTRA_DATA_ROOT": dataRoot,
		"NO_COLOR":            "1",
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, found := environment[name]
		return value, found
	}

	masterContext, cancelMaster := context.WithCancel(context.Background())
	defer cancelMaster()

	var masterStdout, masterStderr bytes.Buffer
	masterDone := make(chan int, 1)
	go func() {
		masterDone <- cli.Run(
			masterContext,
			[]string{
				"master",
				"--listen", "127.0.0.1:0",
				"--data-dir", masterDataDirectory,
				"--log-format", "json",
			},
			nil,
			&masterStdout,
			&masterStderr,
			lookupEnvironment,
		)
	}()

	var discovered localstate.ConnectionState
	require.Eventually(t, func() bool {
		state, found, err := localstate.ReadConnectionState(connectionFilePath)
		if err != nil || !found || state.Endpoint == "" || state.Token == "" {
			return false
		}
		discovered = state
		return true
	}, 5*time.Second, 25*time.Millisecond)

	tokenBytes, err := os.ReadFile(filepath.Join(masterDataDirectory, "token"))
	require.NoError(t, err)
	persistedToken := strings.TrimSpace(string(tokenBytes))
	require.NotEmpty(t, persistedToken)
	require.Equal(t, persistedToken, discovered.Token)

	runSubcommand := func(arguments ...string) (int, string, string) {
		var stdout, stderr bytes.Buffer
		exitCode := cli.Run(context.Background(), arguments, nil, &stdout, &stderr, lookupEnvironment)
		return exitCode, stdout.String(), stderr.String()
	}

	// `orchestra status` succeeds with zero --endpoint or --token flags via connection.json discovery.
	exitCode, statusOut, statusErr := runSubcommand("status")
	require.Equal(t, 0, exitCode, statusErr)
	require.Contains(t, statusOut, "Orchestra Master")

	// Install MCP config across all 4 harness formats, inspect status, and uninstall.
	exitCode, installOut, installErr := runSubcommand(
		"mcp", "install",
		"--harness", "antigravity,claude,codex,opencode",
		"--binary", "/usr/local/bin/orchestra",
	)
	require.Equal(t, 0, exitCode, installErr)
	require.Contains(t, installOut, "Antigravity")
	require.Contains(t, installOut, "Claude Code")
	require.Contains(t, installOut, "Codex")
	require.Contains(t, installOut, "OpenCode")

	exitCode, mcpStatusJSON, mcpStatusErr := runSubcommand("mcp", "status", "--json")
	require.Equal(t, 0, exitCode, mcpStatusErr)
	var statusReport struct {
		Connection struct {
			Discovered bool   `json:"discovered"`
			Endpoint   string `json:"endpoint"`
			HasToken   bool   `json:"hasToken"`
			Reachable  bool   `json:"reachable"`
		} `json:"connection"`
		Harnesses []localstate.HarnessMCPStatus `json:"harnesses"`
	}
	require.NoError(t, json.Unmarshal([]byte(mcpStatusJSON), &statusReport))
	require.True(t, statusReport.Connection.Discovered)
	require.Equal(t, discovered.Endpoint, statusReport.Connection.Endpoint)
	require.True(t, statusReport.Connection.HasToken)
	require.True(t, statusReport.Connection.Reachable)
	require.Len(t, statusReport.Harnesses, 4)
	for _, entry := range statusReport.Harnesses {
		require.True(t, entry.Configured, "expected %s to be configured", entry.Target)
		require.Equal(t, "/usr/local/bin/orchestra", entry.Command)
	}
	require.NotContains(t, mcpStatusJSON, persistedToken)

	exitCode, uninstallOut, uninstallErr := runSubcommand("mcp", "uninstall", "--harness", "antigravity,claude,codex,opencode")
	require.Equal(t, 0, exitCode, uninstallErr)
	require.Contains(t, uninstallOut, "removed")

	cancelMaster()
	select {
	case masterExit := <-masterDone:
		require.Equal(t, 0, masterExit, masterStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for orchestra master shutdown")
	}

	logOutput := masterStderr.String()
	require.Contains(t, logOutput, `"category":"master"`)
	require.Contains(t, logOutput, `"category":"auth"`)
	require.Contains(t, logOutput, `"category":"config"`)
	require.NotContains(t, logOutput, persistedToken)
}

type synchronizedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (target *synchronizedBuffer) Write(chunk []byte) (int, error) {
	target.mutex.Lock()
	defer target.mutex.Unlock()
	return target.buffer.Write(chunk)
}

func (target *synchronizedBuffer) String() string {
	target.mutex.Lock()
	defer target.mutex.Unlock()
	return target.buffer.String()
}

func installFakeClaudeOnPath(t *testing.T) {
	t.Helper()
	fakeBinDirectory := t.TempDir()
	fakeClaudePath := filepath.Join(fakeBinDirectory, "claude")
	require.NoError(t, os.WriteFile(fakeClaudePath, []byte("#!/bin/sh\nprintf 'Claude Code 2.1.0\\n'\n"), 0o755))
	t.Setenv("PATH", fakeBinDirectory)
}

func TestCLITailscaleAuthModeZeroTokenSlaveAndStatus(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	installFakeClaudeOnPath(t)

	homeDirectory := t.TempDir()
	dataRoot := filepath.Join(homeDirectory, ".local", "share", "orchestra")
	slaveDataRoot := filepath.Join(t.TempDir(), "slave-data")
	masterDataDirectory := filepath.Join(dataRoot, "master")
	connectionFilePath := filepath.Join(dataRoot, "connection.json")
	workspaceDirectory := t.TempDir()

	fakeTailscale := filepath.Join(t.TempDir(), "tailscale")
	fakeTailscaleScript := `#!/bin/sh
if [ "$1" = "status" ]; then
  printf '%s\n' '{"MagicDNSSuffix":"tail999.ts.net","Self":{"HostName":"main-mac","DNSName":"main-mac.tail999.ts.net.","UserID":42,"TailscaleIPs":["100.88.1.10","fd7a:115c:a1e0::10"]},"User":{"42":{"ID":42,"LoginName":"christian@example.com"}}}'
  exit 0
fi
exit 1
`
	require.NoError(t, os.WriteFile(fakeTailscale, []byte(fakeTailscaleScript), 0o755))

	// Seed a stale token-mode connection.json to prove --auth tailscale overwrites it with empty token.
	require.NoError(t, localstate.WriteConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint: "http://127.0.0.1:9",
		AuthMode: "token",
		Token:    "stale-bearer-token-should-be-cleared",
	}))

	environment := map[string]string{
		"HOME":                homeDirectory,
		"ORCHESTRA_DATA_ROOT": dataRoot,
		"NO_COLOR":            "1",
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, found := environment[name]
		return value, found
	}

	// Wildcard listen address must fail fast when --auth tailscale is active.
	var wildcardOut, wildcardErr bytes.Buffer
	wildcardExit := cli.Run(
		context.Background(),
		[]string{
			"master",
			"--auth", "tailscale",
			"--tailscale-binary", fakeTailscale,
			"--listen", "0.0.0.0:8787",
			"--data-dir", masterDataDirectory,
		},
		nil,
		&wildcardOut,
		&wildcardErr,
		lookupEnvironment,
	)
	require.Equal(t, 1, wildcardExit)
	require.Contains(t, wildcardErr.String(), "refuses wildcard listen address")

	// Start master in --auth tailscale mode bound to loopback ephemeral port.
	masterContext, cancelMaster := context.WithCancel(context.Background())
	defer cancelMaster()

	var masterStdout, masterStderr synchronizedBuffer
	masterDone := make(chan int, 1)
	go func() {
		masterDone <- cli.Run(
			masterContext,
			[]string{
				"master",
				"--auth", "tailscale",
				"--tailscale-binary", fakeTailscale,
				"--listen", "127.0.0.1:0",
				"--data-dir", masterDataDirectory,
				"--log-format", "json",
			},
			nil,
			&masterStdout,
			&masterStderr,
			lookupEnvironment,
		)
	}()

	var discovered localstate.ConnectionState
	require.Eventually(t, func() bool {
		state, found, err := localstate.ReadConnectionState(connectionFilePath)
		if err != nil || !found || state.AuthMode != "tailscale" || state.Endpoint == "" || state.Endpoint == "http://127.0.0.1:9" {
			return false
		}
		discovered = state
		return true
	}, 15*time.Second, 25*time.Millisecond)

	// No <data-dir>/token file is created and connection.json contains no bearer token.
	_, statErr := os.Stat(filepath.Join(masterDataDirectory, "token"))
	require.ErrorIs(t, statErr, os.ErrNotExist)
	require.Empty(t, discovered.Token)

	// Start a remote-style `orchestra slave` with ONLY --endpoint (no token env, no connection.json).
	isolatedSlaveEnvironment := func(string) (string, bool) { return "", false }
	slaveContext, cancelSlave := context.WithCancel(context.Background())
	defer cancelSlave()

	var slaveStdout, slaveStderr synchronizedBuffer
	slaveDone := make(chan int, 1)
	go func() {
		slaveDone <- cli.Run(
			slaveContext,
			[]string{
				"slave",
				"--endpoint", discovered.Endpoint,
				"--id", "tailnet-worker-01",
				"--name", "Tailnet Worker",
				"--workspace-root", workspaceDirectory,
				"--data-root", slaveDataRoot,
			},
			nil,
			&slaveStdout,
			&slaveStderr,
			isolatedSlaveEnvironment,
		)
	}()

	runSubcommand := func(arguments ...string) (int, string, string) {
		var stdout, stderr bytes.Buffer
		exitCode := cli.Run(context.Background(), arguments, nil, &stdout, &stderr, lookupEnvironment)
		return exitCode, stdout.String(), stderr.String()
	}

	// Wait until the zero-token slave registers and syncs with the master.
	require.Eventually(t, func() bool {
		code, nodesJSON, _ := runSubcommand("nodes", "--json")
		return code == 0 && strings.Contains(nodesJSON, `"id": "tailnet-worker-01"`) && strings.Contains(nodesJSON, `"status": "online"`)
	}, 15*time.Second, 50*time.Millisecond, "slave stderr:\n%s\nmaster stderr:\n%s", slaveStderr.String(), masterStderr.String())

	exitCode, mcpStatusOut, mcpStatusErr := runSubcommand("mcp", "status")
	require.Equal(t, 0, exitCode, mcpStatusErr)
	require.Contains(t, mcpStatusOut, "auth=tailscale")

	// Browser requests with Origin header are rejected with 401 even over loopback.
	browserRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, discovered.Endpoint+"/api/status", nil)
	require.NoError(t, err)
	browserRequest.Header.Set("Origin", "https://evil.example")
	browserResponse, err := http.DefaultClient.Do(browserRequest)
	require.NoError(t, err)
	_ = browserResponse.Body.Close()
	require.Equal(t, http.StatusUnauthorized, browserResponse.StatusCode)

	cancelSlave()
	select {
	case slaveExit := <-slaveDone:
		require.Equal(t, 0, slaveExit, slaveStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for orchestra slave shutdown")
	}

	cancelMaster()
	select {
	case masterExit := <-masterDone:
		require.Equal(t, 0, masterExit, masterStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for orchestra master shutdown")
	}

	require.Contains(t, masterStderr.String(), `"auth":"tailscale"`)
	require.Contains(t, masterStderr.String(), `"tailscale peer identity verification enabled"`)
}

func TestCLISlaveTailscaleAutoDiscoveryAndInteractiveSelection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	installFakeClaudeOnPath(t)
	slaveDataRoot := filepath.Join(t.TempDir(), "slave-data")

	var listenConfig net.ListenConfig
	probeListener, err := listenConfig.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := probeListener.Addr().(*net.TCPAddr).Port
	_ = probeListener.Close()

	ipv6Probe, ipv6Err := listenConfig.Listen(t.Context(), "tcp6", net.JoinHostPort("::1", strconv.Itoa(port)))
	hasIPv6Loopback := ipv6Err == nil
	if ipv6Probe != nil {
		_ = ipv6Probe.Close()
	}

	fakeTailscale := filepath.Join(t.TempDir(), "tailscale")
	fakeTailscaleScript := `#!/bin/sh
if [ "$1" = "status" ]; then
  printf '%s\n' '{"BackendState":"Running","MagicDNSSuffix":"tail999.ts.net","Self":{"HostName":"remote-worker","DNSName":"remote-worker.tail999.ts.net.","UserID":42,"TailscaleIPs":["100.88.1.99"]},"Peer":{"peer-alpha":{"HostName":"alpha-mac","DNSName":"alpha-mac.tail999.ts.net.","UserID":42,"TailscaleIPs":["127.0.0.1"],"Online":true},"peer-beta":{"HostName":"beta-server","DNSName":"beta-server.tail999.ts.net.","UserID":42,"TailscaleIPs":["::1"],"Online":true}},"User":{"42":{"ID":42,"LoginName":"christian@example.com"}}}'
  exit 0
fi
exit 1
`
	require.NoError(t, os.WriteFile(fakeTailscale, []byte(fakeTailscaleScript), 0o755))

	noEnvironment := func(string) (string, bool) { return "", false }

	// Start Master Alpha on 127.0.0.1:<port>.
	alphaDataDirectory := filepath.Join(t.TempDir(), "alpha-master")
	alphaContext, cancelAlpha := context.WithCancel(t.Context())
	defer cancelAlpha()
	alphaDone := make(chan int, 1)
	var alphaOutput, alphaError bytes.Buffer
	go func() {
		alphaDone <- cli.Run(
			alphaContext,
			[]string{
				"master",
				"--auth", "tailscale",
				"--tailscale-binary", fakeTailscale,
				"--listen", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
				"--data-dir", alphaDataDirectory,
				"--connection-file", "none",
			},
			nil,
			&alphaOutput,
			&alphaError,
			noEnvironment,
		)
	}()

	alphaEndpoint := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	require.Eventually(t, func() bool {
		healthRequest, requestErr := http.NewRequestWithContext(t.Context(), http.MethodGet, alphaEndpoint+"/healthz", nil)
		if requestErr != nil {
			return false
		}
		response, requestErr := http.DefaultClient.Do(healthRequest)
		if requestErr != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	}, 5*time.Second, 25*time.Millisecond)

	// 1. With only 1 master online, `orchestra slave` with NO --endpoint and NO --token auto-discovers Alpha.
	workspaceDirectory := t.TempDir()
	slave1Context, cancelSlave1 := context.WithCancel(t.Context())
	defer cancelSlave1()
	slave1Done := make(chan int, 1)
	var slave1Output, slave1Error bytes.Buffer
	go func() {
		slave1Done <- cli.Run(
			slave1Context,
			[]string{
				"slave",
				"--master-port", strconv.Itoa(port),
				"--tailscale-binary", fakeTailscale,
				"--connection-file", "none",
				"--id", "auto-slave-01",
				"--workspace-root", workspaceDirectory,
				"--data-root", slaveDataRoot,
			},
			strings.NewReader(""),
			&slave1Output,
			&slave1Error,
			noEnvironment,
		)
	}()

	require.Eventually(t, func() bool {
		var standardOutput, errorBuffer bytes.Buffer
		code := cli.Run(t.Context(), []string{"nodes", "--endpoint", alphaEndpoint, "--json"}, nil, &standardOutput, &errorBuffer, noEnvironment)
		return code == 0 && strings.Contains(standardOutput.String(), `"id": "auto-slave-01"`) && strings.Contains(standardOutput.String(), `"status": "online"`)
	}, 15*time.Second, 50*time.Millisecond)

	cancelSlave1()
	require.Equal(t, 0, <-slave1Done, slave1Error.String())
	require.Contains(t, slave1Error.String(), "discovered orchestra master on tailscale")

	if !hasIPv6Loopback {
		cancelAlpha()
		require.Equal(t, 0, <-alphaDone)
		return
	}

	// 2. Start Master Beta on [::1]:<port> so 2 Tailscale masters are online simultaneously.
	betaDataDirectory := filepath.Join(t.TempDir(), "beta-master")
	betaContext, cancelBeta := context.WithCancel(t.Context())
	defer cancelBeta()
	betaDone := make(chan int, 1)
	var betaOutput, betaError bytes.Buffer
	go func() {
		betaDone <- cli.Run(
			betaContext,
			[]string{
				"master",
				"--auth", "tailscale",
				"--tailscale-binary", fakeTailscale,
				"--listen", net.JoinHostPort("::1", strconv.Itoa(port)),
				"--data-dir", betaDataDirectory,
				"--connection-file", "none",
			},
			nil,
			&betaOutput,
			&betaError,
			noEnvironment,
		)
	}()

	betaEndpoint := "http://" + net.JoinHostPort("::1", strconv.Itoa(port))
	require.Eventually(t, func() bool {
		healthRequest, requestErr := http.NewRequestWithContext(t.Context(), http.MethodGet, betaEndpoint+"/healthz", nil)
		if requestErr != nil {
			return false
		}
		response, requestErr := http.DefaultClient.Do(healthRequest)
		if requestErr != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	}, 5*time.Second, 25*time.Millisecond)

	// Non-interactive (EOF stdin) exits 1 listing both discovered masters.
	var nonInteractiveOutput, nonInteractiveError bytes.Buffer
	nonInteractiveExit := cli.Run(
		t.Context(),
		[]string{
			"slave",
			"--master-port", strconv.Itoa(port),
			"--tailscale-binary", fakeTailscale,
			"--connection-file", "none",
			"--id", "auto-slave-noninteractive",
			"--workspace-root", workspaceDirectory,
			"--data-root", slaveDataRoot,
		},
		strings.NewReader(""),
		&nonInteractiveOutput,
		&nonInteractiveError,
		noEnvironment,
	)
	require.Equal(t, 1, nonInteractiveExit)
	require.Contains(t, nonInteractiveError.String(), "multiple Orchestra masters discovered on Tailscale")
	require.Contains(t, nonInteractiveError.String(), "alpha-mac")
	require.Contains(t, nonInteractiveError.String(), "beta-server")

	// Interactive selection ("2\n") prompts and connects to Master Beta!
	slave2Context, cancelSlave2 := context.WithCancel(t.Context())
	defer cancelSlave2()
	slave2Done := make(chan int, 1)
	var slave2Output, slave2Error bytes.Buffer
	go func() {
		slave2Done <- cli.Run(
			slave2Context,
			[]string{
				"slave",
				"--master-port", strconv.Itoa(port),
				"--tailscale-binary", fakeTailscale,
				"--connection-file", "none",
				"--id", "auto-slave-picked-beta",
				"--workspace-root", workspaceDirectory,
				"--data-root", slaveDataRoot,
			},
			strings.NewReader("2\n"),
			&slave2Output,
			&slave2Error,
			noEnvironment,
		)
	}()

	require.Eventually(t, func() bool {
		var standardOutput, errorBuffer bytes.Buffer
		code := cli.Run(t.Context(), []string{"nodes", "--endpoint", betaEndpoint, "--json"}, nil, &standardOutput, &errorBuffer, noEnvironment)
		return code == 0 && strings.Contains(standardOutput.String(), `"id": "auto-slave-picked-beta"`) && strings.Contains(standardOutput.String(), `"status": "online"`)
	}, 15*time.Second, 50*time.Millisecond)

	cancelSlave2()
	require.Equal(t, 0, <-slave2Done, slave2Error.String())
	require.Contains(t, slave2Error.String(), "Select master [1-2]:")
	require.Contains(t, slave2Error.String(), "selected orchestra master on tailscale")

	cancelBeta()
	assert.Equal(t, 0, <-betaDone)
	cancelAlpha()
	assert.Equal(t, 0, <-alphaDone)
}

func TestOperatorCLI_NodesRepositoriesCloneAndRefresh(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell stub and canonical path test")
	}

	gitTool, err := workspace.FindGit()
	require.NoError(t, err)

	remoteHostingRoot, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	seedRepository := filepath.Join(remoteHostingRoot, "seed-cli")
	require.NoError(t, os.MkdirAll(seedRepository, 0o755))
	_, err = gitTool.Run(t.Context(), seedRepository, "init", "--initial-branch=main")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(seedRepository, "main.go"), []byte("package main\n"), 0o644))
	_, err = gitTool.Run(t.Context(), seedRepository, "add", "main.go")
	require.NoError(t, err)
	_, err = gitTool.Run(t.Context(), seedRepository, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "initial")
	require.NoError(t, err)

	bareRepository := filepath.Join(remoteHostingRoot, "org", "cli-cloned-repo.git")
	require.NoError(t, os.MkdirAll(filepath.Dir(bareRepository), 0o755))
	_, err = gitTool.Run(t.Context(), remoteHostingRoot, "clone", "--bare", seedRepository, bareRepository)
	require.NoError(t, err)
	_, err = gitTool.Run(t.Context(), bareRepository, "update-server-info")
	require.NoError(t, err)

	gitHTTPServer := httptest.NewServer(http.FileServer(http.Dir(remoteHostingRoot)))
	defer gitHTTPServer.Close()
	cloneURL := gitHTTPServer.URL + "/org/cli-cloned-repo.git"

	fakeBinDirectory := t.TempDir()
	fakeClaude := filepath.Join(fakeBinDirectory, "claude")
	require.NoError(t, os.WriteFile(fakeClaude, []byte("#!/bin/sh\necho 'claude 2.1.0'\n"), 0o755))

	workspaceRoot, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	openedStore, err := store.Open(t.TempDir())
	require.NoError(t, err)
	defer openedStore.Close()

	const bearerToken = "cli-repo-token"
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: bearerToken,
	})
	require.NoError(t, err)
	defer service.Close()

	masterServer := httptest.NewServer(service.Handler())
	defer masterServer.Close()

	profiles := []protocol.HarnessProfile{{
		ID:          protocol.HarnessClaudeCLI,
		Label:       "Claude Code",
		Description: "2.1.0",
		Binary:      fakeClaude,
		Available:   true,
		AuthMode:    "local-subscription",
		Transports:  []string{protocol.TransportNativeCLI},
	}}
	workerClient := slave.NewClient(slave.ClientOptions{
		Endpoint: masterServer.URL,
		Token:    bearerToken,
		Node: protocol.ComputeNode{
			ID:             "worker-repo-cli",
			Name:           "Worker Repo CLI",
			Kind:           "home-server",
			Platform:       runtime.GOOS + "-" + runtime.GOARCH,
			Status:         "online",
			Concurrency:    2,
			WorkspaceRoots: []string{workspaceRoot},
			Version:        "0.3.0",
			Harnesses:      profiles,
		},
		Runner:           harness.NewRunner(profiles),
		WorkspaceManager: workspace.NewManager([]string{workspaceRoot}, gitTool),
	})

	workerContext, cancelWorker := context.WithCancel(t.Context())
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- workerClient.Run(workerContext)
	}()
	defer func() {
		cancelWorker()
		require.NoError(t, <-workerDone)
	}()

	environment := map[string]string{
		"ORCHESTRA_ENDPOINT": masterServer.URL,
		"ORCHESTRA_TOKEN":    bearerToken,
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, found := environment[name]
		return value, found
	}
	runCommand := func(arguments ...string) (int, string, string) {
		var standardOutput, standardError bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &standardOutput, &standardError, lookupEnvironment)
		return code, standardOutput.String(), standardError.String()
	}

	require.Eventually(t, func() bool {
		code, output, _ := runCommand("nodes")
		return code == 0 && strings.Contains(output, "worker-repo-cli") && strings.Contains(output, "synced=true")
	}, 15*time.Second, 50*time.Millisecond)

	// Help and argument validation for nodes refresh / clone.
	code, output, _ := runCommand("nodes", "refresh", "--help")
	assert.Equal(t, 0, code)
	assert.Contains(t, output, "orchestra nodes refresh")

	code, output, _ = runCommand("nodes", "clone", "--help")
	assert.Equal(t, 0, code)
	assert.Contains(t, output, "orchestra nodes clone")

	code, _, errorText := runCommand("nodes", "clone", "--node", "worker-repo-cli")
	assert.Equal(t, 2, code)
	assert.Contains(t, errorText, "--node and --repo are required")

	// Clone via CLI.
	code, output, errorText = runCommand("nodes", "clone", "--node", "worker-repo-cli", "--repo", cloneURL)
	require.Equal(t, 0, code, errorText)
	assert.Contains(t, output, "cloned")
	assert.Contains(t, output, filepath.Join(workspaceRoot, "cli-cloned-repo"))

	// Refresh via CLI.
	code, output, errorText = runCommand("nodes", "refresh", "--node", "worker-repo-cli")
	require.Equal(t, 0, code, errorText)
	assert.Contains(t, output, "worker-repo-cli: synced 1 repositories")
	assert.Contains(t, output, "cli-cloned-repo")

	// List nodes shows discovered repository.
	code, output, errorText = runCommand("nodes")
	require.Equal(t, 0, code, errorText)
	assert.Contains(t, output, "Repositories:")
	assert.Contains(t, output, "cli-cloned-repo")
}

func TestCLIRoomFlagValidation(t *testing.T) {
	noEnvironment := func(string) (string, bool) { return "", false }

	testCases := []struct {
		name           string
		arguments      []string
		expectedCode   int
		expectedStderr string
		expectedStdout string
	}{
		{
			name:           "room help lists wait and tail",
			arguments:      []string{"room", "--help"},
			expectedCode:   0,
			expectedStdout: "wait   <thread-id>",
		},
		{
			name:           "room post negative reply-to",
			arguments:      []string{"room", "post", "thr-1", "hello", "--reply-to", "-1"},
			expectedCode:   2,
			expectedStderr: "--reply-to",
		},
		{
			name:           "room post negative supersedes",
			arguments:      []string{"room", "post", "thr-1", "hello", "--supersedes", "-3"},
			expectedCode:   2,
			expectedStderr: "--supersedes",
		},
		{
			name:           "room read negative after",
			arguments:      []string{"room", "read", "thr-1", "--after", "-2"},
			expectedCode:   2,
			expectedStderr: "--after",
		},
		{
			name:           "room wait missing thread id",
			arguments:      []string{"room", "wait"},
			expectedCode:   2,
			expectedStderr: "expected exactly one <thread-id>",
		},
		{
			name:           "room wait negative timeout",
			arguments:      []string{"room", "wait", "thr-1", "--timeout", "-1s"},
			expectedCode:   2,
			expectedStderr: "--timeout",
		},
		{
			name:           "room wait negative after",
			arguments:      []string{"room", "wait", "thr-1", "--after", "-1"},
			expectedCode:   2,
			expectedStderr: "--after",
		},
		{
			name:           "room tail missing thread id",
			arguments:      []string{"room", "tail"},
			expectedCode:   2,
			expectedStderr: "expected exactly one <thread-id>",
		},
		{
			name:           "room tail negative after",
			arguments:      []string{"room", "tail", "thr-1", "--after", "-5"},
			expectedCode:   2,
			expectedStderr: "--after",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := cli.Run(t.Context(), testCase.arguments, nil, &stdout, &stderr, noEnvironment)
			assert.Equal(t, testCase.expectedCode, code)
			if testCase.expectedStdout != "" {
				assert.Contains(t, stdout.String(), testCase.expectedStdout)
			}
			if testCase.expectedStderr != "" {
				assert.Contains(t, stderr.String(), testCase.expectedStderr)
			}
		})
	}
}

func TestCLIRoomSubChannelsWaitAndTail(t *testing.T) {
	dataDirectory := t.TempDir()
	openedStore, err := store.Open(dataDirectory)
	require.NoError(t, err)
	defer openedStore.Close()

	bearerToken := "cli-room-stream-secret-token"
	service, err := orchestrator.NewService(orchestrator.ServiceOptions{
		Store: openedStore,
		Token: bearerToken,
	})
	require.NoError(t, err)
	defer service.Close()

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	createdThread, _, err := service.CreateThread(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.CreateThreadInput{
		Title: "CLI room streaming thread",
	})
	require.NoError(t, err)

	environment := map[string]string{
		"ORCHESTRA_ENDPOINT": server.URL,
		"ORCHESTRA_TOKEN":    bearerToken,
	}
	lookupEnvironment := func(name string) (string, bool) {
		value, exists := environment[name]
		return value, exists
	}
	runCLI := func(ctx context.Context, arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		exitCode := cli.Run(ctx, arguments, nil, &stdout, &stderr, lookupEnvironment)
		return exitCode, stdout.String(), stderr.String()
	}

	// 1. Post to main channel with explicit mention and --no-wake.
	code, stdout, stderr := runCLI(
		t.Context(),
		"room", "post", createdThread.ID, "Initial contract for staging",
		"--kind", "contract",
		"--topic", "api-v1",
		"--mention", "alice",
		"--no-wake",
		"--idempotency-key", "room-cli-post-1",
		"--json",
	)
	require.Equal(t, 0, code, stderr)
	var firstPost orchestrator.PostRoomMessageResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &firstPost))
	assert.Equal(t, int64(1), firstPost.Message.Sequence)
	assert.Equal(t, "main", firstPost.Message.Channel)
	assert.Equal(t, []string{"@alice"}, firstPost.Message.Mentions)

	// 2. Post to sub-channel with --reply-to, --supersedes, repeatable --mention, and a secret to verify redaction.
	code, stdout, stderr = runCLI(
		t.Context(),
		"room", "post", createdThread.ID, "Review pass with token "+bearerToken,
		"--channel", "review",
		"--kind", "finding",
		"--topic", "review-pass",
		"--mention", "verifier",
		"--mention", "@#qa",
		"--reply-to", "1",
		"--supersedes", "1",
		"--no-wake",
		"--idempotency-key", "room-cli-post-2",
		"--json",
	)
	require.Equal(t, 0, code, stderr)
	var secondPost orchestrator.PostRoomMessageResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &secondPost))
	assert.Equal(t, int64(2), secondPost.Message.Sequence)
	assert.Equal(t, "review", secondPost.Message.Channel)
	require.NotNil(t, secondPost.Message.ReplyToSequence)
	assert.Equal(t, int64(1), *secondPost.Message.ReplyToSequence)
	require.NotNil(t, secondPost.Message.SupersedesSequence)
	assert.Equal(t, int64(1), *secondPost.Message.SupersedesSequence)
	assert.Contains(t, secondPost.Message.Mentions, "@verifier")
	assert.Contains(t, secondPost.Message.Mentions, "@#qa")
	assert.NotContains(t, secondPost.Message.Body, bearerToken)

	// 3. Read filtered by --channel review: tabular output includes CHANNEL, MENTIONS, and copy-pastable --after hint.
	code, stdout, stderr = runCLI(t.Context(), "room", "read", createdThread.ID, "--channel", "review")
	require.Equal(t, 0, code, stderr)
	assert.Contains(t, stdout, "CHANNEL")
	assert.Contains(t, stdout, "MENTIONS")
	assert.Contains(t, stdout, "review")
	assert.Contains(t, stdout, "@verifier")
	assert.NotContains(t, stdout, "Initial contract for staging")
	assert.Contains(t, stdout, "Next: orchestra room read "+createdThread.ID+" --after 2 --channel review")

	// 4. Read wildcard --channel * in JSON and verify sequential --after continuation.
	code, stdout, stderr = runCLI(t.Context(), "room", "read", createdThread.ID, "--channel", "*", "--json")
	require.Equal(t, 0, code, stderr)
	var wildcardRead orchestrator.ReadRoomResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &wildcardRead))
	assert.Len(t, wildcardRead.Messages, 2)
	assert.Equal(t, int64(2), wildcardRead.ThroughSequence)

	code, stdout, stderr = runCLI(
		t.Context(),
		"room", "read", createdThread.ID,
		"--channel", "*",
		"--after", strconv.FormatInt(wildcardRead.ThroughSequence, 10),
		"--json",
	)
	require.Equal(t, 0, code, stderr)
	var continuedRead orchestrator.ReadRoomResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &continuedRead))
	assert.Empty(t, continuedRead.Messages)
	assert.Equal(t, int64(2), continuedRead.ThroughSequence)

	// 5. `room wait` timeout returns exit code 124 and structured JSON timedOut: true.
	code, stdout, stderr = runCLI(
		t.Context(),
		"room", "wait", createdThread.ID,
		"--after", "2",
		"--timeout", "120ms",
		"--json",
	)
	assert.Equal(t, 124, code, stderr)
	var timedOutResult orchestrator.WaitRoomResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &timedOutResult))
	assert.True(t, timedOutResult.TimedOut)
	assert.Equal(t, int64(2), timedOutResult.ThroughSequence)
	assert.NotEmpty(t, timedOutResult.EventCursor)

	// 6. `room wait` blocks on --channel + --mentions, ignores non-matching post, wakes on matching post.
	type waitOutcome struct {
		code   int
		stdout string
		stderr string
	}
	waitCh := make(chan waitOutcome, 1)
	go func() {
		waitCode, waitOut, waitErr := runCLI(
			t.Context(),
			"room", "wait", createdThread.ID,
			"--after", "2",
			"--channel", "review",
			"--mentions", "verifier",
			"--timeout", "5s",
			"--json",
		)
		waitCh <- waitOutcome{code: waitCode, stdout: waitOut, stderr: waitErr}
	}()

	time.Sleep(80 * time.Millisecond)
	// Non-matching post on main channel for @bob should NOT wake the waiter.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.PostRoomMessageInput{
		ThreadID:       createdThread.ID,
		IdempotencyKey: "room-cli-post-3",
		Channel:        "main",
		Kind:           "guidance",
		Body:           "@bob unrelated update",
	})
	require.NoError(t, err)

	select {
	case premature := <-waitCh:
		require.Failf(t, "room wait woke on non-matching post", "stdout=%s stderr=%s", premature.stdout, premature.stderr)
	case <-time.After(100 * time.Millisecond):
	}

	// Matching post on review channel mentioning @verifier wakes the waiter.
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.PostRoomMessageInput{
		ThreadID:       createdThread.ID,
		IdempotencyKey: "room-cli-post-4",
		Channel:        "review",
		Kind:           "question",
		Topic:          "ship-check",
		Body:           "@verifier ready to merge?",
	})
	require.NoError(t, err)

	select {
	case outcome := <-waitCh:
		require.Equal(t, 0, outcome.code, outcome.stderr)
		var wokeResult orchestrator.WaitRoomResult
		require.NoError(t, json.Unmarshal([]byte(outcome.stdout), &wokeResult))
		assert.False(t, wokeResult.TimedOut)
		require.Len(t, wokeResult.Messages, 1)
		assert.Equal(t, int64(4), wokeResult.Messages[0].Sequence)
		assert.Equal(t, "review", wokeResult.Messages[0].Channel)
		assert.Equal(t, int64(4), wokeResult.ThroughSequence)
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for room wait to wake")
	}

	// 7. `room wait` context cancellation exits cleanly with code 130.
	cancelWaitCtx, cancelWait := context.WithCancel(t.Context())
	cancelWaitDone := make(chan int, 1)
	go func() {
		waitCode, _, _ := runCLI(cancelWaitCtx, "room", "wait", createdThread.ID, "--timeout", "10s")
		cancelWaitDone <- waitCode
	}()
	time.Sleep(60 * time.Millisecond)
	cancelWait()
	select {
	case cancelCode := <-cancelWaitDone:
		assert.Equal(t, 130, cancelCode)
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for canceled room wait")
	}

	// 8. `room tail --json` streams room messages and thread events as JSONL until canceled, exiting 0.
	tailCtx, cancelTail := context.WithCancel(t.Context())
	defer cancelTail()
	var tailStdout, tailStderr synchronizedBuffer
	tailDone := make(chan int, 1)
	go func() {
		tailDone <- cli.Run(
			tailCtx,
			[]string{"room", "tail", createdThread.ID, "--after", "4", "--channel", "*", "--json"},
			nil,
			&tailStdout,
			&tailStderr,
			lookupEnvironment,
		)
	}()

	time.Sleep(80 * time.Millisecond)
	_, err = service.PostRoomMessage(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.PostRoomMessageInput{
		ThreadID:       createdThread.ID,
		IdempotencyKey: "room-cli-tail-5",
		Channel:        "qa",
		Kind:           "finding",
		Body:           "Tail stream check without leaking " + bearerToken,
	})
	require.NoError(t, err)

	submitted, err := service.SubmitTasks(orchestrator.CallerIdentity{Kind: "operator", OperatorID: "test"}, orchestrator.SubmitTasksInput{
		ThreadID:       createdThread.ID,
		IdempotencyKey: "room-cli-tail-submit-1",
		Tasks: []orchestrator.SubmittedTaskSpec{
			{
				ClientTaskID: "tail-task",
				Title:        "Tail event task",
				Instructions: "No-op task for tail event coverage",
				Requirements: protocol.ExecutionRequirements{HarnessIDs: []string{"claude-cli"}},
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, submitted.Tasks, 1)

	require.Eventually(t, func() bool {
		lines := strings.Split(strings.TrimSpace(tailStdout.String()), "\n")
		return len(lines) >= 2 && strings.Contains(tailStdout.String(), `"type":"room_message"`) && strings.Contains(tailStdout.String(), `"type":"thread_event"`)
	}, 5*time.Second, 25*time.Millisecond, "tail stdout: %s\ntail stderr: %s", tailStdout.String(), tailStderr.String())

	cancelTail()
	select {
	case tailCode := <-tailDone:
		assert.Equal(t, 0, tailCode, tailStderr.String())
	case <-time.After(5 * time.Second):
		require.Fail(t, "timed out waiting for room tail to stop")
	}

	rawLines := strings.Split(strings.TrimSpace(tailStdout.String()), "\n")
	require.GreaterOrEqual(t, len(rawLines), 2)
	seenRoomMessage := false
	seenThreadEvent := false
	for _, line := range rawLines {
		var envelope struct {
			Type    string                   `json:"type"`
			Message *protocol.RoomMessage    `json:"message"`
			Event   *protocol.TaskEventEntry `json:"event"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &envelope), "line=%s", line)
		assert.NotContains(t, line, bearerToken)
		if envelope.Type == "room_message" && envelope.Message != nil && envelope.Message.Sequence == 5 {
			seenRoomMessage = true
			assert.Equal(t, "qa", envelope.Message.Channel)
		}
		if envelope.Type == "thread_event" && envelope.Event != nil && envelope.Event.TaskID == submitted.Tasks[0].ID {
			seenThreadEvent = true
		}
	}
	assert.True(t, seenRoomMessage, "expected room_message in tail stream")
	assert.True(t, seenThreadEvent, "expected thread_event in tail stream")
}

func TestCLISlaveRemoteDiscoveryAndLocalMasterPrecedence(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	installFakeClaudeOnPath(t)

	// Start a simulated remote master (no local discovery file written on this host).
	remoteMaster, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "remote-master-secret-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "remote-master-state"),
		ConnectionFilePath: "none",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = remoteMaster.Shutdown(t.Context())
	})

	// Isolate the local host's HOME and XDG_DATA_HOME into t.TempDir().
	hostHome := t.TempDir()
	hostXDGData := filepath.Join(t.TempDir(), "xdg-data")
	slaveDataRoot := filepath.Join(t.TempDir(), "slave-data")
	workspaceDirectory := t.TempDir()

	hostEnvironment := map[string]string{
		"HOME":          hostHome,
		"XDG_DATA_HOME": hostXDGData,
		"NO_COLOR":      "1",
	}
	hostLookup := func(name string) (string, bool) {
		value, found := hostEnvironment[name]
		return value, found
	}

	expectedMasterConnectionPath := filepath.Join(hostXDGData, "orchestra", "connection.json")
	expectedSlaveConnectionPath := localstate.SlaveProcessConnectionFilePath(expectedMasterConnectionPath, os.Getpid())

	// Start local `orchestra slave` connected to the remote master.
	slaveContext, cancelSlave := context.WithCancel(t.Context())
	defer cancelSlave()
	var slaveStdout, slaveStderr synchronizedBuffer
	slaveDone := make(chan int, 1)
	go func() {
		slaveDone <- cli.Run(
			slaveContext,
			[]string{
				"slave",
				"--endpoint", remoteMaster.BaseURL,
				"--token", remoteMaster.Token,
				"--id", "remote-worker-host",
				"--name", "Remote Worker Host",
				"--workspace-root", workspaceDirectory,
				"--data-root", slaveDataRoot,
			},
			nil,
			&slaveStdout,
			&slaveStderr,
			hostLookup,
		)
	}()

	// Admission writes slave-connection.json under XDG_DATA_HOME without touching connection.json.
	require.Eventually(t, func() bool {
		state, found, readErr := localstate.ReadConnectionState(expectedSlaveConnectionPath)
		return readErr == nil && found && state.Endpoint == remoteMaster.BaseURL && state.Source == localstate.ConnectionSourceSlave
	}, 10*time.Second, 25*time.Millisecond, "slave stderr:\n%s", slaveStderr.String())

	_, masterStatErr := os.Stat(expectedMasterConnectionPath)
	require.ErrorIs(t, masterStatErr, os.ErrNotExist, "slave must not create or overwrite connection.json")

	runHostCLI := func(arguments ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		code := cli.Run(t.Context(), arguments, nil, &stdout, &stderr, hostLookup)
		return code, stdout.String(), stderr.String()
	}

	// Zero-flag operator CLI, doctor, mcp status, and mcpbridge seamlessly discover the remote master.
	require.Eventually(t, func() bool {
		code, nodesOut, _ := runHostCLI("nodes", "--json")
		return code == 0 && strings.Contains(nodesOut, `"id": "remote-worker-host"`) && strings.Contains(nodesOut, `"status": "online"`)
	}, 10*time.Second, 50*time.Millisecond)

	statusCode, statusOut, statusErr := runHostCLI("status")
	require.Equal(t, 0, statusCode, statusErr)
	assert.Contains(t, statusOut, "remote-worker-host")

	doctorCode, doctorOut, doctorErr := runHostCLI("doctor", "--data-root", slaveDataRoot, "--json")
	require.Equal(t, 0, doctorCode, doctorErr)
	var doctorReport map[string]any
	require.NoError(t, json.Unmarshal([]byte(doctorOut), &doctorReport))
	hubConnectivity, _ := doctorReport["hubConnectivity"].(map[string]any)
	assert.Equal(t, true, hubConnectivity["reachable"])
	assert.Equal(t, remoteMaster.BaseURL, hubConnectivity["endpoint"])

	mcpStatusCode, mcpStatusOut, mcpStatusErr := runHostCLI("mcp", "status", "--json")
	require.Equal(t, 0, mcpStatusCode, mcpStatusErr)
	var mcpReport struct {
		Connection struct {
			ConnectionFile string `json:"connectionFile"`
			Source         string `json:"source"`
			Discovered     bool   `json:"discovered"`
			Endpoint       string `json:"endpoint"`
			MasterPID      int    `json:"masterPid"`
			Reachable      bool   `json:"reachable"`
		} `json:"connection"`
	}
	require.NoError(t, json.Unmarshal([]byte(mcpStatusOut), &mcpReport))
	assert.True(t, mcpReport.Connection.Discovered)
	assert.Equal(t, expectedSlaveConnectionPath, mcpReport.Connection.ConnectionFile)
	assert.Equal(t, localstate.ConnectionSourceSlave, mcpReport.Connection.Source)
	assert.Equal(t, remoteMaster.BaseURL, mcpReport.Connection.Endpoint)
	assert.Zero(t, mcpReport.Connection.MasterPID, "slave-discovered remote master must not report local slave PID as masterPid")
	assert.True(t, mcpReport.Connection.Reachable)

	mcpConfiguration, err := mcpbridge.ParseConfiguration(nil, hostLookup)
	require.NoError(t, err)
	assert.Equal(t, remoteMaster.BaseURL, mcpConfiguration.Endpoint)
	assert.Equal(t, remoteMaster.Token, mcpConfiguration.Token)

	// Start a live local master on the same host; it writes connection.json and takes precedence.
	localMaster, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "local-master-secret-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "local-master-state"),
		ConnectionFilePath: expectedMasterConnectionPath,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = localMaster.Shutdown(t.Context())
	})

	// Zero-flag status and mcpbridge now prefer the live local master (0 workers registered locally).
	statusCode, statusOut, statusErr = runHostCLI("status")
	require.Equal(t, 0, statusCode, statusErr)
	assert.Contains(t, statusOut, "0 connected / 0 total")

	mcpConfiguration, err = mcpbridge.ParseConfiguration(nil, hostLookup)
	require.NoError(t, err)
	assert.Equal(t, localMaster.BaseURL, mcpConfiguration.Endpoint)
	assert.Equal(t, localMaster.Token, mcpConfiguration.Token)

	// Explicit --endpoint targeting a different master must NOT borrow token from connection.json.
	explicitMCPConfig, err := mcpbridge.ParseConfiguration([]string{"--endpoint", "http://100.77.10.50:8787"}, hostLookup)
	require.NoError(t, err)
	assert.Equal(t, "http://100.77.10.50:8787", explicitMCPConfig.Endpoint)
	assert.Empty(t, explicitMCPConfig.Token, "must not leak local master token to a different explicit endpoint")

	// Explicit --endpoint targeting remoteMaster WITH --token still succeeds cleanly without --connection-file /dev/null.
	explicitStatusCode, explicitStatusOut, explicitStatusErr := runHostCLI(
		"status",
		"--endpoint", remoteMaster.BaseURL,
		"--token", remoteMaster.Token,
	)
	require.Equal(t, 0, explicitStatusCode, explicitStatusErr)
	assert.Contains(t, explicitStatusOut, "remote-worker-host")

	// When the local master process is no longer alive, zero-flag CLI falls back to the running slave's remote master.
	require.NoError(t, localMaster.Shutdown(t.Context()))
	require.NoError(t, localstate.WriteConnectionState(expectedMasterConnectionPath, localstate.ConnectionState{
		Endpoint:  localMaster.BaseURL,
		AuthMode:  "token",
		Token:     localMaster.Token,
		ProcessID: 99999999,
		Source:    localstate.ConnectionSourceMaster,
	}))

	statusCode, statusOut, statusErr = runHostCLI("status")
	require.Equal(t, 0, statusCode, statusErr)
	assert.Contains(t, statusOut, "remote-worker-host")

	cancelSlave()
	require.Equal(t, 0, <-slaveDone, slaveStderr.String())

	// Clean slave shutdown removes its per-process discovery record.
	_, removedErr := os.Stat(expectedSlaveConnectionPath)
	require.ErrorIs(t, removedErr, os.ErrNotExist)
}

func TestCLIOperatorReverseProxyPrefixAndXDGUpgradeFallback(t *testing.T) {
	// 1. Reverse-proxy path prefix (/orchestra) is preserved by zero-flag `orchestra status`.
	const proxyToken = "reverse-proxy-token"
	var seenPathsMutex sync.Mutex
	var seenPaths []string
	proxyServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		seenPathsMutex.Lock()
		seenPaths = append(seenPaths, request.URL.Path)
		seenPathsMutex.Unlock()
		if request.URL.Path != "/orchestra/api/status" {
			http.NotFound(writer, request)
			return
		}
		if request.Header.Get("Authorization") != "Bearer "+proxyToken {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(protocol.StatusResponse{
			Version:         "1.2.3",
			ProtocolVersion: protocol.ProtocolVersion,
			StartedAt:       protocol.NowTimestamp(),
		})
	}))
	defer proxyServer.Close()

	proxyHome := t.TempDir()
	proxyXDGData := filepath.Join(t.TempDir(), "proxy-xdg")
	proxyEnvironment := map[string]string{
		"HOME":          proxyHome,
		"XDG_DATA_HOME": proxyXDGData,
		"NO_COLOR":      "1",
	}
	proxyLookup := func(name string) (string, bool) {
		value, found := proxyEnvironment[name]
		return value, found
	}

	proxyConnectionPath := localstate.ResolveConnectionFilePath(proxyLookup)
	_, err := localstate.WriteSlaveConnectionState(proxyConnectionPath, localstate.ConnectionState{
		Endpoint:  proxyServer.URL + "/orchestra",
		AuthMode:  "token",
		Token:     proxyToken,
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	exitCode := cli.Run(t.Context(), []string{"status"}, nil, &stdout, &stderr, proxyLookup)
	require.Equal(t, 0, exitCode, stderr.String())
	assert.Contains(t, stdout.String(), "Orchestra Master 1.2.3")
	proxyServer.Close()
	seenPathsMutex.Lock()
	recordedPaths := slices.Clone(seenPaths)
	seenPathsMutex.Unlock()
	assert.Equal(t, []string{"/orchestra/api/status"}, recordedPaths)

	// 1b. Legacy CONTROL_ENDPOINT=ws://.../control-agent strips /control-agent, hits /api/status,
	// AND matches connection.json to inherit the bearer token when --token is omitted.
	const wsControlToken = "ws-control-agent-discovered-token"
	var wsSeenPathsMutex sync.Mutex
	var wsSeenPaths []string
	wsControlServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		wsSeenPathsMutex.Lock()
		wsSeenPaths = append(wsSeenPaths, request.URL.Path)
		wsSeenPathsMutex.Unlock()
		if request.URL.Path != "/api/status" {
			http.NotFound(writer, request)
			return
		}
		if request.Header.Get("Authorization") != "Bearer "+wsControlToken {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(protocol.StatusResponse{
			Version:         "1.2.4",
			ProtocolVersion: protocol.ProtocolVersion,
			StartedAt:       protocol.NowTimestamp(),
		})
	}))
	defer wsControlServer.Close()

	wsHome := t.TempDir()
	wsEndpoint := strings.Replace(wsControlServer.URL, "http://", "ws://", 1) + "/control-agent"
	wsEnvLookup := func(name string) (string, bool) {
		switch name {
		case "HOME":
			return wsHome, true
		case "CONTROL_ENDPOINT":
			return wsEndpoint, true
		default:
			return "", false
		}
	}
	require.NoError(t, localstate.WriteConnectionState(localstate.ResolveConnectionFilePath(wsEnvLookup), localstate.ConnectionState{
		Endpoint:  wsControlServer.URL,
		AuthMode:  "token",
		Token:     wsControlToken,
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceMaster,
	}))
	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"status"}, nil, &stdout, &stderr, wsEnvLookup)
	require.Equal(t, 0, exitCode, stderr.String())
	assert.Contains(t, stdout.String(), "Orchestra Master 1.2.4")
	wsControlServer.Close()
	wsSeenPathsMutex.Lock()
	wsRecordedPaths := slices.Clone(wsSeenPaths)
	wsSeenPathsMutex.Unlock()
	assert.Equal(t, []string{"/api/status"}, wsRecordedPaths)

	// 2. Operator with XDG_DATA_HOME set discovers a live base-version master at ~/.local/share/orchestra/connection.json.
	upgradeHome := t.TempDir()
	upgradeXDGData := filepath.Join(t.TempDir(), "upgrade-xdg")
	legacyMasterPath := filepath.Join(upgradeHome, ".local", "share", "orchestra", "connection.json")

	legacyMaster, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "legacy-upgrade-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "legacy-master-state"),
		ConnectionFilePath: legacyMasterPath,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = legacyMaster.Shutdown(t.Context())
	})

	upgradeEnvironment := map[string]string{
		"HOME":          upgradeHome,
		"XDG_DATA_HOME": upgradeXDGData,
		"NO_COLOR":      "1",
	}
	upgradeLookup := func(name string) (string, bool) {
		value, found := upgradeEnvironment[name]
		return value, found
	}

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"status"}, nil, &stdout, &stderr, upgradeLookup)
	require.Equal(t, 0, exitCode, stderr.String())
	assert.Contains(t, stdout.String(), "Orchestra Master")

	mcpConfig, err := mcpbridge.ParseConfiguration(nil, upgradeLookup)
	require.NoError(t, err)
	assert.Equal(t, legacyMaster.BaseURL, mcpConfig.Endpoint)
	assert.Equal(t, legacyMaster.Token, mcpConfig.Token)

	// Explicit --connection-file must NOT fall back to the legacy home path.
	explicitMissingPath := filepath.Join(t.TempDir(), "missing-connection.json")
	explicitMCPConfig, err := mcpbridge.ParseConfiguration([]string{"--connection-file", explicitMissingPath}, upgradeLookup)
	require.NoError(t, err)
	assert.NotEqual(t, legacyMaster.BaseURL, explicitMCPConfig.Endpoint)
	assert.Empty(t, explicitMCPConfig.Token)

	// 3. When a DIFFERENT Master B is live under XDG_DATA_HOME, passing --endpoint <legacyMasterA>
	// without --token still discovers legacyMasterA's credentials via FindMatchingConnectionState.
	xdgMasterPath := filepath.Join(upgradeXDGData, "orchestra", "connection.json")
	xdgMasterB, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "xdg-master-b-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "xdg-master-b-state"),
		ConnectionFilePath: xdgMasterPath,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = xdgMasterB.Shutdown(t.Context())
	})

	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"status", "--endpoint", legacyMaster.BaseURL}, nil, &stdout, &stderr, upgradeLookup)
	require.Equal(t, 0, exitCode, stderr.String())
	assert.Contains(t, stdout.String(), "Orchestra Master")

	matchedMCPConfig, err := mcpbridge.ParseConfiguration([]string{"--endpoint", legacyMaster.BaseURL}, upgradeLookup)
	require.NoError(t, err)
	assert.Equal(t, legacyMaster.BaseURL, matchedMCPConfig.Endpoint)
	assert.Equal(t, legacyMaster.Token, matchedMCPConfig.Token)
}

func TestCLIOperatorTLSInsecureFalseOverridesDiscoveredInsecure(t *testing.T) {
	const bearerToken = "tls-strict-env-token"
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer "+bearerToken {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(protocol.StatusResponse{
			Version:         "1.2.3",
			ProtocolVersion: protocol.ProtocolVersion,
			StartedAt:       protocol.NowTimestamp(),
		})
	}))
	defer tlsServer.Close()

	homeDirectory := t.TempDir()
	xdgDataHome := filepath.Join(t.TempDir(), "xdg-data")
	baseEnvironment := map[string]string{
		"HOME":          homeDirectory,
		"XDG_DATA_HOME": xdgDataHome,
		"NO_COLOR":      "1",
	}
	baseLookup := func(name string) (string, bool) {
		value, found := baseEnvironment[name]
		return value, found
	}

	connectionFilePath := localstate.ResolveConnectionFilePath(baseLookup)
	_, err := localstate.WriteSlaveConnectionState(connectionFilePath, localstate.ConnectionState{
		Endpoint:    tlsServer.URL,
		AuthMode:    "token",
		Token:       bearerToken,
		TLSInsecure: true,
		ProcessID:   os.Getpid(),
		Source:      localstate.ConnectionSourceSlave,
	})
	require.NoError(t, err)

	// Without ORCHESTRA_TLS_INSECURE set, discovery adopts TLSInsecure=true.
	var stdout, stderr bytes.Buffer
	exitCode := cli.Run(t.Context(), []string{"status"}, nil, &stdout, &stderr, baseLookup)
	require.Equal(t, 0, exitCode, stderr.String())
	assert.Contains(t, stdout.String(), "Orchestra Master 1.2.3")

	// With ORCHESTRA_TLS_INSECURE=false explicitly set, TLS verification MUST remain enabled.
	strictLookup := func(name string) (string, bool) {
		if name == "ORCHESTRA_TLS_INSECURE" {
			return "false", true
		}
		return baseLookup(name)
	}
	stdout.Reset()
	stderr.Reset()
	exitCode = cli.Run(t.Context(), []string{"status"}, nil, &stdout, &stderr, strictLookup)
	assert.Equal(t, 1, exitCode, "ORCHESTRA_TLS_INSECURE=false must reject untrusted certificate despite discovered TLSInsecure=true")
	assert.NotEmpty(t, stderr.String())
}

func TestCLISlaveDisconnectRemovesDiscoveryRecordWhileOtherSlaveRemains(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	installFakeClaudeOnPath(t)

	masterA, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "master-a-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "master-a"),
		ConnectionFilePath: "none",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = masterA.Shutdown(t.Context())
	})

	hostHome := t.TempDir()
	hostXDGData := filepath.Join(t.TempDir(), "xdg-data")
	slaveDataRoot := filepath.Join(t.TempDir(), "slave-data")
	workspaceDirectory := t.TempDir()
	hostEnvironment := map[string]string{
		"HOME":          hostHome,
		"XDG_DATA_HOME": hostXDGData,
		"NO_COLOR":      "1",
	}
	hostLookup := func(name string) (string, bool) {
		value, found := hostEnvironment[name]
		return value, found
	}

	connectionFilePath := localstate.ResolveConnectionFilePath(hostLookup)
	otherSlavePath := localstate.SlaveConnectionFilePath(connectionFilePath)
	require.NoError(t, localstate.WriteConnectionState(otherSlavePath, localstate.ConnectionState{
		Endpoint:  "http://100.77.10.88:8787",
		AuthMode:  "tailscale",
		ProcessID: os.Getpid(),
		Source:    localstate.ConnectionSourceSlave,
		UpdatedAt: time.Now().UTC().Add(-1 * time.Minute).Format(time.RFC3339Nano),
	}))

	slaveContext, cancelSlave := context.WithCancel(t.Context())
	defer cancelSlave()
	var slaveStdout, slaveStderr synchronizedBuffer
	slaveDone := make(chan int, 1)
	go func() {
		slaveDone <- cli.Run(
			slaveContext,
			[]string{
				"slave",
				"--endpoint", masterA.BaseURL,
				"--token", masterA.Token,
				"--id", "disconnect-worker",
				"--workspace-root", workspaceDirectory,
				"--data-root", slaveDataRoot,
			},
			nil,
			&slaveStdout,
			&slaveStderr,
			hostLookup,
		)
	}()

	perPIDSlavePath := localstate.SlaveProcessConnectionFilePath(connectionFilePath, os.Getpid())
	require.Eventually(t, func() bool {
		state, found, readErr := localstate.ReadConnectionState(perPIDSlavePath)
		return readErr == nil && found && state.Endpoint == masterA.BaseURL
	}, 10*time.Second, 25*time.Millisecond, "slave stderr:\n%s", slaveStderr.String())

	// Stop master A while the slave stays running and enters reconnect backoff.
	require.NoError(t, masterA.Shutdown(t.Context()))

	// Disconnect must remove the retrying slave's record so the other connected slave becomes active.
	require.Eventually(t, func() bool {
		_, statErr := os.Stat(perPIDSlavePath)
		return os.IsNotExist(statErr)
	}, 10*time.Second, 25*time.Millisecond, "retrying slave should remove its per-PID discovery record on disconnect")

	active, activePath, found, err := localstate.ResolveActiveConnectionState(connectionFilePath)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, otherSlavePath, activePath)
	assert.Equal(t, "http://100.77.10.88:8787", active.Endpoint)

	cancelSlave()
	require.Equal(t, 0, <-slaveDone, slaveStderr.String())
}

func TestCLISlaveControlAgentEndpointPublishesBaseURLAndLegacyTLSDiscovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	installFakeClaudeOnPath(t)

	// 1. Passing --endpoint http://<host>/control-agent publishes http://<host> (not /control-agent)
	// so zero-flag `orchestra status` reaches /api/status cleanly.
	remoteMaster, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "control-agent-strip-token",
		TokenExplicit:      true,
		DataDirectory:      filepath.Join(t.TempDir(), "remote-control-agent"),
		ConnectionFilePath: "none",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = remoteMaster.Shutdown(t.Context())
	})

	hostHome := t.TempDir()
	hostXDGData := filepath.Join(t.TempDir(), "xdg-data")
	hostEnvironment := map[string]string{
		"HOME":          hostHome,
		"XDG_DATA_HOME": hostXDGData,
		"NO_COLOR":      "1",
	}
	hostLookup := func(name string) (string, bool) {
		value, found := hostEnvironment[name]
		return value, found
	}

	slaveContext, cancelSlave := context.WithCancel(t.Context())
	defer cancelSlave()
	var slaveStdout, slaveStderr synchronizedBuffer
	slaveDone := make(chan int, 1)
	go func() {
		slaveDone <- cli.Run(
			slaveContext,
			[]string{
				"slave",
				"--endpoint", remoteMaster.BaseURL + "/control-agent",
				"--token", remoteMaster.Token,
				"--id", "control-agent-worker",
				"--workspace-root", t.TempDir(),
				"--data-root", filepath.Join(t.TempDir(), "slave-data"),
			},
			nil,
			&slaveStdout,
			&slaveStderr,
			hostLookup,
		)
	}()

	connectionPath := localstate.ResolveConnectionFilePath(hostLookup)
	perPIDSlavePath := localstate.SlaveProcessConnectionFilePath(connectionPath, os.Getpid())
	require.Eventually(t, func() bool {
		state, found, readErr := localstate.ReadConnectionState(perPIDSlavePath)
		return readErr == nil && found && state.Endpoint == remoteMaster.BaseURL
	}, 10*time.Second, 25*time.Millisecond, "slave stderr:\n%s", slaveStderr.String())

	var statusStdout, statusStderr bytes.Buffer
	statusCode := cli.Run(t.Context(), []string{"status"}, nil, &statusStdout, &statusStderr, hostLookup)
	require.Equal(t, 0, statusCode, statusStderr.String())
	assert.Contains(t, statusStdout.String(), "control-agent-worker")

	cancelSlave()
	require.Equal(t, 0, <-slaveDone, slaveStderr.String())

	// 2. Primary XDG connection.json points to a dead HTTP master, while legacy ~/.local/share/orchestra/connection.json
	// points to a live self-signed HTTPS master (TLSInsecure=true). `orchestra slave` with zero flags must probe
	// the legacy HTTPS master using the legacy record's TLSInsecure client and connect cleanly.
	certPath, keyPath := generateSelfSignedLoopbackTLSCertificate(t)
	legacyHome := t.TempDir()
	legacyXDGData := filepath.Join(t.TempDir(), "legacy-xdg-data")
	legacyMasterPath := filepath.Join(legacyHome, ".local", "share", "orchestra", "connection.json")
	primaryXDGMasterPath := filepath.Join(legacyXDGData, "orchestra", "connection.json")

	legacyTLSMaster, err := orchestrator.StartMaster(t.Context(), orchestrator.Configuration{
		ListenAddress:      "127.0.0.1:0",
		ListenExplicit:     true,
		AuthMode:           "token",
		Token:              "legacy-tls-master-token",
		TokenExplicit:      true,
		TLSCertPath:        certPath,
		TLSKeyPath:         keyPath,
		DataDirectory:      filepath.Join(t.TempDir(), "legacy-tls-master"),
		ConnectionFilePath: legacyMasterPath,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = legacyTLSMaster.Shutdown(t.Context())
	})

	// Seed primary XDG connection.json with a closed HTTP endpoint.
	var listenConfig net.ListenConfig
	closedListener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadEndpoint := "http://" + closedListener.Addr().String()
	require.NoError(t, closedListener.Close())
	require.NoError(t, localstate.WriteConnectionState(primaryXDGMasterPath, localstate.ConnectionState{
		Endpoint:    deadEndpoint,
		AuthMode:    "token",
		Token:       "dead-http-token",
		TLSInsecure: false,
		ProcessID:   99999996,
		Source:      localstate.ConnectionSourceMaster,
	}))

	legacyEnv := map[string]string{
		"HOME":          legacyHome,
		"XDG_DATA_HOME": legacyXDGData,
		"NO_COLOR":      "1",
	}
	legacyLookup := func(name string) (string, bool) {
		value, found := legacyEnv[name]
		return value, found
	}

	tlsSlaveContext, cancelTLSSlave := context.WithCancel(t.Context())
	defer cancelTLSSlave()
	var tlsSlaveStdout, tlsSlaveStderr synchronizedBuffer
	tlsSlaveDone := make(chan int, 1)
	go func() {
		tlsSlaveDone <- cli.Run(
			tlsSlaveContext,
			[]string{
				"slave",
				"--id", "legacy-tls-worker",
				"--workspace-root", t.TempDir(),
				"--data-root", filepath.Join(t.TempDir(), "legacy-tls-slave-data"),
			},
			nil,
			&tlsSlaveStdout,
			&tlsSlaveStderr,
			legacyLookup,
		)
	}()

	require.Eventually(t, func() bool {
		var nodesOut, nodesErr bytes.Buffer
		code := cli.Run(t.Context(), []string{"nodes", "--json"}, nil, &nodesOut, &nodesErr, legacyLookup)
		return code == 0 && strings.Contains(nodesOut.String(), `"id": "legacy-tls-worker"`) && strings.Contains(nodesOut.String(), `"status": "online"`)
	}, 10*time.Second, 50*time.Millisecond, "tls slave stderr:\n%s", tlsSlaveStderr.String())

	cancelTLSSlave()
	require.Equal(t, 0, <-tlsSlaveDone, tlsSlaveStderr.String())
}

func generateSelfSignedLoopbackTLSCertificate(t *testing.T) (string, string) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-1 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)
	keyDERBytes, err := x509.MarshalECPrivateKey(privateKey)
	require.NoError(t, err)

	directory := t.TempDir()
	certPath := filepath.Join(directory, "cert.pem")
	keyPath := filepath.Join(directory, "key.pem")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDERBytes}), 0o600))
	return certPath, keyPath
}
