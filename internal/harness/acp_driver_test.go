package harness

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestACPDriver_AdapterVerificationFailureBeforeLaunch(t *testing.T) {
	temporaryDirectory := t.TempDir()
	fakeBinary := filepath.Join(temporaryDirectory, "fake-adapter")
	require.NoError(t, os.WriteFile(fakeBinary, []byte("#!/bin/sh\nexit 0\n"), 0o755))

	verificationError := errors.New("cryptographic ledger verification failed")
	driver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessClaudeCLI: {
				Binary: fakeBinary,
				Verify: func() error {
					return verificationError
				},
			},
		},
		Providers: DefaultACPProviders(),
	})

	err := driver.Available(protocol.HarnessClaudeCLI)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDriverUnavailable)
	require.ErrorIs(t, err, verificationError)

	_, err = driver.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:        "run-verification-fail",
			HarnessID: protocol.HarnessClaudeCLI,
		},
		Workspace: temporaryDirectory,
	})
	require.Error(t, err)
	require.ErrorIs(t, err, ErrDriverUnavailable)
	require.ErrorIs(t, err, verificationError)
}

func TestACPDriver_MCPGrantTimeout(t *testing.T) {
	driver := NewACPDriver(ACPDriverOptions{
		MCPConnectTimeout: 20 * time.Millisecond,
	})

	// When connected channel is nil
	err := driver.awaitMCPConnection(t.Context(), nil)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrMCPUnavailable)
	assert.Contains(t, err.Error(), "the run's MCP grant cannot report a connection")

	// When connected channel does not receive before timeout
	neverConnected := make(chan struct{})
	err = driver.awaitMCPConnection(t.Context(), neverConnected)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrMCPUnavailable)
	assert.Contains(t, err.Error(), "within 20ms")

	// When operation context is cancelled before connection
	cancelledContext, cancel := context.WithCancel(t.Context())
	cancel()
	err = driver.awaitMCPConnection(cancelledContext, neverConnected)
	require.Error(t, err)
	require.ErrorIs(t, err, acp.ErrCancelled)

	// When connected channel receives successfully
	alreadyConnected := make(chan struct{})
	close(alreadyConnected)
	err = driver.awaitMCPConnection(t.Context(), alreadyConnected)
	require.NoError(t, err)
}

func TestACPDriver_SupportsResumeHandling(t *testing.T) {
	driver := NewACPDriver(ACPDriverOptions{})

	// Unprobed harness fails resume
	err := driver.SupportsResume(protocol.HarnessClaudeCLI)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrResumeUnsupported)

	// Probed without ResumeSession or LoadSession fails resume
	driver.mutex.Lock()
	driver.probed[protocol.HarnessClaudeCLI] = protocol.AcpAgentCapabilities{
		ResumeSession: false,
		LoadSession:   false,
	}
	driver.mutex.Unlock()

	err = driver.SupportsResume(protocol.HarnessClaudeCLI)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrResumeUnsupported)

	// Probed with ResumeSession succeeds
	driver.mutex.Lock()
	driver.probed[protocol.HarnessClaudeCLI] = protocol.AcpAgentCapabilities{
		ResumeSession: true,
	}
	driver.mutex.Unlock()

	err = driver.SupportsResume(protocol.HarnessClaudeCLI)
	require.NoError(t, err)

	// Probed with LoadSession succeeds
	driver.mutex.Lock()
	driver.probed[protocol.HarnessClaudeCLI] = protocol.AcpAgentCapabilities{
		LoadSession: true,
	}
	driver.mutex.Unlock()

	err = driver.SupportsResume(protocol.HarnessClaudeCLI)
	require.NoError(t, err)
}

func TestACPDriver_BoundedStderrDiagnosticCaptureOnCrash(t *testing.T) {
	temporaryDirectory := t.TempDir()
	crashBinary := filepath.Join(temporaryDirectory, "crashing-adapter")

	// Adapter script that writes to stderr and exits with an error status
	script := `#!/bin/sh
cat >&2 << 'EOF'
adapter initialization failed: missing required runtime dependency
traceback details line 2
EOF
exit 1
`
	require.NoError(t, os.WriteFile(crashBinary, []byte(script), 0o755))

	driver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessClaudeCLI: {
				Binary: crashBinary,
			},
		},
		Providers: DefaultACPProviders(),
	})

	_, err := driver.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:        "run-crash",
			HarnessID: protocol.HarnessClaudeCLI,
		},
		Workspace: temporaryDirectory,
		Output:    func(string) {},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), adapterStderrSeparator)
	assert.Contains(t, err.Error(), "adapter initialization failed: missing required runtime dependency")
	assert.Contains(t, err.Error(), "traceback details line 2")
}

func TestACPDriver_BoundedStderrDiagnosticLargeOutput(t *testing.T) {
	temporaryDirectory := t.TempDir()
	largeStderrBinary := filepath.Join(temporaryDirectory, "large-stderr-adapter")

	// Emit large output that exceeds acp.MaximumDiagnosticBytes
	largeStderrScript := `#!/bin/sh
for i in $(seq 1 500); do
  printf 'diagnostic-line-%04d-overflowing-the-tail-buffer-with-many-bytes\n' "$i" >&2
done
exit 1
`
	require.NoError(t, os.WriteFile(largeStderrBinary, []byte(largeStderrScript), 0o755))

	driver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessClaudeCLI: {
				Binary: largeStderrBinary,
			},
		},
		Providers: DefaultACPProviders(),
	})

	_, err := driver.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:        "run-large-stderr",
			HarnessID: protocol.HarnessClaudeCLI,
		},
		Workspace: temporaryDirectory,
		Output:    func(string) {},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), adapterStderrSeparator)
	separatorIndex := strings.Index(err.Error(), adapterStderrSeparator)
	require.Positive(t, separatorIndex)
	capturedDiagnostic := err.Error()[separatorIndex+len(adapterStderrSeparator):]
	assert.LessOrEqual(t, len(capturedDiagnostic), acp.MaximumDiagnosticBytes)
}

func TestACPDriver_ExternalSymlinkedAdapterNegotiatesRuntimeVersion(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("POSIX shell and symlink fixture")
	}
	temporaryDirectory := t.TempDir()
	cellarScript := filepath.Join(temporaryDirectory, "Cellar", "codex-acp", "2.5.0", "dist", "index.js")
	require.NoError(t, os.MkdirAll(filepath.Dir(cellarScript), 0o755))

	adapterScript := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true}},"agentInfo":{"name":"codex-acp","version":"2.5.0"}}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-probe","configOptions":[{"id":"model","options":[{"value":"gpt-5.4"}]}]}}\n'
      ;;
  esac
done
`
	require.NoError(t, os.WriteFile(cellarScript, []byte(adapterScript), 0o755))
	symlinkBinary := filepath.Join(temporaryDirectory, "codex-acp")
	require.NoError(t, os.Symlink(cellarScript, symlinkBinary))

	driver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessCodexCLI: {
				Binary: symlinkBinary,
				ID:     "codex-acp",
				Source: protocol.ACPAdapterSourceExternal,
			},
		},
		Providers:     DefaultACPProviders(),
		ClientVersion: "0.3.0",
	})

	probe, err := driver.Probe(t.Context(), protocol.HarnessCodexCLI)
	require.NoError(t, err)
	assert.Equal(t, "codex-acp", probe.Capabilities.AdapterName)
	assert.Equal(t, "2.5.0", probe.Capabilities.AdapterVersion)
	assert.Contains(t, probe.Models, "gpt-5.4")

	provenance := driver.provenance(protocol.HarnessCodexCLI)
	require.NotNil(t, provenance)
	assert.Equal(t, "codex-acp", provenance.ID)
	assert.Equal(t, "2.5.0", provenance.Version)
	assert.Equal(t, protocol.ACPAdapterSourceExternal, provenance.Source)
}

func TestACPDriver_CodexAutoReadOnlyWorkspaceApprovesReadOnlyAndEscalatesExecuteAndEdits(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("POSIX shell fixture")
	}
	temporaryDirectory := t.TempDir()
	adapterBinary := filepath.Join(temporaryDirectory, "fake-codex-acp")
	modeRecordPath := filepath.Join(temporaryDirectory, "recorded-mode.txt")

	adapterScript := `#!/bin/sh
echo "env:$INITIAL_AGENT_MODE" > "` + modeRecordPath + `"
while IFS= read -r line; do
  request_id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true}},"agentInfo":{"name":"codex-acp","version":"2.5.0"}}}\n' "$request_id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-ro","configOptions":[{"id":"mode","type":"select","currentValue":"agent","options":[{"value":"read-only"},{"value":"agent"},{"value":"agent-full-access"}]}]}}\n' "$request_id"
      ;;
    *'"method":"session/set_config_option"'*)
      echo "cfg:$line" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[{"id":"mode","type":"select","currentValue":"read-only","options":[{"value":"read-only"},{"value":"agent"},{"value":"agent-full-access"}]}]}}\n' "$request_id"
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","id":100,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-read","title":"Read README.md","kind":"read","rawInput":{"path":"README.md"}},"options":[{"optionId":"opt-allow-read","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-read","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_0
      echo "resp0:$permission_response_0" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":101,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-exec","title":"go test ./...","kind":"execute","rawInput":{"command":["go","test","./..."]}},"options":[{"optionId":"opt-allow-exec","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-exec","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_1
      echo "resp1:$permission_response_1" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":102,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-mcp-read","title":"mcp.orchestra_hub.get_task_context","kind":"other","rawInput":{"server":"orchestra_hub","tool":"get_task_context","arguments":{}}},"options":[{"optionId":"opt-allow-mcp","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-mcp","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_2
      echo "resp2:$permission_response_2" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":103,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-write-grant","title":"Approve additional permissions","kind":"other","rawInput":{"additionalPermissions":{"fileSystem":{"write":["/repo"]}}}},"options":[{"optionId":"opt-allow-grant","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-grant","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_3
      echo "resp3:$permission_response_3" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":104,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-network","title":"https network access to example.com","kind":"execute","rawInput":{"url":"https://example.com"}},"options":[{"optionId":"opt-allow-net","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-net","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_4
      echo "resp4:$permission_response_4" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-ro","update":{"sessionUpdate":"tool_call","toolCallId":"tc-corr-net","title":"Run command","kind":"execute","status":"pending","rawInput":{"networkApprovalContext":{"host":"example.com"}}}}}\n'
      printf '{"jsonrpc":"2.0","id":105,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-corr-net","title":"Run command","kind":"execute"},"options":[{"optionId":"opt-allow-corr-net","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-corr-net","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_5
      echo "resp5:$permission_response_5" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-ro","update":{"sessionUpdate":"tool_call","toolCallId":"tc-mcp-write","title":"orchestra_hub:post_room_message","kind":"other","status":"pending"}}}\n'
      printf '{"jsonrpc":"2.0","id":106,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-mcp-write","kind":"execute"},"_meta":{"mcp":{"elicitation":true}},"options":[{"optionId":"opt-allow-mcp-write","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-mcp-write","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_6
      echo "resp6:$permission_response_6" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":107,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-read-mail","title":"orchestra_hub:read_mail","kind":"other"},"options":[{"optionId":"opt-allow-mail","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-mail","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_7
      echo "resp7:$permission_response_7" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","id":108,"method":"session/request_permission","params":{"sessionId":"sess-ro","toolCall":{"toolCallId":"tc-edit","title":"write main.go","kind":"edit"},"options":[{"optionId":"opt-allow-edit","name":"Allow edit","kind":"allow_once"},{"optionId":"opt-reject-edit","name":"Reject edit","kind":"reject_once"}]}}\n'
      IFS= read -r permission_response_8
      echo "resp8:$permission_response_8" >> "` + modeRecordPath + `"
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-ro","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"verified clean"}}}}\n'
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$request_id"
      ;;
  esac
done
`
	require.NoError(t, os.WriteFile(adapterBinary, []byte(adapterScript), 0o755))

	acpDriver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessCodexCLI: {
				Binary: adapterBinary,
				ID:     "codex-acp",
				Source: protocol.ACPAdapterSourceExternal,
			},
		},
		Providers:     DefaultACPProviders(),
		ClientVersion: "0.3.0",
	})
	runner := NewRunner([]protocol.HarnessProfile{{
		ID:         protocol.HarnessCodexCLI,
		Available:  true,
		Transports: []string{protocol.TransportACP},
	}}).WithACP(acpDriver).WithApprovalPolicies(ApprovalPolicies{
		protocol.HarnessCodexCLI: protocol.ApprovalPolicyAuto,
	})

	var escalatedTitles []string
	var emittedPermissionRequestedTitles []string
	var startedSelection protocol.RunTransportSelection
	result, err := runner.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:                "run-codex-ro",
			HarnessID:         protocol.HarnessCodexCLI,
			Transport:         protocol.TransportACP,
			ApprovalPolicy:    protocol.ApprovalPolicyAutoReadOnly,
			ReadOnlyWorkspace: true,
			Prompt:            "Run go test",
		},
		Workspace: temporaryDirectory,
		Started: func(selection protocol.RunTransportSelection) {
			startedSelection = selection
		},
		Events: func(event protocol.HarnessEvent) {
			if event.Type == "permission.requested" {
				emittedPermissionRequestedTitles = append(emittedPermissionRequestedTitles, event.Title)
			}
		},
		Permission: func(_ context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
			escalatedTitles = append(escalatedTitles, request.Title)
			for _, option := range request.Options {
				if option.Kind == "reject-once" {
					return acp.PermissionDecision{OptionID: option.ID}, nil
				}
			}
			return acp.PermissionDecision{}, errors.New("no reject option")
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "verified clean", result)
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, startedSelection.ApprovalPolicy)
	expectedEscalated := []string{
		"Approve additional permissions",
		"https network access to example.com",
		"Run command",
		fallbackPermissionTitle,
		"orchestra_hub:read_mail",
		"write main.go",
	}
	assert.Equal(t, expectedEscalated, escalatedTitles)
	assert.Equal(t, expectedEscalated, emittedPermissionRequestedTitles)

	recordedBytes, readErr := os.ReadFile(modeRecordPath)
	require.NoError(t, readErr)
	recordedText := string(recordedBytes)
	assert.Contains(t, recordedText, "env:read-only")
	assert.Contains(t, recordedText, `"optionId":"opt-allow-read"`)
	assert.Contains(t, recordedText, `"optionId":"opt-allow-exec"`)
	assert.Contains(t, recordedText, `"optionId":"opt-allow-mcp"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-grant"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-net"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-corr-net"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-mcp-write"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-mail"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-edit"`)
}

func TestACPDriver_ClaudeAutoReadOnlyUsesPlanModeAndEscalatesExecute(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("POSIX shell fixture")
	}
	temporaryDirectory := t.TempDir()
	adapterBinary := filepath.Join(temporaryDirectory, "fake-claude-acp")
	recordPath := filepath.Join(temporaryDirectory, "claude-record.txt")

	adapterScript := `#!/bin/sh
while IFS= read -r line; do
  request_id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true}},"agentInfo":{"name":"claude-acp","version":"1.0.0"}}}\n' "$request_id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-claude-ro","configOptions":[{"id":"mode","type":"select","currentValue":"default","options":[{"value":"default"},{"value":"plan"},{"value":"auto"},{"value":"bypassPermissions"}]}]}}\n' "$request_id"
      ;;
    *'"method":"session/set_config_option"'*)
      echo "cfg:$line" >> "` + recordPath + `"
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":[{"id":"mode","type":"select","currentValue":"plan","options":[{"value":"default"},{"value":"plan"},{"value":"auto"},{"value":"bypassPermissions"}]}]}}\n' "$request_id"
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","id":201,"method":"session/request_permission","params":{"sessionId":"sess-claude-ro","toolCall":{"toolCallId":"tc-touch","title":"touch verification-marker","kind":"execute","rawInput":{"command":["touch","verification-marker"]}},"options":[{"optionId":"opt-allow-touch","name":"Allow once","kind":"allow_once"},{"optionId":"opt-reject-touch","name":"Reject","kind":"reject_once"}]}}\n'
      IFS= read -r touch_response
      echo "touch:$touch_response" >> "` + recordPath + `"
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-claude-ro","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"claude checked"}}}}\n'
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$request_id"
      ;;
  esac
done
`
	require.NoError(t, os.WriteFile(adapterBinary, []byte(adapterScript), 0o755))

	acpDriver := NewACPDriver(ACPDriverOptions{
		Adapters: map[string]ACPAdapter{
			protocol.HarnessClaudeCLI: {
				Binary: adapterBinary,
				ID:     "claude-acp",
				Source: protocol.ACPAdapterSourceExternal,
			},
		},
		Providers:     DefaultACPProviders(),
		ClientVersion: "0.3.0",
	})
	runner := NewRunner([]protocol.HarnessProfile{{
		ID:         protocol.HarnessClaudeCLI,
		Available:  true,
		Transports: []string{protocol.TransportACP},
	}}).WithACP(acpDriver).WithApprovalPolicies(ApprovalPolicies{
		protocol.HarnessClaudeCLI: protocol.ApprovalPolicyAuto,
	})

	var escalatedTitles []string
	result, err := runner.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:                "run-claude-ro",
			HarnessID:         protocol.HarnessClaudeCLI,
			Transport:         protocol.TransportACP,
			ApprovalPolicy:    protocol.ApprovalPolicyAutoReadOnly,
			ReadOnlyWorkspace: true,
			Prompt:            "Inspect repo",
		},
		Workspace: temporaryDirectory,
		Permission: func(_ context.Context, request acp.PermissionRequest) (acp.PermissionDecision, error) {
			escalatedTitles = append(escalatedTitles, request.Title)
			return acp.PermissionDecision{OptionID: "opt-reject-touch"}, nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "claude checked", result)
	assert.Equal(t, []string{"touch verification-marker"}, escalatedTitles)

	recordedBytes, readErr := os.ReadFile(recordPath)
	require.NoError(t, readErr)
	recordedText := string(recordedBytes)
	assert.Contains(t, recordedText, `"value":"plan"`)
	assert.Contains(t, recordedText, `"optionId":"opt-reject-touch"`)
}

func TestACPDriver_WorkspaceReadOnlyClampsApprovalPolicyForAllProviders(t *testing.T) {
	if os.PathSeparator == '\\' {
		t.Skip("POSIX shell fixture")
	}
	temporaryDirectory := t.TempDir()
	fakeAdapter := filepath.Join(temporaryDirectory, "fake-acp")
	recordedEnvPath := filepath.Join(temporaryDirectory, "recorded-opencode-env.txt")
	script := `#!/bin/sh
if [ -n "$TEST_RECORD_OPENCODE_ENV" ]; then
  printf 'DISABLE=%s\nCONFIG=%s\n' "$OPENCODE_DISABLE_PROJECT_CONFIG" "$OPENCODE_CONFIG_CONTENT" > "$TEST_RECORD_OPENCODE_ENV"
fi
mode="default"
render_options() {
  printf '[{"id":"mode","name":"Mode","category":"mode","type":"select","currentValue":"%s","options":[{"value":"default","name":"Default"},{"value":"plan","name":"Plan"},{"value":"read-only","name":"Read Only"},{"value":"sandbox","name":"Sandbox"},{"value":"bypass","name":"Bypass"},{"value":"bypassPermissions","name":"Bypass"}]}]' "$mode"
}
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":false,"mcpCapabilities":{"http":true}}}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"sess-ro","configOptions":%s}}\n' "$(render_options)"
      ;;
    *'"method":"session/set_config_option"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      next_mode=$(printf '%s' "$line" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')
      if [ -n "$next_mode" ]; then
        mode="$next_mode"
      fi
      printf '{"jsonrpc":"2.0","id":%s,"result":{"configOptions":%s}}\n' "$id" "$(render_options)"
      ;;
    *'"method":"session/prompt"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      exit 0
      ;;
  esac
done
`
	require.NoError(t, os.WriteFile(fakeAdapter, []byte(script), 0o755))

	for _, harnessID := range []string{
		protocol.HarnessClaudeCLI,
		protocol.HarnessCodexCLI,
		protocol.HarnessOpenCodeCLI,
		protocol.HarnessAntigravityCLI,
	} {
		t.Run(harnessID, func(t *testing.T) {
			var environmentPolicy string
			var permissionPolicy string
			var configurationPolicy string
			var fallbackPermissionInvoked bool

			defaultProvider := DefaultACPProviders()[harnessID]
			wrappedProvider := ACPProvider{
				Environment: func(approvalPolicy string) []string {
					environmentPolicy = approvalPolicy
					if defaultProvider.Environment != nil {
						return defaultProvider.Environment(approvalPolicy)
					}
					return nil
				},
				Permission: func(approvalPolicy string, fallback PermissionHandler) PermissionHandler {
					permissionPolicy = approvalPolicy
					if defaultProvider.Permission != nil {
						return defaultProvider.Permission(approvalPolicy, fallback)
					}
					return fallback
				},
				Configuration: func(run protocol.Run, approvalPolicy string) []acp.ConfigurationSelection {
					configurationPolicy = approvalPolicy
					if defaultProvider.Configuration != nil {
						return defaultProvider.Configuration(run, approvalPolicy)
					}
					return nil
				},
				RequireMCPConnection: false,
			}

			adapter := ACPAdapter{Binary: fakeAdapter}
			if harnessID == protocol.HarnessOpenCodeCLI {
				adapter.Environment = []string{"TEST_RECORD_OPENCODE_ENV=" + recordedEnvPath}
			}
			driver := NewACPDriver(ACPDriverOptions{
				Adapters: map[string]ACPAdapter{
					harnessID: adapter,
				},
				Providers: map[string]ACPProvider{
					harnessID: wrappedProvider,
				},
			})

			_, err := driver.Execute(t.Context(), Invocation{
				Run: protocol.Run{
					ID:                "run-ro-" + harnessID,
					HarnessID:         harnessID,
					Workspace:         temporaryDirectory,
					Prompt:            "Inspect read-only worktree",
					WorkspaceReadOnly: true,
				},
				Workspace:      temporaryDirectory,
				approvalPolicy: protocol.ApprovalPolicyBypass,
				Output:         func(string) {},
				Permission: func(context.Context, acp.PermissionRequest) (acp.PermissionDecision, error) {
					fallbackPermissionInvoked = true
					return acp.PermissionDecision{OptionID: "manual"}, nil
				},
			})
			require.NoError(t, err)
			assert.Equal(t, protocol.ApprovalPolicyManual, environmentPolicy)
			assert.Equal(t, protocol.ApprovalPolicyManual, permissionPolicy)
			assert.Equal(t, protocol.ApprovalPolicyManual, configurationPolicy)

			if harnessID == protocol.HarnessOpenCodeCLI {
				recordedBytes, readErr := os.ReadFile(recordedEnvPath)
				require.NoError(t, readErr)
				assert.Contains(t, string(recordedBytes), "DISABLE=true")
				assert.Contains(t, string(recordedBytes), `"default_agent":"plan"`)
				// Confirm OpenCode permission handler routes to fallback (operator gate) rather than bypass auto-approve.
				handler := opencodePermissionHandler(permissionPolicy, func(context.Context, acp.PermissionRequest) (acp.PermissionDecision, error) {
					fallbackPermissionInvoked = true
					return acp.PermissionDecision{OptionID: "manual"}, nil
				})
				decision, handlerErr := handler(t.Context(), acp.PermissionRequest{
					Options: []protocol.ApprovalOption{{ID: "allow", Kind: "allow-once"}},
				})
				require.NoError(t, handlerErr)
				assert.True(t, fallbackPermissionInvoked)
				assert.Equal(t, "manual", decision.OptionID)
			}
		})
	}
}
