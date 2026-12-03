package harness

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"testing"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApprovalPolicies_For(t *testing.T) {
	policies := ApprovalPolicies{
		protocol.HarnessClaudeCLI:   protocol.ApprovalPolicyAuto,
		protocol.HarnessCodexCLI:    protocol.ApprovalPolicyBypass,
		protocol.HarnessOpenCodeCLI: protocol.ApprovalPolicyManual,
	}

	assert.Equal(t, protocol.ApprovalPolicyAuto, policies.For(protocol.HarnessClaudeCLI))
	assert.Equal(t, protocol.ApprovalPolicyBypass, policies.For(protocol.HarnessCodexCLI))
	assert.Equal(t, protocol.ApprovalPolicyManual, policies.For(protocol.HarnessOpenCodeCLI))
	assert.Equal(t, protocol.ApprovalPolicyManual, policies.For(protocol.HarnessAntigravityCLI))
	assert.Equal(t, protocol.ApprovalPolicyManual, policies.For("unknown-harness"))
}

func TestApprovalPolicyEffect(t *testing.T) {
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyAuto), "decides permission requests itself")
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyBypass), "not sent to Orchestra")
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyManual), "every ACP permission request is sent")
	assert.Contains(t, ApprovalPolicyEffect("other"), "every ACP permission request is sent")
}

func TestAdvertiseApprovalPolicies(t *testing.T) {
	profiles := []protocol.HarnessProfile{
		{ID: protocol.HarnessClaudeCLI},
		{ID: protocol.HarnessCodexCLI},
		{ID: protocol.HarnessOpenCodeCLI},
		{ID: protocol.HarnessAntigravityCLI},
	}
	policies := ApprovalPolicies{
		protocol.HarnessClaudeCLI:   protocol.ApprovalPolicyAuto,
		protocol.HarnessCodexCLI:    protocol.ApprovalPolicyBypass,
		protocol.HarnessOpenCodeCLI: protocol.ApprovalPolicyManual,
	}

	advertised := AdvertiseApprovalPolicies(profiles, policies)
	require.Len(t, advertised, 4)
	assert.Equal(t, protocol.ApprovalPolicyAuto, advertised[0].ApprovalPolicy)
	assert.Equal(t, protocol.ApprovalPolicyBypass, advertised[1].ApprovalPolicy)
	assert.Empty(t, advertised[2].ApprovalPolicy)
	assert.Empty(t, advertised[3].ApprovalPolicy)
}

func TestOpenCodePermissionHandler_BypassDecisions(t *testing.T) {
	fallbackCalled := false
	fallbackHandler := func(context.Context, acp.PermissionRequest) (acp.PermissionDecision, error) {
		fallbackCalled = true
		return acp.PermissionDecision{OptionID: "fallback"}, nil
	}

	bypassHandler := opencodePermissionHandler(protocol.ApprovalPolicyBypass, fallbackHandler)
	require.NotNil(t, bypassHandler)

	// Decision with allow-once option
	decision, err := bypassHandler(t.Context(), acp.PermissionRequest{
		Options: []protocol.ApprovalOption{
			{ID: "option-reject", Kind: "reject-once"},
			{ID: "option-allow-once", Kind: "allow-once"},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "option-allow-once", decision.OptionID)
	assert.False(t, fallbackCalled)

	// Decision with allow-always option
	decision, err = bypassHandler(t.Context(), acp.PermissionRequest{
		Options: []protocol.ApprovalOption{
			{ID: "option-allow-always", Kind: "allow-always"},
			{ID: "option-reject", Kind: "reject-once"},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "option-allow-always", decision.OptionID)

	// Empty permission options rejected
	_, err = bypassHandler(t.Context(), acp.PermissionRequest{Options: []protocol.ApprovalOption{}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "OpenCode offered no allow option for bypass approval policy")

	// Unmatched permission options (e.g. reject only) rejected
	_, err = bypassHandler(t.Context(), acp.PermissionRequest{
		Options: []protocol.ApprovalOption{
			{ID: "option-reject-only", Kind: "reject-once"},
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "OpenCode offered no allow option for bypass approval policy")
}

func TestOpenCodePermissionHandler_AutoAndManualUseFallback(t *testing.T) {
	expectedDecision := acp.PermissionDecision{OptionID: "fallback-option"}
	fallbackHandler := func(context.Context, acp.PermissionRequest) (acp.PermissionDecision, error) {
		return expectedDecision, nil
	}

	autoHandler := opencodePermissionHandler(protocol.ApprovalPolicyAuto, fallbackHandler)
	require.NotNil(t, autoHandler)
	decision, err := autoHandler(t.Context(), acp.PermissionRequest{})
	require.NoError(t, err)
	assert.Equal(t, expectedDecision, decision)

	manualHandler := opencodePermissionHandler(protocol.ApprovalPolicyManual, fallbackHandler)
	require.NotNil(t, manualHandler)
	decision, err = manualHandler(t.Context(), acp.PermissionRequest{})
	require.NoError(t, err)
	assert.Equal(t, expectedDecision, decision)
}

func TestHarnessSpecificPermissionModeMapping(t *testing.T) {
	// Claude modes
	assert.Equal(t, claudeAutoPermissionMode, claudePermissionMode(protocol.ApprovalPolicyAuto))
	assert.Equal(t, claudeBypassPermissionMode, claudePermissionMode(protocol.ApprovalPolicyBypass))
	assert.Equal(t, claudeManualPermissionMode, claudePermissionMode(protocol.ApprovalPolicyManual))
	assert.Equal(t, claudeManualPermissionMode, claudePermissionMode("unknown"))

	// Codex modes
	assert.Equal(t, codexAgentMode, codexAgentModeFor(protocol.ApprovalPolicyAuto))
	assert.Equal(t, codexFullAccessMode, codexAgentModeFor(protocol.ApprovalPolicyBypass))
	assert.Equal(t, codexWorkspaceWriteMode, codexAgentModeFor(protocol.ApprovalPolicyManual))
	assert.Equal(t, codexWorkspaceWriteMode, codexAgentModeFor("unknown"))

	// Antigravity modes
	assert.Equal(t, "bypass", antigravityModeForApprovalPolicy(protocol.ApprovalPolicyBypass))
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy(protocol.ApprovalPolicyAuto))
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy(protocol.ApprovalPolicyManual))
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy("unknown"))

	// Auto-read-only uses plan mode on Claude (ACP & native) and read-only sandbox on Codex (ACP & native)
	assert.Equal(t, claudePlanPermissionMode, claudePermissionMode(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, "plan", nativeClaudePermissionMode(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, codexWorkspaceWriteMode, codexAgentModeFor(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, []string{"--sandbox", "read-only"}, nativeCodexSandboxArguments(protocol.ApprovalPolicyAutoReadOnly))
}

func TestApprovalPolicies_AutoReadOnlyAdvertisingAndEffect(t *testing.T) {
	policies := ApprovalPolicies{
		protocol.HarnessCodexCLI: protocol.ApprovalPolicyAutoReadOnly,
	}
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, policies.For(protocol.HarnessCodexCLI))
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyAutoReadOnly), "local read-only")
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyAutoReadOnly), "codex-cli in explicitly read-only workspaces")

	advertised := AdvertiseApprovalPolicies([]protocol.HarnessProfile{
		{ID: protocol.HarnessCodexCLI},
		{ID: protocol.HarnessClaudeCLI},
	}, policies)
	require.Len(t, advertised, 2)
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, advertised[0].ApprovalPolicy)
	assert.True(t, advertised[0].SupportsApprovalPolicyOverride)
	assert.Empty(t, advertised[1].ApprovalPolicy)
	assert.True(t, advertised[1].SupportsApprovalPolicyOverride)
}

func TestAutoReadOnlyPermissionHandler(t *testing.T) {
	standardOptions := []protocol.ApprovalOption{
		{ID: "reject-1", Kind: "reject-once"},
		{ID: "allow-always-1", Kind: "allow-always"},
		{ID: "allow-once-1", Kind: "allow-once"},
	}

	testCases := []struct {
		name                         string
		harnessID                    string
		kind                         string
		title                        string
		correlatedToolTitle          string
		correlatedToolKind           string
		rawInput                     json.RawMessage
		correlatedToolRawInput       json.RawMessage
		correlatedToolInputTruncated bool
		meta                         json.RawMessage
		readOnlyWorkspace            bool
		options                      []protocol.ApprovalOption
		expectAutoApprove            bool
		expectedOptionID             string
	}{
		{
			name:              "read kind auto-approved in writable workspace preferring allow-once",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "read",
			title:             "Read main.go",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:               "correlated read tool call with omitted permission kind auto-approved in writable workspace",
			harnessID:          protocol.HarnessCodexCLI,
			kind:               "other",
			title:              "Read main.go",
			correlatedToolKind: "read",
			readOnlyWorkspace:  false,
			options:            standardOptions,
			expectAutoApprove:  true,
			expectedOptionID:   "allow-once-1",
		},
		{
			name:              "read kind with path containing elicitation auto-approved in writable workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "read",
			title:             "Read file",
			rawInput:          json.RawMessage(`{"path":"docs/elicitation.md"}`),
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "search kind auto-approved in writable workspace",
			harnessID:         protocol.HarnessClaudeCLI,
			kind:              "search",
			title:             "grep pattern",
			readOnlyWorkspace: false,
			options:           []protocol.ApprovalOption{{ID: "allow-always-only", Kind: "allow-always"}},
			expectAutoApprove: true,
			expectedOptionID:  "allow-always-only",
		},
		{
			name:              "think kind auto-approved",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "think",
			title:             "Plan verification",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "fetch kind with outbound url escalates to manual approval",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "fetch",
			title:             "Fetch docs",
			rawInput:          json.RawMessage(`{"url":"https://example.com/docs"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "read kind with outbound url rawInput escalates to manual approval",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "read",
			title:             "Read remote document",
			rawInput:          json.RawMessage(`{"url":"https://example.com/docs"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:                         "truncated correlated tool input fails closed to manual approval",
			harnessID:                    protocol.HarnessCodexCLI,
			kind:                         "execute",
			title:                        "go test ./...",
			rawInput:                     json.RawMessage(`{"command":["go","test","./..."]}`),
			correlatedToolInputTruncated: true,
			readOnlyWorkspace:            true,
			options:                      standardOptions,
			expectAutoApprove:            false,
		},
		{
			name:              "codex execute verification command auto-approved in explicitly read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "go test ./...",
			rawInput:          json.RawMessage(`{"command":["go","test","./..."],"cwd":"/repo"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "codex execute verification command in cwd named workspace-write does not falsely escalate",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "go test ./...",
			rawInput:          json.RawMessage(`{"command":["go","test","./..."],"cwd":"/work/workspace-write"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "claude execute command escalates even in read-only workspace",
			harnessID:         protocol.HarnessClaudeCLI,
			kind:              "execute",
			title:             "touch verification-marker",
			rawInput:          json.RawMessage(`{"command":["touch","verification-marker"]}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "opencode execute command escalates even in read-only workspace",
			harnessID:         protocol.HarnessOpenCodeCLI,
			kind:              "execute",
			title:             "go test ./...",
			rawInput:          json.RawMessage(`{"command":["go","test","./..."]}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "codex execute with empty rawInput escalates even with explicit title",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "go test ./...",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:                   "codex execute with correlated networkApprovalContext rawInput escalates",
			harnessID:              protocol.HarnessCodexCLI,
			kind:                   "execute",
			title:                  "Run command",
			correlatedToolRawInput: json.RawMessage(`{"networkApprovalContext":{"host":"example.com"}}`),
			readOnlyWorkspace:      true,
			options:                standardOptions,
			expectAutoApprove:      false,
		},
		{
			name:              "codex https network access reported as execute escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "https network access to example.com",
			rawInput:          json.RawMessage(`{"url":"https://example.com"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "execute with url rawInput without command field escalates even with generic title",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "Run request",
			rawInput:          json.RawMessage(`{"url":"https://example.com"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "execute with networkApprovalContext escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "curl https://example.com",
			rawInput:          json.RawMessage(`{"command":["curl","https://example.com"],"networkApprovalContext":{"host":"example.com","protocol":"https"}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:                "codex correlated MCP write approval reported as execute with empty title escalates",
			harnessID:           protocol.HarnessCodexCLI,
			kind:                "execute",
			title:               fallbackPermissionTitle,
			correlatedToolTitle: "orchestra_hub:post_room_message",
			correlatedToolKind:  "other",
			meta:                json.RawMessage(`{"mcp":{"elicitation":true}}`),
			readOnlyWorkspace:   true,
			options:             standardOptions,
			expectAutoApprove:   false,
		},
		{
			name:              "execute with fallback title and empty rawInput without correlation escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             fallbackPermissionTitle,
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:                "codex correlated pure read-only MCP approval reported as execute auto-approves in read-only workspace",
			harnessID:           protocol.HarnessCodexCLI,
			kind:                "execute",
			title:               fallbackPermissionTitle,
			correlatedToolTitle: "orchestra_hub:get_thread_context",
			correlatedToolKind:  "other",
			meta:                json.RawMessage(`{"mcp":{"elicitation":true}}`),
			readOnlyWorkspace:   true,
			options:             standardOptions,
			expectAutoApprove:   true,
			expectedOptionID:    "allow-once-1",
		},
		{
			name:              "execute with sandbox escalation rawInput escalates even in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "go test ./...",
			rawInput:          json.RawMessage(`{"command":["go","test","./..."],"sandboxPermissions":"require_escalated"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "execute with additionalPermissions filesystem write escalates even in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "Run command",
			rawInput:          json.RawMessage(`{"additionalPermissions":{"fileSystem":{"write":["/repo"]}}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "codex sandbox filesystem write grant reported as kind other escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "Approve additional permissions",
			rawInput:          json.RawMessage(`{"additionalPermissions":{"fileSystem":{"write":["/repo"]}}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "arbitrary unknown kind other escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "custom_unknown_tool",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "empty kind without allowlisted read-only tool escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "",
			title:             fallbackPermissionTitle,
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "mutating orchestra hub post_room_message reported as other escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:post_room_message",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "state-mutating orchestra hub read_mail escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:read_mail",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "cursor-mutating orchestra hub read_room escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:read_room",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "codex McpToolReporter mcp.orchestra_hub.get_task_context auto-approved in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "mcp.orchestra_hub.get_task_context",
			rawInput:          json.RawMessage(`{"server":"orchestra_hub","tool":"get_task_context","arguments":{}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "non-orchestra mcp.other_server.get_task_context escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "mcp.other_server.get_task_context",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "unscoped mcp.get_task_context without orchestra_hub server escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "mcp.get_task_context",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "pure read-only orchestra hub get_thread_context auto-approved in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:get_thread_context",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "pure read-only orchestra hub get_task_context via rawInput auto-approved in read-only workspace",
			harnessID:         protocol.HarnessClaudeCLI,
			kind:              "other",
			title:             "MCP tool call",
			rawInput:          json.RawMessage(`{"server":"orchestra_hub","tool":"get_task_context"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "unqualified rawInput tool without orchestra_hub server escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "MCP tool call",
			rawInput:          json.RawMessage(`{"tool":"get_task_context"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "unqualified title without orchestra_hub server escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "Call MCP tool get_task_context",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "non-orchestra server with matching tool name escalates in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "MCP tool call",
			rawInput:          json.RawMessage(`{"server":"other_server","tool":"get_task_context"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "mutating spawn_instance with nested arguments.purpose.name matching allowlist escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:spawn_instance",
			rawInput:          json.RawMessage(`{"tool":"spawn_instance","arguments":{"purpose":{"name":"get_task_context"}}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "generic MCP tool call with allowlisted name nested only inside arguments escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "MCP tool call",
			rawInput:          json.RawMessage(`{"arguments":{"purpose":{"name":"get_task_context"}}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "allowlisted title with non-orchestra server in rawInput escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:get_task_context",
			rawInput:          json.RawMessage(`{"server":"other_server","tool":"get_task_context"}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "execute escalates in writable workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "execute",
			title:             "go test ./...",
			rawInput:          json.RawMessage(`{"command":["go","test","./..."]}`),
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "allowlisted other tool escalates in writable workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "other",
			title:             "orchestra_hub:get_task_context",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "edit always escalates even in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "edit",
			title:             "Edit main.go",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "delete always escalates even in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "delete",
			title:             "Delete main.go",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "move always escalates even in read-only workspace",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "move",
			title:             "Move main.go",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "read kind with write grant rawInput escalates",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "read",
			title:             "Read with escalation",
			rawInput:          json.RawMessage(`{"grantRoot":"/repo","additionalPermissions":{"fileSystem":{"write":["/repo"]}}}`),
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "read with only reject options escalates to fallback",
			harnessID:         protocol.HarnessCodexCLI,
			kind:              "read",
			title:             "Read file",
			readOnlyWorkspace: true,
			options:           []protocol.ApprovalOption{{ID: "reject-only", Kind: "reject-once"}},
			expectAutoApprove: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			fallbackCalled := false
			fallback := func(_ context.Context, _ acp.PermissionRequest) (acp.PermissionDecision, error) {
				fallbackCalled = true
				return acp.PermissionDecision{OptionID: "fallback-decision"}, nil
			}
			handler := autoReadOnlyPermissionHandler(testCase.harnessID, testCase.readOnlyWorkspace, fallback)
			decision, err := handler(t.Context(), acp.PermissionRequest{
				Kind:                         testCase.kind,
				Title:                        testCase.title,
				CorrelatedToolTitle:          testCase.correlatedToolTitle,
				CorrelatedToolKind:           testCase.correlatedToolKind,
				RawInput:                     testCase.rawInput,
				CorrelatedToolRawInput:       testCase.correlatedToolRawInput,
				CorrelatedToolInputTruncated: testCase.correlatedToolInputTruncated,
				Meta:                         testCase.meta,
				Options:                      testCase.options,
			})
			require.NoError(t, err)
			if testCase.expectAutoApprove {
				assert.False(t, fallbackCalled)
				assert.Equal(t, testCase.expectedOptionID, decision.OptionID)
			} else {
				assert.True(t, fallbackCalled)
				assert.Equal(t, "fallback-decision", decision.OptionID)
			}
		})
	}
}

func TestRunner_ApprovalPolicyCeilingEnforcement(t *testing.T) {
	runner := NewRunner([]protocol.HarnessProfile{{
		ID:         protocol.HarnessCodexCLI,
		Available:  true,
		Transports: []string{protocol.TransportACP, protocol.TransportNativeCLI},
	}}).WithApprovalPolicies(ApprovalPolicies{
		protocol.HarnessCodexCLI: protocol.ApprovalPolicyAuto,
	})

	resolved, err := runner.ResolveApprovalPolicy(protocol.HarnessCodexCLI, "")
	require.NoError(t, err)
	assert.Equal(t, protocol.ApprovalPolicyAuto, resolved)

	resolved, err = runner.ResolveApprovalPolicy(protocol.HarnessCodexCLI, protocol.ApprovalPolicyAutoReadOnly)
	require.NoError(t, err)
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, resolved)

	resolved, err = runner.ResolveApprovalPolicy(protocol.HarnessCodexCLI, protocol.ApprovalPolicyManual)
	require.NoError(t, err)
	assert.Equal(t, protocol.ApprovalPolicyManual, resolved)

	require.Error(t, runner.AdmitApprovalPolicy(protocol.HarnessCodexCLI, protocol.ApprovalPolicyBypass))

	_, err = runner.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:             "run-escalate",
			HarnessID:      protocol.HarnessCodexCLI,
			Transport:      protocol.TransportNativeCLI,
			ApprovalPolicy: protocol.ApprovalPolicyBypass,
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds worker ceiling")

	_, err = runner.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:             "run-codex-native-manual",
			HarnessID:      protocol.HarnessCodexCLI,
			Transport:      protocol.TransportNativeCLI,
			ApprovalPolicy: protocol.ApprovalPolicyManual,
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `native transport cannot enforce approvalPolicy "manual"`)

	claudeRunner := NewRunner([]protocol.HarnessProfile{{
		ID:         protocol.HarnessClaudeCLI,
		Available:  true,
		Transports: []string{protocol.TransportACP, protocol.TransportNativeCLI},
	}}).WithApprovalPolicies(ApprovalPolicies{
		protocol.HarnessClaudeCLI: protocol.ApprovalPolicyAuto,
	})
	_, err = claudeRunner.Execute(t.Context(), Invocation{
		Run: protocol.Run{
			ID:             "run-claude-native-manual",
			HarnessID:      protocol.HarnessClaudeCLI,
			Transport:      protocol.TransportNativeCLI,
			ApprovalPolicy: protocol.ApprovalPolicyManual,
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `native transport cannot enforce approvalPolicy "manual"`)
}

func TestAutoReadOnlyLocalPermission_CorrelatedReadOmittingKindAutoApproves(t *testing.T) {
	clientReader, adapterWriter := io.Pipe()
	adapterReader, clientWriter := io.Pipe()

	var events []protocol.HarnessEvent
	fallbackCalled := false

	client := acp.NewClient(clientReader, clientWriter, acp.Options{
		RunID: "run-correlated-read",
		Events: func(event protocol.HarnessEvent) {
			events = append(events, event)
		},
		LocalPermission: autoReadOnlyLocalPermissionHandler(protocol.HarnessCodexCLI, false),
		Permission: func(_ context.Context, _ acp.PermissionRequest) (acp.PermissionDecision, error) {
			fallbackCalled = true
			return acp.PermissionDecision{OptionID: "reject-once"}, nil
		},
	})

	var permissionResponse map[string]any
	go func() {
		defer adapterWriter.Close()
		scanner := bufio.NewScanner(adapterReader)
		send := func(message any) {
			encoded, _ := json.Marshal(message)
			_, _ = adapterWriter.Write(append(encoded, '\n'))
		}
		for scanner.Scan() {
			var frame map[string]any
			if json.Unmarshal(scanner.Bytes(), &frame) != nil {
				return
			}
			method, _ := frame["method"].(string)
			switch method {
			case "initialize":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"protocolVersion": 1},
				})
			case "session/new":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      frame["id"],
					"result":  map[string]any{"sessionId": "session-correlated-read"},
				})
			case "session/prompt":
				promptID := frame["id"]
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "session-correlated-read",
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    "read-1",
							"title":         "Read README.md",
							"kind":          "read",
							"status":        "pending",
							"rawInput":      map[string]any{"path": "README.md"},
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      501,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": "session-correlated-read",
						"toolCall": map[string]any{
							"toolCallId": "read-1",
							"title":      "Read README.md",
						},
						"options": []map[string]any{
							{"optionId": "allow-read", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject-once", "name": "Reject", "kind": "reject_once"},
						},
					},
				})
				if !scanner.Scan() {
					return
				}
				_ = json.Unmarshal(scanner.Bytes(), &permissionResponse)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      promptID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		}
	}()

	_, err := client.Run(t.Context(), acp.SessionRequest{
		WorkingDirectory: t.TempDir(),
		Prompt:           "inspect README",
	})
	require.NoError(t, err)
	client.Close()
	client.Wait()

	assert.False(t, fallbackCalled)
	require.NotNil(t, permissionResponse)
	outcome := permissionResponse["result"].(map[string]any)["outcome"].(map[string]any)
	assert.Equal(t, "allow-read", outcome["optionId"])
	for _, event := range events {
		assert.NotEqual(t, "permission.requested", event.Type)
	}
}
