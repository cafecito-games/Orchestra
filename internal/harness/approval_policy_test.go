package harness

import (
	"context"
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

	// Auto-read-only keeps read-only / default modes on ACP and read-only sandbox on native Codex
	assert.Equal(t, claudeManualPermissionMode, claudePermissionMode(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, codexWorkspaceWriteMode, codexAgentModeFor(protocol.ApprovalPolicyAutoReadOnly))
	assert.Equal(t, []string{"--sandbox", "read-only"}, nativeCodexSandboxArguments(protocol.ApprovalPolicyAutoReadOnly))
}

func TestApprovalPolicies_AutoReadOnlyAdvertisingAndEffect(t *testing.T) {
	policies := ApprovalPolicies{
		protocol.HarnessCodexCLI: protocol.ApprovalPolicyAutoReadOnly,
	}
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, policies.For(protocol.HarnessCodexCLI))
	assert.Contains(t, ApprovalPolicyEffect(protocol.ApprovalPolicyAutoReadOnly), "read-only")

	advertised := AdvertiseApprovalPolicies([]protocol.HarnessProfile{
		{ID: protocol.HarnessCodexCLI},
		{ID: protocol.HarnessClaudeCLI},
	}, policies)
	require.Len(t, advertised, 2)
	assert.Equal(t, protocol.ApprovalPolicyAutoReadOnly, advertised[0].ApprovalPolicy)
	assert.Empty(t, advertised[1].ApprovalPolicy)
}

func TestAutoReadOnlyPermissionHandler(t *testing.T) {
	standardOptions := []protocol.ApprovalOption{
		{ID: "reject-1", Kind: "reject-once"},
		{ID: "allow-always-1", Kind: "allow-always"},
		{ID: "allow-once-1", Kind: "allow-once"},
	}

	testCases := []struct {
		name              string
		kind              string
		readOnlyWorkspace bool
		options           []protocol.ApprovalOption
		expectAutoApprove bool
		expectedOptionID  string
	}{
		{
			name:              "read kind auto-approved in writable workspace preferring allow-once",
			kind:              "read",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "search kind auto-approved in writable workspace",
			kind:              "search",
			readOnlyWorkspace: false,
			options:           []protocol.ApprovalOption{{ID: "allow-always-only", Kind: "allow-always"}},
			expectAutoApprove: true,
			expectedOptionID:  "allow-always-only",
		},
		{
			name:              "think and fetch auto-approved",
			kind:              "fetch",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "execute auto-approved in read-only workspace",
			kind:              "execute",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "other tool call auto-approved in read-only workspace",
			kind:              "other",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: true,
			expectedOptionID:  "allow-once-1",
		},
		{
			name:              "execute escalates in writable workspace",
			kind:              "execute",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "other escalates in writable workspace",
			kind:              "other",
			readOnlyWorkspace: false,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "edit always escalates even in read-only workspace",
			kind:              "edit",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "delete always escalates even in read-only workspace",
			kind:              "delete",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "move always escalates even in read-only workspace",
			kind:              "move",
			readOnlyWorkspace: true,
			options:           standardOptions,
			expectAutoApprove: false,
		},
		{
			name:              "read with only reject options escalates to fallback",
			kind:              "read",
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
			handler := autoReadOnlyPermissionHandler(testCase.readOnlyWorkspace, fallback)
			decision, err := handler(t.Context(), acp.PermissionRequest{
				Kind:    testCase.kind,
				Options: testCase.options,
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
}
