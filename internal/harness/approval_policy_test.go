package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/cafecito-games/Orchestra/internal/acp"
	"github.com/cafecito-games/Orchestra/internal/antigravityacp"
	"github.com/cafecito-games/Orchestra/internal/mcpserver"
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
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy(protocol.ApprovalPolicyManual))
	assert.Equal(t, "sandbox", antigravityModeForApprovalPolicy("unknown"))
}

func TestReadOnlyWorkspaceClampsAllHarnesses(t *testing.T) {
	policies := []string{
		protocol.ApprovalPolicyManual,
		protocol.ApprovalPolicyAuto,
		protocol.ApprovalPolicyBypass,
	}

	for _, policy := range policies {
		claudeSelections := claudeSessionConfiguration(protocol.Run{
			HarnessID:         protocol.HarnessClaudeCLI,
			WorkspaceReadOnly: true,
		}, policy)
		require.NotEmpty(t, claudeSelections)
		assert.Equal(t, claudeModeOption, claudeSelections[0].ID)
		assert.Equal(t, claudePlanPermissionMode, claudeSelections[0].Value, "Claude ACP policy=%s", policy)

		codexSelections := codexSessionConfiguration(protocol.Run{
			HarnessID:         protocol.HarnessCodexCLI,
			WorkspaceReadOnly: true,
		}, policy)
		require.NotEmpty(t, codexSelections)
		assert.Equal(t, codexModeOption, codexSelections[0].ID)
		assert.Equal(t, codexWorkspaceWriteMode, codexSelections[0].Value, "Codex ACP policy=%s", policy)

		antigravitySelections := antigravitySessionConfiguration(protocol.Run{
			HarnessID:         protocol.HarnessAntigravityCLI,
			WorkspaceReadOnly: true,
		}, policy)
		require.NotEmpty(t, antigravitySelections)
		assert.Equal(t, antigravityacp.ModeOption, antigravitySelections[0].ID)
		assert.Equal(t, antigravityacp.ModePlan, antigravitySelections[0].Value, "Antigravity ACP policy=%s", policy)

		claudeArguments, err := harnessArguments(protocol.Run{
			HarnessID:         protocol.HarnessClaudeCLI,
			Prompt:            "Inspect read-only worktree",
			WorkspaceReadOnly: true,
		}, "", mcpserver.Configuration{}, policy)
		require.NoError(t, err)
		assert.Contains(t, claudeArguments, "--permission-mode")
		assert.Contains(t, claudeArguments, "plan")
		assert.NotContains(t, claudeArguments, "bypassPermissions")

		codexArguments, err := harnessArguments(protocol.Run{
			HarnessID:         protocol.HarnessCodexCLI,
			Prompt:            "Inspect read-only worktree",
			WorkspaceReadOnly: true,
		}, "", mcpserver.Configuration{}, policy)
		require.NoError(t, err)
		assert.Contains(t, codexArguments, "--sandbox")
		assert.Contains(t, codexArguments, "read-only")
		assert.NotContains(t, codexArguments, "workspace-write")
		assert.NotContains(t, codexArguments, "--dangerously-bypass-approvals-and-sandbox")

		openCodeArguments, err := harnessArguments(protocol.Run{
			HarnessID:         protocol.HarnessOpenCodeCLI,
			Prompt:            "Inspect read-only worktree",
			WorkspaceReadOnly: true,
		}, "", mcpserver.Configuration{}, policy)
		require.NoError(t, err)
		assert.NotContains(t, openCodeArguments, "--auto")
		assert.Contains(t, openCodeArguments, "--agent")
		assert.Contains(t, openCodeArguments, "plan")

		openCodeConfigJSON, err := opencodeRuntimeConfiguration("", mcpserver.Configuration{}, true)
		require.NoError(t, err)
		var openCodeConfig map[string]any
		require.NoError(t, json.Unmarshal([]byte(openCodeConfigJSON), &openCodeConfig))
		assert.Equal(t, "plan", openCodeConfig["default_agent"])
		openCodePermissions, ok := openCodeConfig["permission"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "deny", openCodePermissions["edit"])
		assert.Equal(t, "deny", openCodePermissions["write"])
		assert.Equal(t, "deny", openCodePermissions["patch"])
		assert.Equal(t, "deny", openCodePermissions["bash"])

		for _, nullInput := range []string{"null", `{"permission": null}`} {
			nullConfigJSON, nullErr := opencodeRuntimeConfiguration(nullInput, mcpserver.Configuration{}, true)
			require.NoError(t, nullErr)
			var decoded map[string]any
			require.NoError(t, json.Unmarshal([]byte(nullConfigJSON), &decoded))
			assert.Equal(t, "plan", decoded["default_agent"])
			permissions, permissionsOK := decoded["permission"].(map[string]any)
			require.True(t, permissionsOK)
			assert.Equal(t, "deny", permissions["edit"])
			assert.Equal(t, "deny", permissions["bash"])
		}

		agentOverrideJSON, agentOverrideErr := opencodeRuntimeConfiguration(
			`{"agent":{"plan":{"permission":{"edit":"allow","bash":"allow"}},"build":{"permission":{"edit":"allow"}}}}`,
			mcpserver.Configuration{},
			true,
		)
		require.NoError(t, agentOverrideErr)
		var decodedOverride map[string]any
		require.NoError(t, json.Unmarshal([]byte(agentOverrideJSON), &decodedOverride))
		agentsMap, agentsOK := decodedOverride["agent"].(map[string]any)
		require.True(t, agentsOK)
		for _, agentName := range []string{"plan", "build"} {
			agentEntry, entryOK := agentsMap[agentName].(map[string]any)
			require.True(t, entryOK, "missing agent %s", agentName)
			agentPermissions, permissionsOK := agentEntry["permission"].(map[string]any)
			require.True(t, permissionsOK, "missing permission for agent %s", agentName)
			assert.Equal(t, "deny", agentPermissions["edit"], "agent %s edit must be denied", agentName)
			assert.Equal(t, "deny", agentPermissions["write"], "agent %s write must be denied", agentName)
			assert.Equal(t, "deny", agentPermissions["patch"], "agent %s patch must be denied", agentName)
			assert.Equal(t, "deny", agentPermissions["bash"], "agent %s bash must be denied", agentName)
		}

		stringPermissionJSON, stringPermissionErr := opencodeRuntimeConfiguration(`{"permission":"ask"}`, mcpserver.Configuration{}, true)
		require.NoError(t, stringPermissionErr)
		var decodedStringPermission map[string]any
		require.NoError(t, json.Unmarshal([]byte(stringPermissionJSON), &decodedStringPermission))
		topPermissions, topOK := decodedStringPermission["permission"].(map[string]any)
		require.True(t, topOK)
		assert.Equal(t, "ask", topPermissions["*"])
		assert.Equal(t, "deny", topPermissions["edit"])
		assert.Equal(t, "deny", topPermissions["write"])
		assert.Equal(t, "deny", topPermissions["patch"])
		assert.Equal(t, "deny", topPermissions["bash"])

		agentStringPermissionJSON, agentStringErr := opencodeRuntimeConfiguration(`{"agent":{"plan":{"permission":"allow"}}}`, mcpserver.Configuration{}, true)
		require.NoError(t, agentStringErr)
		var decodedAgentString map[string]any
		require.NoError(t, json.Unmarshal([]byte(agentStringPermissionJSON), &decodedAgentString))
		agentStringMap, agentMapOK := decodedAgentString["agent"].(map[string]any)
		require.True(t, agentMapOK)
		planAgentMap, planOK := agentStringMap["plan"].(map[string]any)
		require.True(t, planOK)
		planPermissions, planPermOK := planAgentMap["permission"].(map[string]any)
		require.True(t, planPermOK)
		assert.Equal(t, "allow", planPermissions["*"])
		assert.Equal(t, "deny", planPermissions["edit"])
		assert.Equal(t, "deny", planPermissions["write"])
		assert.Equal(t, "deny", planPermissions["patch"])
		assert.Equal(t, "deny", planPermissions["bash"])

		pluralConfigJSON, pluralErr := opencodeRuntimeConfiguration(
			`{"permissions":{"edit":"allow"},"agents":{"plan":{"permissions":{"edit":"allow","bash":"allow"}}}}`,
			mcpserver.Configuration{},
			true,
		)
		require.NoError(t, pluralErr)
		var decodedPlural map[string]any
		require.NoError(t, json.Unmarshal([]byte(pluralConfigJSON), &decodedPlural))
		topPluralPermissions, topPluralOK := decodedPlural["permissions"].(map[string]any)
		require.True(t, topPluralOK)
		assert.Equal(t, "deny", topPluralPermissions["edit"])
		assert.Equal(t, "deny", topPluralPermissions["write"])
		assert.Equal(t, "deny", topPluralPermissions["patch"])
		assert.Equal(t, "deny", topPluralPermissions["bash"])
		pluralAgents, pluralAgentsOK := decodedPlural["agents"].(map[string]any)
		require.True(t, pluralAgentsOK)
		pluralPlan, pluralPlanOK := pluralAgents["plan"].(map[string]any)
		require.True(t, pluralPlanOK)
		pluralPlanPermissions, pluralPlanPermOK := pluralPlan["permissions"].(map[string]any)
		require.True(t, pluralPlanPermOK)
		assert.Equal(t, "deny", pluralPlanPermissions["edit"])
		assert.Equal(t, "deny", pluralPlanPermissions["write"])
		assert.Equal(t, "deny", pluralPlanPermissions["patch"])
		assert.Equal(t, "deny", pluralPlanPermissions["bash"])

		for _, arrayCase := range []struct {
			name      string
			input     string
			extractFn func(map[string]any) []any
		}{
			{
				name:  "top-level permissions array",
				input: `{"permissions":[{"action":"read","resource":"*","effect":"allow"}]}`,
				extractFn: func(decoded map[string]any) []any {
					rules, ok := decoded["permissions"].([]any)
					require.True(t, ok)
					return rules
				},
			},
			{
				name:  "agent permissions array",
				input: `{"agents":{"plan":{"permissions":[{"action":"edit","resource":"*","effect":"allow"}]}}}`,
				extractFn: func(decoded map[string]any) []any {
					agents, ok := decoded["agents"].(map[string]any)
					require.True(t, ok)
					plan, ok := agents["plan"].(map[string]any)
					require.True(t, ok)
					rules, ok := plan["permissions"].([]any)
					require.True(t, ok)
					return rules
				},
			},
		} {
			arrayConfigJSON, arrayErr := opencodeRuntimeConfiguration(arrayCase.input, mcpserver.Configuration{}, true)
			require.NoError(t, arrayErr, arrayCase.name)
			var decodedArray map[string]any
			require.NoError(t, json.Unmarshal([]byte(arrayConfigJSON), &decodedArray))
			rules := arrayCase.extractFn(decodedArray)
			require.Len(t, rules, 6, arrayCase.name)
			trailing := rules[1:]
			for index, expectedAction := range []string{"edit", "write", "patch", "bash", "shell"} {
				rule, ruleOK := trailing[index].(map[string]any)
				require.True(t, ruleOK)
				assert.Equal(t, expectedAction, rule["action"])
				assert.Equal(t, "*", rule["resource"])
				assert.Equal(t, "deny", rule["effect"])
			}
		}

		antigravityNativeArguments, cleanup, err := prepareNativeArguments(Invocation{
			Run: protocol.Run{
				HarnessID:         protocol.HarnessAntigravityCLI,
				Prompt:            "Inspect read-only worktree",
				WorkspaceReadOnly: true,
			},
			Workspace:      t.TempDir(),
			approvalPolicy: policy,
		})
		require.NoError(t, err)
		cleanup()
		assert.Contains(t, antigravityNativeArguments, "--mode")
		assert.Contains(t, antigravityNativeArguments, "plan")
		assert.Contains(t, antigravityNativeArguments, "--sandbox")
		assert.NotContains(t, antigravityNativeArguments, "accept-edits")
		assert.NotContains(t, antigravityNativeArguments, "--dangerously-skip-permissions")
	}

	if runtime.GOOS != "windows" {
		temporaryDirectory := t.TempDir()
		fakeOpenCode := filepath.Join(temporaryDirectory, "opencode")
		recordedPath := filepath.Join(temporaryDirectory, "native-opencode-env.txt")
		script := `#!/bin/sh
printf 'DISABLE=%s\nCONFIG=%s\nARGS=%s\n' "$OPENCODE_DISABLE_PROJECT_CONFIG" "$OPENCODE_CONFIG_CONTENT" "$*" > "` + recordedPath + `"
printf '{"type":"text","sessionID":"ses_ro","part":{"type":"text","text":"verified"}}\n'
printf '{"type":"step_finish","sessionID":"ses_ro","part":{"type":"step-finish","reason":"stop"}}\n'
`
		require.NoError(t, os.WriteFile(fakeOpenCode, []byte(script), 0o755))
		runner := NewRunner([]protocol.HarnessProfile{{
			ID:         protocol.HarnessOpenCodeCLI,
			Label:      "OpenCode",
			Binary:     fakeOpenCode,
			Available:  true,
			AuthMode:   "local-account",
			Transports: []string{TransportNative},
		}})
		output, err := runner.Execute(t.Context(), Invocation{
			Run: protocol.Run{
				ID:                "run-opencode-ro-native",
				HarnessID:         protocol.HarnessOpenCodeCLI,
				Workspace:         temporaryDirectory,
				Prompt:            "Inspect read-only worktree",
				Transport:         TransportNative,
				WorkspaceReadOnly: true,
			},
			Workspace:      temporaryDirectory,
			approvalPolicy: protocol.ApprovalPolicyBypass,
		})
		require.NoError(t, err)
		assert.Equal(t, "verified", output)
		recordedBytes, readErr := os.ReadFile(recordedPath)
		require.NoError(t, readErr)
		recorded := string(recordedBytes)
		assert.Contains(t, recorded, "DISABLE=true")
		assert.Contains(t, recorded, `"default_agent":"plan"`)
		assert.Contains(t, recorded, "--agent plan")
	}
}
