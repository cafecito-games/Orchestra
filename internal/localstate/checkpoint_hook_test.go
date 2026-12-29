package localstate_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

func TestCheckpointHook_InstallInspectReinstallDryRunAndUninstall(t *testing.T) {
	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
	binaryPath := filepath.Join(home, "bin", "orchestra")

	validVersions := func(target string, _ string) (string, error) {
		switch target {
		case localstate.HarnessTargetCodex:
			return "codex-cli 0.148.0", nil
		case localstate.HarnessTargetClaude:
			return "2.1.357 (Claude Code)", nil
		case localstate.HarnessTargetOpenCode:
			return "opencode v2.2.5", nil
		default:
			return "", errors.New("unsupported")
		}
	}

	codexHooksPath := filepath.Join(home, ".codex", "hooks.json")
	claudeSettingsPath := filepath.Join(home, ".claude", "settings.json")

	// 1. Dry run with no existing files creates nothing.
	dryResults, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude", "antigravity", "opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		DryRun:            true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     validVersions,
	})
	require.NoError(t, err)
	require.Len(t, dryResults, 4)
	_, err = os.Stat(codexHooksPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(claudeSettingsPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	byTarget := map[string]localstate.HarnessMCPStatus{}
	for _, entry := range dryResults {
		byTarget[entry.Target] = entry
	}
	assert.Equal(t, "would-configure", byTarget["codex"].CheckpointHook.Action)
	assert.Equal(t, "would-configure", byTarget["claude"].CheckpointHook.Action)
	assert.Equal(t, "skipped", byTarget["antigravity"].CheckpointHook.Action)
	assert.Equal(t, "would-configure", byTarget["opencode"].CheckpointHook.Action)

	// 2. Real install with no existing hook files creates exact hook JSON for both clients.
	installed, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude", "antigravity", "opencode"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     validVersions,
	})
	require.NoError(t, err)
	for _, entry := range installed {
		byTarget[entry.Target] = entry
	}
	assert.Equal(t, "configured", byTarget["codex"].CheckpointHook.Action)
	assert.Contains(t, byTarget["codex"].CheckpointHook.Notice, "/hooks")
	assert.Equal(t, "configured", byTarget["claude"].CheckpointHook.Action)
	assert.Contains(t, byTarget["claude"].CheckpointHook.Notice, "Restart Claude Code")
	assert.Equal(t, "configured", byTarget["opencode"].CheckpointHook.Action)
	assert.Contains(t, byTarget["opencode"].CheckpointHook.Notice, "Restart OpenCode")
	assert.Equal(t, "skipped", byTarget["antigravity"].CheckpointHook.Action)
	assert.True(t, byTarget["antigravity"].Configured, "harness with skipped hook keeps normal MCP entry")

	// Verify exact Codex hooks.json content.
	var codexDoc map[string]any
	codexRaw, err := os.ReadFile(codexHooksPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(codexRaw, &codexDoc))
	codexHooks := codexDoc["hooks"].(map[string]any)
	codexPost := codexHooks["PostToolUse"].([]any)
	require.Len(t, codexPost, 1)
	assert.Equal(t, map[string]any{
		"matcher": "*",
		"hooks": []any{
			map[string]any{
				"type":   "mcp_tool",
				"server": "orchestra",
				"tool":   "inbox_checkpoint",
				"input": map[string]any{
					"client":    "codex",
					"event":     "${hook_event_name}",
					"sessionId": "${session_id}",
				},
				"timeout": float64(3),
			},
		},
	}, codexPost[0])

	// Verify exact Claude settings.json content (both PostToolUse and PostToolUseFailure).
	var claudeDoc map[string]any
	claudeRaw, err := os.ReadFile(claudeSettingsPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(claudeRaw, &claudeDoc))
	claudeHooks := claudeDoc["hooks"].(map[string]any)
	for _, eventName := range []string{"PostToolUse", "PostToolUseFailure"} {
		groups := claudeHooks[eventName].([]any)
		require.Len(t, groups, 1, eventName)
		assert.Equal(t, map[string]any{
			"matcher": "*",
			"hooks": []any{
				map[string]any{
					"type":   "mcp_tool",
					"server": "orchestra",
					"tool":   "inbox_checkpoint",
					"input": map[string]any{
						"client":    "claude",
						"event":     "${hook_event_name}",
						"sessionId": "${session_id}",
						"agentId":   "${agent_id}",
					},
					"timeout": float64(3),
				},
			},
		}, groups[0])
	}

	// 3. Status reports configured (not trusted).
	statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	for _, entry := range statuses {
		switch entry.Target {
		case localstate.HarnessTargetCodex, localstate.HarnessTargetClaude, localstate.HarnessTargetOpenCode:
			require.NotNil(t, entry.CheckpointHook)
			assert.True(t, entry.CheckpointHook.Supported)
			assert.True(t, entry.CheckpointHook.Configured)
		case localstate.HarnessTargetAntigravity:
			require.NotNil(t, entry.CheckpointHook)
			assert.True(t, entry.CheckpointHook.Supported)
			assert.False(t, entry.CheckpointHook.Configured)
		default:
			require.NotNil(t, entry.CheckpointHook)
			assert.False(t, entry.CheckpointHook.Supported)
		}
	}

	// 4. Repeat install reports unchanged and writes nothing.
	codexInfoBefore, err := os.Stat(codexHooksPath)
	require.NoError(t, err)
	claudeInfoBefore, err := os.Stat(claudeSettingsPath)
	require.NoError(t, err)

	reinstalled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     validVersions,
	})
	require.NoError(t, err)
	for _, entry := range reinstalled {
		assert.Equal(t, "unchanged", entry.Action)
		assert.Equal(t, "unchanged", entry.CheckpointHook.Action)
	}
	codexInfoAfter, err := os.Stat(codexHooksPath)
	require.NoError(t, err)
	claudeInfoAfter, err := os.Stat(claudeSettingsPath)
	require.NoError(t, err)
	assert.Equal(t, codexInfoBefore.ModTime(), codexInfoAfter.ModTime())
	assert.Equal(t, claudeInfoBefore.ModTime(), claudeInfoAfter.ModTime())

	// 5. Uninstall removes only Orchestra hooks and leaves MCP removed cleanly.
	uninstalled, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	for _, entry := range uninstalled {
		assert.Equal(t, "removed", entry.CheckpointHook.Action)
		assert.False(t, entry.CheckpointHook.ShiftedLaterGroups)
	}
}

func TestCheckpointHook_ExistingHooksOrderAndCodexShiftWarning(t *testing.T) {
	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
	binaryPath := filepath.Join(home, "bin", "orchestra")

	codexHooksPath := filepath.Join(home, ".codex", "hooks.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(codexHooksPath), 0o755))
	require.NoError(t, os.WriteFile(codexHooksPath, []byte(`{
  "hooks": {
    "PostToolUse": [
      {
        "matcher": "Bash",
        "hooks": [{"type": "command", "command": "echo first"}]
      }
    ]
  },
  "customSetting": true
}
`), 0o600))

	claudeSettingsPath := filepath.Join(home, ".claude", "settings.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(claudeSettingsPath), 0o755))
	require.NoError(t, os.WriteFile(claudeSettingsPath, []byte(`{
  "model": "claude-opus-4-6",
  "hooks": {
    "PostToolUse": [
      {
        "matcher": "Edit",
        "hooks": [{"type": "command", "command": "echo edit"}]
      }
    ]
  }
}
`), 0o600))

	versionOK := func(target string, _ string) (string, error) {
		if target == localstate.HarnessTargetCodex {
			return "codex 0.179.0", nil
		}
		return "2.1.357 (Claude Code)", nil
	}

	_, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     versionOK,
	})
	require.NoError(t, err)

	// Codex hook must be appended LAST after existing user group, preserving unrelated keys.
	var codexDoc map[string]any
	codexRaw, err := os.ReadFile(codexHooksPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(codexRaw, &codexDoc))
	assert.Equal(t, true, codexDoc["customSetting"])
	codexGroups := codexDoc["hooks"].(map[string]any)["PostToolUse"].([]any)
	require.Len(t, codexGroups, 2)
	assert.Equal(t, "Bash", codexGroups[0].(map[string]any)["matcher"])
	assert.Equal(t, "*", codexGroups[1].(map[string]any)["matcher"])

	// Claude settings preserves unrelated settings and appends last.
	var claudeDoc map[string]any
	claudeRaw, err := os.ReadFile(claudeSettingsPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(claudeRaw, &claudeDoc))
	assert.Equal(t, "claude-opus-4-6", claudeDoc["model"])
	claudePost := claudeDoc["hooks"].(map[string]any)["PostToolUse"].([]any)
	require.Len(t, claudePost, 2)
	assert.Equal(t, "Edit", claudePost[0].(map[string]any)["matcher"])

	// Append a third Codex hook group AFTER Orchestra's group, then uninstall -> must warn about shifted groups!
	codexGroups = append(codexGroups, map[string]any{
		"matcher": "Write",
		"hooks":   []any{map[string]any{"type": "command", "command": "echo later"}},
	})
	codexDoc["hooks"].(map[string]any)["PostToolUse"] = codexGroups
	updatedCodexBytes, err := json.MarshalIndent(codexDoc, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(codexHooksPath, updatedCodexBytes, 0o600))

	removed, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex", "claude"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	byTarget := map[string]localstate.HarnessMCPStatus{}
	for _, entry := range removed {
		byTarget[entry.Target] = entry
	}
	assert.True(t, byTarget["codex"].CheckpointHook.ShiftedLaterGroups)
	assert.Contains(t, byTarget["codex"].CheckpointHook.Notice, "/hooks")
	assert.False(t, byTarget["claude"].CheckpointHook.ShiftedLaterGroups)

	// Unrelated Codex groups remain in exact relative order.
	var afterCodex map[string]any
	afterCodexRaw, err := os.ReadFile(codexHooksPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(afterCodexRaw, &afterCodex))
	remainingCodex := afterCodex["hooks"].(map[string]any)["PostToolUse"].([]any)
	require.Len(t, remainingCodex, 2)
	assert.Equal(t, "Bash", remainingCodex[0].(map[string]any)["matcher"])
	assert.Equal(t, "Write", remainingCodex[1].(map[string]any)["matcher"])
}

func TestCheckpointHook_VersionChecksAndMalformedFiles(t *testing.T) {
	versionCases := []struct {
		name          string
		target        string
		versionOutput string
		versionErr    error
		expectHook    bool
	}{
		{name: "codex below minimum", target: "codex", versionOutput: "codex-cli 0.147.0", expectHook: false},
		{name: "codex exact minimum", target: "codex", versionOutput: "rust-v0.148.0", expectHook: true},
		{name: "codex unparseable", target: "codex", versionOutput: "codex dev-build", expectHook: false},
		{name: "codex probe error", target: "codex", versionErr: errors.New("not found"), expectHook: false},
		{name: "claude below minimum", target: "claude", versionOutput: "2.1.356 (Claude Code)", expectHook: false},
		{name: "claude exact minimum", target: "claude", versionOutput: "2.1.357 (Claude Code)", expectHook: true},
		{name: "claude unparseable", target: "claude", versionOutput: "unknown", expectHook: false},
		{name: "claude probe error", target: "claude", versionErr: errors.New("not found"), expectHook: false},
	}

	for _, testCase := range versionCases {
		t.Run(testCase.name, func(t *testing.T) {
			home := t.TempDir()
			lookupEnv := lookupFromMap(map[string]string{"HOME": home})
			results, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{testCase.target},
				BinaryPath:        "/usr/local/bin/orchestra",
				CheckpointHook:    true,
				LookupEnvironment: lookupEnv,
				LookPath:          func(string) (string, error) { return "", errors.New("none") },
				ClientVersion: func(string, string) (string, error) {
					return testCase.versionOutput, testCase.versionErr
				},
			})
			require.NoError(t, err)
			require.Len(t, results, 1)
			assert.True(t, results[0].Configured, "MCP entry must still be installed even when hook is skipped")
			require.NotNil(t, results[0].CheckpointHook)
			if testCase.expectHook {
				assert.Equal(t, "configured", results[0].CheckpointHook.Action)
				assert.True(t, results[0].CheckpointHook.Configured)
			} else {
				assert.Equal(t, "skipped", results[0].CheckpointHook.Action)
				assert.False(t, results[0].CheckpointHook.Configured)
				assert.NotEmpty(t, results[0].CheckpointHook.Reason)
				_, statErr := os.Stat(results[0].CheckpointHook.ConfigPath)
				require.ErrorIs(t, statErr, os.ErrNotExist)
			}
		})
	}

	malformedCases := []struct {
		name    string
		target  string
		relPath string
		content string
	}{
		{name: "codex invalid json", target: "codex", relPath: ".codex/hooks.json", content: "{not json"},
		{name: "codex null document", target: "codex", relPath: ".codex/hooks.json", content: "null\n"},
		{name: "codex hooks wrong type", target: "codex", relPath: ".codex/hooks.json", content: `{"hooks": []}`},
		{name: "codex event wrong type", target: "codex", relPath: ".codex/hooks.json", content: `{"hooks": {"PostToolUse": "bad"}}`},
		{name: "claude invalid json", target: "claude", relPath: ".claude/settings.json", content: "[1,2,3]"},
		{name: "claude PostToolUseFailure wrong type", target: "claude", relPath: ".claude/settings.json", content: `{"hooks": {"PostToolUse": [], "PostToolUseFailure": {"bad": true}}}`},
	}

	for _, testCase := range malformedCases {
		t.Run(testCase.name, func(t *testing.T) {
			home := t.TempDir()
			filePath := filepath.Join(home, testCase.relPath)
			require.NoError(t, os.MkdirAll(filepath.Dir(filePath), 0o755))
			require.NoError(t, os.WriteFile(filePath, []byte(testCase.content), 0o600))

			lookupEnv := lookupFromMap(map[string]string{"HOME": home})
			_, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{testCase.target},
				BinaryPath:        "/usr/local/bin/orchestra",
				CheckpointHook:    true,
				LookupEnvironment: lookupEnv,
				LookPath:          func(string) (string, error) { return "", errors.New("none") },
				ClientVersion: func(target string, _ string) (string, error) {
					if target == localstate.HarnessTargetCodex {
						return "0.179.0", nil
					}
					return "2.1.357", nil
				},
			})
			require.Error(t, err)

			// File must remain byte-for-byte unchanged!
			afterBytes, readErr := os.ReadFile(filePath)
			require.NoError(t, readErr)
			assert.Equal(t, testCase.content, string(afterBytes))

			// Uninstall and inspect must also fail closed and leave file unchanged.
			_, err = localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{testCase.target},
				LookupEnvironment: lookupEnv,
				LookPath:          func(string) (string, error) { return "", errors.New("none") },
			})
			require.Error(t, err)
			afterUninstallBytes, readErr := os.ReadFile(filePath)
			require.NoError(t, readErr)
			assert.Equal(t, testCase.content, string(afterUninstallBytes))
		})
	}
}

func TestCheckpointHook_EmptyFileLargeIntMatcherAndStderrProbe(t *testing.T) {
	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }

	// 1. Empty hooks.json and settings.json do not fail inspect/uninstall and can be installed into.
	codexHooksPath := filepath.Join(home, ".codex", "hooks.json")
	claudeSettingsPath := filepath.Join(home, ".claude", "settings.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(codexHooksPath), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Dir(claudeSettingsPath), 0o755))
	require.NoError(t, os.WriteFile(codexHooksPath, []byte(""), 0o600))
	require.NoError(t, os.WriteFile(claudeSettingsPath, []byte("   \n"), 0o600))

	statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	for _, entry := range statuses {
		if entry.Target == localstate.HarnessTargetCodex || entry.Target == localstate.HarnessTargetClaude {
			assert.False(t, entry.CheckpointHook.Configured)
		}
	}

	// 2. Large integer (> 2^53) in unrelated user settings.json is preserved losslessly,
	// and a narrowed matcher ("Bash") is NOT treated as covering "*".
	require.NoError(t, os.WriteFile(claudeSettingsPath, []byte(`{
  "bigId": 9007199254740993,
  "hooks": {
    "PostToolUse": [
      {
        "matcher": "Bash",
        "hooks": [{
          "type": "mcp_tool",
          "server": "orchestra",
          "tool": "inbox_checkpoint",
          "input": {"client": "claude", "event": "${hook_event_name}", "agentId": "${agent_id}"},
          "timeout": 3
        }]
      }
    ]
  }
}
`), 0o600))

	statuses, err = localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	for _, entry := range statuses {
		if entry.Target == localstate.HarnessTargetClaude {
			assert.False(t, entry.CheckpointHook.Configured, "narrowed matcher must not count as configured for *")
		}
	}

	_, err = localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"claude"},
		BinaryPath:        "/usr/local/bin/orchestra",
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     func(string, string) (string, error) { return "2.1.357", nil },
	})
	require.NoError(t, err)
	updatedClaudeRaw, err := os.ReadFile(claudeSettingsPath)
	require.NoError(t, err)
	assert.Contains(t, string(updatedClaudeRaw), `"bigId": 9007199254740993`)

	// 3. Malformed hooks.json fails BEFORE writing config.toml (no half-completed install).
	badHome := t.TempDir()
	badHooksPath := filepath.Join(badHome, ".codex", "hooks.json")
	badConfigTOML := filepath.Join(badHome, ".codex", "config.toml")
	require.NoError(t, os.MkdirAll(filepath.Dir(badHooksPath), 0o755))
	require.NoError(t, os.WriteFile(badHooksPath, []byte("{malformed"), 0o600))
	_, err = localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex"},
		BinaryPath:        "/usr/local/bin/orchestra",
		CheckpointHook:    true,
		LookupEnvironment: lookupFromMap(map[string]string{"HOME": badHome}),
		LookPath:          lookPathNone,
		ClientVersion:     func(string, string) (string, error) { return "0.179.0", nil },
	})
	require.Error(t, err)
	_, err = os.Stat(badConfigTOML)
	require.ErrorIs(t, err, os.ErrNotExist, "malformed hooks.json must fail before creating config.toml")

	// 4. Uninstall in Codex warns when removing handler before a later handler in same group or later group without hooks.
	shiftHome := t.TempDir()
	shiftHooksPath := filepath.Join(shiftHome, ".codex", "hooks.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(shiftHooksPath), 0o755))
	require.NoError(t, os.WriteFile(shiftHooksPath, []byte(`{
  "hooks": {
    "PostToolUse": [
      {
        "matcher": "*",
        "hooks": [
          {"type": "mcp_tool", "server": "orchestra", "tool": "inbox_checkpoint", "input": {"client": "codex", "event": "${hook_event_name}", "sessionId": "${session_id}"}, "timeout": 3},
          {"type": "command", "command": "echo after-in-group"}
        ]
      }
    ]
  }
}
`), 0o600))
	removed, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex"},
		LookupEnvironment: lookupFromMap(map[string]string{"HOME": shiftHome}),
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, removed, 1)
	assert.True(t, removed[0].CheckpointHook.ShiftedLaterGroups)

	// 5. Default version probe ignores stderr version numbers (e.g. node warning).
	binDir := t.TempDir()
	fakeCodex := filepath.Join(binDir, "codex")
	require.NoError(t, os.WriteFile(fakeCodex, []byte("#!/bin/sh\necho 'node 20.10.0 warning' >&2\necho 'codex-cli 0.147.0'\n"), 0o755))
	stderrHome := t.TempDir()
	probeResults, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"codex"},
		BinaryPath:        "/usr/local/bin/orchestra",
		CheckpointHook:    true,
		LookupEnvironment: lookupFromMap(map[string]string{"HOME": stderrHome}),
		LookPath: func(name string) (string, error) {
			if name == "codex" {
				return fakeCodex, nil
			}
			return "", errors.New("not found")
		},
	})
	require.NoError(t, err)
	require.Len(t, probeResults, 1)
	assert.Equal(t, "skipped", probeResults[0].CheckpointHook.Action)
	assert.Equal(t, "0.147.0", probeResults[0].CheckpointHook.ClientVersion)
}
