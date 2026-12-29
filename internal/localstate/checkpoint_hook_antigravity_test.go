package localstate_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cafecito-games/Orchestra/internal/localstate"
)

func TestAntigravityCheckpointHook_InstallInspectReinstallDryRunAndUninstall(t *testing.T) {
	home := t.TempDir()
	lookupEnv := lookupFromMap(map[string]string{"HOME": home})
	lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
	binaryPath := filepath.Join(home, "My Tools", "orchestra")
	agyVersion := func(target string, binaryName string) (string, error) {
		if target == localstate.HarnessTargetAntigravity && binaryName == "agy" {
			return "1.6.3\n", nil
		}
		return "", errors.New("not installed")
	}

	hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(hooksPath), 0o755))
	unrelatedHooks := `{
  "orca-status": {
    "PreInvocation": [
      {
        "type": "command",
        "command": "/bin/sh -c 'printf \"{}\\n\"'",
        "timeout": 10
      }
    ],
    "largeId": 9007199254740993
  }
}
`
	require.NoError(t, os.WriteFile(hooksPath, []byte(unrelatedHooks), 0o600))

	// 1. Dry run previews without mutating hooks.json.
	dryResults, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		DryRun:            true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     agyVersion,
	})
	require.NoError(t, err)
	require.Len(t, dryResults, 1)
	require.NotNil(t, dryResults[0].CheckpointHook)
	assert.Equal(t, "would-configure", dryResults[0].CheckpointHook.Action)
	assert.Equal(t, "1.6.3", dryResults[0].CheckpointHook.ClientVersion)
	assert.Contains(t, dryResults[0].CheckpointHook.Notice, "Restart Antigravity")
	afterDryRaw, err := os.ReadFile(hooksPath)
	require.NoError(t, err)
	assert.Equal(t, unrelatedHooks, string(afterDryRaw))

	// 2. Real install adds orchestra-checkpoint while preserving orca-status and large integer precision.
	installed, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     agyVersion,
	})
	require.NoError(t, err)
	require.Len(t, installed, 1)
	require.NotNil(t, installed[0].CheckpointHook)
	assert.Equal(t, "configured", installed[0].CheckpointHook.Action)
	assert.True(t, installed[0].CheckpointHook.Configured)
	assert.Equal(t, []string{"PreInvocation"}, installed[0].CheckpointHook.Events)

	rawAfterInstall, err := os.ReadFile(hooksPath)
	require.NoError(t, err)
	assert.Contains(t, string(rawAfterInstall), "9007199254740993", "large integers in unrelated hooks must be preserved")

	var doc map[string]any
	require.NoError(t, json.Unmarshal(rawAfterInstall, &doc))
	assert.Contains(t, doc, "orca-status", "existing hooks must be preserved")
	orchHook, ok := doc[localstate.AntigravityCheckpointHookName].(map[string]any)
	require.True(t, ok)
	preInv, ok := orchHook["PreInvocation"].([]any)
	require.True(t, ok)
	require.Len(t, preInv, 1)
	handler, ok := preInv[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "command", handler["type"])
	assert.EqualValues(t, localstate.CheckpointHookTimeout, handler["timeout"])
	cmd, _ := handler["command"].(string)
	assert.Contains(t, cmd, "mcp hook antigravity")
	if runtime.GOOS != "windows" {
		assert.Equal(t, "'"+binaryPath+"' mcp hook antigravity", cmd)
	}

	// 3. Status reports configured.
	statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	var agyStatus *localstate.HarnessMCPStatus
	for index := range statuses {
		if statuses[index].Target == localstate.HarnessTargetAntigravity {
			agyStatus = &statuses[index]
			break
		}
	}
	require.NotNil(t, agyStatus)
	require.NotNil(t, agyStatus.CheckpointHook)
	assert.True(t, agyStatus.CheckpointHook.Supported)
	assert.True(t, agyStatus.CheckpointHook.Configured)

	// 4. Repeat install reports unchanged and writes nothing.
	infoBefore, err := os.Stat(hooksPath)
	require.NoError(t, err)
	reinstalled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     agyVersion,
	})
	require.NoError(t, err)
	require.Len(t, reinstalled, 1)
	assert.Equal(t, "unchanged", reinstalled[0].CheckpointHook.Action)
	infoAfter, err := os.Stat(hooksPath)
	require.NoError(t, err)
	assert.Equal(t, infoBefore.ModTime(), infoAfter.ModTime())

	// 5. Disabled hook entry reports not-configured and reinstall re-enables it.
	orchHook["enabled"] = false
	disabledBytes, err := json.MarshalIndent(doc, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(hooksPath, disabledBytes, 0o600))
	disabledStatuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
	require.NoError(t, err)
	for _, entry := range disabledStatuses {
		if entry.Target == localstate.HarnessTargetAntigravity {
			assert.False(t, entry.CheckpointHook.Configured)
		}
	}
	reenabled, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		BinaryPath:        binaryPath,
		CheckpointHook:    true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
		ClientVersion:     agyVersion,
	})
	require.NoError(t, err)
	assert.Equal(t, "configured", reenabled[0].CheckpointHook.Action)

	// 6. Uninstall removes only orchestra-checkpoint and preserves orca-status.
	dryUninstall, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		DryRun:            true,
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, dryUninstall, 1)
	assert.Equal(t, "would-remove", dryUninstall[0].CheckpointHook.Action)
	assert.True(t, dryUninstall[0].CheckpointHook.Configured)

	uninstalled, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	require.Len(t, uninstalled, 1)
	assert.Equal(t, "removed", uninstalled[0].CheckpointHook.Action)
	assert.False(t, uninstalled[0].CheckpointHook.Configured)

	rawAfterUninstall, err := os.ReadFile(hooksPath)
	require.NoError(t, err)
	var afterDoc map[string]any
	require.NoError(t, json.Unmarshal(rawAfterUninstall, &afterDoc))
	assert.Contains(t, afterDoc, "orca-status")
	assert.NotContains(t, afterDoc, localstate.AntigravityCheckpointHookName)

	// Repeat uninstall reports not-present.
	repeatUninstall, err := localstate.UninstallHarnessMCPConfigs(localstate.MCPInstallOptions{
		Targets:           []string{"antigravity"},
		LookupEnvironment: lookupEnv,
		LookPath:          lookPathNone,
	})
	require.NoError(t, err)
	assert.Equal(t, "not-present", repeatUninstall[0].CheckpointHook.Action)
}

func TestAntigravityCheckpointHook_VersionGatingAndMalformedFiles(t *testing.T) {
	testCases := []struct {
		name           string
		versionOutput  string
		versionErr     error
		expectedAction string
		reasonContains string
	}{
		{
			name:           "below minimum",
			versionOutput:  "1.6.2",
			expectedAction: "skipped",
			reasonContains: "below minimum version 1.6.3",
		},
		{
			name:           "exact minimum",
			versionOutput:  "1.6.3",
			expectedAction: "configured",
		},
		{
			name:           "above minimum",
			versionOutput:  "agy 1.7.0",
			expectedAction: "configured",
		},
		{
			name:           "unparseable version",
			versionOutput:  "dev-build",
			expectedAction: "skipped",
			reasonContains: "could not parse Antigravity version",
		},
		{
			name:           "missing binary",
			versionErr:     errors.New("exec: agy: not found"),
			expectedAction: "skipped",
			reasonContains: "could not determine Antigravity version",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			lookupEnv := lookupFromMap(map[string]string{"HOME": home})
			lookPathNone := func(string) (string, error) { return "", errors.New("not found") }

			results, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
				Targets:           []string{"antigravity"},
				BinaryPath:        "/opt/homebrew/bin/orchestra",
				CheckpointHook:    true,
				LookupEnvironment: lookupEnv,
				LookPath:          lookPathNone,
				ClientVersion: func(string, string) (string, error) {
					return tc.versionOutput, tc.versionErr
				},
			})
			require.NoError(t, err)
			require.Len(t, results, 1)
			assert.True(t, results[0].Configured, "MCP entry must still be installed")
			require.NotNil(t, results[0].CheckpointHook)
			assert.Equal(t, tc.expectedAction, results[0].CheckpointHook.Action)
			if tc.reasonContains != "" {
				assert.Contains(t, results[0].CheckpointHook.Reason, tc.reasonContains)
				_, statErr := os.Stat(filepath.Join(home, ".gemini", "config", "hooks.json"))
				require.ErrorIs(t, statErr, os.ErrNotExist)
			} else {
				hooksRaw, readErr := os.ReadFile(filepath.Join(home, ".gemini", "config", "hooks.json"))
				require.NoError(t, readErr)
				assert.Contains(t, string(hooksRaw), "/opt/homebrew/bin/orchestra mcp hook antigravity")
			}
		})
	}

	t.Run("malformed hooks.json fails closed before writing mcp_config.json", func(t *testing.T) {
		home := t.TempDir()
		lookupEnv := lookupFromMap(map[string]string{"HOME": home})
		lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
		hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
		mcpPath := filepath.Join(home, ".gemini", "config", "mcp_config.json")
		require.NoError(t, os.MkdirAll(filepath.Dir(hooksPath), 0o755))
		malformed := "{not valid json"
		require.NoError(t, os.WriteFile(hooksPath, []byte(malformed), 0o600))

		_, err := localstate.InstallHarnessMCPConfigs(localstate.MCPInstallOptions{
			Targets:           []string{"antigravity"},
			BinaryPath:        "/opt/homebrew/bin/orchestra",
			CheckpointHook:    true,
			LookupEnvironment: lookupEnv,
			LookPath:          lookPathNone,
			ClientVersion:     func(string, string) (string, error) { return "1.6.3", nil },
		})
		require.Error(t, err)
		hooksAfter, readErr := os.ReadFile(hooksPath)
		require.NoError(t, readErr)
		assert.Equal(t, malformed, string(hooksAfter))
		_, statErr := os.Stat(mcpPath)
		require.ErrorIs(t, statErr, os.ErrNotExist, "malformed hooks.json must fail before writing mcp_config.json")
	})

	t.Run("empty hooks.json is treated as empty object", func(t *testing.T) {
		home := t.TempDir()
		lookupEnv := lookupFromMap(map[string]string{"HOME": home})
		lookPathNone := func(string) (string, error) { return "", errors.New("not found") }
		hooksPath := filepath.Join(home, ".gemini", "config", "hooks.json")
		require.NoError(t, os.MkdirAll(filepath.Dir(hooksPath), 0o755))
		require.NoError(t, os.WriteFile(hooksPath, []byte("   \n"), 0o600))

		statuses, err := localstate.InspectHarnessMCPConfigs(lookupEnv, lookPathNone)
		require.NoError(t, err)
		for _, entry := range statuses {
			if entry.Target == localstate.HarnessTargetAntigravity {
				require.NotNil(t, entry.CheckpointHook)
				assert.False(t, entry.CheckpointHook.Configured)
			}
		}
	})
}

func TestAntigravityBridgeRegistry_WriteFindPruneAndHostPID(t *testing.T) {
	registryDir := filepath.Join(t.TempDir(), "antigravity-bridges")
	livePID := os.Getpid()
	deadPID := 99999999

	// Write a dead sibling record first.
	deadPath, err := localstate.WriteBridgeRecord(registryDir, localstate.BridgeRecord{
		BridgePID: deadPID,
		HostPID:   4242,
		Address:   "127.0.0.1:11111",
		Token:     "dead-token",
	})
	require.NoError(t, err)
	require.FileExists(t, deadPath)

	// Writing a live record prunes dead siblings and sets private permissions.
	livePath, err := localstate.WriteBridgeRecord(registryDir, localstate.BridgeRecord{
		BridgePID: livePID,
		HostPID:   4242,
		Address:   "127.0.0.1:22222",
		Token:     "live-token",
	})
	require.NoError(t, err)
	require.FileExists(t, livePath)
	_, statDead := os.Stat(deadPath)
	require.ErrorIs(t, statDead, os.ErrNotExist)
	if runtime.GOOS != "windows" {
		dirInfo, statDirErr := os.Stat(registryDir)
		require.NoError(t, statDirErr)
		assert.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())
		fileInfo, statFileErr := os.Stat(livePath)
		require.NoError(t, statFileErr)
		assert.Equal(t, os.FileMode(0o600), fileInfo.Mode().Perm())
	}

	// Exact host match returns 1 record; other host returns 0.
	matches, err := localstate.FindBridgesForHost(registryDir, 4242)
	require.NoError(t, err)
	require.Len(t, matches, 1)
	assert.Equal(t, livePID, matches[0].BridgePID)
	assert.Equal(t, "127.0.0.1:22222", matches[0].Address)

	otherMatches, err := localstate.FindBridgesForHost(registryDir, 9999)
	require.NoError(t, err)
	assert.Empty(t, otherMatches)

	// Symlinked bridge record files must be ignored.
	if runtime.GOOS != "windows" {
		outsideTarget := filepath.Join(t.TempDir(), "outside.json")
		outsidePayload, marshalErr := json.Marshal(localstate.BridgeRecord{
			BridgePID: os.Getppid(),
			HostPID:   4242,
			Address:   "127.0.0.1:33333",
			Token:     "symlink-token",
		})
		require.NoError(t, marshalErr)
		require.NoError(t, os.WriteFile(outsideTarget, outsidePayload, 0o600))
		symlinkPath := localstate.BridgeRecordPath(registryDir, os.Getppid())
		require.NoError(t, os.Symlink(outsideTarget, symlinkPath))

		afterSymlinkMatches, findErr := localstate.FindBridgesForHost(registryDir, 4242)
		require.NoError(t, findErr)
		require.Len(t, afterSymlinkMatches, 1, "symlinked bridge record must be ignored")
		assert.Equal(t, livePID, afterSymlinkMatches[0].BridgePID)
		_ = os.Remove(symlinkPath)
	}

	// Cleanup removes own record.
	require.NoError(t, localstate.RemoveBridgeRecord(registryDir, livePID))
	_, statLive := os.Stat(livePath)
	require.ErrorIs(t, statLive, os.ErrNotExist)

	// ResolveAntigravityBridgeRegistryDir expands ~ and stays independent of ORCHESTRA_CONNECTION_FILE when HOME is set.
	homeDir := t.TempDir()
	assert.Equal(t, filepath.Join(homeDir, "my-hooks"), localstate.ResolveAntigravityBridgeRegistryDir(lookupFromMap(map[string]string{
		"HOME": homeDir,
		localstate.AntigravityHookDirEnvironmentVariable: "~/my-hooks",
	})))
	assert.Equal(t, filepath.Join(homeDir, ".local", "share", "orchestra", "antigravity-bridges"), localstate.ResolveAntigravityBridgeRegistryDir(lookupFromMap(map[string]string{
		"HOME":                      homeDir,
		"ORCHESTRA_CONNECTION_FILE": filepath.Join(t.TempDir(), "other", "connection.json"),
	})))
}

func TestResolveClaudeBridgeRegistryDir(t *testing.T) {
	homeDirectory := t.TempDir()
	dataRoot := t.TempDir()
	for _, testCase := range []struct {
		name        string
		environment map[string]string
		expected    string
	}{
		{name: "home", environment: map[string]string{"HOME": homeDirectory}, expected: filepath.Join(homeDirectory, ".local", "share", "orchestra", "claude-bridges")},
		{name: "data root", environment: map[string]string{"HOME": homeDirectory, "ORCHESTRA_DATA_ROOT": dataRoot}, expected: filepath.Join(dataRoot, "claude-bridges")},
		{name: "Antigravity override", environment: map[string]string{"ORCHESTRA_DATA_ROOT": dataRoot, localstate.AntigravityHookDirEnvironmentVariable: "none"}, expected: filepath.Join(dataRoot, "claude-bridges")},
		{name: "no location"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			assert.Equal(t, testCase.expected, localstate.ResolveClaudeBridgeRegistryDir(lookupFromMap(testCase.environment)))
		})
	}
}

func TestResolveHookHostPIDWithInspector(t *testing.T) {
	testCases := []struct {
		name     string
		ppid     int
		gppid    int
		comm     string
		ok       bool
		expected int
	}{
		{
			name:     "direct child of agy (1 hop)",
			ppid:     77088,
			gppid:    75000,
			comm:     "agy",
			ok:       true,
			expected: 77088,
		},
		{
			name:     "wrapped by /bin/sh (2 hops)",
			ppid:     77992,
			gppid:    77969,
			comm:     "/bin/sh",
			ok:       true,
			expected: 77969,
		},
		{
			name:     "wrapped by dash",
			ppid:     5000,
			gppid:    4000,
			comm:     "dash",
			ok:       true,
			expected: 4000,
		},
		{
			name:     "wrapped by Windows cmd.exe",
			ppid:     5000,
			gppid:    4000,
			comm:     `C:\Windows\System32\cmd.exe`,
			ok:       true,
			expected: 4000,
		},
		{
			name:     "nested inner agy does not walk past non-shell parent",
			ppid:     76863,
			gppid:    76862,
			comm:     "/Users/christian/.local/bin/agy",
			ok:       true,
			expected: 76863,
		},
		{
			name:     "shell whose parent is PID 1 stays on shell pid",
			ppid:     5000,
			gppid:    1,
			comm:     "sh",
			ok:       true,
			expected: 5000,
		},
		{
			name:     "inspector failure falls back to ppid",
			ppid:     77088,
			ok:       false,
			expected: 77088,
		},
		{
			name:     "init ppid returns 0",
			ppid:     1,
			expected: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			actual := localstate.ResolveHookHostPIDWithInspector(tc.ppid, func(pid int) (int, string, bool) {
				require.Equal(t, tc.ppid, pid)
				return tc.gppid, tc.comm, tc.ok
			})
			assert.Equal(t, tc.expected, actual)
		})
	}
}
